//! Core [`AiGateway`] orchestrating provider routing, fallbacks, circuit breakers,
//! virtual keys, reserve->settle budgets, exact-match & semantic caching, guardrails,
//! and `_sys.audit.llm` audit event emission.

use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use chaski_core::{Broker, BrokerResult, Durable, Registry, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;
use tracing::warn;
use uuid::Uuid;

use crate::burst::{TokenBurnSnapshot, TokenStormConfig, TokenStormLimiter};
use crate::error::{GatewayError, GatewayResult};
use crate::guardrails::{PostCallGuardrail, PreCallGuardrail};
use crate::provider::LlmProvider;
use crate::types::{
    CallContext, ChatCompletionRequest, ChatCompletionResponse, EmbeddingRequest,
    EmbeddingResponse, LlmAuditEvent, ModelPricing, VirtualKeyRecord,
};

/// Return a non-reused knowledge version, or None while validity is unknown.
pub type RevisionSource = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// What a cache knows about a request.
#[derive(Debug, Clone)]
pub enum CacheLookup {
    /// An answer that is valid for the requested version.
    Hit(ChatCompletionResponse),
    /// The only matching answers were made for another version. They must not be used.
    Stale,
    /// No matching answer.
    Miss,
}

/// Optional semantic cache plugin trait.
#[async_trait]
pub trait SemanticCache: Send + Sync {
    /// Looks up a semantically equivalent cached response.
    async fn lookup(&self, req: &ChatCompletionRequest) -> Option<ChatCompletionResponse>;
    /// Stores a response in the semantic cache.
    async fn store(&self, req: &ChatCompletionRequest, resp: &ChatCompletionResponse);
    /// Gateway lookups require an opaque isolation scope. Legacy plugins safely miss.
    async fn lookup_scoped(
        &self,
        _scope: &str,
        _req: &ChatCompletionRequest,
    ) -> Option<ChatCompletionResponse> {
        None
    }
    /// Store only within the supplied isolation scope.
    async fn store_scoped(
        &self,
        _scope: &str,
        _req: &ChatCompletionRequest,
        _resp: &ChatCompletionResponse,
    ) {
    }
    /// Looks up an answer for one version of the knowledge and policy behind it. The gateway calls
    /// this method. Override it to tell outdated answers from missing ones.
    async fn lookup_versioned(
        &self,
        scope: &str,
        version: &str,
        req: &ChatCompletionRequest,
    ) -> CacheLookup {
        self.lookup_scoped(&versioned(scope, version), req)
            .await
            .map_or(CacheLookup::Miss, CacheLookup::Hit)
    }
    /// Stores an answer for one version. Override it together with [`Self::lookup_versioned`].
    async fn store_versioned(
        &self,
        scope: &str,
        version: &str,
        req: &ChatCompletionRequest,
        resp: &ChatCompletionResponse,
    ) {
        self.store_scoped(&versioned(scope, version), req, resp)
            .await;
    }
}

fn versioned(scope: &str, version: &str) -> String {
    sha256_hex(format!("{scope}\n{version}").as_bytes())
}

/// An answer in the exact cache, with the version it was made for.
#[derive(Debug, Clone)]
struct ExactEntry {
    created: Instant,
    version: String,
    response: ChatCompletionResponse,
}

/// Completion tokens assumed for the reservation when a request sets no `max_tokens`.
const ASSUMED_COMPLETION_TOKENS: u64 = 256;

#[derive(Debug, Clone)]
struct CircuitState {
    consecutive_failures: u32,
    opened_at: Option<Instant>,
}

impl CircuitState {
    const fn new() -> Self {
        Self {
            consecutive_failures: 0,
            opened_at: None,
        }
    }

    fn is_open(&self, cooldown: Duration) -> bool {
        self.opened_at.is_some_and(|t| t.elapsed() < cooldown)
    }

    fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.opened_at = None;
    }

    fn record_failure(&mut self, threshold: u32) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.consecutive_failures >= threshold {
            self.opened_at = Some(Instant::now());
        }
    }
}

/// Snapshot of AI Gateway telemetry for `/admin/v1/ai/stats` and the Web Console.
#[derive(Debug, Clone, Serialize)]
pub struct GatewayStats {
    /// Total chat + embedding calls processed.
    pub total_calls: u64,
    /// Total exact/semantic cache hits.
    pub cache_hits: u64,
    /// Calls that found no matching answer in the caches.
    pub cache_misses: u64,
    /// Calls that found a matching answer, but only from before a change of knowledge or policy.
    /// It was not used.
    pub cache_stale: u64,
    /// Answers that were not stored because knowledge or policy changed during the call.
    pub cache_fills_refused: u64,
    /// Total prompt + completion tokens.
    pub total_tokens: u64,
    /// Total settled USD spend in microdollars.
    pub total_cost_usd_micros: u64,
    /// Registered providers and their circuit breaker status.
    pub providers: Vec<ProviderHealth>,
    /// Recent LLM audit events (newest first, capped at 50).
    pub recent_audits: Vec<LlmAuditEvent>,
}

/// Health status of a registered provider.
#[derive(Debug, Clone, Serialize)]
pub struct ProviderHealth {
    /// Provider name.
    pub name: String,
    /// Advertised models.
    pub models: Vec<String>,
    /// Circuit state: `"closed"` or `"open"`.
    pub circuit: String,
    /// Consecutive failure counter.
    pub consecutive_failures: u32,
}

/// Built-in Chaski AI Gateway.
pub struct AiGateway {
    providers: RwLock<HashMap<String, Arc<dyn LlmProvider>>>,
    /// Maps model name or alias -> ordered fallback chain of provider names.
    routes: RwLock<HashMap<String, Vec<String>>>,
    circuits: RwLock<HashMap<String, CircuitState>>,
    pricing: Registry<ModelPricing>,
    keys: Registry<VirtualKeyRecord>,
    charges: std::sync::Mutex<Charges>,
    /// Serializes saved spend, so no charge is counted twice.
    settling: tokio::sync::Mutex<()>,
    rate_windows: RwLock<HashMap<String, (Instant, u32)>>,
    exact_cache: RwLock<HashMap<String, ExactEntry>>,
    cache_misses: AtomicU64,
    cache_stale: AtomicU64,
    cache_fills_refused: AtomicU64,
    cache_generation: AtomicU64,
    revision_source: RwLock<Option<RevisionSource>>,
    semantic_cache: RwLock<Option<Arc<dyn SemanticCache>>>,
    pre_guardrails: RwLock<Vec<Arc<dyn PreCallGuardrail>>>,
    post_guardrails: RwLock<Vec<Arc<dyn PostCallGuardrail>>>,
    broker: Option<Arc<Broker>>,
    capture_payloads: bool,
    circuit_failure_threshold: u32,
    circuit_cooldown: Duration,
    stats_calls: RwLock<u64>,
    stats_cache_hits: RwLock<u64>,
    stats_tokens: RwLock<u64>,
    stats_cost_micros: RwLock<u64>,
    recent_audits: RwLock<Vec<LlmAuditEvent>>,
    storm_limiter: TokenStormLimiter,
}

impl std::fmt::Debug for AiGateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AiGateway")
            .field("capture_payloads", &self.capture_payloads)
            .finish_non_exhaustive()
    }
}

/// Spend that is not in the saved keys yet.
#[derive(Debug, Default)]
struct Charges {
    /// Budget held for running calls.
    reserved: HashMap<String, u64>,
    /// Cost of finished calls whose save is pending or failed.
    unsaved: HashMap<String, u64>,
}

impl Charges {
    fn applied_to(&self, key: &VirtualKeyRecord) -> VirtualKeyRecord {
        let of = |charges: &HashMap<String, u64>| charges.get(&key.key_hash).copied().unwrap_or(0);
        let mut key = key.clone();
        key.reserved_cost_usd_micros = of(&self.reserved);
        key.spent_cost_usd_micros = key.spent_cost_usd_micros.saturating_add(of(&self.unsaved));
        key
    }

    fn release(&mut self, hash: &str, micros: u64) {
        subtract(&mut self.reserved, hash, micros);
    }

    fn saved(&mut self, batch: &HashMap<String, u64>) {
        for (hash, micros) in batch {
            subtract(&mut self.unsaved, hash, *micros);
        }
    }
}

fn subtract(charges: &mut HashMap<String, u64>, hash: &str, micros: u64) {
    if let Some(left) = charges.get_mut(hash) {
        *left = left.saturating_sub(micros);
        if *left == 0 {
            charges.remove(hash);
        }
    }
}

impl AiGateway {
    /// Creates a new [`AiGateway`] optionally attached to a [`Broker`] for `_sys.audit.llm` emission.
    ///
    /// `capture_payloads` defaults to `false` (off by default per Chaski security principles).
    #[must_use]
    pub fn new(broker: Option<Arc<Broker>>) -> Self {
        Self {
            providers: RwLock::new(HashMap::new()),
            routes: RwLock::new(HashMap::new()),
            circuits: RwLock::new(HashMap::new()),
            pricing: Registry::default(),
            keys: Registry::default(),
            charges: std::sync::Mutex::default(),
            settling: tokio::sync::Mutex::default(),
            rate_windows: RwLock::new(HashMap::new()),
            exact_cache: RwLock::new(HashMap::new()),
            cache_misses: AtomicU64::new(0),
            cache_stale: AtomicU64::new(0),
            cache_fills_refused: AtomicU64::new(0),
            cache_generation: AtomicU64::new(0),
            revision_source: RwLock::new(None),
            semantic_cache: RwLock::new(None),
            pre_guardrails: RwLock::new(Vec::new()),
            post_guardrails: RwLock::new(Vec::new()),
            broker,
            capture_payloads: false,
            circuit_failure_threshold: 3,
            circuit_cooldown: Duration::from_secs(30),
            stats_calls: RwLock::new(0),
            stats_cache_hits: RwLock::new(0),
            stats_tokens: RwLock::new(0),
            stats_cost_micros: RwLock::new(0),
            recent_audits: RwLock::new(Vec::new()),
            storm_limiter: TokenStormLimiter::default(),
        }
    }

    /// Restores virtual keys and their settled spend from `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`chaski_core::BrokerError::ControlPlane`] if saved keys cannot be read.
    pub fn with_durable_keys(mut self, durable: Durable) -> BrokerResult<Self> {
        self.keys = Registry::open(durable)?;
        Ok(self)
    }

    /// Restores the price catalog from `durable`. [`Self::change_price`] then saves its changes.
    ///
    /// # Errors
    /// Returns [`chaski_core::BrokerError::ControlPlane`] if saved prices cannot be read.
    pub fn with_durable_prices(mut self, durable: Durable) -> BrokerResult<Self> {
        self.pricing = Registry::open(durable)?;
        Ok(self)
    }

    /// Changes the price of `model`, or removes it with `None`.
    ///
    /// # Errors
    /// Returns an error if the change cannot be saved, for example on a cluster member that is
    /// not the leader.
    pub async fn change_price(
        &self,
        model: String,
        pricing: Option<ModelPricing>,
    ) -> BrokerResult<()> {
        self.pricing
            .change(|prices| {
                match pricing {
                    Some(pricing) => prices.insert(model, pricing),
                    None => prices.remove(&model),
                };
                Ok(())
            })
            .await
    }

    /// Configures the Token-Storm Burst Circuit Breaker thresholds at runtime.
    pub async fn configure_token_storm(&self, config: TokenStormConfig) {
        self.storm_limiter.configure(config).await;
    }

    /// Returns a live [`TokenBurnSnapshot`] from the Token-Storm Burst Circuit Breaker.
    pub async fn token_storm_snapshot(&self) -> TokenBurnSnapshot {
        self.storm_limiter.snapshot().await
    }

    /// Registers an [`LlmProvider`] and automatically adds it to routes for its advertised models.
    pub async fn register_provider(&self, provider: Arc<dyn LlmProvider>) {
        let name = provider.name().to_owned();
        let models = provider.models();
        {
            let mut map = self.providers.write().await;
            map.insert(name.clone(), provider);
        }
        {
            let mut circuits = self.circuits.write().await;
            circuits
                .entry(name.clone())
                .or_insert_with(CircuitState::new);
        }
        let mut routes = self.routes.write().await;
        for m in models {
            let chain = routes.entry(m).or_default();
            if !chain.contains(&name) {
                chain.push(name.clone());
            }
        }
        self.invalidate_responses();
    }

    /// Sets an explicit fallback chain of provider names for `model_alias`.
    pub async fn set_route(&self, model_alias: impl Into<String>, provider_chain: Vec<String>) {
        let mut routes = self.routes.write().await;
        routes.insert(model_alias.into(), provider_chain);
        self.invalidate_responses();
    }

    /// Snapshot of configured rates. The wildcard is the fallback tariff.
    pub fn prices(&self) -> HashMap<String, ModelPricing> {
        let mut prices = self.pricing.read(Clone::clone);
        prices.entry("*".to_owned()).or_default();
        prices
    }

    /// Atomically install a price catalog.
    pub fn replace_prices(&self, prices: HashMap<String, ModelPricing>) {
        self.pricing.replace(prices);
    }

    fn rate(&self, served: &str, requested: &str) -> ModelPricing {
        self.pricing.read(|prices| {
            prices
                .get(served)
                .or_else(|| prices.get(requested))
                .or_else(|| prices.get("*"))
                .copied()
                .unwrap_or_default()
        })
    }

    /// Configures per-model pricing in USD microdollars.
    pub fn set_pricing(&self, model: impl Into<String>, pricing: ModelPricing) {
        self.pricing.put(model.into(), pricing);
    }

    /// Registers a pre-call guardrail.
    pub async fn add_pre_guardrail(&self, g: Arc<dyn PreCallGuardrail>) {
        self.pre_guardrails.write().await.push(g);
        self.invalidate_responses();
    }

    /// Registers a post-call guardrail.
    pub async fn add_post_guardrail(&self, g: Arc<dyn PostCallGuardrail>) {
        self.post_guardrails.write().await.push(g);
        self.invalidate_responses();
    }

    /// Attaches an optional [`SemanticCache`] plugin.
    pub async fn set_semantic_cache(&self, cache: Arc<dyn SemanticCache>) {
        *self.semantic_cache.write().await = Some(cache);
        self.invalidate_responses();
    }

    /// Fence earlier entries and in-flight fills after a policy or provider change.
    pub fn invalidate_responses(&self) {
        self.cache_generation.fetch_add(1, Ordering::AcqRel);
    }

    /// Attach a namespace revision provider. An unavailable source bypasses both caches.
    pub async fn set_revision_source(&self, source: RevisionSource) {
        *self.revision_source.write().await = Some(source);
        self.invalidate_responses();
    }

    /// Issues a new virtual key (`chk_<random>`) for an agent/team and returns `(raw_key, record)`.
    ///
    /// # Errors
    /// Returns [`chaski_core::BrokerError::ControlPlane`] if the key cannot be saved.
    pub async fn create_virtual_key(
        &self,
        agent_id: impl Into<String>,
        namespace: impl Into<String>,
        max_cost_usd_micros: u64,
        rpm_limit: u32,
        allowed_models: Vec<String>,
    ) -> BrokerResult<(String, VirtualKeyRecord)> {
        // Version 4 UUIDs come from the operating system's random source. Version 7 would encode
        // the creation time in the secret.
        let raw_key = format!("chk_{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let key_hash = sha256_hex(raw_key.as_bytes());
        let key_prefix = raw_key[..12.min(raw_key.len())].to_owned();

        let rec = VirtualKeyRecord {
            key_hash: key_hash.clone(),
            key_prefix,
            agent_id: agent_id.into(),
            namespace: normalize_namespace(&namespace.into()),
            max_cost_usd_micros,
            spent_cost_usd_micros: 0,
            reserved_cost_usd_micros: 0,
            rpm_limit,
            allowed_models,
            active: true,
        };
        self.keys
            .change(|keys| Ok(keys.insert(key_hash, rec.clone())))
            .await?;
        Ok((raw_key, rec))
    }

    /// Whether `raw_key` is a known, active virtual key.
    pub fn is_virtual_key_active(&self, raw_key: &str) -> bool {
        self.keys
            .get(&sha256_hex(raw_key.as_bytes()))
            .is_some_and(|record| record.active)
    }

    /// Lists all registered virtual keys (without exposing raw secrets).
    pub fn list_virtual_keys(&self) -> Vec<VirtualKeyRecord> {
        let charges = self.charges();
        self.keys.read(|keys| {
            keys.values()
                .map(|record| charges.applied_to(record))
                .collect()
        })
    }

    /// Atomically reserves estimated budget (`Reserve -> Settle` saga) for a virtual key.
    /// Returns the hashed key handle to pass to [`Self::settle_budget`] or [`Self::release_budget`].
    ///
    /// # Errors
    /// Returns [`GatewayError::UnauthorizedKey`] if the key is invalid/inactive, or
    /// [`GatewayError::BudgetExceeded`] if `spent + reserved + reserve_micros > max_cost_usd_micros`.
    pub fn reserve_budget(
        &self,
        raw_virtual_key: &str,
        reserve_micros: u64,
    ) -> GatewayResult<String> {
        let hash = sha256_hex(raw_virtual_key.as_bytes());
        let rec = self.keys.get(&hash).ok_or(GatewayError::UnauthorizedKey)?;
        if !rec.active {
            return Err(GatewayError::UnauthorizedKey);
        }
        self.reserve(&rec, reserve_micros)?;
        Ok(hash)
    }

    /// Settles a previous budget reservation with the actual incurred cost.
    pub async fn settle_budget(&self, key_hash: &str, reserved_micros: u64, actual_micros: u64) {
        self.settle_reservation(Some(key_hash), reserved_micros, actual_micros)
            .await;
    }

    /// Releases (compensates) a previous budget reservation when a call fails or is aborted.
    pub fn release_budget(&self, key_hash: &str, reserved_micros: u64) {
        self.release_reservation(Some(key_hash), reserved_micros);
    }

    /// Lists all advertised model names/aliases.
    pub async fn list_models(&self) -> Vec<String> {
        let mut models: Vec<String> = self.routes.read().await.keys().cloned().collect();
        models.sort();
        models
    }

    /// Returns aggregate telemetry and circuit breaker status.
    pub async fn stats(&self) -> GatewayStats {
        let providers_map = self.providers.read().await;
        let circuits_map = self.circuits.read().await;
        let mut providers = Vec::with_capacity(providers_map.len());
        for (name, p) in providers_map.iter() {
            let cs = circuits_map.get(name);
            let is_open = cs.is_some_and(|c| c.is_open(self.circuit_cooldown));
            providers.push(ProviderHealth {
                name: name.clone(),
                models: p.models(),
                circuit: if is_open { "open" } else { "closed" }.to_owned(),
                consecutive_failures: cs.map_or(0, |c| c.consecutive_failures),
            });
        }
        providers.sort_by(|a, b| a.name.cmp(&b.name));

        GatewayStats {
            total_calls: *self.stats_calls.read().await,
            cache_hits: *self.stats_cache_hits.read().await,
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_stale: self.cache_stale.load(Ordering::Relaxed),
            cache_fills_refused: self.cache_fills_refused.load(Ordering::Relaxed),
            total_tokens: *self.stats_tokens.read().await,
            total_cost_usd_micros: *self.stats_cost_micros.read().await,
            providers,
            recent_audits: self.recent_audits.read().await.clone(),
        }
    }

    /// Executes an OpenAI-compatible chat completion with virtual key auth, rate limiting,
    /// budget reservation (`reserve -> settle`), guardrails, caching, fallback chains,
    /// circuit breakers, and `_sys.audit.llm` emission.
    ///
    /// # Errors
    /// Returns [`GatewayError`] on auth, budget, rate limit, guardrail, or upstream failures.
    #[allow(clippy::too_many_lines)]
    pub async fn chat_completion(
        &self,
        mut ctx: CallContext,
        mut req: ChatCompletionRequest,
    ) -> GatewayResult<ChatCompletionResponse> {
        let started = Instant::now();
        let prompt_bytes: usize = req.messages.iter().map(|m| m.content.len()).sum();
        let estimated_reservation_micros = self.estimate(
            &req.model,
            prompt_bytes,
            req.max_tokens.map_or(ASSUMED_COMPLETION_TOKENS, u64::from),
            500,
        );

        // 0. Token-Storm Burst Circuit Breaker (priority-lane load shedding)
        if let Err(reason) = self.storm_limiter.check_admission(ctx.priority).await {
            return Err(GatewayError::RateLimited(reason));
        }

        // 1. Virtual key verification + rate limit + upfront budget reservation
        let reserved_key_hash = self
            .authorize_and_reserve(&mut ctx, &req.model, estimated_reservation_micros)
            .await?;

        let generation = self.cache_generation.load(Ordering::Acquire);
        let namespace = normalize_namespace(&ctx.namespace);
        let source = self.revision_source.read().await.clone();
        let revision = || {
            source
                .as_ref()
                .map_or_else(|| Some(String::new()), |read| read(&namespace))
        };
        let initial = revision();
        let current = || {
            initial.is_some()
                && self.cache_generation.load(Ordering::Acquire) == generation
                && revision() == initial
        };

        // 2. Pre-call guardrails
        let mut guardrail_notes = Vec::new();
        {
            let guards = self.pre_guardrails.read().await;
            for g in guards.iter() {
                match g.check(&mut req) {
                    Ok(Some(note)) => guardrail_notes.push(format!("{}:{note}", g.name())),
                    Ok(None) => {}
                    Err(err) => {
                        self.release_reservation(
                            reserved_key_hash.as_deref(),
                            estimated_reservation_micros,
                        );
                        return Err(err);
                    }
                }
            }
        }

        // 3. Exact-match cache (when temperature == Some(0.0)) + optional semantic cache
        // Only the final user turn is eligible for approximate comparison.
        let (history, literal) = match req.messages.split_last() {
            Some((last, earlier)) if last.role == "user" => {
                // Numeric identifiers and explicit negation must match literally.
                let sensitive = last.content.chars().any(char::is_numeric)
                    || last.content.split(|c: char| !c.is_alphanumeric()).any(|w| {
                        matches!(
                            w.to_lowercase().as_str(),
                            "not"
                                | "never"
                                | "no"
                                | "não"
                                | "nao"
                                | "pas"
                                | "jamais"
                                | "sans"
                                | "without"
                                | "sem"
                                | "cannot"
                                | "don"
                                | "isn"
                                | "won"
                        )
                    });
                (earlier, Some(sensitive.then_some(&last.content)))
            }
            _ => (req.messages.as_slice(), None),
        };
        // The version stays out of the scope, so an outdated answer is recognized as one.
        let version = format!("{generation}:{}", initial.as_deref().unwrap_or_default());
        let scope = initial.as_ref().and_then(|_| {
            let raw = serde_json::to_vec(&(
                &namespace,
                &ctx.agent_id,
                &ctx.task_id,
                &reserved_key_hash,
                &req.model,
                (history, literal),
                req.temperature.map(f32::to_bits),
                req.max_tokens,
                req.stream,
                &req.response_format,
            ))
            .ok()?;
            Some(sha256_hex(&raw))
        });
        let cache_key = scope
            .as_ref()
            .filter(|_| req.temperature == Some(0.0))
            .and_then(|partition| serde_json::to_vec(&(partition, &req)).ok())
            .map(|bytes| sha256_hex(&bytes));
        let plugin = if literal.is_some() {
            self.semantic_cache.read().await.clone()
        } else {
            None
        };
        let mut stale = false;
        let exact = match &cache_key {
            Some(ck) => self.exact_cache.read().await.get(ck).cloned(),
            None => None,
        };
        if let Some(entry) = exact
            && entry.created.elapsed() < Duration::from_secs(300)
        {
            if entry.version != version || !current() {
                stale = true;
            } else {
                let cached = entry.response;
                self.settle_reservation(
                    reserved_key_hash.as_deref(),
                    estimated_reservation_micros,
                    0,
                )
                .await;
                self.record_audit(
                    &ctx,
                    &req,
                    &cached,
                    "cache:exact",
                    started.elapsed(),
                    0,
                    true,
                    guardrail_notes,
                )
                .await;
                return Ok(cached);
            }
        }

        let similar = match (&plugin, &scope) {
            (Some(sc), Some(partition)) => sc.lookup_versioned(partition, &version, &req).await,
            _ => CacheLookup::Miss,
        };
        let similar = match similar {
            CacheLookup::Hit(_) if !current() => CacheLookup::Stale,
            other => other,
        };
        stale |= matches!(similar, CacheLookup::Stale);
        if let CacheLookup::Hit(cached) = similar {
            self.settle_reservation(
                reserved_key_hash.as_deref(),
                estimated_reservation_micros,
                0,
            )
            .await;
            self.record_audit(
                &ctx,
                &req,
                &cached,
                "cache:semantic",
                started.elapsed(),
                0,
                true,
                guardrail_notes,
            )
            .await;
            return Ok(cached);
        }
        let consulted = cache_key.is_some() || (plugin.is_some() && scope.is_some());
        if stale {
            self.cache_stale.fetch_add(1, Ordering::Relaxed);
        } else if consulted {
            self.cache_misses.fetch_add(1, Ordering::Relaxed);
        }

        // 4. Resolve provider fallback chain & execute with circuit breakers
        let chain = match self.resolve_chain(&req.model).await {
            Ok(chain) => chain,
            Err(err) => {
                self.release_reservation(
                    reserved_key_hash.as_deref(),
                    estimated_reservation_micros,
                );
                return Err(err);
            }
        };
        let mut last_error = String::new();
        let mut chosen_provider = String::new();
        let mut response: Option<ChatCompletionResponse> = None;

        for provider_name in &chain {
            let is_open = {
                let circuits = self.circuits.read().await;
                circuits
                    .get(provider_name)
                    .is_some_and(|c| c.is_open(self.circuit_cooldown))
            };
            if is_open {
                last_error = format!("circuit open for '{provider_name}'");
                continue;
            }

            let provider = {
                let map = self.providers.read().await;
                map.get(provider_name).cloned()
            };
            let Some(provider) = provider else {
                continue;
            };

            match provider.chat_completion(&req).await {
                Ok(resp) => {
                    if let Some(c) = self.circuits.write().await.get_mut(provider_name) {
                        c.record_success();
                    }
                    chosen_provider = provider_name.clone();
                    response = Some(resp);
                    break;
                }
                Err(err) => {
                    if let Some(c) = self.circuits.write().await.get_mut(provider_name) {
                        c.record_failure(self.circuit_failure_threshold);
                    }
                    warn!(provider = %provider_name, error = %err, "LLM provider call failed; trying fallback");
                    last_error = err.to_string();
                }
            }
        }

        let Some(mut resp) = response else {
            self.release_reservation(reserved_key_hash.as_deref(), estimated_reservation_micros);
            return Err(GatewayError::AllProvidersFailed {
                model: req.model,
                last_error,
            });
        };

        // 5. Settle actual token/USD cost against reservation. The provider bills the call even if
        // a guardrail then withholds the answer.
        let pricing = self.rate(&resp.model, &req.model);
        let cost_micros = pricing.cost_usd_micros(resp.usage);
        self.settle_reservation(
            reserved_key_hash.as_deref(),
            estimated_reservation_micros,
            cost_micros,
        )
        .await;
        self.storm_limiter
            .record_tokens(resp.usage.total_tokens)
            .await;

        // 6. Post-call guardrails
        for g in self.post_guardrails.read().await.iter() {
            if let Some(note) = g.check(&req, &mut resp)? {
                guardrail_notes.push(format!("{}:{note}", g.name()));
            }
        }

        // Never fill a newer revision with an older inference.
        if current() {
            if let Some(ck) = cache_key {
                let mut exact = self.exact_cache.write().await;
                if exact.len() >= 512
                    && !exact.contains_key(&ck)
                    && let Some(oldest) = exact
                        .iter()
                        .min_by_key(|(_, entry)| entry.created)
                        .map(|(k, _)| k.clone())
                {
                    exact.remove(&oldest);
                }
                exact.insert(
                    ck,
                    ExactEntry {
                        created: Instant::now(),
                        version: version.clone(),
                        response: resp.clone(),
                    },
                );
            }
            if let (Some(sc), Some(partition)) = (&plugin, &scope) {
                sc.store_versioned(partition, &version, &req, &resp).await;
            }
        } else if consulted {
            self.cache_fills_refused.fetch_add(1, Ordering::Relaxed);
        }

        // 8. Emit audit event to `_sys.audit.llm`
        self.record_audit(
            &ctx,
            &req,
            &resp,
            &chosen_provider,
            started.elapsed(),
            cost_micros,
            false,
            guardrail_notes,
        )
        .await;

        Ok(resp)
    }

    /// Executes an OpenAI-compatible embeddings request.
    ///
    /// # Errors
    /// Returns [`GatewayError`] on routing or upstream errors.
    pub async fn embeddings(
        &self,
        mut ctx: CallContext,
        req: EmbeddingRequest,
    ) -> GatewayResult<EmbeddingResponse> {
        let input_bytes = req.input.iter().map(String::len).sum();
        let estimate = self.estimate(&req.model, input_bytes, 0, 100);
        let reserved = self
            .authorize_and_reserve(&mut ctx, &req.model, estimate)
            .await?;
        let chain = match self.resolve_chain(&req.model).await {
            Ok(chain) => chain,
            Err(err) => {
                self.release_reservation(reserved.as_deref(), estimate);
                return Err(err);
            }
        };
        let mut last_error = String::new();

        for provider_name in &chain {
            let provider = self.providers.read().await.get(provider_name).cloned();
            let Some(provider) = provider else {
                continue;
            };
            match provider.embeddings(&req).await {
                Ok(resp) => {
                    let cost = self
                        .rate(&resp.model, &req.model)
                        .cost_usd_micros(resp.usage);
                    self.settle_reservation(reserved.as_deref(), estimate, cost)
                        .await;
                    self.record_usage(resp.usage.total_tokens, cost, false)
                        .await;
                    return Ok(resp);
                }
                Err(err) => {
                    last_error = err.to_string();
                }
            }
        }

        self.release_reservation(reserved.as_deref(), estimate);
        Err(GatewayError::AllProvidersFailed {
            model: req.model,
            last_error,
        })
    }

    /// Cost to hold back before a call, so that concurrent calls cannot pass a budget that their
    /// combined cost exceeds. Counts three bytes per prompt token.
    fn estimate(&self, model: &str, bytes: usize, completion: u64, at_least: u64) -> u64 {
        let usage = crate::types::Usage {
            prompt_tokens: bytes as u64 / 3,
            completion_tokens: completion,
            total_tokens: 0,
        };
        self.rate(model, model).cost_usd_micros(usage).max(at_least)
    }

    async fn resolve_chain(&self, model: &str) -> GatewayResult<Vec<String>> {
        let routes = self.routes.read().await;
        if let Some(chain) = routes.get(model)
            && !chain.is_empty()
        {
            return Ok(chain.clone());
        }
        if let Some(default_chain) = routes.get("*")
            && !default_chain.is_empty()
        {
            return Ok(default_chain.clone());
        }
        Err(GatewayError::ProviderNotFound(model.to_owned()))
    }

    async fn authorize_and_reserve(
        &self,
        ctx: &mut CallContext,
        model: &str,
        reserve_micros: u64,
    ) -> GatewayResult<Option<String>> {
        let Some(raw_key) = ctx.virtual_key.as_deref() else {
            return Ok(None);
        };
        let hash = sha256_hex(raw_key.as_bytes());
        let rec = self.keys.get(&hash).ok_or(GatewayError::UnauthorizedKey)?;
        if !rec.active {
            return Err(GatewayError::UnauthorizedKey);
        }
        if !rec.allowed_models.is_empty() && !rec.allowed_models.iter().any(|m| m == model) {
            return Err(GatewayError::UnauthorizedKey);
        }

        // Per-minute RPM quota
        if rec.rpm_limit > 0 {
            let mut windows = self.rate_windows.write().await;
            let entry = windows.entry(hash.clone()).or_insert((Instant::now(), 0));
            if entry.0.elapsed() >= Duration::from_secs(60) {
                *entry = (Instant::now(), 1);
            } else if entry.1 >= rec.rpm_limit {
                return Err(GatewayError::RateLimited(rec.agent_id.clone()));
            } else {
                entry.1 = entry.1.saturating_add(1);
            }
        }

        self.reserve(&rec, reserve_micros)?;

        ctx.agent_id.clone_from(&rec.agent_id);
        ctx.namespace.clone_from(&rec.namespace);
        Ok(Some(hash))
    }

    fn charges(&self) -> std::sync::MutexGuard<'_, Charges> {
        self.charges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Reserves part of the budget of `key`, if it has one.
    fn reserve(&self, key: &VirtualKeyRecord, micros: u64) -> GatewayResult<()> {
        if key.max_cost_usd_micros == 0 {
            return Ok(());
        }
        // Members that count on their own would multiply the budget by their number.
        if self.broker.as_ref().is_some_and(|b| !b.accepts_writes()) {
            return Err(GatewayError::NotLeader);
        }
        let mut charges = self.charges();
        // Between a save and its removal from `unsaved` a charge counts twice, never zero times.
        let saved = self.keys.get(&key.key_hash);
        let now = charges.applied_to(saved.as_ref().unwrap_or(key));
        let projected = now
            .spent_cost_usd_micros
            .saturating_add(now.reserved_cost_usd_micros)
            .saturating_add(micros);
        if projected > now.max_cost_usd_micros {
            return Err(GatewayError::BudgetExceeded(format!(
                "agent '{}' budget {} micros exceeded (spent={}, reserved={}, requested={micros})",
                now.agent_id,
                now.max_cost_usd_micros,
                now.spent_cost_usd_micros,
                now.reserved_cost_usd_micros,
            )));
        }
        let reserved = charges.reserved.entry(now.key_hash).or_default();
        *reserved = reserved.saturating_add(micros);
        drop(charges);
        Ok(())
    }

    async fn settle_reservation(&self, key_hash: Option<&str>, reserved: u64, actual: u64) {
        let Some(hash) = key_hash else { return };
        if self.keys.get(hash).is_none() {
            return;
        }
        {
            let mut charges = self.charges();
            charges.release(hash, reserved);
            if actual == 0 {
                return;
            }
            let unsaved = charges.unsaved.entry(hash.to_owned()).or_default();
            *unsaved = unsaved.saturating_add(actual);
        }
        // One save covers every call that ended while the previous save was running.
        let _settling = self.settling.lock().await;
        let batch = self.charges().unsaved.clone();
        if batch.is_empty() {
            return;
        }
        let saved = self.keys.change(|keys| {
            for (hash, micros) in &batch {
                if let Some(rec) = keys.get_mut(hash) {
                    rec.spent_cost_usd_micros = rec.spent_cost_usd_micros.saturating_add(*micros);
                }
            }
            Ok(())
        });
        match saved.await {
            Ok(()) => self.charges().saved(&batch),
            // The call already happened, so the spend stays counted in memory and is saved with
            // the next one.
            Err(err) => warn!(error = %err, "virtual key spend not saved"),
        }
    }

    fn release_reservation(&self, key_hash: Option<&str>, reserved: u64) {
        if let Some(hash) = key_hash {
            self.charges().release(hash, reserved);
        }
    }

    async fn record_usage(&self, tokens: u64, cost: u64, cache_hit: bool) {
        *self.stats_calls.write().await += 1;
        if cache_hit {
            *self.stats_cache_hits.write().await += 1;
        }
        *self.stats_tokens.write().await += tokens;
        let mut spend = self.stats_cost_micros.write().await;
        *spend = spend.saturating_add(cost);
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_audit(
        &self,
        ctx: &CallContext,
        req: &ChatCompletionRequest,
        resp: &ChatCompletionResponse,
        provider: &str,
        elapsed: Duration,
        cost_usd_micros: u64,
        cache_hit: bool,
        guardrail_notes: Vec<String>,
    ) {
        self.record_usage(resp.usage.total_tokens, cost_usd_micros, cache_hit)
            .await;

        let audit = LlmAuditEvent {
            call_id: resp.id.clone(),
            namespace: normalize_namespace(&ctx.namespace),
            agent_id: if ctx.agent_id.is_empty() {
                "anonymous".to_owned()
            } else {
                ctx.agent_id.clone()
            },
            task_id: ctx.task_id.clone(),
            model: req.model.clone(),
            served_model: resp.model.clone(),
            provider: provider.to_owned(),
            latency_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            usage: resp.usage,
            cost_usd_micros,
            cache_hit,
            guardrail_notes,
            traceparent: ctx.traceparent.clone(),
            captured_payload: if self.capture_payloads {
                Some(serde_json::json!({ "request": req, "response": resp }))
            } else {
                None
            },
        };

        {
            let mut recent = self.recent_audits.write().await;
            recent.insert(0, audit.clone());
            if recent.len() > 50 {
                recent.truncate(50);
            }
        }

        // Append metadata audit event to `_sys.audit.llm` stream on the broker!
        if let Some(broker) = &self.broker {
            let stream_name = "_sys.audit.llm";
            if broker
                .get_stream(&audit.namespace, stream_name)
                .await
                .is_err()
            {
                let mut cfg = StreamConfig::new(&audit.namespace, stream_name);
                cfg.schemaless = true;
                let _ = broker.create_stream(cfg);
            }
            if let Ok(payload) = serde_json::to_vec(&audit) {
                let env = CloudEventEnvelope {
                    id: Uuid::now_v7().to_string(),
                    source: "chaski://ai-gateway".to_owned(),
                    event_type: "chaski.llm.call.audited".to_owned(),
                    datacontenttype: "application/json".to_owned(),
                    partition_key: if audit.task_id.is_empty() {
                        audit.agent_id.clone()
                    } else {
                        audit.task_id.clone()
                    },
                    task_id: audit.task_id.clone(),
                    sender: audit.agent_id.clone(),
                    traceparent: audit.traceparent.clone(),
                    time_ns: now_ns(),
                    payload: Bytes::from(payload),
                    ..Default::default()
                };
                let _ = broker.publish(&audit.namespace, stream_name, env).await;
            }
        }
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
