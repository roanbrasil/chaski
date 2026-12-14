//! Event-Driven Budget Reservation & Settlement (Two-Phase Cost Guard for Fan-Out Agents).
//!
//! Prevents parallel fan-out agent runs from overrunning USD or token spend limits by
//! requiring an atomic two-phase reservation before dispatching expensive LLM or tool calls:
//! 1. **Reserve**: locks `estimated_usd` and `estimated_tokens` with a TTL. Fails with
//!    [`AgentError::BudgetExceeded`] (`402 Payment Required`) if `spent + reserved + estimated`
//!    would breach the limit, emitting `chaski.budget.exceeded` on `_sys.budgets`.
//! 2. **Settle**: replaces the reservation with `actual_usd` and `actual_tokens`, returning
//!    any unused headroom to the pool and emitting `chaski.budget.settled`.
//! 3. **Release** (or automatic TTL expiry): frees a reservation when a call fails or times out.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_core::{Broker, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};

/// System audit stream for budget reservation, settlement, release, and exceedance events.
pub const BUDGETS_AUDIT_STREAM: &str = "_sys.budgets";

/// Request to create or update a budget account.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBudgetRequest {
    /// Budget identifier (e.g. `tenant:acme`, `agent:researcher`, `task:t-123`).
    pub budget_id: String,
    /// Namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Maximum allowed USD spend (`0.0` disables USD enforcement).
    #[serde(default)]
    pub max_usd: f64,
    /// Maximum allowed token spend (`0` disables token enforcement).
    #[serde(default)]
    pub max_tokens: u64,
}

/// Request to atomically reserve estimated USD / tokens prior to an LLM or tool call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveBudgetRequest {
    /// Optional caller-supplied idempotency key for the reservation (`UUIDv7` generated if omitted).
    #[serde(default)]
    pub reservation_id: String,
    /// Estimated USD cost of the upcoming call.
    #[serde(default)]
    pub estimated_usd: f64,
    /// Estimated token usage of the upcoming call.
    #[serde(default)]
    pub estimated_tokens: u64,
    /// Reservation TTL in milliseconds (defaults to `60_000` ms).
    #[serde(default = "default_reservation_ttl_ms")]
    pub ttl_ms: u64,
}

const fn default_reservation_ttl_ms() -> u64 {
    60_000
}

/// Request to settle an active reservation with actual observed usage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SettleBudgetRequest {
    /// Reservation identifier returned by [`BudgetGuard::reserve`].
    pub reservation_id: String,
    /// Actual USD cost incurred.
    #[serde(default)]
    pub actual_usd: f64,
    /// Actual tokens consumed.
    #[serde(default)]
    pub actual_tokens: u64,
}

/// Active two-phase budget reservation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BudgetReservation {
    /// Unique reservation identifier.
    pub reservation_id: String,
    /// Target budget account identifier.
    pub budget_id: String,
    /// Reserved USD estimate.
    pub estimated_usd: f64,
    /// Reserved token estimate.
    pub estimated_tokens: u64,
    /// Creation timestamp in nanoseconds.
    pub created_at_ns: i64,
    /// Expiration timestamp in nanoseconds.
    pub expires_at_ns: i64,
}

/// Public snapshot of a budget account's limits, spend, and active reservations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BudgetSnapshot {
    /// Budget identifier.
    pub budget_id: String,
    /// Namespace.
    pub namespace: String,
    /// Configured USD cap (`0.0` = unlimited).
    pub max_usd: f64,
    /// Configured token cap (`0` = unlimited).
    pub max_tokens: u64,
    /// Settled USD spend.
    pub spent_usd: f64,
    /// Settled token spend.
    pub spent_tokens: u64,
    /// Currently reserved USD across in-flight calls.
    pub reserved_usd: f64,
    /// Currently reserved tokens across in-flight calls.
    pub reserved_tokens: u64,
    /// Remaining USD available for new reservations (`0.0` if cap is `0.0`).
    pub available_usd: f64,
    /// Remaining tokens available for new reservations (`0` if cap is `0`).
    pub available_tokens: u64,
    /// Number of active in-flight reservations.
    pub active_reservations: usize,
}

#[derive(Debug, Clone)]
struct BudgetAccount {
    budget_id: String,
    namespace: String,
    max_usd: f64,
    max_tokens: u64,
    spent_usd: f64,
    spent_tokens: u64,
    reservations: HashMap<String, BudgetReservation>,
}

impl BudgetAccount {
    fn expire_stale(&mut self, now: i64) {
        self.reservations.retain(|_, r| r.expires_at_ns > now);
    }

    fn reserved_usd(&self) -> f64 {
        self.reservations.values().map(|r| r.estimated_usd).sum()
    }

    fn reserved_tokens(&self) -> u64 {
        self.reservations
            .values()
            .fold(0u64, |acc, r| acc.saturating_add(r.estimated_tokens))
    }

    fn snapshot(&self) -> BudgetSnapshot {
        let reserved_usd = self.reserved_usd();
        let reserved_tokens = self.reserved_tokens();
        let available_usd = if self.max_usd > 0.0 {
            (self.max_usd - self.spent_usd - reserved_usd).max(0.0)
        } else {
            0.0
        };
        let available_tokens = if self.max_tokens > 0 {
            self.max_tokens
                .saturating_sub(self.spent_tokens)
                .saturating_sub(reserved_tokens)
        } else {
            0
        };
        BudgetSnapshot {
            budget_id: self.budget_id.clone(),
            namespace: self.namespace.clone(),
            max_usd: self.max_usd,
            max_tokens: self.max_tokens,
            spent_usd: self.spent_usd,
            spent_tokens: self.spent_tokens,
            reserved_usd,
            reserved_tokens,
            available_usd,
            available_tokens,
            active_reservations: self.reservations.len(),
        }
    }
}

/// Two-phase budget reservation & settlement coordinator backed by `_sys.budgets` audit events.
#[derive(Debug)]
pub struct BudgetGuard {
    broker: Arc<Broker>,
    accounts: RwLock<HashMap<String, BudgetAccount>>,
}

impl BudgetGuard {
    /// Creates a new [`BudgetGuard`] backed by `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            accounts: RwLock::new(HashMap::new()),
        }
    }

    /// Creates a new budget account or updates limits on an existing one.
    pub async fn upsert_budget(&self, req: CreateBudgetRequest) -> BudgetSnapshot {
        let ns = normalize_namespace(&req.namespace);
        let mut guard = self.accounts.write().await;
        let entry = guard
            .entry(req.budget_id.clone())
            .and_modify(|acct| {
                acct.max_usd = req.max_usd.max(0.0);
                acct.max_tokens = req.max_tokens;
            })
            .or_insert_with(|| BudgetAccount {
                budget_id: req.budget_id,
                namespace: ns,
                max_usd: req.max_usd.max(0.0),
                max_tokens: req.max_tokens,
                spent_usd: 0.0,
                spent_tokens: 0,
                reservations: HashMap::new(),
            });
        entry.expire_stale(now_ns());
        entry.snapshot()
    }

    /// Returns a snapshot of `budget_id`, expiring stale reservations first.
    pub async fn get_budget(&self, budget_id: &str) -> Option<BudgetSnapshot> {
        let mut guard = self.accounts.write().await;
        let acct = guard.get_mut(budget_id)?;
        acct.expire_stale(now_ns());
        Some(acct.snapshot())
    }

    /// Lists all configured budget accounts sorted by `budget_id`.
    pub async fn list_budgets(&self) -> Vec<BudgetSnapshot> {
        let now = now_ns();
        let mut guard = self.accounts.write().await;
        let mut list: Vec<BudgetSnapshot> = guard
            .values_mut()
            .map(|acct| {
                acct.expire_stale(now);
                acct.snapshot()
            })
            .collect();
        list.sort_by(|a, b| a.budget_id.cmp(&b.budget_id));
        list
    }

    /// Atomically reserves estimated USD and tokens against `budget_id`.
    ///
    /// # Errors
    /// Returns [`AgentError::BudgetNotFound`] if the account does not exist or
    /// [`AgentError::BudgetExceeded`] if the reservation would exceed configured caps.
    pub async fn reserve(
        &self,
        budget_id: &str,
        req: ReserveBudgetRequest,
    ) -> AgentResult<BudgetReservation> {
        let now = now_ns();
        let res_id = if req.reservation_id.trim().is_empty() {
            format!("res-{}", Uuid::now_v7())
        } else {
            req.reservation_id.clone()
        };
        let ttl_ns = i64::try_from(req.ttl_ms.max(1))
            .unwrap_or(60_000)
            .saturating_mul(1_000_000);
        let est_usd = req.estimated_usd.max(0.0);

        let (ns, result) = {
            let mut guard = self.accounts.write().await;
            let acct = guard
                .get_mut(budget_id)
                .ok_or_else(|| AgentError::BudgetNotFound(budget_id.to_owned()))?;
            acct.expire_stale(now);

            // Idempotent return if reservation already active.
            if let Some(existing) = acct.reservations.get(&res_id) {
                return Ok(existing.clone());
            }

            let ns = acct.namespace.clone();
            let projected_usd = acct.spent_usd + acct.reserved_usd() + est_usd;
            let projected_tokens = acct
                .spent_tokens
                .saturating_add(acct.reserved_tokens())
                .saturating_add(req.estimated_tokens);

            let usd_breach = acct.max_usd > 0.0 && projected_usd > acct.max_usd + 1e-9;
            let tok_breach = acct.max_tokens > 0 && projected_tokens > acct.max_tokens;

            if usd_breach || tok_breach {
                let reason = format!(
                    "budget '{budget_id}' exceeded (projected_usd={projected_usd:.4}/{:.4}, projected_tokens={projected_tokens}/{})",
                    acct.max_usd, acct.max_tokens
                );
                (ns, Err(AgentError::BudgetExceeded(reason)))
            } else {
                let reservation = BudgetReservation {
                    reservation_id: res_id.clone(),
                    budget_id: budget_id.to_owned(),
                    estimated_usd: est_usd,
                    estimated_tokens: req.estimated_tokens,
                    created_at_ns: now,
                    expires_at_ns: now.saturating_add(ttl_ns),
                };
                acct.reservations.insert(res_id, reservation.clone());
                (ns, Ok(reservation))
            }
        };

        match result {
            Ok(reservation) => {
                self.emit_audit(
                    &ns,
                    "chaski.budget.reserved",
                    serde_json::to_value(&reservation).unwrap_or_default(),
                )
                .await;
                Ok(reservation)
            }
            Err(err) => {
                self.emit_audit(
                    &ns,
                    "chaski.budget.exceeded",
                    serde_json::json!({
                        "budget_id": budget_id,
                        "estimated_usd": est_usd,
                        "estimated_tokens": req.estimated_tokens,
                        "reason": err.to_string(),
                    }),
                )
                .await;
                Err(err)
            }
        }
    }

    /// Settles an active reservation with actual observed USD & token usage.
    ///
    /// # Errors
    /// Returns [`AgentError::BudgetNotFound`] or [`AgentError::ReservationNotFound`].
    pub async fn settle(
        &self,
        budget_id: &str,
        req: SettleBudgetRequest,
    ) -> AgentResult<BudgetSnapshot> {
        let actual_usd = req.actual_usd.max(0.0);
        let (ns, snap) = {
            let mut guard = self.accounts.write().await;
            let acct = guard
                .get_mut(budget_id)
                .ok_or_else(|| AgentError::BudgetNotFound(budget_id.to_owned()))?;
            if acct.reservations.remove(&req.reservation_id).is_none() {
                return Err(AgentError::ReservationNotFound(req.reservation_id));
            }
            acct.spent_usd += actual_usd;
            acct.spent_tokens = acct.spent_tokens.saturating_add(req.actual_tokens);
            (acct.namespace.clone(), acct.snapshot())
        };

        self.emit_audit(
            &ns,
            "chaski.budget.settled",
            serde_json::json!({
                "budget_id": budget_id,
                "reservation_id": req.reservation_id,
                "actual_usd": actual_usd,
                "actual_tokens": req.actual_tokens,
                "snapshot": snap,
            }),
        )
        .await;
        Ok(snap)
    }

    /// Releases an unused reservation back to the available budget pool.
    ///
    /// # Errors
    /// Returns [`AgentError::BudgetNotFound`] or [`AgentError::ReservationNotFound`].
    pub async fn release(
        &self,
        budget_id: &str,
        reservation_id: &str,
    ) -> AgentResult<BudgetSnapshot> {
        let (ns, snap) = {
            let mut guard = self.accounts.write().await;
            let acct = guard
                .get_mut(budget_id)
                .ok_or_else(|| AgentError::BudgetNotFound(budget_id.to_owned()))?;
            if acct.reservations.remove(reservation_id).is_none() {
                return Err(AgentError::ReservationNotFound(reservation_id.to_owned()));
            }
            (acct.namespace.clone(), acct.snapshot())
        };

        self.emit_audit(
            &ns,
            "chaski.budget.released",
            serde_json::json!({
                "budget_id": budget_id,
                "reservation_id": reservation_id,
                "snapshot": snap,
            }),
        )
        .await;
        Ok(snap)
    }

    async fn emit_audit(&self, ns: &str, event_type: &str, payload: serde_json::Value) {
        let mut cfg = StreamConfig::new(ns.to_owned(), BUDGETS_AUDIT_STREAM.to_owned());
        cfg.schemaless = true;
        let _ = self.broker.create_stream(cfg);
        if let Ok(bytes) = serde_json::to_vec(&payload) {
            let env = CloudEventEnvelope {
                source: "chaski://budget-guard".to_owned(),
                event_type: event_type.to_owned(),
                datacontenttype: "application/json".to_owned(),
                payload: Bytes::from(bytes),
                ..Default::default()
            };
            let _ = self.broker.publish(ns, BUDGETS_AUDIT_STREAM, env).await;
        }
    }
}
