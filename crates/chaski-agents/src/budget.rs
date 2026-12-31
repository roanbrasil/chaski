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
//!
//! Limits, spend and reservations are saved before a request is answered, so they survive a
//! restart. A call that took longer than its reservation can still be settled for a day.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use chaski_core::{
    Broker, BrokerError, BrokerResult, Durable, Registry, normalize_namespace, now_ns,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};

/// System audit stream for budget reservation, settlement, release, and exceedance events.
pub const BUDGETS_AUDIT_STREAM: &str = "_sys.budgets";

/// How long an expired reservation can still be settled. It no longer holds any budget.
const KEEP_EXPIRED_NS: i64 = 24 * 60 * 60 * 1_000_000_000;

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

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Forgets reservations that expired long ago.
    fn forget_expired(&mut self, now: i64) {
        self.reservations
            .retain(|_, r| r.expires_at_ns.saturating_add(KEEP_EXPIRED_NS) > now);
    }

    fn active(&self, now: i64) -> impl Iterator<Item = &BudgetReservation> {
        self.reservations
            .values()
            .filter(move |r| r.expires_at_ns > now)
    }

    fn reserved_usd(&self, now: i64) -> f64 {
        self.active(now).map(|r| r.estimated_usd).sum()
    }

    fn reserved_tokens(&self, now: i64) -> u64 {
        self.active(now)
            .fold(0u64, |acc, r| acc.saturating_add(r.estimated_tokens))
    }

    fn take(&mut self, reservation_id: &str) -> AgentResult<BudgetReservation> {
        self.reservations
            .remove(reservation_id)
            .ok_or_else(|| AgentError::ReservationNotFound(reservation_id.to_owned()))
    }

    fn snapshot(&self) -> BudgetSnapshot {
        let now = now_ns();
        let reserved_usd = self.reserved_usd(now);
        let reserved_tokens = self.reserved_tokens(now);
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
            active_reservations: self.active(now).count(),
        }
    }
}

/// Two-phase budget reservation & settlement coordinator backed by `_sys.budgets` audit events.
#[derive(Debug)]
pub struct BudgetGuard {
    broker: Arc<Broker>,
    accounts: Registry<BudgetAccount>,
}

impl BudgetGuard {
    /// Creates a new [`BudgetGuard`] backed by `broker`.
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            accounts: Registry::default(),
        }
    }

    /// Restores the budgets saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved budgets cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.accounts = Registry::open(durable)?;
        Ok(self)
    }

    /// Creates a new budget account or updates limits on an existing one.
    ///
    /// # Errors
    /// Returns [`AgentError::Broker`] if the budget cannot be saved.
    pub async fn upsert_budget(&self, req: CreateBudgetRequest) -> AgentResult<BudgetSnapshot> {
        let snapshot = self
            .accounts
            .change(|accounts| {
                let account =
                    accounts
                        .entry(req.budget_id.clone())
                        .or_insert_with(|| BudgetAccount {
                            budget_id: req.budget_id,
                            namespace: normalize_namespace(&req.namespace),
                            max_usd: 0.0,
                            max_tokens: 0,
                            spent_usd: 0.0,
                            spent_tokens: 0,
                            reservations: HashMap::new(),
                        });
                account.max_usd = req.max_usd.max(0.0);
                account.max_tokens = req.max_tokens;
                Ok(account.snapshot())
            })
            .await?;
        Ok(snapshot)
    }

    /// Returns a snapshot of `budget_id`.
    #[must_use]
    pub fn get_budget(&self, budget_id: &str) -> Option<BudgetSnapshot> {
        self.accounts
            .read(|accounts| accounts.get(budget_id).map(BudgetAccount::snapshot))
    }

    /// Lists all configured budget accounts sorted by `budget_id`.
    #[must_use]
    pub fn list_budgets(&self) -> Vec<BudgetSnapshot> {
        let mut list: Vec<BudgetSnapshot> = self
            .accounts
            .read(|accounts| accounts.values().map(BudgetAccount::snapshot).collect());
        list.sort_by(|a, b| a.budget_id.cmp(&b.budget_id));
        list
    }

    /// Applies `change` to an account and saves it. Nothing changes if `change` or saving fails.
    async fn change<R: Send>(
        &self,
        budget_id: &str,
        change: impl FnOnce(&mut BudgetAccount) -> AgentResult<R> + Send,
    ) -> AgentResult<R> {
        let mut refused = None;
        let saved = self
            .accounts
            .change(|accounts| {
                let result = match accounts.get_mut(budget_id) {
                    None => Err(AgentError::BudgetNotFound(budget_id.to_owned())),
                    Some(account) => {
                        account.forget_expired(now_ns());
                        change(account)
                    }
                };
                result.map_err(|err| {
                    let why = BrokerError::InvalidArgument(err.to_string());
                    refused = Some(err);
                    why
                })
            })
            .await;
        match refused {
            Some(err) => Err(err),
            None => Ok(saved?),
        }
    }

    /// Atomically reserves estimated USD and tokens against `budget_id`.
    ///
    /// # Errors
    /// Returns [`AgentError::BudgetNotFound`] if the account does not exist or
    /// [`AgentError::BudgetExceeded`] if the reservation would exceed configured caps. Returns
    /// [`AgentError::Broker`] if the reservation cannot be saved.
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

        let reserved = self
            .change(budget_id, |acct| {
                // Idempotent return if reservation already active.
                if let Some(existing) = acct.active(now).find(|r| r.reservation_id == res_id) {
                    return Ok((existing.clone(), None));
                }
                let projected_usd = acct.spent_usd + acct.reserved_usd(now) + est_usd;
                let projected_tokens = acct
                    .spent_tokens
                    .saturating_add(acct.reserved_tokens(now))
                    .saturating_add(req.estimated_tokens);
                let usd_breach = acct.max_usd > 0.0 && projected_usd > acct.max_usd + 1e-9;
                let tok_breach = acct.max_tokens > 0 && projected_tokens > acct.max_tokens;
                if usd_breach || tok_breach {
                    return Err(AgentError::BudgetExceeded(format!(
                        "budget '{budget_id}' exceeded (projected_usd={projected_usd:.4}/{:.4}, projected_tokens={projected_tokens}/{})",
                        acct.max_usd, acct.max_tokens
                    )));
                }
                let reservation = BudgetReservation {
                    reservation_id: res_id.clone(),
                    budget_id: budget_id.to_owned(),
                    estimated_usd: est_usd,
                    estimated_tokens: req.estimated_tokens,
                    created_at_ns: now,
                    expires_at_ns: now.saturating_add(ttl_ns),
                };
                acct.reservations.insert(res_id, reservation.clone());
                Ok((reservation, Some(acct.namespace.clone())))
            })
            .await;

        match reserved {
            Ok((reservation, new)) => {
                if let Some(ns) = new {
                    self.emit_audit(
                        &ns,
                        "chaski.budget.reserved",
                        serde_json::to_value(&reservation).unwrap_or_default(),
                    )
                    .await;
                }
                Ok(reservation)
            }
            Err(err) => {
                if matches!(err, AgentError::BudgetExceeded(_))
                    && let Some(account) = self.accounts.get(budget_id)
                {
                    self.emit_audit(
                        &account.namespace,
                        "chaski.budget.exceeded",
                        serde_json::json!({
                            "budget_id": budget_id,
                            "estimated_usd": est_usd,
                            "estimated_tokens": req.estimated_tokens,
                            "reason": err.to_string(),
                        }),
                    )
                    .await;
                }
                Err(err)
            }
        }
    }

    /// Settles a reservation with actual observed USD & token usage. A reservation that expired
    /// less than a day ago is settled too: the money was spent.
    ///
    /// # Errors
    /// Returns [`AgentError::BudgetNotFound`] or [`AgentError::ReservationNotFound`], or
    /// [`AgentError::Broker`] if the change cannot be saved.
    pub async fn settle(
        &self,
        budget_id: &str,
        req: SettleBudgetRequest,
    ) -> AgentResult<BudgetSnapshot> {
        let actual_usd = req.actual_usd.max(0.0);
        let (ns, snap) = self
            .change(budget_id, |acct| {
                acct.take(&req.reservation_id)?;
                acct.spent_usd += actual_usd;
                acct.spent_tokens = acct.spent_tokens.saturating_add(req.actual_tokens);
                Ok((acct.namespace.clone(), acct.snapshot()))
            })
            .await?;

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
    /// Returns [`AgentError::BudgetNotFound`] or [`AgentError::ReservationNotFound`], or
    /// [`AgentError::Broker`] if the change cannot be saved.
    pub async fn release(
        &self,
        budget_id: &str,
        reservation_id: &str,
    ) -> AgentResult<BudgetSnapshot> {
        let (ns, snap) = self
            .change(budget_id, |acct| {
                acct.take(reservation_id)?;
                Ok((acct.namespace.clone(), acct.snapshot()))
            })
            .await?;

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
