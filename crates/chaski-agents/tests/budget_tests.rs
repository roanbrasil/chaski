//! Budgets of agents survive a restart and count every settled call once.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chaski_agents::{
    AgentError, BudgetGuard, CreateBudgetRequest, ReserveBudgetRequest, SettleBudgetRequest,
};
use chaski_core::{Broker, Durable, RegistryStore};
use tempfile::tempdir;

#[derive(Debug, Default)]
struct Memory {
    saved: Mutex<HashMap<String, Vec<u8>>>,
    full: AtomicBool,
}

impl RegistryStore for Memory {
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.saved.lock().unwrap().get(key).cloned())
    }
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        if self.full.load(Ordering::SeqCst) {
            return Err("disk full".to_owned());
        }
        self.saved.lock().unwrap().insert(key.into(), value.into());
        Ok(())
    }
}

fn guard(broker: &Arc<Broker>, store: &Arc<Memory>) -> BudgetGuard {
    BudgetGuard::new(Arc::clone(broker))
        .with_durable(Durable::new(store.clone(), "budgets"))
        .unwrap()
}

fn limit(max_tokens: u64) -> CreateBudgetRequest {
    CreateBudgetRequest {
        budget_id: "b".to_owned(),
        namespace: String::new(),
        max_usd: 0.0,
        max_tokens,
    }
}

fn call(id: &str, estimated_tokens: u64, ttl_ms: u64) -> ReserveBudgetRequest {
    ReserveBudgetRequest {
        reservation_id: id.to_owned(),
        estimated_usd: 0.0,
        estimated_tokens,
        ttl_ms,
    }
}

fn used(id: &str, actual_tokens: u64) -> SettleBudgetRequest {
    SettleBudgetRequest {
        reservation_id: id.to_owned(),
        actual_usd: 0.0,
        actual_tokens,
    }
}

#[tokio::test]
async fn spend_and_reservations_survive_a_restart() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let store = Arc::default();
    let before = guard(&broker, &store);
    before.upsert_budget(limit(100)).await.unwrap();
    before.reserve("b", call("1", 60, 60_000)).await.unwrap();
    before.settle("b", used("1", 50)).await.unwrap();
    before.reserve("b", call("2", 30, 60_000)).await.unwrap();
    drop(before);

    let after = guard(&broker, &store);
    let budget = after.get_budget("b").unwrap();
    assert_eq!((budget.spent_tokens, budget.reserved_tokens), (50, 30));
    let refused = after.reserve("b", call("3", 21, 60_000)).await;
    assert!(matches!(refused, Err(AgentError::BudgetExceeded(_))));
    // The first call was settled before the restart and does not count again.
    let again = after.settle("b", used("1", 50)).await;
    assert!(matches!(again, Err(AgentError::ReservationNotFound(_))));
    // The second one was in flight.
    after.settle("b", used("2", 40)).await.unwrap();
    assert_eq!(after.get_budget("b").unwrap().available_tokens, 10);
    // New limits keep the spend.
    after.upsert_budget(limit(200)).await.unwrap();
    assert_eq!(after.get_budget("b").unwrap().available_tokens, 110);
}

#[tokio::test]
async fn nothing_changes_if_it_cannot_be_saved() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let store = Arc::<Memory>::default();
    let guard = guard(&broker, &store);
    guard.upsert_budget(limit(100)).await.unwrap();
    guard.reserve("b", call("1", 60, 60_000)).await.unwrap();

    store.full.store(true, Ordering::SeqCst);
    let failed = guard.reserve("b", call("2", 10, 60_000)).await;
    assert!(matches!(failed, Err(AgentError::Broker(_))));
    let failed = guard.settle("b", used("1", 50)).await;
    assert!(matches!(failed, Err(AgentError::Broker(_))));

    // The caller can repeat the settlement.
    store.full.store(false, Ordering::SeqCst);
    let budget = guard.settle("b", used("1", 50)).await.unwrap();
    assert_eq!((budget.spent_tokens, budget.reserved_tokens), (50, 0));
}

#[tokio::test]
async fn an_expired_reservation_frees_the_budget_and_can_still_be_settled() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let guard = guard(&broker, &Arc::default());
    guard.upsert_budget(limit(100)).await.unwrap();
    guard.reserve("b", call("slow", 80, 1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let budget = guard.get_budget("b").unwrap();
    assert_eq!(
        (budget.active_reservations, budget.available_tokens),
        (0, 100)
    );
    guard.reserve("b", call("next", 80, 60_000)).await.unwrap();
    let budget = guard.settle("b", used("slow", 70)).await.unwrap();
    assert_eq!((budget.spent_tokens, budget.reserved_tokens), (70, 80));
}
