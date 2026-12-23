//! Ledger of external actions, such as a payment or an e-mail.
//!
//! The intent is on disk before the action runs. If its executor disappears, nobody knows whether
//! the action happened: it is then *uncertain*, and is not handed out again until someone has
//! checked the external system. Answering "already processed" there would lose the action, and
//! running it again could repeat it.
use std::fmt::Write as _;
use std::path::Path;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::broker::sha256_hex;
use crate::now_ns;

/// Namespace and action ID to the record as JSON.
const ACTIONS: TableDefinition<'_, (&str, &str), &str> = TableDefinition::new("actions_v1");
/// Stream name under which policies grant or deny access to the ledger.
pub const ACTIONS_RESOURCE: &str = "_actions";
/// Event type under which policies grant or deny settling an uncertain action.
pub const RESOLVED_EVENT: &str = "action.resolved";
const NS_PER_SECOND: i64 = 1_000_000_000;
const MAX_NAME: usize = 256;
const MAX_RESULT: usize = 64 * 1024;
const MAX_LEASE_SECONDS: u32 = 86_400;
/// Forget finished actions once per this many new ones.
const PURGE_EVERY: u32 = 1024;

/// Why the ledger refused a request.
#[derive(Debug, thiserror::Error)]
pub enum ActionError {
    /// The request is malformed.
    #[error("invalid action: {0}")]
    Invalid(String),
    /// No such action.
    #[error("action not found: {0}")]
    NotFound(String),
    /// The request contradicts the recorded state.
    #[error("action conflict: {0}")]
    Conflict(String),
    /// The ledger could not be read or written.
    #[error("action ledger unavailable: {0}")]
    Storage(String),
}

fn storage(error: impl std::fmt::Display) -> ActionError {
    ActionError::Storage(error.to_string())
}

/// Request to run an action.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeginAction {
    /// Identifies the business action, the same in every retry, e.g. `refund-order-1042`.
    pub action_id: String,
    /// Tool or operation, e.g. `payments.refund`.
    pub tool: String,
    /// Arguments. Only their hash is stored.
    #[serde(default)]
    pub arguments: Value,
    /// Time to report an outcome before the action counts as uncertain.
    #[serde(default = "default_lease")]
    pub lease_seconds: u32,
    /// The external system recognizes `action_id`, so running the action again is harmless.
    #[serde(default)]
    pub idempotent: bool,
    /// How long to remember the action once it has finished.
    #[serde(default = "default_retention")]
    pub retention_seconds: u32,
}

const fn default_lease() -> u32 {
    60
}

const fn default_retention() -> u32 {
    30 * 86_400
}

/// State of an action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionStatus {
    /// An executor holds it and has time left.
    Running,
    /// It happened.
    Completed,
    /// It certainly did not happen, so it can run again.
    NotDone,
    /// Its executor disappeared. It may have happened.
    Uncertain,
}

/// What is known about an action.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionRecord {
    /// Namespace.
    pub namespace: String,
    /// Business action.
    pub action_id: String,
    /// Tool or operation.
    pub tool: String,
    /// SHA-256 of the arguments, with object keys in order.
    pub arguments_sha256: String,
    /// Current state.
    pub status: ActionStatus,
    /// How many times the action was handed out.
    pub attempt: u32,
    /// Whether it may run again without a check.
    pub idempotent: bool,
    /// Who runs or ran it.
    pub executor: String,
    /// When the action was first requested.
    pub started_at_ns: i64,
    /// When a running action becomes uncertain.
    pub lease_until_ns: i64,
    /// When it finished, or 0.
    pub finished_at_ns: i64,
    /// Result, or what the check found.
    #[serde(default)]
    pub result: Value,
    /// Who settled an uncertain action, or empty.
    #[serde(default)]
    pub resolved_by: String,
    /// How long to keep it once finished.
    pub retention_seconds: u32,
}

/// What the caller must do now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    /// Run the action, then report with the token.
    Execute,
    /// Someone else is running it.
    Wait,
    /// It happened. Use the recorded result.
    UseResult,
    /// Check the external system, then resolve the action. Do not run it.
    Check,
}

/// Answer to [`ActionLedger::begin`].
#[derive(Debug, Clone, Serialize)]
pub struct Begun {
    /// What the caller must do now.
    pub decision: Decision,
    /// Proves that the caller holds this attempt. Only with [`Decision::Execute`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// The action.
    pub action: ActionRecord,
}

/// The stored form also has the token of the current attempt.
#[derive(Debug, Serialize, Deserialize)]
struct Row {
    #[serde(flatten)]
    record: ActionRecord,
    token: String,
}

impl Row {
    fn load(json: &str, now: i64) -> Result<Self, ActionError> {
        let mut row: Self = serde_json::from_str(json).map_err(storage)?;
        let record = &mut row.record;
        if record.status == ActionStatus::Running && record.lease_until_ns <= now {
            record.status = ActionStatus::Uncertain;
        }
        Ok(row)
    }

    fn is_forgotten(&self, now: i64) -> bool {
        let kept = i64::from(self.record.retention_seconds) * NS_PER_SECOND;
        self.record.finished_at_ns > 0 && self.record.finished_at_ns.saturating_add(kept) <= now
    }

    fn finish(&mut self, happened: bool, result: Value, now: i64) {
        self.record.status = if happened {
            ActionStatus::Completed
        } else {
            ActionStatus::NotDone
        };
        self.record.result = result;
        self.record.finished_at_ns = now;
    }
}

/// Durable ledger of one broker. Every change is synced before it is answered.
#[derive(Debug)]
pub struct ActionLedger {
    db: Database,
    begun: std::sync::atomic::AtomicU32,
}

impl ActionLedger {
    /// Opens the ledger.
    ///
    /// # Errors
    /// Returns [`ActionError::Storage`] if it cannot be opened.
    pub fn open(path: &Path) -> Result<Self, ActionError> {
        let db = Database::create(path).map_err(storage)?;
        let tx = db.begin_write().map_err(storage)?;
        tx.open_table(ACTIONS).map_err(storage)?;
        tx.commit().map_err(storage)?;
        Ok(Self {
            db,
            begun: std::sync::atomic::AtomicU32::new(0),
        })
    }

    /// Decides whether `executor` may run an action now, and records that before answering.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] if the ID was used for another tool or other arguments.
    pub fn begin(
        &self,
        namespace: &str,
        executor: &str,
        request: &BeginAction,
    ) -> Result<Begun, ActionError> {
        for (name, value) in [("action_id", &request.action_id), ("tool", &request.tool)] {
            if value.is_empty() || value.len() > MAX_NAME {
                return Err(ActionError::Invalid(format!(
                    "'{name}' needs 1 to {MAX_NAME} bytes"
                )));
            }
        }
        if !(1..=MAX_LEASE_SECONDS).contains(&request.lease_seconds) {
            return Err(ActionError::Invalid(format!(
                "'lease_seconds' must be 1 to {MAX_LEASE_SECONDS}"
            )));
        }
        let arguments_sha256 = hash_arguments(&request.arguments);
        let turn = self
            .begun
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if turn.is_multiple_of(PURGE_EVERY) {
            self.purge()?;
        }
        self.change(namespace, &request.action_id, |row, now| {
            let known = row.filter(|row| !row.is_forgotten(now));
            if let Some(row) = &known {
                let old = &row.record;
                if old.tool != request.tool || old.arguments_sha256 != arguments_sha256 {
                    return Err(ActionError::Conflict(format!(
                        "'{}' was used for another tool or other arguments",
                        request.action_id
                    )));
                }
                let decision = match old.status {
                    ActionStatus::Running => Some(Decision::Wait),
                    ActionStatus::Completed => Some(Decision::UseResult),
                    // Both the earlier attempt and this one must allow a blind repetition.
                    ActionStatus::Uncertain if !(old.idempotent && request.idempotent) => {
                        Some(Decision::Check)
                    }
                    ActionStatus::Uncertain | ActionStatus::NotDone => None,
                };
                if let Some(decision) = decision {
                    let action = old.clone();
                    return Ok((
                        None,
                        Begun {
                            decision,
                            token: None,
                            action,
                        },
                    ));
                }
            }
            let (attempt, started_at_ns) =
                known.map_or((0, now), |r| (r.record.attempt, r.record.started_at_ns));
            let row = Row {
                token: uuid::Uuid::new_v4().to_string(),
                record: ActionRecord {
                    namespace: namespace.to_owned(),
                    action_id: request.action_id.clone(),
                    tool: request.tool.clone(),
                    arguments_sha256: arguments_sha256.clone(),
                    status: ActionStatus::Running,
                    attempt: attempt.saturating_add(1),
                    idempotent: request.idempotent,
                    executor: executor.to_owned(),
                    started_at_ns,
                    lease_until_ns: now
                        .saturating_add(i64::from(request.lease_seconds) * NS_PER_SECOND),
                    finished_at_ns: 0,
                    result: Value::Null,
                    resolved_by: String::new(),
                    retention_seconds: request.retention_seconds,
                },
            };
            let begun = Begun {
                decision: Decision::Execute,
                token: Some(row.token.clone()),
                action: row.record.clone(),
            };
            Ok((Some(row), begun))
        })
    }

    /// Records the outcome of the attempt that holds `token`. Repeating the same report is
    /// harmless, and a late one still counts while nobody has settled the action.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] if another attempt or a check has replaced this one.
    pub fn finish(
        &self,
        namespace: &str,
        action_id: &str,
        token: &str,
        happened: bool,
        result: Value,
    ) -> Result<ActionRecord, ActionError> {
        check_result(&result)?;
        self.change(namespace, action_id, |row, now| {
            let mut row = row.ok_or_else(|| ActionError::NotFound(action_id.to_owned()))?;
            if row.token != token {
                return Err(ActionError::Conflict(
                    "another attempt holds this action".to_owned(),
                ));
            }
            match row.record.status {
                ActionStatus::Running | ActionStatus::Uncertain => {
                    row.finish(happened, result, now);
                    let record = row.record.clone();
                    Ok((Some(row), record))
                }
                status
                    if row.record.resolved_by.is_empty()
                        && (status == ActionStatus::Completed) == happened =>
                {
                    Ok((None, row.record))
                }
                _ => Err(ActionError::Conflict(
                    "the action already has an outcome".to_owned(),
                )),
            }
        })
    }

    /// Settles an uncertain action after a check of the external system.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] unless the action is uncertain.
    pub fn resolve(
        &self,
        namespace: &str,
        action_id: &str,
        resolver: &str,
        happened: bool,
        result: Value,
    ) -> Result<ActionRecord, ActionError> {
        check_result(&result)?;
        self.change(namespace, action_id, |row, now| {
            let mut row = row.ok_or_else(|| ActionError::NotFound(action_id.to_owned()))?;
            if row.record.status != ActionStatus::Uncertain {
                return Err(ActionError::Conflict("the action is not uncertain".into()));
            }
            row.finish(happened, result, now);
            resolver.clone_into(&mut row.record.resolved_by);
            let record = row.record.clone();
            Ok((Some(row), record))
        })
    }

    /// Reads one action.
    ///
    /// # Errors
    /// Returns [`ActionError::NotFound`] if it is unknown.
    pub fn get(&self, namespace: &str, action_id: &str) -> Result<ActionRecord, ActionError> {
        let tx = self.db.begin_read().map_err(storage)?;
        let table = tx.open_table(ACTIONS).map_err(storage)?;
        let found = table.get((namespace, action_id)).map_err(storage)?;
        let json = found.ok_or_else(|| ActionError::NotFound(action_id.to_owned()))?;
        Ok(Row::load(json.value(), now_ns())?.record)
    }

    /// Lists the actions of a namespace in ID order, optionally of one status.
    ///
    /// # Errors
    /// Returns [`ActionError::Storage`] if the ledger cannot be read.
    pub fn list(
        &self,
        namespace: &str,
        status: Option<ActionStatus>,
        after: &str,
        limit: usize,
    ) -> Result<Vec<ActionRecord>, ActionError> {
        let now = now_ns();
        let tx = self.db.begin_read().map_err(storage)?;
        let table = tx.open_table(ACTIONS).map_err(storage)?;
        let mut found = Vec::new();
        for entry in table.range((namespace, after)..).map_err(storage)? {
            let (key, json) = entry.map_err(storage)?;
            let (row_namespace, id) = key.value();
            if row_namespace != namespace || found.len() >= limit {
                break;
            }
            let record = Row::load(json.value(), now)?.record;
            if id != after && status.is_none_or(|wanted| wanted == record.status) {
                found.push(record);
            }
        }
        Ok(found)
    }

    fn change<T>(
        &self,
        namespace: &str,
        action_id: &str,
        decide: impl FnOnce(Option<Row>, i64) -> Result<(Option<Row>, T), ActionError>,
    ) -> Result<T, ActionError> {
        // One writer at a time, and the commit syncs.
        let tx = self.db.begin_write().map_err(storage)?;
        let now = now_ns();
        let (changed, answer) = {
            let mut table = tx.open_table(ACTIONS).map_err(storage)?;
            let row = table
                .get((namespace, action_id))
                .map_err(storage)?
                .map(|json| Row::load(json.value(), now))
                .transpose()?;
            let (row, answer) = decide(row, now)?;
            if let Some(row) = &row {
                let json = serde_json::to_string(row).map_err(storage)?;
                table
                    .insert((namespace, action_id), json.as_str())
                    .map_err(storage)?;
            }
            (row.is_some(), answer)
        };
        if changed {
            tx.commit().map_err(storage)?;
        } else {
            tx.abort().map_err(storage)?;
        }
        Ok(answer)
    }

    /// Forgets finished actions past their retention. Uncertain ones stay until settled.
    fn purge(&self) -> Result<(), ActionError> {
        let now = now_ns();
        let tx = self.db.begin_write().map_err(storage)?;
        tx.open_table(ACTIONS)
            .map_err(storage)?
            .retain(|_, json| Row::load(json, now).map_or(true, |row| !row.is_forgotten(now)))
            .map_err(storage)?;
        tx.commit().map_err(storage)
    }
}

fn check_result(result: &Value) -> Result<(), ActionError> {
    if result.to_string().len() > MAX_RESULT {
        return Err(ActionError::Invalid(format!(
            "'result' exceeds {MAX_RESULT} bytes"
        )));
    }
    Ok(())
}

/// Hashes JSON with object keys in order, so that key order does not matter.
fn hash_arguments(arguments: &Value) -> String {
    fn write(value: &Value, out: &mut String) {
        match value {
            Value::Object(map) => {
                let mut entries: Vec<_> = map.iter().collect();
                entries.sort_by_key(|(key, _)| key.as_str());
                out.push('{');
                for (key, value) in entries {
                    let _ = write!(out, "{}:", Value::from(key.as_str()));
                    write(value, out);
                    out.push(',');
                }
                out.push('}');
            }
            Value::Array(items) => {
                out.push('[');
                for item in items {
                    write(item, out);
                    out.push(',');
                }
                out.push(']');
            }
            other => {
                let _ = write!(out, "{other}");
            }
        }
    }
    let mut text = String::new();
    write(arguments, &mut text);
    sha256_hex(text.as_bytes())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;

    fn refund(idempotent: bool) -> BeginAction {
        serde_json::from_value(json!({
            "action_id": "refund-1", "tool": "payments.refund",
            "arguments": { "order": 1, "cents": 500 },
            "lease_seconds": 1, "idempotent": idempotent,
        }))
        .unwrap()
    }

    fn expire(ledger: &ActionLedger) {
        ledger
            .change("shop", "refund-1", |row, now| {
                let mut row = row.unwrap();
                row.record.lease_until_ns = now;
                Ok((Some(row), ()))
            })
            .unwrap();
    }

    #[test]
    fn an_action_without_an_outcome_is_not_repeated_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actions.redb");
        let ledger = ActionLedger::open(&path).unwrap();
        let first = ledger.begin("shop", "a", &refund(false)).unwrap();
        assert_eq!(first.decision, Decision::Execute);
        let again = ledger.begin("shop", "b", &refund(false)).unwrap();
        assert_eq!((again.decision, again.token), (Decision::Wait, None));
        expire(&ledger);
        drop(ledger);

        let ledger = ActionLedger::open(&path).unwrap();
        let again = ledger.begin("shop", "b", &refund(false)).unwrap();
        assert_eq!(again.decision, Decision::Check);
        // The new caller cannot declare the action harmless afterwards.
        let again = ledger.begin("shop", "b", &refund(true)).unwrap();
        assert_eq!(again.decision, Decision::Check);
        let open = ledger.list("shop", Some(ActionStatus::Uncertain), "", 10);
        assert_eq!(open.unwrap().len(), 1);

        // The check finds no refund, so the action runs once more.
        let found = ledger.resolve("shop", "refund-1", "b", false, json!("no refund"));
        assert_eq!(found.unwrap().status, ActionStatus::NotDone);
        let second = ledger.begin("shop", "b", &refund(false)).unwrap();
        assert_eq!(second.decision, Decision::Execute);
        assert_eq!(second.action.attempt, 2);

        // The first executor comes back too late to speak for the second.
        let late = ledger.finish("shop", "refund-1", &first.token.unwrap(), true, json!(1));
        assert!(matches!(late, Err(ActionError::Conflict(_))));
        let token = second.token.unwrap();
        for _ in 0..2 {
            let done = ledger.finish("shop", "refund-1", &token, true, json!({"id": 9}));
            assert_eq!(done.unwrap().status, ActionStatus::Completed);
        }
        let again = ledger.begin("shop", "c", &refund(false)).unwrap();
        assert_eq!(again.decision, Decision::UseResult);
        assert_eq!(again.action.result, json!({"id": 9}));
        assert!(
            ledger
                .resolve("shop", "refund-1", "c", false, json!(0))
                .is_err()
        );
    }

    #[test]
    fn a_late_outcome_counts_until_someone_settles_the_action() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = ActionLedger::open(&dir.path().join("a.redb")).unwrap();
        let token = ledger.begin("shop", "a", &refund(false)).unwrap().token;
        let token = token.unwrap();
        expire(&ledger);
        let done = ledger.finish("shop", "refund-1", &token, true, json!(9));
        assert_eq!(done.unwrap().status, ActionStatus::Completed);
        let changed = ledger.finish("shop", "refund-1", &token, false, json!(9));
        assert!(matches!(changed, Err(ActionError::Conflict(_))));
    }

    #[test]
    fn idempotent_actions_run_again_and_ids_belong_to_one_request() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = ActionLedger::open(&dir.path().join("a.redb")).unwrap();
        ledger.begin("shop", "a", &refund(true)).unwrap();
        expire(&ledger);
        let again = ledger.begin("shop", "b", &refund(true)).unwrap();
        assert_eq!(again.decision, Decision::Execute);
        assert_eq!(again.action.attempt, 2);

        let mut other = refund(true);
        other.arguments = json!({ "cents": 500, "order": 1 });
        assert_eq!(
            ledger.begin("shop", "b", &other).unwrap().decision,
            Decision::Wait
        );
        other.arguments = json!({ "cents": 501, "order": 1 });
        let refused = ledger.begin("shop", "b", &other);
        assert!(matches!(refused, Err(ActionError::Conflict(_))));
        let elsewhere = ledger.begin("bank", "b", &other).unwrap();
        assert_eq!(elsewhere.decision, Decision::Execute);
    }

    #[test]
    fn only_finished_actions_are_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = ActionLedger::open(&dir.path().join("a.redb")).unwrap();
        let mut done = refund(false);
        done.action_id = "done".into();
        done.retention_seconds = 0;
        let token = ledger.begin("shop", "a", &done).unwrap().token.unwrap();
        ledger
            .finish("shop", "done", &token, true, json!(1))
            .unwrap();
        ledger.begin("shop", "a", &refund(false)).unwrap();
        expire(&ledger);
        ledger.purge().unwrap();
        let left = ledger.list("shop", None, "", 10).unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].status, ActionStatus::Uncertain);
    }
}
