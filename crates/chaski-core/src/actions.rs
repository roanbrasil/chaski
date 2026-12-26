//! Ledger of external actions, such as a payment or an e-mail.
//!
//! The intent is on disk before the action runs. If its executor disappears, nobody knows whether
//! the action happened: it is then *uncertain*, and is not handed out again until someone has
//! checked the external system. Answering "already processed" there would lose the action, and
//! running it again could repeat it.
use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata as _, TableDefinition,
    TableHandle as _,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use chaski_log::snapshot::{StoreWriter, copy_table, only_tables, write_store};
use chaski_log::{LogError, LogResult};

use crate::broker::{Broker, ControlHandler, sha256_hex};
use crate::now_ns;

/// Namespace and action ID to the record as JSON.
const ACTIONS: TableDefinition<'_, (&str, &str), &str> = TableDefinition::new("actions_v1");
/// Commands already applied, so that a cluster can deliver them again after a restart.
const APPLIED: TableDefinition<'_, &str, ()> = TableDefinition::new("applied_v1");
/// Kind of the Raft entries that carry ledger commands.
pub const ACTIONS_KIND: &str = "actions.command";
/// Stream name under which policies grant or deny access to the ledger.
pub const ACTIONS_RESOURCE: &str = "_actions";
/// Event type under which policies grant or deny settling an uncertain action.
pub const RESOLVED_EVENT: &str = "action.resolved";
/// Event type under which policies grant or deny voting on an action.
pub const VOTE_EVENT: &str = "action.vote";
const NS_PER_SECOND: i64 = 1_000_000_000;
const MAX_NAME: usize = 256;
const MAX_RESULT: usize = 64 * 1024;
const MAX_LEASE_SECONDS: u32 = 86_400;
const MAX_APPROVALS: u32 = 16;
const MAX_APPROVAL_SECONDS: u32 = 30 * 86_400;
/// Remember at least this many applied commands.
const KEEP_APPLIED: u64 = 10_000;
const OUTCOME_LIMIT: usize = 4096;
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
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeginAction {
    /// Identifies the business action, the same in every retry, e.g. `refund-order-1042`.
    pub action_id: String,
    /// Tool or operation, e.g. `payments.refund`.
    pub tool: String,
    /// Arguments. Only their hash is stored, unless others must vote on them.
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
    /// Approvals by others that the action needs first. The operator can demand more.
    #[serde(default)]
    pub approvals: u32,
    /// How long a vote stays open, and an approval stays valid.
    #[serde(default = "default_approval")]
    pub approval_seconds: u32,
}

const fn default_approval() -> u32 {
    86_400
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
    /// It waits for approvals.
    Pending,
    /// It has the approvals it needs and nobody runs it yet.
    Approved,
    /// Someone voted against it.
    Rejected,
    /// An executor holds it and has time left.
    Running,
    /// It happened.
    Completed,
    /// It certainly did not happen, so it can run again.
    NotDone,
    /// Its executor disappeared. It may have happened.
    Uncertain,
}

/// One vote on an action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Vote {
    /// Who voted.
    pub voter: String,
    /// For or against.
    pub approve: bool,
    /// Why.
    #[serde(default)]
    pub reason: String,
    /// When.
    pub at_ns: i64,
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
    /// Approvals it needs.
    #[serde(default)]
    pub approvals: u32,
    /// Who asked for the vote, or empty.
    #[serde(default)]
    pub requested_by: String,
    /// When the vote closes and its approvals lapse, or 0.
    #[serde(default)]
    pub approval_until_ns: i64,
    /// Votes so far.
    #[serde(default)]
    pub votes: Vec<Vote>,
    /// What the voters decide on. Only stored for a vote.
    #[serde(default)]
    pub arguments: Value,
}

impl ActionRecord {
    /// Approvals that count for `executor`: nobody approves what they run themselves.
    fn approvals_for(&self, executor: &str) -> usize {
        self.votes
            .iter()
            .filter(|vote| vote.approve && vote.voter != executor)
            .count()
    }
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
    /// Others must approve it first. Ask again later.
    AwaitVotes,
    /// Someone voted against it. Do not run it.
    Rejected,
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
        let record = &self.record;
        if matches!(
            record.status,
            ActionStatus::Pending | ActionStatus::Approved | ActionStatus::Rejected
        ) {
            return record.approval_until_ns <= now;
        }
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

/// A change of the ledger. Whoever sends it chooses the time and the token, so that every member
/// of a cluster reaches the same result.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Command {
    id: String,
    now: i64,
    namespace: String,
    op: Op,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Op {
    Begin {
        executor: String,
        token: String,
        arguments_sha256: String,
        purge: bool,
        request: BeginAction,
    },
    Finish {
        action_id: String,
        token: String,
        happened: bool,
        result: Value,
    },
    Resolve {
        action_id: String,
        resolver: String,
        happened: bool,
        result: Value,
    },
    Vote {
        action_id: String,
        vote: Vote,
    },
}

#[derive(Debug)]
enum Answer {
    Begun(Box<Begun>),
    Record(Box<ActionRecord>),
}

impl Answer {
    fn record(self) -> ActionRecord {
        match self {
            Self::Begun(begun) => begun.action,
            Self::Record(record) => *record,
        }
    }
}

/// Approvals that the operator demands per tool, e.g. `payments.*=2,email.send=1`.
#[derive(Debug, Clone, Default)]
pub struct ApprovalRules(Vec<(String, u32)>);

impl ApprovalRules {
    /// Parses the rules. A tool name ending in `*` matches every tool with that prefix.
    ///
    /// # Errors
    /// Returns [`ActionError::Invalid`] for a malformed rule.
    pub fn parse(text: &str) -> Result<Self, ActionError> {
        text.split(',')
            .map(str::trim)
            .filter(|rule| !rule.is_empty())
            .map(|rule| {
                rule.rsplit_once('=')
                    .and_then(|(tool, count)| Some((tool.trim(), count.trim().parse().ok()?)))
                    .filter(|(tool, count)| !tool.is_empty() && *count <= MAX_APPROVALS)
                    .map(|(tool, count)| (tool.to_owned(), count))
                    .ok_or_else(|| {
                        ActionError::Invalid(format!(
                            "approval rule '{rule}' is not 'tool=count' with a count up to {MAX_APPROVALS}"
                        ))
                    })
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }

    fn demanded(&self, tool: &str) -> u32 {
        self.0
            .iter()
            .filter(|(pattern, _)| {
                pattern
                    .strip_suffix('*')
                    .map_or(pattern == tool, |prefix| tool.starts_with(prefix))
            })
            .map(|(_, count)| *count)
            .max()
            .unwrap_or(0)
    }
}

type Outcomes = HashMap<String, Result<Answer, ActionError>>;

/// Durable ledger of actions. Every change is synced before it is answered. In a cluster a
/// majority holds it before it is answered.
#[derive(Debug)]
pub struct ActionLedger {
    db: Database,
    begun: std::sync::atomic::AtomicU32,
    rules: ApprovalRules,
    cluster: OnceLock<Weak<Broker>>,
    outcomes: Mutex<Outcomes>,
}

#[async_trait::async_trait]
impl ControlHandler for ActionLedger {
    async fn apply(&self, kind: &str, body: &str) -> LogResult<()> {
        if kind != ACTIONS_KIND {
            return Err(LogError::Raft(format!("unknown action entry '{kind}'")));
        }
        let command: Command = serde_json::from_str(body)?;
        let id = command.id.clone();
        let outcome = self.execute(command, true);
        if let Err(ActionError::Storage(error)) = &outcome {
            // A broken disk differs between members. It must stop this node, not be answered.
            return Err(LogError::Meta(format!(
                "action ledger write failed: {error}"
            )));
        }
        let mut outcomes = self.outcomes.lock().unwrap_or_else(PoisonError::into_inner);
        if outcomes.len() >= OUTCOME_LIMIT {
            // Followers and abandoned requests never collect theirs.
            outcomes.clear();
        }
        outcomes.insert(id, outcome);
        Ok(())
    }

    fn export(&self) -> LogResult<StoreWriter> {
        let meta = |e: redb::TransactionError| LogError::Meta(e.to_string());
        let tx = self.db.begin_read().map_err(meta)?;
        only_tables(&tx, &[ACTIONS.name(), APPLIED.name()])?;
        Ok(Box::new(move |path| {
            write_store(path, |to| {
                copy_table(&tx, to, ACTIONS)?;
                copy_table(&tx, to, APPLIED)
            })
        }))
    }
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
        tx.open_table(APPLIED).map_err(storage)?;
        tx.commit().map_err(storage)?;
        Ok(Self {
            db,
            begun: std::sync::atomic::AtomicU32::new(0),
            rules: ApprovalRules::default(),
            cluster: OnceLock::new(),
            outcomes: Mutex::default(),
        })
    }

    /// Demands approvals for some tools, whatever the caller asks for.
    #[must_use]
    pub fn with_rules(mut self, rules: ApprovalRules) -> Self {
        self.rules = rules;
        self
    }

    /// Sends later changes through the cluster of `broker`, which must have this ledger as its
    /// handler of [`ACTIONS_KIND`].
    pub fn attach(&self, broker: &Arc<Broker>) {
        let _ = self.cluster.set(Arc::downgrade(broker));
    }

    async fn submit(self: &Arc<Self>, namespace: &str, op: Op) -> Result<Answer, ActionError> {
        let command = Command {
            id: uuid::Uuid::now_v7().to_string(),
            now: now_ns(),
            namespace: namespace.to_owned(),
            op,
        };
        let Some(cluster) = self.cluster.get() else {
            let ledger = Arc::clone(self);
            return tokio::task::spawn_blocking(move || ledger.execute(command, false))
                .await
                .map_err(storage)?;
        };
        let broker = cluster
            .upgrade()
            .ok_or_else(|| storage("the broker is shutting down"))?;
        let id = command.id.clone();
        let body = serde_json::to_string(&command).map_err(storage)?;
        broker
            .replicate_control(ACTIONS_KIND, body)
            .await
            .map_err(storage)?;
        self.outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id)
            .unwrap_or_else(|| Err(storage("the change has no recorded answer")))
    }

    fn execute(&self, command: Command, once: bool) -> Result<Answer, ActionError> {
        let Command {
            id,
            now,
            namespace,
            op,
        } = command;
        let once = once.then_some(id.as_str());
        match op {
            Op::Begin {
                executor,
                token,
                arguments_sha256,
                purge,
                request,
            } => {
                if purge {
                    self.purge(now)?;
                }
                self.change(once, now, &namespace, &request.action_id, |row, now| {
                    begin(
                        row,
                        now,
                        &namespace,
                        &executor,
                        token,
                        &arguments_sha256,
                        &request,
                    )
                })
                .map(|begun| Answer::Begun(Box::new(begun)))
            }
            Op::Finish {
                action_id,
                token,
                happened,
                result,
            } => self
                .change(once, now, &namespace, &action_id, |row, now| {
                    finish(row, now, &action_id, &token, happened, result)
                })
                .map(|record| Answer::Record(Box::new(record))),
            Op::Resolve {
                action_id,
                resolver,
                happened,
                result,
            } => self
                .change(once, now, &namespace, &action_id, |row, now| {
                    resolve(row, now, &action_id, resolver, happened, result)
                })
                .map(|record| Answer::Record(Box::new(record))),
            Op::Vote { action_id, vote } => self
                .change(once, now, &namespace, &action_id, |row, now| {
                    cast(row, now, &action_id, vote)
                })
                .map(|record| Answer::Record(Box::new(record))),
        }
    }

    /// Decides whether `executor` may run an action now, and records that before answering.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] if the ID was used for another tool or other arguments.
    pub async fn begin(
        self: &Arc<Self>,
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
        for (name, value, max) in [
            ("lease_seconds", request.lease_seconds, MAX_LEASE_SECONDS),
            (
                "approval_seconds",
                request.approval_seconds,
                MAX_APPROVAL_SECONDS,
            ),
        ] {
            if !(1..=max).contains(&value) {
                return Err(ActionError::Invalid(format!("'{name}' must be 1 to {max}")));
            }
        }
        if request.approvals > MAX_APPROVALS {
            return Err(ActionError::Invalid(format!(
                "'approvals' must be at most {MAX_APPROVALS}"
            )));
        }
        let mut request = request.clone();
        let arguments_sha256 = hash_arguments(&request.arguments);
        request.approvals = request.approvals.max(self.rules.demanded(&request.tool));
        if request.approvals == 0 {
            request.arguments = Value::Null;
        } else if request.arguments.to_string().len() > MAX_RESULT {
            return Err(ActionError::Invalid(format!(
                "'arguments' to vote on exceed {MAX_RESULT} bytes"
            )));
        }
        let turn = self
            .begun
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let op = Op::Begin {
            executor: executor.to_owned(),
            token: uuid::Uuid::new_v4().to_string(),
            arguments_sha256,
            purge: turn.is_multiple_of(PURGE_EVERY),
            request,
        };
        match self.submit(namespace, op).await? {
            Answer::Begun(begun) => Ok(*begun),
            Answer::Record(_) => Err(storage("unexpected answer")),
        }
    }

    /// Records the outcome of the attempt that holds `token`. Repeating the same report is
    /// harmless, and a late one still counts while nobody has settled the action.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] if another attempt or a check has replaced this one.
    pub async fn finish(
        self: &Arc<Self>,
        namespace: &str,
        action_id: &str,
        token: &str,
        happened: bool,
        result: Value,
    ) -> Result<ActionRecord, ActionError> {
        check_result(&result)?;
        let op = Op::Finish {
            action_id: action_id.to_owned(),
            token: token.to_owned(),
            happened,
            result,
        };
        self.submit(namespace, op).await.map(Answer::record)
    }

    /// Settles an uncertain action after a check of the external system.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] unless the action is uncertain.
    pub async fn resolve(
        self: &Arc<Self>,
        namespace: &str,
        action_id: &str,
        resolver: &str,
        happened: bool,
        result: Value,
    ) -> Result<ActionRecord, ActionError> {
        check_result(&result)?;
        let op = Op::Resolve {
            action_id: action_id.to_owned(),
            resolver: resolver.to_owned(),
            happened,
            result,
        };
        self.submit(namespace, op).await.map(Answer::record)
    }

    /// Votes on an action that waits for approvals. One vote against it is enough to reject it.
    ///
    /// # Errors
    /// Returns [`ActionError::Conflict`] if the vote is closed, or `voter` asked for the action
    /// or has voted.
    pub async fn vote(
        self: &Arc<Self>,
        namespace: &str,
        action_id: &str,
        voter: &str,
        approve: bool,
        reason: &str,
    ) -> Result<ActionRecord, ActionError> {
        if reason.len() > 4096 {
            return Err(ActionError::Invalid("'reason' exceeds 4096 bytes".into()));
        }
        let op = Op::Vote {
            action_id: action_id.to_owned(),
            vote: Vote {
                voter: voter.to_owned(),
                approve,
                reason: reason.to_owned(),
                at_ns: now_ns(),
            },
        };
        self.submit(namespace, op).await.map(Answer::record)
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
        once: Option<&str>,
        now: i64,
        namespace: &str,
        action_id: &str,
        decide: impl FnOnce(Option<Row>, i64) -> Result<(Option<Row>, T), ActionError>,
    ) -> Result<T, ActionError> {
        // One writer at a time, and the commit syncs.
        let tx = self.db.begin_write().map_err(storage)?;
        if let Some(id) = once {
            let mut applied = tx.open_table(APPLIED).map_err(storage)?;
            if applied.insert(id, ()).map_err(storage)?.is_some() {
                return Err(ActionError::Conflict("already applied".to_owned()));
            }
            // The IDs are ordered by time.
            if applied.len().map_err(storage)? > 2 * KEEP_APPLIED {
                for _ in 0..KEEP_APPLIED {
                    applied.pop_first().map_err(storage)?;
                }
            }
        }
        let (changed, answer) = {
            let mut table = tx.open_table(ACTIONS).map_err(storage)?;
            let row = table
                .get((namespace, action_id))
                .map_err(storage)?
                .map(|json| Row::load(json.value(), now))
                .transpose()?;
            // A refused command changes nothing, but it counts as applied.
            let (row, answer) = match decide(row, now) {
                Ok((row, answer)) => (row, Ok(answer)),
                Err(error) => (None, Err(error)),
            };
            if let Some(row) = &row {
                let json = serde_json::to_string(row).map_err(storage)?;
                table
                    .insert((namespace, action_id), json.as_str())
                    .map_err(storage)?;
            }
            (row.is_some(), answer)
        };
        if changed || once.is_some() {
            tx.commit().map_err(storage)?;
        } else {
            tx.abort().map_err(storage)?;
        }
        answer
    }

    /// Forgets finished actions past their retention. Uncertain ones stay until settled.
    fn purge(&self, now: i64) -> Result<(), ActionError> {
        let tx = self.db.begin_write().map_err(storage)?;
        tx.open_table(ACTIONS)
            .map_err(storage)?
            .retain(|_, json| Row::load(json, now).map_or(true, |row| !row.is_forgotten(now)))
            .map_err(storage)?;
        tx.commit().map_err(storage)
    }
}

type Decided<T> = Result<(Option<Row>, T), ActionError>;

impl Begun {
    const fn without_token(decision: Decision, action: ActionRecord) -> Self {
        Self {
            decision,
            token: None,
            action,
        }
    }
}

/// The answer when the known state of the action already forbids running it.
fn settled(old: &ActionRecord, request: &BeginAction, now: i64) -> Option<Decision> {
    match old.status {
        ActionStatus::Running => Some(Decision::Wait),
        ActionStatus::Completed => Some(Decision::UseResult),
        // Both the earlier attempt and this one must allow a blind repetition.
        ActionStatus::Uncertain if !(old.idempotent && request.idempotent) => Some(Decision::Check),
        ActionStatus::Rejected if old.approval_until_ns > now => Some(Decision::Rejected),
        _ => None,
    }
}

fn begin(
    row: Option<Row>,
    now: i64,
    namespace: &str,
    executor: &str,
    token: String,
    arguments_sha256: &str,
    request: &BeginAction,
) -> Decided<Begun> {
    let known = row.filter(|row| !row.is_forgotten(now)).map(|r| r.record);
    if let Some(old) = &known {
        if old.tool != request.tool || old.arguments_sha256 != arguments_sha256 {
            return Err(ActionError::Conflict(format!(
                "'{}' was used for another tool or other arguments",
                request.action_id
            )));
        }
        if let Some(decision) = settled(old, request, now) {
            return Ok((None, Begun::without_token(decision, old.clone())));
        }
    }
    let approvals = known
        .as_ref()
        .map_or(0, |old| old.approvals)
        .max(request.approvals);
    let until = |seconds: u32| now.saturating_add(i64::from(seconds) * NS_PER_SECOND);
    let mut record = ActionRecord {
        namespace: namespace.to_owned(),
        action_id: request.action_id.clone(),
        tool: request.tool.clone(),
        arguments_sha256: arguments_sha256.to_owned(),
        status: ActionStatus::Running,
        attempt: known.as_ref().map_or(0, |old| old.attempt),
        idempotent: request.idempotent,
        executor: executor.to_owned(),
        started_at_ns: known.as_ref().map_or(now, |old| old.started_at_ns),
        lease_until_ns: until(request.lease_seconds),
        finished_at_ns: 0,
        result: Value::Null,
        resolved_by: String::new(),
        retention_seconds: request.retention_seconds,
        approvals,
        requested_by: String::new(),
        approval_until_ns: 0,
        votes: Vec::new(),
        arguments: Value::Null,
    };
    if approvals > 0 {
        // Approvals also cover a later attempt of the same action until they lapse.
        let vote = known.filter(|old| old.approval_until_ns > now);
        let open = vote.is_some();
        // Asking again changes nothing while the vote is open.
        let waiting = vote.clone().filter(|old| {
            old.approvals == approvals
                && matches!(old.status, ActionStatus::Pending | ActionStatus::Approved)
        });
        if let Some(old) = vote {
            record.requested_by = old.requested_by;
            record.approval_until_ns = old.approval_until_ns;
            record.votes = old.votes;
            record.arguments = old.arguments;
        } else {
            executor.clone_into(&mut record.requested_by);
            record.approval_until_ns = until(request.approval_seconds);
            record.arguments = request.arguments.clone();
        }
        if !open || record.approvals_for(executor) < approvals as usize {
            if let Some(action) = waiting {
                return Ok((None, Begun::without_token(Decision::AwaitVotes, action)));
            }
            record.status = ActionStatus::Pending;
            record.executor.clear();
            record.lease_until_ns = 0;
            let action = record.clone();
            let row = Row {
                record,
                token: String::new(),
            };
            let begun = Begun::without_token(Decision::AwaitVotes, action);
            return Ok((Some(row), begun));
        }
    }
    record.attempt = record.attempt.saturating_add(1);
    let begun = Begun {
        decision: Decision::Execute,
        token: Some(token.clone()),
        action: record.clone(),
    };
    Ok((Some(Row { record, token }), begun))
}

fn finish(
    row: Option<Row>,
    now: i64,
    action_id: &str,
    token: &str,
    happened: bool,
    result: Value,
) -> Decided<ActionRecord> {
    let mut row = row.ok_or_else(|| ActionError::NotFound(action_id.to_owned()))?;
    if row.token.is_empty() || row.token != token {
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
}

fn resolve(
    row: Option<Row>,
    now: i64,
    action_id: &str,
    resolver: String,
    happened: bool,
    result: Value,
) -> Decided<ActionRecord> {
    let mut row = row.ok_or_else(|| ActionError::NotFound(action_id.to_owned()))?;
    if row.record.status != ActionStatus::Uncertain {
        return Err(ActionError::Conflict("the action is not uncertain".into()));
    }
    row.finish(happened, result, now);
    row.record.resolved_by = resolver;
    let record = row.record.clone();
    Ok((Some(row), record))
}

fn cast(row: Option<Row>, now: i64, action_id: &str, vote: Vote) -> Decided<ActionRecord> {
    let mut row = row.ok_or_else(|| ActionError::NotFound(action_id.to_owned()))?;
    let record = &mut row.record;
    let open = matches!(
        record.status,
        ActionStatus::Pending | ActionStatus::Approved
    ) && record.approval_until_ns > now;
    if !open {
        return Err(ActionError::Conflict(
            "the action is not open for votes".to_owned(),
        ));
    }
    if vote.voter == record.requested_by {
        return Err(ActionError::Conflict(
            "nobody votes on their own request".to_owned(),
        ));
    }
    if record.votes.iter().any(|known| known.voter == vote.voter) {
        return Err(ActionError::Conflict("this voter has voted".to_owned()));
    }
    let rejected = !vote.approve;
    record.votes.push(vote);
    if rejected {
        record.status = ActionStatus::Rejected;
    } else if record.votes.len() >= record.approvals as usize {
        record.status = ActionStatus::Approved;
    }
    let record = row.record.clone();
    Ok((Some(row), record))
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
            .change(None, now_ns(), "shop", "refund-1", |row, now| {
                let mut row = row.unwrap();
                row.record.lease_until_ns = now;
                Ok((Some(row), ()))
            })
            .unwrap();
    }

    #[tokio::test]
    async fn an_action_without_an_outcome_is_not_repeated_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actions.redb");
        let ledger = Arc::new(ActionLedger::open(&path).unwrap());
        let first = ledger.begin("shop", "a", &refund(false)).await.unwrap();
        assert_eq!(first.decision, Decision::Execute);
        let again = ledger.begin("shop", "b", &refund(false)).await.unwrap();
        assert_eq!((again.decision, again.token), (Decision::Wait, None));
        expire(&ledger);
        drop(ledger);

        let ledger = Arc::new(ActionLedger::open(&path).unwrap());
        let again = ledger.begin("shop", "b", &refund(false)).await.unwrap();
        assert_eq!(again.decision, Decision::Check);
        // The new caller cannot declare the action harmless afterwards.
        let again = ledger.begin("shop", "b", &refund(true)).await.unwrap();
        assert_eq!(again.decision, Decision::Check);
        let open = ledger.list("shop", Some(ActionStatus::Uncertain), "", 10);
        assert_eq!(open.unwrap().len(), 1);

        // The check finds no refund, so the action runs once more.
        let found = ledger
            .resolve("shop", "refund-1", "b", false, json!("no refund"))
            .await;
        assert_eq!(found.unwrap().status, ActionStatus::NotDone);
        let second = ledger.begin("shop", "b", &refund(false)).await.unwrap();
        assert_eq!(second.decision, Decision::Execute);
        assert_eq!(second.action.attempt, 2);

        // The first executor comes back too late to speak for the second.
        let late = ledger
            .finish("shop", "refund-1", &first.token.unwrap(), true, json!(1))
            .await;
        assert!(matches!(late, Err(ActionError::Conflict(_))));
        let token = second.token.unwrap();
        for _ in 0..2 {
            let done = ledger
                .finish("shop", "refund-1", &token, true, json!({"id": 9}))
                .await;
            assert_eq!(done.unwrap().status, ActionStatus::Completed);
        }
        let again = ledger.begin("shop", "c", &refund(false)).await.unwrap();
        assert_eq!(again.decision, Decision::UseResult);
        assert_eq!(again.action.result, json!({"id": 9}));
        assert!(
            ledger
                .resolve("shop", "refund-1", "c", false, json!(0))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_late_outcome_counts_until_someone_settles_the_action() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(ActionLedger::open(&dir.path().join("a.redb")).unwrap());
        let token = ledger
            .begin("shop", "a", &refund(false))
            .await
            .unwrap()
            .token;
        let token = token.unwrap();
        expire(&ledger);
        let done = ledger
            .finish("shop", "refund-1", &token, true, json!(9))
            .await;
        assert_eq!(done.unwrap().status, ActionStatus::Completed);
        let changed = ledger
            .finish("shop", "refund-1", &token, false, json!(9))
            .await;
        assert!(matches!(changed, Err(ActionError::Conflict(_))));
    }

    #[tokio::test]
    async fn idempotent_actions_run_again_and_ids_belong_to_one_request() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(ActionLedger::open(&dir.path().join("a.redb")).unwrap());
        ledger.begin("shop", "a", &refund(true)).await.unwrap();
        expire(&ledger);
        let again = ledger.begin("shop", "b", &refund(true)).await.unwrap();
        assert_eq!(again.decision, Decision::Execute);
        assert_eq!(again.action.attempt, 2);

        let mut other = refund(true);
        other.arguments = json!({ "cents": 500, "order": 1 });
        assert_eq!(
            ledger.begin("shop", "b", &other).await.unwrap().decision,
            Decision::Wait
        );
        other.arguments = json!({ "cents": 501, "order": 1 });
        let refused = ledger.begin("shop", "b", &other).await;
        assert!(matches!(refused, Err(ActionError::Conflict(_))));
        let elsewhere = ledger.begin("bank", "b", &other).await.unwrap();
        assert_eq!(elsewhere.decision, Decision::Execute);
    }

    #[tokio::test]
    async fn only_finished_actions_are_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(ActionLedger::open(&dir.path().join("a.redb")).unwrap());
        let mut done = refund(false);
        done.action_id = "done".into();
        done.retention_seconds = 0;
        let token = ledger
            .begin("shop", "a", &done)
            .await
            .unwrap()
            .token
            .unwrap();
        ledger
            .finish("shop", "done", &token, true, json!(1))
            .await
            .unwrap();
        ledger.begin("shop", "a", &refund(false)).await.unwrap();
        expire(&ledger);
        ledger.purge(now_ns()).unwrap();
        let left = ledger.list("shop", None, "", 10).unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].status, ActionStatus::Uncertain);
    }

    #[tokio::test]
    async fn others_must_approve_before_a_guarded_action_runs() {
        let dir = tempfile::tempdir().unwrap();
        let rules = ApprovalRules::parse("payments.*=2, email.send=1").unwrap();
        assert!(ApprovalRules::parse("payments").is_err());
        let ledger = ActionLedger::open(&dir.path().join("a.redb")).unwrap();
        let ledger = Arc::new(ledger.with_rules(rules));
        // The request asks for no approval, but the operator demands two.
        let ask = async |who: &str| ledger.begin("shop", who, &refund(false)).await.unwrap();
        let vote = async |who: &str, yes: bool| ledger.vote("shop", "refund-1", who, yes, "").await;

        let first = ask("a").await;
        assert_eq!((first.decision, first.token), (Decision::AwaitVotes, None));
        assert_eq!(first.action.arguments["cents"], 500);
        assert!(matches!(
            vote("a", true).await,
            Err(ActionError::Conflict(_))
        ));
        vote("b", true).await.unwrap();
        assert!(matches!(
            vote("b", true).await,
            Err(ActionError::Conflict(_))
        ));
        assert_eq!(ask("a").await.decision, Decision::AwaitVotes);
        assert_eq!(
            vote("c", true).await.unwrap().status,
            ActionStatus::Approved
        );
        // An approval does not count for the voter's own execution.
        assert_eq!(ask("b").await.decision, Decision::AwaitVotes);
        let run = ask("a").await;
        assert_eq!((run.decision, run.action.attempt), (Decision::Execute, 1));
        assert!(matches!(
            vote("d", false).await,
            Err(ActionError::Conflict(_))
        ));

        // One vote against another action is final while the vote lasts.
        let mut mail = refund(false);
        (mail.action_id, mail.tool) = ("mail-1".into(), "email.send".into());
        ledger.begin("shop", "a", &mail).await.unwrap();
        ledger
            .vote("shop", "mail-1", "b", false, "wrong address")
            .await
            .unwrap();
        assert!(ledger.vote("shop", "mail-1", "c", true, "").await.is_err());
        let refused = ledger.begin("shop", "a", &mail).await.unwrap();
        assert_eq!(refused.decision, Decision::Rejected);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_delivered_twice_applies_once() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Arc::new(ActionLedger::open(&dir.path().join("a.redb")).unwrap());
        let command = |id: &str, op| Command {
            id: id.into(),
            now: 1,
            namespace: "shop".into(),
            op,
        };
        let begin = command(
            "1",
            Op::Begin {
                executor: "a".into(),
                token: "t1".into(),
                arguments_sha256: "h".into(),
                purge: false,
                request: refund(false),
            },
        );
        let finish = command(
            "2",
            Op::Finish {
                action_id: "refund-1".into(),
                token: "t1".into(),
                happened: false,
                result: Value::Null,
            },
        );
        for command in [&begin, &finish, &begin, &finish] {
            let body = serde_json::to_string(command).unwrap();
            ledger.apply(ACTIONS_KIND, &body).await.unwrap();
        }
        let action = ledger.get("shop", "refund-1").unwrap();
        assert_eq!((action.attempt, action.status), (1, ActionStatus::NotDone));
    }
}
