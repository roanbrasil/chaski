//! Replicated schema-registry writes.
//!
//! In quorum mode every change of the registry is one Raft control entry applied in log order on
//! every member. Registration is deterministic: the version comes from the subject and the schema
//! ID from a counter, so equal state and equal input give equal results on every node.
//!
//! A domain error (an incompatible schema, an unknown subject) is the same on every member, so it
//! is recorded for the caller and never faults the node. Only a storage error does.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use chaski_core::{Broker, BrokerError, ControlHandler};
use chaski_log::snapshot::StoreWriter;
use chaski_log::{LogError, LogResult};
use chaski_schema::{
    CompatibilityMode, ContractMetadata, RegisteredSchema, SchemaError, SchemaReference,
    SchemaRegistry, SchemaResult, SchemaType,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Kind prefix of the entries this module owns.
pub const PREFIX: &str = "schema.";
const KIND: &str = "schema.op";
const OUTCOME_LIMIT: usize = 4096;

/// One change of the registry.
#[derive(Debug, Clone, Serialize, Deserialize)]
enum Op {
    Register {
        subject: String,
        schema_type: SchemaType,
        schema: String,
        references: Vec<SchemaReference>,
        metadata: ContractMetadata,
    },
    DeleteVersion {
        subject: String,
        version: u32,
        permanent: bool,
    },
    DeleteSubject {
        subject: String,
        permanent: bool,
    },
    SetGlobalConfig {
        mode: CompatibilityMode,
    },
    SetSubjectConfig {
        subject: String,
        mode: CompatibilityMode,
    },
    UpdateMetadata {
        subject: String,
        metadata: ContractMetadata,
    },
}

/// Envelope that lets the proposer find the outcome of its own entry.
#[derive(Debug, Serialize, Deserialize)]
struct Command {
    op_id: String,
    op: Op,
}

/// What a change returned.
#[derive(Debug)]
pub enum Outcome {
    /// A schema was registered, or an identical one already existed.
    Schema(RegisteredSchema),
    /// The version that was deleted.
    Version(u32),
    /// The versions that were deleted.
    Versions(Vec<u32>),
    /// A configuration changed.
    Unit,
}

/// Why a write failed.
#[derive(Debug)]
pub enum WriteError {
    /// The registry refused the change.
    Schema(SchemaError),
    /// The cluster could not take the change: a follower, or no majority.
    Cluster(BrokerError),
}

impl From<SchemaError> for WriteError {
    fn from(error: SchemaError) -> Self {
        Self::Schema(error)
    }
}

impl From<BrokerError> for WriteError {
    fn from(error: BrokerError) -> Self {
        Self::Cluster(error)
    }
}

fn run(registry: &SchemaRegistry, op: Op) -> SchemaResult<Outcome> {
    match op {
        Op::Register {
            subject,
            schema_type,
            schema,
            references,
            metadata,
        } => registry
            .register(&subject, schema_type, &schema, references, metadata)
            .map(Outcome::Schema),
        Op::DeleteVersion {
            subject,
            version,
            permanent,
        } => registry
            .delete_version(&subject, version, permanent)
            .map(Outcome::Version),
        Op::DeleteSubject { subject, permanent } => registry
            .delete_subject(&subject, permanent)
            .map(Outcome::Versions),
        Op::SetGlobalConfig { mode } => registry.set_global_config(mode).map(|()| Outcome::Unit),
        Op::SetSubjectConfig { subject, mode } => registry
            .set_subject_config(&subject, mode)
            .map(|()| Outcome::Unit),
        Op::UpdateMetadata { subject, metadata } => registry
            .update_metadata(&subject, metadata)
            .map(Outcome::Schema),
    }
}

/// Applies replicated registry changes on every member.
pub struct SchemaControl {
    registry: Arc<SchemaRegistry>,
    outcomes: Mutex<HashMap<String, SchemaResult<Outcome>>>,
}

impl std::fmt::Debug for SchemaControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaControl").finish_non_exhaustive()
    }
}

impl SchemaControl {
    /// Builds the handler for `registry`.
    #[must_use]
    pub fn new(registry: Arc<SchemaRegistry>) -> Arc<Self> {
        Arc::new(Self {
            registry,
            outcomes: Mutex::new(HashMap::new()),
        })
    }

    fn take(&self, op_id: &str) -> Option<SchemaResult<Outcome>> {
        self.outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(op_id)
    }
}

#[async_trait::async_trait]
impl ControlHandler for SchemaControl {
    async fn apply(&self, kind: &str, body: &str) -> LogResult<()> {
        if kind != KIND {
            return Err(LogError::Raft(format!("unknown schema entry '{kind}'")));
        }
        let Command { op_id, op } = serde_json::from_str(body)?;
        let result = run(&self.registry, op);
        let storage = match &result {
            Err(SchemaError::Store(e)) => Some(e.clone()),
            Err(SchemaError::Io(e)) => Some(e.to_string()),
            _ => None,
        };
        if let Some(e) = storage {
            // A broken disk differs between members. It must stop this node, not be answered.
            return Err(LogError::Meta(format!("schema registry write failed: {e}")));
        }
        let mut outcomes = self.outcomes.lock().unwrap_or_else(PoisonError::into_inner);
        if outcomes.len() >= OUTCOME_LIMIT {
            // Followers and abandoned proposals never collect theirs.
            outcomes.clear();
        }
        outcomes.insert(op_id, result);
        Ok(())
    }

    fn export(&self) -> LogResult<StoreWriter> {
        self.registry
            .export()
            .map_err(|e| LogError::Meta(e.to_string()))
    }
}

/// Writes to the registry: through Raft in a cluster, directly otherwise.
pub struct SchemaWriter {
    registry: Arc<SchemaRegistry>,
    control: Arc<SchemaControl>,
    broker: OnceLock<Arc<Broker>>,
}

impl std::fmt::Debug for SchemaWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaWriter").finish_non_exhaustive()
    }
}

impl SchemaWriter {
    /// Builds the writer. Give `control` to the broker as its `schema.` handler.
    #[must_use]
    pub fn new(registry: Arc<SchemaRegistry>, control: Arc<SchemaControl>) -> Arc<Self> {
        Arc::new(Self {
            registry,
            control,
            broker: OnceLock::new(),
        })
    }

    /// Attaches the broker that replicates. Call once, after it is open.
    pub fn attach(&self, broker: Arc<Broker>) {
        let _ = self.broker.set(broker);
    }

    /// The registry, for reads.
    #[must_use]
    pub fn registry(&self) -> &Arc<SchemaRegistry> {
        &self.registry
    }

    async fn submit(&self, op: Op) -> Result<Outcome, WriteError> {
        if let Some(broker) = self.broker.get() {
            let command = Command {
                op_id: Uuid::now_v7().to_string(),
                op: op.clone(),
            };
            let body = serde_json::to_string(&command)
                .map_err(LogError::from)
                .map_err(BrokerError::from)?;
            if broker.replicate_control(KIND, body).await? {
                return match self.control.take(&command.op_id) {
                    Some(result) => result.map_err(WriteError::Schema),
                    None => Err(WriteError::Schema(SchemaError::Store(
                        "replicated change has no outcome".to_owned(),
                    ))),
                };
            }
        }
        run(&self.registry, op).map_err(WriteError::Schema)
    }

    /// Registers a schema version.
    ///
    /// # Errors
    /// The registry's refusal, or a cluster that cannot take the change.
    pub async fn register(
        &self,
        subject: &str,
        schema_type: SchemaType,
        schema: &str,
        references: Vec<SchemaReference>,
        metadata: ContractMetadata,
    ) -> Result<RegisteredSchema, WriteError> {
        match self
            .submit(Op::Register {
                subject: subject.to_owned(),
                schema_type,
                schema: schema.to_owned(),
                references,
                metadata,
            })
            .await?
        {
            Outcome::Schema(schema) => Ok(schema),
            _ => Err(unexpected()),
        }
    }

    /// Deletes one version.
    ///
    /// # Errors
    /// The registry's refusal, or a cluster that cannot take the change.
    pub async fn delete_version(
        &self,
        subject: &str,
        version: u32,
        permanent: bool,
    ) -> Result<u32, WriteError> {
        match self
            .submit(Op::DeleteVersion {
                subject: subject.to_owned(),
                version,
                permanent,
            })
            .await?
        {
            Outcome::Version(v) => Ok(v),
            _ => Err(unexpected()),
        }
    }

    /// Deletes every version of a subject.
    ///
    /// # Errors
    /// The registry's refusal, or a cluster that cannot take the change.
    pub async fn delete_subject(
        &self,
        subject: &str,
        permanent: bool,
    ) -> Result<Vec<u32>, WriteError> {
        match self
            .submit(Op::DeleteSubject {
                subject: subject.to_owned(),
                permanent,
            })
            .await?
        {
            Outcome::Versions(v) => Ok(v),
            _ => Err(unexpected()),
        }
    }

    /// Sets the global compatibility mode.
    ///
    /// # Errors
    /// The registry's refusal, or a cluster that cannot take the change.
    pub async fn set_global_config(&self, mode: CompatibilityMode) -> Result<(), WriteError> {
        self.submit(Op::SetGlobalConfig { mode }).await.map(|_| ())
    }

    /// Sets one subject's compatibility mode.
    ///
    /// # Errors
    /// The registry's refusal, or a cluster that cannot take the change.
    pub async fn set_subject_config(
        &self,
        subject: &str,
        mode: CompatibilityMode,
    ) -> Result<(), WriteError> {
        self.submit(Op::SetSubjectConfig {
            subject: subject.to_owned(),
            mode,
        })
        .await
        .map(|_| ())
    }

    /// Replaces the contract metadata of a subject's latest version.
    ///
    /// # Errors
    /// The registry's refusal, or a cluster that cannot take the change.
    pub async fn update_metadata(
        &self,
        subject: &str,
        metadata: ContractMetadata,
    ) -> Result<RegisteredSchema, WriteError> {
        match self
            .submit(Op::UpdateMetadata {
                subject: subject.to_owned(),
                metadata,
            })
            .await?
        {
            Outcome::Schema(schema) => Ok(schema),
            _ => Err(unexpected()),
        }
    }
}

fn unexpected() -> WriteError {
    WriteError::Schema(SchemaError::Store(
        "replicated change returned an unexpected outcome".to_owned(),
    ))
}
