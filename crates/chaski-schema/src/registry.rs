//! Persistent, ACID [`SchemaRegistry`] backed by `redb` with pluggable [`SchemaFormat`]s.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};

use chaski_core::snapshot::{StoreWriter, copy_table, only_tables, write_store};
use chaski_core::{BrokerError, BrokerResult, SchemaValidator, ValidatedSchema};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};

use crate::avro_format::AvroSchemaFormat;
use crate::error::{SchemaError, SchemaResult};
use crate::format::SchemaFormat;
use crate::json_format::JsonSchemaFormat;
use crate::proto_format::ProtobufSchemaFormat;
use crate::types::{
    CompatibilityMode, CompatibilityReport, ContractMetadata, LintWarning, RegisteredSchema,
    ResolvedReference, SchemaDiff, SchemaReference, SchemaType,
};

const SCHEMAS_BY_ID: TableDefinition<'_, u32, &str> = TableDefinition::new("schemas_by_id");
const SUBJECT_VERSIONS: TableDefinition<'_, &str, u32> = TableDefinition::new("subject_versions");
const SUBJECT_CONFIG: TableDefinition<'_, &str, &str> = TableDefinition::new("subject_config");
const COUNTERS: TableDefinition<'_, &str, u32> = TableDefinition::new("counters");

const NEXT_ID_KEY: &str = "next_schema_id";
const GLOBAL_CONFIG_KEY: &str = "__global__";

/// Persistent schema registry supporting JSON Schema, Avro, and Protobuf.
pub struct SchemaRegistry {
    db: Database,
    formats: HashMap<SchemaType, Arc<dyn SchemaFormat>>,
    latest: RwLock<Latest>,
}

/// Beyond this many subjects, the cache starts over.
const MAX_LATEST: usize = 10_000;

/// Latest version of each subject asked for. Every publication asks, and it rarely changes.
#[derive(Default)]
struct Latest {
    /// Counts changes, so that a reader does not keep what it read before one.
    changes: u64,
    /// `None` for a subject without an active version.
    known: HashMap<String, Option<RegisteredSchema>>,
}

impl std::fmt::Debug for SchemaRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaRegistry")
            .field("formats", &self.formats.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl SchemaRegistry {
    /// Opens or creates `schemas.redb` at `path` with JSON Schema, Avro, and Protobuf engines.
    ///
    /// # Errors
    /// Returns [`SchemaError::Store`] or [`SchemaError::Io`] on storage failure.
    pub fn open(path: &Path) -> SchemaResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::create(path).map_err(|e| SchemaError::Store(e.to_string()))?;

        let write_txn = db
            .begin_write()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        {
            let _ = write_txn
                .open_table(SCHEMAS_BY_ID)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            let _ = write_txn
                .open_table(SUBJECT_VERSIONS)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            let _ = write_txn
                .open_table(SUBJECT_CONFIG)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            let _ = write_txn
                .open_table(COUNTERS)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| SchemaError::Store(e.to_string()))?;

        let mut formats: HashMap<SchemaType, Arc<dyn SchemaFormat>> = HashMap::new();
        formats.insert(SchemaType::Json, Arc::new(JsonSchemaFormat));
        formats.insert(SchemaType::Avro, Arc::new(AvroSchemaFormat));
        formats.insert(SchemaType::Protobuf, Arc::new(ProtobufSchemaFormat));

        Ok(Self {
            db,
            formats,
            latest: RwLock::default(),
        })
    }

    /// Fixes the present state of the registry for a cluster snapshot.
    ///
    /// # Errors
    /// Fails on a table that snapshots do not cover, and on storage errors.
    pub fn export(&self) -> SchemaResult<StoreWriter> {
        let failed = |e: String| SchemaError::Store(e);
        let tx = self.db.begin_read().map_err(|e| failed(e.to_string()))?;
        only_tables(
            &tx,
            &[
                SCHEMAS_BY_ID.name(),
                SUBJECT_VERSIONS.name(),
                SUBJECT_CONFIG.name(),
                COUNTERS.name(),
            ],
        )
        .map_err(|e| failed(e.to_string()))?;
        Ok(Box::new(move |path| {
            write_store(path, |to| {
                copy_table(&tx, to, SCHEMAS_BY_ID)?;
                copy_table(&tx, to, SUBJECT_VERSIONS)?;
                copy_table(&tx, to, SUBJECT_CONFIG)?;
                copy_table(&tx, to, COUNTERS)
            })
        }))
    }

    /// Resolve the active contract, preferring the namespace-specific subject.
    ///
    /// # Errors
    /// Reports missing contracts or database errors.
    pub fn stream_contract(&self, namespace: &str, stream: &str) -> SchemaResult<RegisteredSchema> {
        match self.get_latest(&format!("{namespace}/{stream}-value")) {
            Err(SchemaError::SubjectNotFound(_)) => self.get_latest(&format!("{stream}-value")),
            other => other,
        }
    }

    /// Registers a custom [`SchemaFormat`] plugin (or overrides a built-in engine).
    pub fn register_format(&mut self, format: Arc<dyn SchemaFormat>) {
        self.formats.insert(format.schema_type(), format);
    }

    fn format_for(&self, schema_type: SchemaType) -> SchemaResult<&Arc<dyn SchemaFormat>> {
        self.formats
            .get(&schema_type)
            .ok_or_else(|| SchemaError::InvalidSchema(format!("unsupported format {schema_type}")))
    }

    // --- Config (Compatibility Modes) ---

    /// Returns the global default [`CompatibilityMode`].
    ///
    /// # Errors
    /// Returns [`SchemaError::Store`] on database failure.
    pub fn get_global_config(&self) -> SchemaResult<CompatibilityMode> {
        self.get_raw_config(GLOBAL_CONFIG_KEY)
            .map(Option::unwrap_or_default)
    }

    /// Sets the global default [`CompatibilityMode`].
    ///
    /// # Errors
    /// Returns [`SchemaError::Store`] on database failure.
    pub fn set_global_config(&self, mode: CompatibilityMode) -> SchemaResult<()> {
        self.set_raw_config(GLOBAL_CONFIG_KEY, mode)
    }

    /// Returns the effective [`CompatibilityMode`] for `subject` (falling back to global).
    ///
    /// # Errors
    /// Returns [`SchemaError::Store`] on database failure.
    pub fn get_subject_config(&self, subject: &str) -> SchemaResult<CompatibilityMode> {
        if let Some(mode) = self.get_raw_config(subject)? {
            Ok(mode)
        } else {
            self.get_global_config()
        }
    }

    /// Sets a subject-specific [`CompatibilityMode`].
    ///
    /// # Errors
    /// Returns [`SchemaError::Store`] on database failure.
    pub fn set_subject_config(&self, subject: &str, mode: CompatibilityMode) -> SchemaResult<()> {
        self.set_raw_config(subject, mode)
    }

    fn get_raw_config(&self, key: &str) -> SchemaResult<Option<CompatibilityMode>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let table = read_txn
            .open_table(SUBJECT_CONFIG)
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        match table
            .get(key)
            .map_err(|e| SchemaError::Store(e.to_string()))?
        {
            Some(g) => Ok(Some(serde_json::from_str(g.value())?)),
            None => Ok(None),
        }
    }

    fn set_raw_config(&self, key: &str, mode: CompatibilityMode) -> SchemaResult<()> {
        let encoded = serde_json::to_string(&mode)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(SUBJECT_CONFIG)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            table
                .insert(key, encoded.as_str())
                .map_err(|e| SchemaError::Store(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        Ok(())
    }

    // --- Registration & Compatibility ---

    /// Registers a new schema version under `subject`, enforcing syntax, reference cycle
    /// checks, and the subject's configured [`CompatibilityMode`].
    ///
    /// If an identical non-deleted schema already exists under `subject`, returns its existing record.
    ///
    /// # Errors
    /// Returns [`SchemaError`] on invalid schema, reference cycle, or compatibility violation.
    pub fn register(
        &self,
        subject: &str,
        schema_type: SchemaType,
        raw_schema: &str,
        references: Vec<SchemaReference>,
        mut metadata: ContractMetadata,
    ) -> SchemaResult<RegisteredSchema> {
        let format = self.format_for(schema_type)?;
        let resolved_refs = self.resolve_references(subject, &references)?;
        format.validate_definition(raw_schema, &resolved_refs)?;

        let existing_versions = self.all_subject_schemas(subject, false)?;

        // Idempotent registration: return existing version if exact match.
        if let Some(dup) = existing_versions.iter().find(|s| {
            s.schema_type == schema_type && s.schema == raw_schema && s.references == references
        }) {
            return Ok(dup.clone());
        }

        // Enforce compatibility mode against existing versions.
        let mode = self.get_subject_config(subject)?;
        let report = self.evaluate_compatibility(
            &existing_versions,
            schema_type,
            raw_schema,
            &resolved_refs,
            mode,
        )?;
        if !report.is_compatible {
            return Err(SchemaError::IncompatibleSchema(report.messages.join("; ")));
        }

        // Auto-merge extracted PII fields into contract metadata.
        let extracted_pii = format.extract_pii_fields(raw_schema);
        for pii in extracted_pii {
            if !metadata.pii_fields.contains(&pii) {
                metadata.pii_fields.push(pii);
            }
        }
        metadata.pii_fields.sort();

        // Compute next version number (including soft-deleted versions to keep monotonic).
        let all_including_deleted = self.all_subject_schemas(subject, true)?;
        let next_version = all_including_deleted
            .iter()
            .map(|s| s.version)
            .max()
            .unwrap_or(0)
            .saturating_add(1);

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let new_id = {
            let mut counters = write_txn
                .open_table(COUNTERS)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            let current = counters
                .get(NEXT_ID_KEY)
                .map_err(|e| SchemaError::Store(e.to_string()))?
                .map_or(1, |g| g.value());
            counters
                .insert(NEXT_ID_KEY, current.saturating_add(1))
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            current
        };

        let entry = RegisteredSchema {
            id: new_id,
            subject: subject.to_owned(),
            version: next_version,
            schema_type,
            schema: raw_schema.to_owned(),
            references,
            deleted: false,
            metadata,
        };
        let encoded = serde_json::to_string(&entry)?;
        let sv_key = subject_version_key(subject, next_version);

        {
            let mut by_id = write_txn
                .open_table(SCHEMAS_BY_ID)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            by_id
                .insert(new_id, encoded.as_str())
                .map_err(|e| SchemaError::Store(e.to_string()))?;

            let mut sv = write_txn
                .open_table(SUBJECT_VERSIONS)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            sv.insert(sv_key.as_str(), new_id)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
        }

        self.commit(write_txn)?;
        Ok(entry)
    }

    /// Evaluates compatibility of a candidate schema against a subject's existing version(s)
    /// without persisting anything.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the candidate schema or references are invalid.
    pub fn check_compatibility(
        &self,
        subject: &str,
        version_selector: Option<u32>,
        schema_type: SchemaType,
        raw_schema: &str,
        references: &[SchemaReference],
    ) -> SchemaResult<CompatibilityReport> {
        let resolved_refs = self.resolve_references(subject, references)?;
        let mode = self.get_subject_config(subject)?;

        let existing = match version_selector {
            Some(v) => vec![self.get_version(subject, v)?],
            None => self.all_subject_schemas(subject, false)?,
        };

        self.evaluate_compatibility(&existing, schema_type, raw_schema, &resolved_refs, mode)
    }

    fn evaluate_compatibility(
        &self,
        existing: &[RegisteredSchema],
        candidate_type: SchemaType,
        candidate_raw: &str,
        candidate_refs: &[ResolvedReference],
        mode: CompatibilityMode,
    ) -> SchemaResult<CompatibilityReport> {
        if existing.is_empty() || mode == CompatibilityMode::None {
            return Ok(CompatibilityReport::compatible());
        }

        let format = self.format_for(candidate_type)?;

        let targets: Vec<&RegisteredSchema> = match mode {
            CompatibilityMode::Backward | CompatibilityMode::Forward | CompatibilityMode::Full => {
                existing.last().into_iter().collect()
            }
            CompatibilityMode::BackwardTransitive
            | CompatibilityMode::ForwardTransitive
            | CompatibilityMode::FullTransitive => existing.iter().collect(),
            CompatibilityMode::None => Vec::new(),
        };

        let mut all_issues = Vec::new();
        for old in targets {
            if old.schema_type != candidate_type {
                all_issues.push(format!(
                    "cannot change schema type from {} to {} (version {})",
                    old.schema_type, candidate_type, old.version
                ));
                continue;
            }
            let old_refs = self.resolve_references(&old.subject, &old.references)?;

            let check_backward = matches!(
                mode,
                CompatibilityMode::Backward
                    | CompatibilityMode::BackwardTransitive
                    | CompatibilityMode::Full
                    | CompatibilityMode::FullTransitive
            );
            let check_forward = matches!(
                mode,
                CompatibilityMode::Forward
                    | CompatibilityMode::ForwardTransitive
                    | CompatibilityMode::Full
                    | CompatibilityMode::FullTransitive
            );

            if check_backward {
                let rep = format.can_read(&old.schema, &old_refs, candidate_raw, candidate_refs)?;
                if !rep.is_compatible {
                    for msg in rep.messages {
                        all_issues.push(format!("BACKWARD vs v{}: {msg}", old.version));
                    }
                }
            }
            if check_forward {
                let rep = format.can_read(candidate_raw, candidate_refs, &old.schema, &old_refs)?;
                if !rep.is_compatible {
                    for msg in rep.messages {
                        all_issues.push(format!("FORWARD vs v{}: {msg}", old.version));
                    }
                }
            }
        }

        if all_issues.is_empty() {
            Ok(CompatibilityReport::compatible())
        } else {
            Ok(CompatibilityReport::incompatible(all_issues))
        }
    }

    // --- Lookup, Listing & Deletion ---

    /// Fetches a schema by global `id`.
    ///
    /// # Errors
    /// Returns [`SchemaError::SchemaNotFound`] if the ID does not exist.
    pub fn get_by_id(&self, id: u32) -> SchemaResult<RegisteredSchema> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let table = read_txn
            .open_table(SCHEMAS_BY_ID)
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let guard = table
            .get(id)
            .map_err(|e| SchemaError::Store(e.to_string()))?
            .ok_or(SchemaError::SchemaNotFound(id))?;
        Ok(serde_json::from_str(guard.value())?)
    }

    /// Fetches a specific non-deleted version under `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError::VersionNotFound`] if missing or soft-deleted.
    pub fn get_version(&self, subject: &str, version: u32) -> SchemaResult<RegisteredSchema> {
        let key = subject_version_key(subject, version);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let sv = read_txn
            .open_table(SUBJECT_VERSIONS)
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let id = sv
            .get(key.as_str())
            .map_err(|e| SchemaError::Store(e.to_string()))?
            .ok_or_else(|| SchemaError::VersionNotFound {
                subject: subject.to_owned(),
                version,
            })?
            .value();
        let schema = self.get_by_id(id)?;
        if schema.deleted {
            return Err(SchemaError::VersionNotFound {
                subject: subject.to_owned(),
                version,
            });
        }
        Ok(schema)
    }

    /// Commits a change of schemas. Readers see it before the caller returns.
    fn commit(&self, txn: redb::WriteTransaction) -> SchemaResult<()> {
        let done = txn.commit().map_err(|e| SchemaError::Store(e.to_string()));
        let mut latest = self.latest.write().unwrap_or_else(PoisonError::into_inner);
        latest.changes += 1;
        latest.known.clear();
        done
    }

    /// Fetches the latest non-deleted version under `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError::SubjectNotFound`] if the subject has no active versions.
    pub fn get_latest(&self, subject: &str) -> SchemaResult<RegisteredSchema> {
        let changes = {
            let latest = self.latest.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(known) = latest.known.get(subject) {
                return known
                    .clone()
                    .ok_or_else(|| SchemaError::SubjectNotFound(subject.to_owned()));
            }
            latest.changes
        };
        let found = self.all_subject_schemas(subject, false)?.pop();
        let mut latest = self.latest.write().unwrap_or_else(PoisonError::into_inner);
        if latest.changes == changes {
            if latest.known.len() >= MAX_LATEST {
                latest.known.clear();
            }
            latest.known.insert(subject.to_owned(), found.clone());
        }
        drop(latest);
        found.ok_or_else(|| SchemaError::SubjectNotFound(subject.to_owned()))
    }

    /// Lists all subjects that have at least one active (non-deleted) version.
    ///
    /// # Errors
    /// Returns [`SchemaError::Store`] on database failure.
    pub fn list_subjects(&self, include_deleted: bool) -> SchemaResult<Vec<String>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let table = read_txn
            .open_table(SCHEMAS_BY_ID)
            .map_err(|e| SchemaError::Store(e.to_string()))?;

        let mut subjects = BTreeSet::new();
        for entry in table
            .iter()
            .map_err(|e| SchemaError::Store(e.to_string()))?
        {
            let (_, val) = entry.map_err(|e| SchemaError::Store(e.to_string()))?;
            let schema: RegisteredSchema = serde_json::from_str(val.value())?;
            if include_deleted || !schema.deleted {
                subjects.insert(schema.subject);
            }
        }
        Ok(subjects.into_iter().collect())
    }

    /// Lists all version numbers for `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError::SubjectNotFound`] if no versions exist.
    pub fn list_versions(&self, subject: &str, include_deleted: bool) -> SchemaResult<Vec<u32>> {
        let schemas = self.all_subject_schemas(subject, include_deleted)?;
        if schemas.is_empty() {
            return Err(SchemaError::SubjectNotFound(subject.to_owned()));
        }
        Ok(schemas.into_iter().map(|s| s.version).collect())
    }

    /// Soft-deletes (or permanently purges) a single version under `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError::VersionNotFound`] if not found.
    pub fn delete_version(
        &self,
        subject: &str,
        version: u32,
        permanent: bool,
    ) -> SchemaResult<u32> {
        let key = subject_version_key(subject, version);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        {
            let mut sv = write_txn
                .open_table(SUBJECT_VERSIONS)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            let id = sv
                .get(key.as_str())
                .map_err(|e| SchemaError::Store(e.to_string()))?
                .ok_or_else(|| SchemaError::VersionNotFound {
                    subject: subject.to_owned(),
                    version,
                })?
                .value();

            let mut by_id = write_txn
                .open_table(SCHEMAS_BY_ID)
                .map_err(|e| SchemaError::Store(e.to_string()))?;

            if permanent {
                let _ = sv
                    .remove(key.as_str())
                    .map_err(|e| SchemaError::Store(e.to_string()))?;
                let _ = by_id
                    .remove(id)
                    .map_err(|e| SchemaError::Store(e.to_string()))?;
            } else {
                let existing_raw = by_id
                    .get(id)
                    .map_err(|e| SchemaError::Store(e.to_string()))?
                    .ok_or(SchemaError::SchemaNotFound(id))?
                    .value()
                    .to_owned();
                let mut schema: RegisteredSchema = serde_json::from_str(&existing_raw)?;
                schema.deleted = true;
                let encoded = serde_json::to_string(&schema)?;
                by_id
                    .insert(id, encoded.as_str())
                    .map_err(|e| SchemaError::Store(e.to_string()))?;
            }
        }
        self.commit(write_txn)?;
        Ok(version)
    }

    /// Soft-deletes (or permanently purges) all versions under `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError::SubjectNotFound`] if the subject has no versions.
    pub fn delete_subject(&self, subject: &str, permanent: bool) -> SchemaResult<Vec<u32>> {
        let versions = self.list_versions(subject, permanent)?;
        for &v in &versions {
            let _ = self.delete_version(subject, v, permanent)?;
        }
        Ok(versions)
    }

    /// Updates [`ContractMetadata`] on the latest version of `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError::SubjectNotFound`] or [`SchemaError::Store`].
    pub fn update_metadata(
        &self,
        subject: &str,
        metadata: ContractMetadata,
    ) -> SchemaResult<RegisteredSchema> {
        let mut latest = self.get_latest(subject)?;
        latest.metadata = metadata;
        let encoded = serde_json::to_string(&latest)?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        {
            let mut by_id = write_txn
                .open_table(SCHEMAS_BY_ID)
                .map_err(|e| SchemaError::Store(e.to_string()))?;
            by_id
                .insert(latest.id, encoded.as_str())
                .map_err(|e| SchemaError::Store(e.to_string()))?;
        }
        self.commit(write_txn)?;
        Ok(latest)
    }

    // --- Validation, Diff & Lint ---

    /// Validates `payload` against the schema identified by `schema_id`.
    ///
    /// # Errors
    /// Returns [`SchemaError::SchemaNotFound`] or [`SchemaError::ValidationFailed`].
    pub fn validate_payload_by_id(
        &self,
        schema_id: u32,
        payload: &[u8],
    ) -> SchemaResult<RegisteredSchema> {
        let schema = self.get_by_id(schema_id)?;
        if schema.deleted {
            return Err(SchemaError::SchemaNotFound(schema_id));
        }
        let format = self.format_for(schema.schema_type)?;
        let refs = self.resolve_references(&schema.subject, &schema.references)?;
        format.validate_payload(&schema.schema, &refs, payload)?;
        Ok(schema)
    }

    /// Computes a structural diff between two versions of `subject`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if versions are missing or have mismatched types.
    pub fn diff_versions(
        &self,
        subject: &str,
        from_version: u32,
        to_version: u32,
    ) -> SchemaResult<SchemaDiff> {
        let old = self.get_version(subject, from_version)?;
        let new = self.get_version(subject, to_version)?;
        if old.schema_type != new.schema_type {
            return Err(SchemaError::InvalidSchema(format!(
                "cannot diff different formats: {} vs {}",
                old.schema_type, new.schema_type
            )));
        }
        self.format_for(old.schema_type)?
            .diff(&old.schema, &new.schema)
    }

    /// Lints a raw schema string using the engine for `schema_type`.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidSchema`] if the schema fails to parse.
    pub fn lint_raw(&self, schema_type: SchemaType, raw: &str) -> SchemaResult<Vec<LintWarning>> {
        self.format_for(schema_type)?.lint(raw)
    }

    // --- Reference Resolution with Cycle Detection ---

    fn resolve_references(
        &self,
        root_subject: &str,
        refs: &[SchemaReference],
    ) -> SchemaResult<Vec<ResolvedReference>> {
        let mut visited = HashSet::new();
        visited.insert(root_subject.to_owned());
        let mut out = Vec::new();
        self.resolve_refs_dfs(refs, &mut visited, &mut out)?;
        Ok(out)
    }

    fn resolve_refs_dfs(
        &self,
        refs: &[SchemaReference],
        visited: &mut HashSet<String>,
        out: &mut Vec<ResolvedReference>,
    ) -> SchemaResult<()> {
        for r in refs {
            if !visited.insert(r.subject.clone()) {
                return Err(SchemaError::ReferenceCycle(format!(
                    "subject '{}' appears in a reference cycle",
                    r.subject
                )));
            }
            let target = self.get_version(&r.subject, r.version)?;
            self.resolve_refs_dfs(&target.references, visited, out)?;
            out.push(ResolvedReference {
                name: r.name.clone(),
                schema_type: target.schema_type,
                raw_schema: target.schema,
            });
            visited.remove(&r.subject);
        }
        Ok(())
    }

    fn all_subject_schemas(
        &self,
        subject: &str,
        include_deleted: bool,
    ) -> SchemaResult<Vec<RegisteredSchema>> {
        let prefix = format!("{subject}/");
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let sv = read_txn
            .open_table(SUBJECT_VERSIONS)
            .map_err(|e| SchemaError::Store(e.to_string()))?;
        let by_id = read_txn
            .open_table(SCHEMAS_BY_ID)
            .map_err(|e| SchemaError::Store(e.to_string()))?;

        let mut list = Vec::new();
        for entry in sv.iter().map_err(|e| SchemaError::Store(e.to_string()))? {
            let (k, id_guard) = entry.map_err(|e| SchemaError::Store(e.to_string()))?;
            if k.value().starts_with(&prefix)
                && let Some(raw_guard) = by_id
                    .get(id_guard.value())
                    .map_err(|e| SchemaError::Store(e.to_string()))?
            {
                let schema: RegisteredSchema = serde_json::from_str(raw_guard.value())?;
                if include_deleted || !schema.deleted {
                    list.push(schema);
                }
            }
        }
        list.sort_by_key(|s| s.version);
        Ok(list)
    }
}

impl SchemaValidator for SchemaRegistry {
    fn validate_publish(
        &self,
        namespace: &str,
        stream: &str,
        schema_id: u32,
        payload: &[u8],
    ) -> BrokerResult<ValidatedSchema> {
        let target = self
            .stream_contract(namespace, stream)
            .map_err(|e| BrokerError::SchemaValidation(e.to_string()))?;
        let id = if schema_id == 0 { target.id } else { schema_id };
        if id != target.id
            && self
                .get_by_id(id)
                .map_err(|e| BrokerError::SchemaValidation(e.to_string()))?
                .subject
                != target.subject
        {
            return Err(BrokerError::SchemaValidation(
                "schema ID does not belong to the stream subject".into(),
            ));
        }
        let schema = self
            .validate_payload_by_id(id, payload)
            .map_err(|e| BrokerError::SchemaValidation(e.to_string()))?;

        Ok(ValidatedSchema {
            schema_id: schema.id,
            pii_fields: schema.metadata.pii_fields,
        })
    }
}

fn subject_version_key(subject: &str, version: u32) -> String {
    format!("{subject}/{version:010}")
}
