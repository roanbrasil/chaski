//! Apache Avro schema backend (`apache-avro` crate).

use std::collections::BTreeMap;

use apache_avro::Schema;
use apache_avro::schema_compatibility::SchemaCompatibility;
use serde_json::Value;

use crate::error::{SchemaError, SchemaResult};
use crate::format::SchemaFormat;
use crate::types::{CompatibilityReport, LintWarning, ResolvedReference, SchemaDiff, SchemaType};

/// Apache Avro format engine.
#[derive(Debug, Default, Clone, Copy)]
pub struct AvroSchemaFormat;

impl AvroSchemaFormat {
    fn parse(raw: &str, refs: &[ResolvedReference]) -> SchemaResult<Schema> {
        if refs.is_empty() {
            Schema::parse_str(raw)
                .map_err(|e| SchemaError::InvalidSchema(format!("invalid Avro schema: {e}")))
        } else {
            let mut list: Vec<&str> = refs
                .iter()
                .filter(|r| r.schema_type == SchemaType::Avro)
                .map(|r| r.raw_schema.as_str())
                .collect();
            list.push(raw);
            let mut parsed = Schema::parse_list(&list).map_err(|e| {
                SchemaError::InvalidSchema(format!("invalid Avro schema list: {e}"))
            })?;
            parsed
                .pop()
                .ok_or_else(|| SchemaError::InvalidSchema("empty Avro schema list".to_owned()))
        }
    }
}

impl SchemaFormat for AvroSchemaFormat {
    fn schema_type(&self) -> SchemaType {
        SchemaType::Avro
    }

    fn validate_definition(&self, raw: &str, refs: &[ResolvedReference]) -> SchemaResult<()> {
        let _ = Self::parse(raw, refs)?;
        Ok(())
    }

    fn validate_payload(
        &self,
        raw: &str,
        refs: &[ResolvedReference],
        payload: &[u8],
    ) -> SchemaResult<()> {
        let schema = Self::parse(raw, refs)?;

        // Support both Avro binary datum and JSON-encoded Avro payloads.
        if let Ok(json_val) = serde_json::from_slice::<Value>(payload)
            && let Ok(avro_val) = apache_avro::to_value(json_val)
            && let Ok(resolved) = avro_val.resolve(&schema)
            && resolved.validate(&schema).is_ok()
        {
            return Ok(());
        }

        let mut cursor = payload;
        let reader = apache_avro::reader::datum::GenericDatumReader::builder(&schema)
            .build()
            .map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let val = reader.read_value(&mut cursor).map_err(|e| {
            SchemaError::ValidationFailed(format!("payload failed Avro validation: {e}"))
        })?;
        val.validate(&schema).map_err(|e| {
            SchemaError::ValidationFailed(format!(
                "decoded Avro datum failed schema validation: {e}"
            ))
        })
    }

    fn can_read(
        &self,
        writer_raw: &str,
        writer_refs: &[ResolvedReference],
        reader_raw: &str,
        reader_refs: &[ResolvedReference],
    ) -> SchemaResult<CompatibilityReport> {
        let writer = Self::parse(writer_raw, writer_refs)?;
        let reader = Self::parse(reader_raw, reader_refs)?;
        match SchemaCompatibility::can_read(&writer, &reader) {
            Ok(_) => Ok(CompatibilityReport::compatible()),
            Err(err) => Ok(CompatibilityReport::incompatible(vec![err.to_string()])),
        }
    }

    fn extract_pii_fields(&self, raw: &str) -> Vec<String> {
        let Ok(val) = serde_json::from_str::<Value>(raw) else {
            return Vec::new();
        };
        let mut pii = Vec::new();
        collect_avro_pii(&val, "", &mut pii);
        pii.sort();
        pii.dedup();
        pii
    }

    fn diff(&self, old_raw: &str, new_raw: &str) -> SchemaResult<SchemaDiff> {
        let old: Value =
            serde_json::from_str(old_raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let new: Value =
            serde_json::from_str(new_raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;

        let old_fields = extract_avro_fields(&old);
        let new_fields = extract_avro_fields(&new);

        let mut diff = SchemaDiff::default();
        for (name, new_type) in &new_fields {
            match old_fields.get(name) {
                None => diff.added_fields.push(name.clone()),
                Some(old_type) if old_type != new_type => diff.changed_fields.push(name.clone()),
                Some(_) => {}
            }
        }
        for name in old_fields.keys() {
            if !new_fields.contains_key(name) {
                diff.removed_fields.push(name.clone());
            }
        }
        Ok(diff)
    }

    fn lint(&self, raw: &str) -> SchemaResult<Vec<LintWarning>> {
        let _ = Self::parse(raw, &[])?;
        let val: Value =
            serde_json::from_str(raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let mut warnings = Vec::new();
        if val.get("namespace").is_none() {
            warnings.push(LintWarning {
                code: "AVRO_MISSING_NAMESPACE".to_owned(),
                message: "Avro record should declare a 'namespace'".to_owned(),
            });
        }
        if val.get("doc").is_none() {
            warnings.push(LintWarning {
                code: "AVRO_MISSING_DOC".to_owned(),
                message: "Avro record should include a 'doc' description".to_owned(),
            });
        }
        Ok(warnings)
    }
}

fn extract_avro_fields(val: &Value) -> BTreeMap<String, Value> {
    let mut map = BTreeMap::new();
    if let Some(fields) = val.get("fields").and_then(Value::as_array) {
        for f in fields {
            if let Some(name) = f.get("name").and_then(Value::as_str) {
                let ty = f.get("type").cloned().unwrap_or(Value::Null);
                map.insert(name.to_owned(), ty);
            }
        }
    }
    map
}

fn collect_avro_pii(val: &Value, prefix: &str, out: &mut Vec<String>) {
    if let Some(fields) = val.get("fields").and_then(Value::as_array) {
        for f in fields {
            let Some(name) = f.get("name").and_then(Value::as_str) else {
                continue;
            };
            let path = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}.{name}")
            };
            let is_pii = f.get("pii") == Some(&Value::Bool(true))
                || f.get("x-pii") == Some(&Value::Bool(true))
                || f.get("doc")
                    .and_then(Value::as_str)
                    .is_some_and(|d| d.contains("@pii"));
            if is_pii {
                out.push(path.clone());
            }
            if let Some(ty) = f.get("type") {
                collect_avro_pii(ty, &path, out);
            }
        }
    }
}
