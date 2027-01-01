//! JSON Schema backend (`jsonschema` crate).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::error::{SchemaError, SchemaResult};
use crate::format::SchemaFormat;
use crate::json_compat;
use crate::types::{CompatibilityReport, LintWarning, ResolvedReference, SchemaDiff, SchemaType};

/// JSON Schema (Draft 2020-12 / Draft-07) format engine.
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonSchemaFormat;

struct RefRetriever {
    resources: BTreeMap<String, Value>,
}

impl jsonschema::Retrieve for RefRetriever {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let key = uri.as_str();
        if let Some(val) = self.resources.get(key) {
            return Ok(val.clone());
        }
        if let Some((_, val)) = self
            .resources
            .iter()
            .find(|(name, _)| key.ends_with(name.as_str()))
        {
            return Ok(val.clone());
        }
        Err(format!("unresolved JSON schema reference: {key}").into())
    }
}

impl JsonSchemaFormat {
    fn compile(raw: &str, refs: &[ResolvedReference]) -> SchemaResult<jsonschema::Validator> {
        let root: Value = serde_json::from_str(raw)
            .map_err(|e| SchemaError::InvalidSchema(format!("invalid JSON schema: {e}")))?;
        let mut resources = BTreeMap::new();
        for r in refs {
            if r.schema_type == SchemaType::Json {
                let ref_val: Value = serde_json::from_str(&r.raw_schema).map_err(|e| {
                    SchemaError::InvalidSchema(format!(
                        "invalid referenced JSON schema '{}': {e}",
                        r.name
                    ))
                })?;
                resources.insert(r.name.clone(), ref_val);
            }
        }
        jsonschema::options()
            .with_retriever(RefRetriever { resources })
            .build(&root)
            .map_err(|e| SchemaError::InvalidSchema(format!("JSON schema compile error: {e}")))
    }
}

impl SchemaFormat for JsonSchemaFormat {
    fn schema_type(&self) -> SchemaType {
        SchemaType::Json
    }

    fn validate_definition(&self, raw: &str, refs: &[ResolvedReference]) -> SchemaResult<()> {
        let _ = Self::compile(raw, refs)?;
        Ok(())
    }

    fn validate_payload(
        &self,
        raw: &str,
        refs: &[ResolvedReference],
        payload: &[u8],
    ) -> SchemaResult<()> {
        let validator = Self::compile(raw, refs)?;
        let instance: Value = serde_json::from_slice(payload).map_err(|e| {
            SchemaError::ValidationFailed(format!("payload is not valid JSON: {e}"))
        })?;
        let errors: Vec<String> = validator
            .iter_errors(&instance)
            .map(|e| e.to_string())
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(SchemaError::ValidationFailed(errors.join("; ")))
        }
    }

    fn can_read(
        &self,
        writer_raw: &str,
        writer_refs: &[ResolvedReference],
        reader_raw: &str,
        reader_refs: &[ResolvedReference],
    ) -> SchemaResult<CompatibilityReport> {
        // Ensure both schemas are syntactically valid first.
        let _ = Self::compile(writer_raw, writer_refs)?;
        let _ = Self::compile(reader_raw, reader_refs)?;

        let issues = json_compat::issues((writer_raw, writer_refs), (reader_raw, reader_refs))?;
        if issues.is_empty() {
            Ok(CompatibilityReport::compatible())
        } else {
            Ok(CompatibilityReport::incompatible(issues))
        }
    }

    fn extract_pii_fields(&self, raw: &str) -> Vec<String> {
        let Ok(val) = serde_json::from_str::<Value>(raw) else {
            return Vec::new();
        };
        let mut pii = Vec::new();
        collect_json_pii(&val, "", &mut pii);
        pii.sort();
        pii.dedup();
        pii
    }

    fn diff(&self, old_raw: &str, new_raw: &str) -> SchemaResult<SchemaDiff> {
        let old: Value =
            serde_json::from_str(old_raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let new: Value =
            serde_json::from_str(new_raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;

        let old_props = extract_props(&old);
        let new_props = extract_props(&new);
        let old_req = extract_required(&old);
        let new_req = extract_required(&new);

        let mut diff = SchemaDiff::default();
        for (name, new_def) in &new_props {
            match old_props.get(name) {
                None => diff.added_fields.push(name.clone()),
                Some(old_def) => {
                    let old_t = old_def.get("type");
                    let new_t = new_def.get("type");
                    let req_changed = old_req.contains(name) != new_req.contains(name);
                    if old_t != new_t || req_changed {
                        diff.changed_fields.push(name.clone());
                    }
                }
            }
        }
        for name in old_props.keys() {
            if !new_props.contains_key(name) {
                diff.removed_fields.push(name.clone());
            }
        }
        Ok(diff)
    }

    fn lint(&self, raw: &str) -> SchemaResult<Vec<LintWarning>> {
        let val: Value =
            serde_json::from_str(raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let mut warnings = Vec::new();
        if val.get("title").is_none() {
            warnings.push(LintWarning {
                code: "JSON_MISSING_TITLE".to_owned(),
                message: "Top-level schema should declare a 'title'".to_owned(),
            });
        }
        if val.get("description").is_none() {
            warnings.push(LintWarning {
                code: "JSON_MISSING_DESCRIPTION".to_owned(),
                message: "Top-level schema should declare a 'description'".to_owned(),
            });
        }
        if val.get("type").is_none() {
            warnings.push(LintWarning {
                code: "JSON_MISSING_TYPE".to_owned(),
                message: "Top-level schema should declare an explicit 'type'".to_owned(),
            });
        }
        Ok(warnings)
    }
}

fn extract_props(val: &Value) -> BTreeMap<String, Value> {
    val.get("properties")
        .and_then(Value::as_object)
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default()
}

fn extract_required(val: &Value) -> BTreeSet<String> {
    val.get("required")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn collect_json_pii(val: &Value, prefix: &str, out: &mut Vec<String>) {
    let is_pii = val.get("x-pii") == Some(&Value::Bool(true))
        || val.get("x-chaski-pii") == Some(&Value::Bool(true));
    if is_pii && !prefix.is_empty() {
        out.push(prefix.to_owned());
    }
    if let Some(props) = val.get("properties").and_then(Value::as_object) {
        for (name, sub) in props {
            let path = join_path(prefix, name);
            collect_json_pii(sub, &path, out);
        }
    }
}

fn join_path(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_owned()
    } else {
        format!("{prefix}.{name}")
    }
}
