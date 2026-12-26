//! Apache Avro schema backend (`apache-avro` crate).

use std::collections::{BTreeMap, HashMap, HashSet};

use apache_avro::Schema;
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::Name;
use apache_avro::schema_compatibility::SchemaCompatibility;
use apache_avro::types::Value as AvroValue;
use serde_json::Value;

use crate::error::{SchemaError, SchemaResult};
use crate::format::SchemaFormat;
use crate::types::{CompatibilityReport, LintWarning, ResolvedReference, SchemaDiff, SchemaType};

/// Apache Avro format engine.
#[derive(Debug, Default, Clone, Copy)]
pub struct AvroSchemaFormat;

impl AvroSchemaFormat {
    /// Parses `raw` and puts the definitions of `refs` in the places that name them.
    fn parse(raw: &str, refs: &[ResolvedReference]) -> SchemaResult<Schema> {
        let refs = refs.iter().filter(|r| r.schema_type == SchemaType::Avro);
        let refs: Vec<&str> = refs.map(|r| r.raw_schema.as_str()).collect();
        if refs.is_empty() {
            return Schema::parse_str(raw).map_err(invalid);
        }
        let (mut schema, refs) = Schema::parse_str_with_list(raw, &refs).map_err(invalid)?;
        schema.denormalize(&refs).map_err(invalid)?;
        Ok(schema)
    }
}

#[allow(clippy::needless_pass_by_value)]
fn invalid(err: apache_avro::Error) -> SchemaError {
    SchemaError::InvalidSchema(format!("invalid Avro schema: {err}"))
}

/// Refuses arrays of items that take no bytes. A payload of a few bytes can announce millions of
/// them, and the decoder would build each one in memory.
fn check_arrays(schema: &Schema) -> SchemaResult<()> {
    let mut named = HashMap::new();
    let mut arrays = Vec::new();
    let mut left = vec![schema];
    while let Some(schema) = left.pop() {
        if let Some(name) = schema.name()
            && !matches!(schema, Schema::Ref { .. })
        {
            named.insert(name, schema);
        }
        match schema {
            Schema::Array(array) => {
                arrays.push(&*array.items);
                left.push(&array.items);
            }
            Schema::Map(map) => left.push(&map.types),
            Schema::Union(union) => left.extend(union.variants()),
            Schema::Record(record) => left.extend(record.fields.iter().map(|f| &f.schema)),
            _ => {}
        }
    }
    if arrays
        .into_iter()
        .any(|items| is_empty(items, &named, &mut HashSet::new()))
    {
        return Err(SchemaError::InvalidSchema(
            "the items of an Avro array must take at least one byte, unlike null or a record \
             without fields"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Whether every value of `schema` is encoded in zero bytes.
fn is_empty<'a>(
    schema: &'a Schema,
    named: &HashMap<&'a Name, &'a Schema>,
    seen: &mut HashSet<&'a Name>,
) -> bool {
    match schema {
        Schema::Null => true,
        Schema::Fixed(fixed) => fixed.size == 0,
        Schema::Record(record) => {
            let mut fields = record.fields.iter();
            fields.all(|field| is_empty(&field.schema, named, seen))
        }
        // A record made only of itself has no values.
        Schema::Ref { name } => {
            seen.insert(name)
                && named
                    .get(name)
                    .is_some_and(|schema| is_empty(schema, named, seen))
        }
        _ => false,
    }
}

impl SchemaFormat for AvroSchemaFormat {
    fn schema_type(&self) -> SchemaType {
        SchemaType::Avro
    }

    fn validate_definition(&self, raw: &str, refs: &[ResolvedReference]) -> SchemaResult<()> {
        check_arrays(&Self::parse(raw, refs)?)
    }

    fn validate_payload(
        &self,
        raw: &str,
        refs: &[ResolvedReference],
        payload: &[u8],
    ) -> SchemaResult<()> {
        let schema = Self::parse(raw, refs)?;
        // Also here, for schemas that earlier versions registered.
        check_arrays(&schema)?;

        // Support both Avro binary datum and JSON-encoded Avro payloads.
        // `apache_avro::to_value` would turn the integers of a JSON value into bytes.
        if let Ok(json_val) = serde_json::from_slice::<Value>(payload)
            && let Ok(avro_val) = AvroValue::try_from(json_val)
            && let Ok(resolved) = avro_val.resolve(&schema)
            && resolved.validate(&schema).is_ok()
        {
            return Ok(());
        }

        let mut cursor = payload;
        let reader = GenericDatumReader::builder(&schema)
            .build()
            .map_err(invalid)?;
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn reference(name: &str, raw: &str) -> ResolvedReference {
        ResolvedReference {
            name: name.to_owned(),
            schema_type: SchemaType::Avro,
            raw_schema: raw.to_owned(),
        }
    }

    #[test]
    fn arrays_of_items_without_bytes_are_refused() {
        let empty = r#"{"type":"record","name":"Empty","fields":[]}"#;
        // An array of 9 million items, then its end.
        let payload = [0x80, 0xd2, 0xca, 0x08, 0];
        for (items, refs) in [
            (r#""null""#, vec![]),
            (empty, vec![]),
            (r#"{"type":"fixed","name":"F","size":0}"#, vec![]),
            (
                r#"{"type":"record","name":"R","fields":[{"name":"n","type":"null"}]}"#,
                vec![],
            ),
            (r#""Empty""#, vec![reference("empty", empty)]),
        ] {
            for raw in [
                format!(r#"{{"type":"array","items":{items}}}"#),
                format!(
                    r#"{{"type":"record","name":"O","fields":[{{"name":"m","type":{{"type":"map","values":["int",{{"type":"array","items":{items}}}]}}}}]}}"#
                ),
            ] {
                let refused = AvroSchemaFormat.validate_definition(&raw, &refs);
                assert!(
                    refused.unwrap_err().to_string().contains("one byte"),
                    "{raw}"
                );
                let refused = AvroSchemaFormat.validate_payload(&raw, &refs, &payload);
                assert!(
                    refused.unwrap_err().to_string().contains("one byte"),
                    "{raw}"
                );
            }
        }
    }

    #[test]
    fn other_arrays_are_accepted() {
        for (raw, payload) in [
            (r#"{"type":"array","items":"int"}"#, &[2, 4, 0][..]),
            (
                r#"{"type":"array","items":["null","int"]}"#,
                &[4, 0, 2, 4, 0],
            ),
            (
                r#"{"type":"record","name":"Tree","fields":[{"name":"n","type":"null"},{"name":"children","type":{"type":"array","items":"Tree"}}]}"#,
                &[2, 0, 0],
            ),
        ] {
            AvroSchemaFormat.validate_definition(raw, &[]).unwrap();
            AvroSchemaFormat
                .validate_payload(raw, &[], payload)
                .unwrap();
        }
    }

    #[test]
    fn numbers_in_json_payloads_are_accepted() {
        let raw = r#"{"type":"record","name":"N","fields":[{"name":"i","type":"int"},{"name":"l","type":"long"},{"name":"d","type":"double"},{"name":"o","type":["null","long"],"default":null}]}"#;
        let check = |payload: &str| {
            AvroSchemaFormat
                .validate_payload(raw, &[], payload.as_bytes())
                .is_ok()
        };
        assert!(check(r#"{"i":-1,"l":4000000000,"d":0.5,"o":7}"#));
        assert!(check(r#"{"i":1,"l":1,"d":2,"o":null}"#));
        assert!(check(r#"{"i":1,"l":1,"d":2}"#));
        assert!(!check(r#"{"i":4000000000,"l":1,"d":2}"#));
        assert!(!check(r#"{"i":1,"l":18446744073709551615,"d":2}"#));
        assert!(!check(r#"{"i":1,"l":1.5,"d":2}"#));
        assert!(!check(r#"{"i":"1","l":1,"d":2}"#));
    }

    #[test]
    fn payloads_are_checked_against_a_schema_with_references() {
        let refs = [reference(
            "money",
            r#"{"type":"record","name":"Money","namespace":"shop","fields":[{"name":"cents","type":"long"}]}"#,
        )];
        let order = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"string"},{"name":"price","type":"Money"}]}"#;
        let check = |payload: &[u8]| AvroSchemaFormat.validate_payload(order, &refs, payload);
        AvroSchemaFormat.validate_definition(order, &refs).unwrap();
        check(br#"{"id":"a","price":{"cents":5}}"#).unwrap();
        check(&[2, b'a', 10]).unwrap();
        assert!(check(br#"{"id":"a","price":{"cents":"5"}}"#).is_err());
        // This is a price, not an order.
        assert!(check(br#"{"cents":5}"#).is_err());

        let nested = [reference(
            "order",
            &order.replace("\"Money\"", &refs[0].raw_schema),
        )];
        let raw = r#"{"type":"array","items":"shop.Money"}"#;
        assert!(AvroSchemaFormat.validate_definition(raw, &nested).is_err());

        let list = r#"{"type":"array","items":"shop.Money"}"#;
        AvroSchemaFormat
            .validate_payload(list, &refs, &[2, 10, 0])
            .unwrap();

        let report = AvroSchemaFormat
            .can_read(order, &refs, order, &refs)
            .unwrap();
        assert!(report.is_compatible, "{report:?}");
        let text = [reference(
            "money",
            &refs[0].raw_schema.replace("long", "string"),
        )];
        let report = AvroSchemaFormat
            .can_read(order, &refs, order, &text)
            .unwrap();
        assert!(!report.is_compatible);
    }
}
