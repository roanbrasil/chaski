//! Protocol Buffers schema backend (`protox` + `prost-reflect`).

use std::collections::{BTreeMap, HashSet, VecDeque};

use prost_reflect::{DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor};
use protox::Compiler;
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use crate::error::{SchemaError, SchemaResult};
use crate::format::SchemaFormat;
use crate::types::{CompatibilityReport, LintWarning, ResolvedReference, SchemaDiff, SchemaType};

const ROOT_PROTO_NAME: &str = "__root__.proto";

/// The schema and its references by import name. Compiling needs no writable directory.
struct MemoryFiles(BTreeMap<String, String>);

impl FileResolver for MemoryFiles {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        match self.0.get(name) {
            Some(source) => File::from_source(name, source),
            None => Err(protox::Error::file_not_found(name)),
        }
    }
}

/// Protocol Buffers (proto2/proto3) format engine.
#[derive(Debug, Default, Clone, Copy)]
pub struct ProtobufSchemaFormat;

impl ProtobufSchemaFormat {
    fn compile_pool(raw: &str, refs: &[ResolvedReference]) -> SchemaResult<DescriptorPool> {
        let mut files: BTreeMap<String, String> = refs
            .iter()
            .filter(|r| r.schema_type == SchemaType::Protobuf)
            .map(|r| {
                let name = r.name.strip_prefix("./").unwrap_or(&r.name);
                (name.to_owned(), r.raw_schema.clone())
            })
            .collect();
        files.insert(ROOT_PROTO_NAME.to_owned(), raw.to_owned());

        let mut resolver = ChainFileResolver::new();
        resolver.add(MemoryFiles(files));
        resolver.add(GoogleFileResolver::new());
        let fds = Compiler::with_file_resolver(resolver)
            .include_imports(true)
            .open_file(ROOT_PROTO_NAME)
            .map_err(|e| SchemaError::InvalidSchema(format!("Protobuf compile error: {e}")))?
            .file_descriptor_set();
        DescriptorPool::from_file_descriptor_set(fds)
            .map_err(|e| SchemaError::InvalidSchema(format!("DescriptorPool error: {e}")))
    }

    fn primary_message(pool: &DescriptorPool) -> SchemaResult<MessageDescriptor> {
        let root_file = pool
            .get_file_by_name(ROOT_PROTO_NAME)
            .ok_or_else(|| SchemaError::InvalidSchema("missing root proto file".to_owned()))?;
        root_file.messages().next().ok_or_else(|| {
            SchemaError::InvalidSchema("proto schema defines no messages".to_owned())
        })
    }
}

impl SchemaFormat for ProtobufSchemaFormat {
    fn schema_type(&self) -> SchemaType {
        SchemaType::Protobuf
    }

    fn validate_definition(&self, raw: &str, refs: &[ResolvedReference]) -> SchemaResult<()> {
        let pool = Self::compile_pool(raw, refs)?;
        let _ = Self::primary_message(&pool)?;
        Ok(())
    }

    fn validate_payload(
        &self,
        raw: &str,
        refs: &[ResolvedReference],
        payload: &[u8],
    ) -> SchemaResult<()> {
        let pool = Self::compile_pool(raw, refs)?;
        let msg_desc = Self::primary_message(&pool)?;

        // Accept ProtoJSON if payload is valid UTF-8 JSON object, otherwise binary Protobuf.
        if let Ok(text) = std::str::from_utf8(payload)
            && text.trim_start().starts_with('{')
        {
            let mut de = serde_json::Deserializer::from_str(text);
            DynamicMessage::deserialize(msg_desc, &mut de).map_err(|e| {
                SchemaError::ValidationFailed(format!("ProtoJSON validation failed: {e}"))
            })?;
            return Ok(());
        }

        DynamicMessage::decode(msg_desc, payload)
            .map_err(|e| SchemaError::ValidationFailed(format!("Protobuf decode failed: {e}")))?;
        Ok(())
    }

    fn can_read(
        &self,
        writer_raw: &str,
        writer_refs: &[ResolvedReference],
        reader_raw: &str,
        reader_refs: &[ResolvedReference],
    ) -> SchemaResult<CompatibilityReport> {
        let w_pool = Self::compile_pool(writer_raw, writer_refs)?;
        let r_pool = Self::compile_pool(reader_raw, reader_refs)?;
        let w_msg = Self::primary_message(&w_pool)?;
        let r_msg = Self::primary_message(&r_pool)?;

        let issues = message_issues(w_msg, r_msg);
        if issues.is_empty() {
            Ok(CompatibilityReport::compatible())
        } else {
            Ok(CompatibilityReport::incompatible(issues))
        }
    }

    fn extract_pii_fields(&self, raw: &str) -> Vec<String> {
        let mut pii = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.contains("@pii")
                && let Some(code_part) = trimmed.split("//").next()
            {
                // Extract field name before `=` in `string email = 2; // @pii`
                if let Some(lhs) = code_part.split('=').next()
                    && let Some(field_name) = lhs.split_whitespace().last()
                {
                    pii.push(field_name.to_owned());
                }
            }
        }
        pii.sort();
        pii.dedup();
        pii
    }

    fn diff(&self, old_raw: &str, new_raw: &str) -> SchemaResult<SchemaDiff> {
        let old_pool = Self::compile_pool(old_raw, &[])?;
        let new_pool = Self::compile_pool(new_raw, &[])?;
        let old_msg = Self::primary_message(&old_pool)?;
        let new_msg = Self::primary_message(&new_pool)?;

        let old_fields: BTreeMap<u32, (String, String)> = old_msg
            .fields()
            .map(|f| (f.number(), (f.name().to_owned(), format!("{:?}", f.kind()))))
            .collect();
        let new_fields: BTreeMap<u32, (String, String)> = new_msg
            .fields()
            .map(|f| (f.number(), (f.name().to_owned(), format!("{:?}", f.kind()))))
            .collect();

        let mut diff = SchemaDiff::default();
        for (num, (name, kind)) in &new_fields {
            match old_fields.get(num) {
                None => diff.added_fields.push(format!("{name} (#{num})")),
                Some((old_name, old_kind)) if old_name != name || old_kind != kind => {
                    diff.changed_fields.push(format!("{name} (#{num})"));
                }
                Some(_) => {}
            }
        }
        for (num, (name, _)) in &old_fields {
            if !new_fields.contains_key(num) {
                diff.removed_fields.push(format!("{name} (#{num})"));
            }
        }
        Ok(diff)
    }

    fn lint(&self, raw: &str) -> SchemaResult<Vec<LintWarning>> {
        let pool = Self::compile_pool(raw, &[])?;
        let _ = Self::primary_message(&pool)?;
        let mut warnings = Vec::new();
        if !raw.contains("package ") {
            warnings.push(LintWarning {
                code: "PROTO_MISSING_PACKAGE".to_owned(),
                message: "Protobuf schema should declare a 'package' namespace".to_owned(),
            });
        }
        if !raw.contains("syntax = \"proto3\"") && !raw.contains("syntax = \"proto2\"") {
            warnings.push(LintWarning {
                code: "PROTO_MISSING_SYNTAX".to_owned(),
                message: "Protobuf schema should explicitly declare syntax = \"proto3\"".to_owned(),
            });
        }
        Ok(warnings)
    }
}

/// Compares two messages and every message they contain, each pair once.
///
/// The descriptors come from two pools, so they are never equal. Names and fields are compared
/// instead.
fn message_issues(writer: MessageDescriptor, reader: MessageDescriptor) -> Vec<String> {
    let mut issues = Vec::new();
    let mut seen = HashSet::new();
    let mut open = VecDeque::from([(writer, reader, String::new())]);
    while let Some((writer, reader, prefix)) = open.pop_front() {
        if !seen.insert((writer.full_name().to_owned(), reader.full_name().to_owned())) {
            continue;
        }
        for w_field in writer.fields() {
            let Some(r_field) = reader.get_field(w_field.number()) else {
                continue;
            };
            let path = format!("{prefix}{}", w_field.name());
            if w_field.is_list() != r_field.is_list() || w_field.is_map() != r_field.is_map() {
                issues.push(format!(
                    "field #{} ('{path}'): cardinality (repeated) changed",
                    w_field.number()
                ));
                continue;
            }
            match (w_field.kind(), r_field.kind()) {
                (Kind::Message(w), Kind::Message(r)) if same_encoding(&w_field, &r_field) => {
                    open.push_back((w, r, format!("{path}.")));
                }
                // An unknown number in an enum field does not stop a reader.
                (Kind::Enum(_), Kind::Enum(_)) => {}
                (w, r) if proto_kind_wire_compatible(&w, &r) => {}
                _ => issues.push(format!(
                    "field #{} ('{path}' -> '{}'): incompatible wire type change",
                    w_field.number(),
                    r_field.name()
                )),
            }
        }
    }
    issues
}

/// Groups have their own wire type, and well-known types have their own `ProtoJSON` form.
fn same_encoding(w_field: &FieldDescriptor, r_field: &FieldDescriptor) -> bool {
    let well_known = |field: &FieldDescriptor| match field.kind() {
        Kind::Message(m) if m.package_name() == "google.protobuf" => Some(m.full_name().to_owned()),
        _ => None,
    };
    w_field.is_group() == r_field.is_group() && well_known(w_field) == well_known(r_field)
}

fn proto_kind_wire_compatible(w: &Kind, r: &Kind) -> bool {
    // Messages and enums of two pools are never equal. `message_issues` handles them.
    if w == r {
        return true;
    }
    matches!(
        (w, r),
        (
            Kind::Int32 | Kind::Uint32 | Kind::Int64 | Kind::Uint64 | Kind::Bool,
            Kind::Int32 | Kind::Uint32 | Kind::Int64 | Kind::Uint64 | Kind::Bool
        ) | (Kind::Sint32 | Kind::Sint64, Kind::Sint32 | Kind::Sint64)
            | (Kind::String | Kind::Bytes, Kind::String | Kind::Bytes)
            | (
                Kind::Fixed32 | Kind::Sfixed32,
                Kind::Fixed32 | Kind::Sfixed32
            )
            | (
                Kind::Fixed64 | Kind::Sfixed64,
                Kind::Fixed64 | Kind::Sfixed64
            )
    )
}
