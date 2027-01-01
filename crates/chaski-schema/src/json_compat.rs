//! Compatibility of two JSON Schemas: does the reader accept every event of the writer?
//!
//! `jsonschema` answers that question for complete schemas. Before it is asked, both schemas are
//! copied into one self-contained document each. The copy of the reader leaves out two kinds of
//! change that schema registries allow, although they are not strictly compatible:
//! - a field that the writer does not declare. An event could have it with another type, but no
//!   schema describes such a field;
//! - a newly required field with a `default`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use jsonschema::canonical::{CanonicalSchema, Containment, PreparedDocument, options};
use serde_json::{Map, Value, json};

use crate::error::{SchemaError, SchemaResult};
use crate::types::{ResolvedReference, SchemaType};

/// More definitions than this are not compared. `jsonschema` follows them recursively.
const MAX_DEFINITIONS: usize = 1000;
/// Enough for [`MAX_DEFINITIONS`] nested definitions. Only the used part takes memory.
const STACK_BYTES: usize = 256 << 20;
/// Time for naming the fields that make a schema incompatible. The verdict does not depend on it.
const EXPLAIN_FOR: Duration = Duration::from_secs(1);
const MAX_SHOWN: usize = 300;

/// Keywords with one schema, or with an array of schemas.
const SCHEMAS: [&str; 16] = [
    "additionalItems",
    "additionalProperties",
    "allOf",
    "anyOf",
    "contains",
    "else",
    "if",
    "items",
    "not",
    "oneOf",
    "prefixItems",
    "propertyNames",
    "then",
    "unevaluatedItems",
    "unevaluatedProperties",
    "contentSchema",
];
/// Keywords with an object whose values are schemas.
const SCHEMA_MAPS: [&str; 4] = [
    "properties",
    "patternProperties",
    "dependentSchemas",
    "dependencies",
];
/// Keywords that never refuse an event. References are resolved before these are left out.
const ANNOTATIONS: [&str; 15] = [
    "$anchor",
    "$comment",
    "$defs",
    "$id",
    "$schema",
    "$vocabulary",
    "default",
    "definitions",
    "deprecated",
    "description",
    "examples",
    "id",
    "readOnly",
    "title",
    "writeOnly",
];

/// Returns what the reader refuses, or nothing when it accepts every event of the writer.
pub(crate) fn issues(
    writer: (&str, &[ResolvedReference]),
    reader: (&str, &[ResolvedReference]),
) -> SchemaResult<Vec<String>> {
    let writer = Source::parse(writer.0, writer.1)?;
    let reader = Source::parse(reader.0, reader.1)?;
    if writer == reader {
        return Ok(Vec::new());
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("schema-compat".to_owned())
            .stack_size(STACK_BYTES)
            .spawn_scoped(scope, || {
                compare(&writer, &reader, EXPLAIN_FOR).unwrap_or_else(|reason| {
                    vec![format!("the schemas cannot be compared: {reason}")]
                })
            })
            .map_err(|e| SchemaError::InvalidSchema(format!("compatibility check: {e}")))?
            .join()
            .map_err(|_| SchemaError::InvalidSchema("the compatibility check failed".to_owned()))
    })
}

/// A schema with the schemas that it references.
#[derive(PartialEq)]
struct Source {
    root: Value,
    references: BTreeMap<String, Value>,
}

/// A place in a [`Source`].
#[derive(Clone, Copy)]
struct Node<'a> {
    value: &'a Value,
    /// The document that `#` means here.
    document: &'a Value,
}

impl Source {
    fn parse(raw: &str, refs: &[ResolvedReference]) -> SchemaResult<Self> {
        let parse = |raw: &str| {
            serde_json::from_str(raw).map_err(|e| SchemaError::InvalidSchema(e.to_string()))
        };
        Ok(Self {
            root: parse(raw)?,
            references: refs
                .iter()
                .filter(|r| r.schema_type == SchemaType::Json)
                .map(|r| Ok((r.name.clone(), parse(&r.raw_schema)?)))
                .collect::<SchemaResult<_>>()?,
        })
    }

    fn node(&self) -> Node<'_> {
        Node {
            value: &self.root,
            document: &self.root,
        }
    }

    /// Draft 4 to 7, where a `$ref` hides the keywords next to it.
    fn is_old_draft(&self) -> bool {
        self.root
            .get("$schema")
            .and_then(Value::as_str)
            .is_some_and(|s| {
                ["draft-04", "draft-06", "draft-07"]
                    .iter()
                    .any(|d| s.contains(d))
            })
    }

    /// Finds the target of `reference`, as the validator does.
    fn resolve<'a>(&'a self, from: Node<'a>, reference: &str) -> Result<Node<'a>, String> {
        let (uri, fragment) = reference.split_once('#').unwrap_or((reference, ""));
        let id = |document: &'a Value| document.get("$id").and_then(Value::as_str);
        let document = if uri.is_empty() {
            Some(from.document)
        } else if id(&self.root).is_some_and(|id| id.trim_end_matches('#') == uri) {
            Some(&self.root)
        } else {
            self.references.get(uri).or_else(|| {
                let found = self
                    .references
                    .iter()
                    .find(|(name, _)| uri.ends_with(*name));
                found.map(|(_, document)| document)
            })
        };
        let document = document.filter(|d| {
            d.get("$schema")
                .is_none_or(|s| self.root.get("$schema") == Some(s))
        });
        document
            .and_then(|document| {
                let value = document.pointer(&percent_decoded(fragment)?)?;
                Some(Node { value, document })
            })
            .ok_or_else(|| format!("the check cannot follow the reference '{reference}'"))
    }

    /// All schemas that apply to the same value as `nodes`.
    fn in_place<'a>(&'a self, nodes: &[Node<'a>]) -> Result<Vec<Node<'a>>, String> {
        let mut found: Vec<Node<'a>> = Vec::new();
        let mut seen = BTreeSet::new();
        let mut waiting = nodes.to_vec();
        while let Some(node) = waiting.pop() {
            if !seen.insert(address(node.value)) {
                continue;
            }
            let Some(schema) = node.value.as_object() else {
                continue;
            };
            if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
                waiting.push(self.resolve(node, reference)?);
            }
            for key in ["allOf", "anyOf", "oneOf", "if", "then", "else"] {
                waiting.extend(node.children(key));
            }
            for key in ["dependentSchemas", "dependencies"] {
                waiting.extend(node.children(key));
            }
            found.push(node);
        }
        Ok(found)
    }
}

impl<'a> Node<'a> {
    fn child(self, value: &'a Value) -> Self {
        Self { value, ..self }
    }

    /// The schemas directly in the keyword `key`.
    fn children(self, key: &str) -> Vec<Self> {
        let values: Vec<&Value> = match self.value.get(key) {
            Some(Value::Array(items)) => items.iter().collect(),
            Some(Value::Object(map)) if SCHEMA_MAPS.contains(&key) => map.values().collect(),
            Some(value) => vec![value],
            None => Vec::new(),
        };
        values.into_iter().map(|value| self.child(value)).collect()
    }

    /// The schemas that apply to the field `name`.
    fn field(self, name: &str) -> Vec<Self> {
        let mut found = self.children("patternProperties");
        match self.value.get("properties").and_then(|p| p.get(name)) {
            Some(value) => found.push(self.child(value)),
            None => found.extend(self.children("additionalProperties")),
        }
        found
    }

    /// Whether the schema says something about the field `name`.
    fn declares(self, name: &str) -> bool {
        let open = |key| matches!(self.value.get(key), None | Some(Value::Bool(true)));
        self.value
            .get("properties")
            .is_some_and(|p| p.get(name).is_some())
            || self.value.get("patternProperties").is_some()
            || !open("additionalProperties")
            || !open("unevaluatedProperties")
    }

    fn requires(self, name: &str) -> bool {
        self.value
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|names| names.iter().any(|n| n == name))
    }
}

fn percent_decoded(text: &str) -> Option<String> {
    let mut parts = text.split('%');
    let mut bytes = parts.next()?.as_bytes().to_vec();
    for part in parts {
        bytes.push(u8::from_str_radix(part.get(..2)?, 16).ok()?);
        bytes.extend_from_slice(part.get(2..)?.as_bytes());
    }
    String::from_utf8(bytes).ok()
}

fn address(value: &Value) -> usize {
    std::ptr::from_ref(value) as usize
}

/// A definition of the copy: the addresses of the original and of the writer's schemas there.
type Key = (usize, Option<Vec<usize>>);

/// Copies a schema and everything it references into one document.
struct Copier<'a> {
    source: &'a Source,
    writer: Option<&'a Source>,
    names: HashMap<Key, usize>,
    /// Definitions that still have to be copied.
    waiting: Vec<(Node<'a>, Option<Vec<Node<'a>>>)>,
    old_draft: bool,
}

impl<'a> Copier<'a> {
    /// With a `writer`, leaves out the changes that are allowed in a reader of its events.
    fn copy(source: &'a Source, writer: Option<&'a Source>) -> Result<Value, String> {
        let mut copier = Self {
            source,
            writer,
            names: HashMap::new(),
            waiting: Vec::new(),
            old_draft: source.is_old_draft(),
        };
        let root = copier.reference(source.node(), writer.map(|w| vec![w.node()]))?;
        let mut definitions = Map::new();
        // New definitions are added to the end while the earlier ones are copied.
        while let Some((node, seen)) = copier.waiting.get(definitions.len()).cloned() {
            let definition = copier.schema(node, seen.as_deref())?;
            definitions.insert(definitions.len().to_string(), definition);
        }
        let mut document = json!({ "$ref": root, (copier.definitions_key()): definitions });
        if let Some(draft) = source.root.get("$schema") {
            document["$schema"] = draft.clone();
        }
        Ok(document)
    }

    fn definitions_key(&self) -> &'static str {
        if self.old_draft {
            "definitions"
        } else {
            "$defs"
        }
    }

    /// The reference to the copy of `target`, which is made later if it does not exist yet.
    fn reference(
        &mut self,
        target: Node<'a>,
        seen: Option<Vec<Node<'a>>>,
    ) -> Result<String, String> {
        let key = (
            address(target.value),
            seen.as_ref().map(|nodes| {
                let mut places: Vec<usize> = nodes.iter().map(|n| address(n.value)).collect();
                places.sort_unstable();
                places.dedup();
                places
            }),
        );
        let next = self.names.len();
        let name = *self.names.entry(key).or_insert(next);
        if name == next {
            if next >= MAX_DEFINITIONS {
                return Err(format!("they have more than {MAX_DEFINITIONS} definitions"));
            }
            self.waiting.push((target, seen));
        }
        Ok(format!("#/{}/{name}", self.definitions_key()))
    }

    /// Copies one schema. `seen` are the writer's schemas for the same value, if known.
    fn schema(&mut self, node: Node<'a>, seen: Option<&[Node<'a>]>) -> Result<Value, String> {
        let Some(schema) = node.value.as_object() else {
            return Ok(node.value.clone());
        };
        // `$id` inside a document changes what its references mean.
        let is_root = address(node.value) == address(node.document);
        for key in ["$id", "id", "$dynamicRef", "$recursiveRef"] {
            let changes =
                key != "id" || (self.old_draft && schema.get(key).is_some_and(Value::is_string));
            if schema.contains_key(key) && changes && !(is_root && key.ends_with("id")) {
                return Err(format!("the check cannot follow '{key}' in a schema"));
            }
        }
        let seen = match (self.writer, seen) {
            (Some(writer), Some(nodes)) => Some(writer.in_place(nodes)?),
            _ => None,
        };
        let mut copy = Map::new();
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            let target = self.source.resolve(node, reference)?;
            copy.insert(
                "$ref".to_owned(),
                self.reference(target, seen.clone())?.into(),
            );
            if self.old_draft {
                return Ok(Value::Object(copy));
            }
        }
        for (key, value) in schema {
            let key = key.as_str();
            if key == "$ref" || ANNOTATIONS.contains(&key) || key.starts_with("x-") {
                continue;
            }
            let copied = match value {
                Value::Object(map) if SCHEMA_MAPS.contains(&key) => {
                    self.schema_map(key, node, map, seen.as_deref())?
                }
                Value::Array(names) if key == "required" => names
                    .iter()
                    .filter(|name| !has_allowed_default(node, name, seen.as_deref()))
                    .cloned()
                    .collect(),
                Value::Array(items) if SCHEMAS.contains(&key) => {
                    let inner = inner(key, seen.as_deref());
                    items
                        .iter()
                        .map(|item| self.schema(node.child(item), inner.as_deref()))
                        .collect::<Result<_, _>>()?
                }
                value if SCHEMAS.contains(&key) => {
                    self.schema(node.child(value), inner(key, seen.as_deref()).as_deref())?
                }
                value => value.clone(),
            };
            copy.insert(key.to_owned(), copied);
        }
        Ok(Value::Object(copy))
    }

    fn schema_map(
        &mut self,
        key: &str,
        node: Node<'a>,
        map: &'a Map<String, Value>,
        seen: Option<&[Node<'a>]>,
    ) -> Result<Value, String> {
        let mut copy = Map::new();
        for (name, value) in map {
            let copied = match seen {
                Some(writer) if key == "properties" => {
                    if writer.iter().any(|w| w.declares(name)) {
                        let fields = writer.iter().flat_map(|w| w.field(name)).collect();
                        self.schema(node.child(value), known(fields).as_deref())?
                    } else {
                        Value::Bool(true)
                    }
                }
                _ => self.schema(node.child(value), None)?,
            };
            copy.insert(name.clone(), copied);
        }
        Ok(Value::Object(copy))
    }
}

/// The writer's schemas for the values that the reader's keyword `key` describes.
fn inner<'a>(key: &str, seen: Option<&[Node<'a>]>) -> Option<Vec<Node<'a>>> {
    let seen = seen?;
    let of = |keys: &[&str]| {
        known(
            seen.iter()
                .flat_map(|node| keys.iter().flat_map(|key| node.children(key)))
                .collect(),
        )
    };
    match key {
        "allOf" | "anyOf" | "oneOf" | "then" | "else" => Some(seen.to_vec()),
        "items" | "prefixItems" | "additionalItems" => {
            of(&["items", "prefixItems", "additionalItems"])
        }
        "additionalProperties" => of(&["additionalProperties", "patternProperties", "properties"]),
        // Allowing more inside `not` or `if` would refuse more outside.
        _ => None,
    }
}

fn known(nodes: Vec<Node<'_>>) -> Option<Vec<Node<'_>>> {
    (!nodes.is_empty()).then_some(nodes)
}

fn has_allowed_default(reader: Node<'_>, name: &Value, writer: Option<&[Node<'_>]>) -> bool {
    let (Some(name), Some(writer)) = (name.as_str(), writer) else {
        return false;
    };
    let field = reader.value.get("properties").and_then(|p| p.get(name));
    field.is_some_and(|f| f.get("default").is_some()) && !writer.iter().any(|w| w.requires(name))
}

fn compare(writer: &Source, reader: &Source, explain_for: Duration) -> Result<Vec<String>, String> {
    let writer_copy = Copier::copy(writer, None)?;
    if Copier::copy(reader, None)? == writer_copy {
        // Only annotations changed.
        return Ok(Vec::new());
    }
    let reader_copy = Copier::copy(reader, Some(writer))?;
    let prepare = |document| {
        options()
            .offline()
            // No custom format is registered with the validator.
            .should_ignore_unknown_formats(true)
            .prepare(document)
            .map_err(|e| e.to_string())
    };
    let mut comparison = Comparison {
        writer: Side {
            document: &writer_copy,
            prepared: prepare(&writer_copy)?,
        },
        reader: Side {
            document: &reader_copy,
            prepared: prepare(&reader_copy)?,
        },
        explain_until: Instant::now() + explain_for,
        explained: BTreeSet::new(),
        issues: Vec::new(),
    };
    if let Some(problem) = comparison.problem("", "")? {
        comparison.explain("", "", "", &problem, 0)?;
    }
    Ok(comparison.issues)
}

struct Side<'a> {
    document: &'a Value,
    prepared: PreparedDocument<'a>,
}

impl<'a> Side<'a> {
    fn at(&self, pointer: &str) -> Result<CanonicalSchema, String> {
        let schema = if pointer.is_empty() {
            self.prepared.canonicalize()
        } else {
            self.prepared.canonicalize_at(pointer)
        };
        schema.map_err(|e| e.to_string())
    }

    /// Follows the reference at `pointer`, if there is nothing else.
    fn follow(&self, pointer: &str) -> (String, Option<&'a Value>) {
        let mut pointer = pointer.to_owned();
        for _ in 0..MAX_DEFINITIONS {
            let value = self.document.pointer(&pointer);
            match value.and_then(|v| v.get("$ref")).and_then(Value::as_str) {
                Some(target) => target.trim_start_matches('#').clone_into(&mut pointer),
                None => return (pointer, value),
            }
        }
        (pointer, None)
    }
}

struct Comparison<'a> {
    writer: Side<'a>,
    reader: Side<'a>,
    explain_until: Instant,
    /// Places in both documents, so that a recursive schema is explained once.
    explained: BTreeSet<(String, String)>,
    issues: Vec<String>,
}

impl Comparison<'_> {
    /// Describes what the reader refuses, or `None` if it accepts all that the writer accepts.
    fn problem(&self, writer: &str, reader: &str) -> Result<Option<String>, String> {
        let (writer, reader) = (self.writer.at(writer)?, self.reader.at(reader)?);
        Ok(match reader.covers(&writer) {
            Ok(Containment::Yes) => None,
            Ok(Containment::No) => Some(match writer.subtract(&reader) {
                Ok(refused) => format!(
                    "the reader schema refuses values that the writer schema allows: {}",
                    shown(refused.to_json_schema())
                ),
                Err(_) => {
                    "the reader schema refuses values that the writer schema allows".to_owned()
                }
            }),
            Ok(Containment::Unknown(reason)) => Some(format!(
                "cannot confirm that the reader schema accepts all values of the writer schema ({})",
                reason.as_str()
            )),
            Err(e) => Some(format!("the schemas cannot be compared: {e}")),
        })
    }

    /// Adds an issue for each field that causes `problem`.
    fn explain(
        &mut self,
        writer: &str,
        reader: &str,
        path: &str,
        problem: &str,
        depth: usize,
    ) -> Result<(), String> {
        let before = self.issues.len();
        let (writer, writer_value) = self.writer.follow(writer);
        let (reader, reader_value) = self.reader.follow(reader);
        if !self.explained.insert((writer.clone(), reader.clone())) {
            return Ok(());
        }
        if let (Some(w), Some(r)) = (writer_value, reader_value)
            && depth < 32
        {
            for name in strings(r, "required").filter(|n| !strings(w, "required").any(|m| m == *n))
            {
                self.issues.push(format!(
                    "{}: newly required in reader without a default value",
                    place(&join(path, name))
                ));
            }
            let fields = |v: &Value| v.get("properties").and_then(Value::as_object).cloned();
            let (w_fields, r_fields) = (fields(w), fields(r));
            let mut inner: Vec<(String, String)> = w_fields
                .into_iter()
                .flat_map(|fields| fields.into_iter().map(|(name, _)| name))
                .filter(|name| r_fields.as_ref().is_some_and(|r| r.contains_key(name)))
                .map(|name| {
                    let token = name.replace('~', "~0").replace('/', "~1");
                    (format!("/properties/{token}"), join(path, &name))
                })
                .collect();
            if w.get("items").is_some_and(|i| !i.is_array())
                && r.get("items").is_some_and(|i| !i.is_array())
            {
                inner.push(("/items".to_owned(), format!("{path}[]")));
            }
            for (step, path) in inner {
                if Instant::now() > self.explain_until {
                    break;
                }
                let (writer, reader) = (format!("{writer}{step}"), format!("{reader}{step}"));
                if let Some(problem) = self.problem(&writer, &reader)? {
                    self.explain(&writer, &reader, &path, &problem, depth + 1)?;
                }
            }
        }
        if self.issues.len() == before {
            self.issues.push(format!("{}: {problem}", place(path)));
        }
        Ok(())
    }
}

fn strings<'a>(schema: &'a Value, key: &str) -> impl Iterator<Item = &'a str> {
    let values = schema.get(key).and_then(Value::as_array);
    values.into_iter().flatten().filter_map(Value::as_str)
}

fn place(path: &str) -> String {
    if path.is_empty() {
        "event".to_owned()
    } else {
        format!("field '{path}'")
    }
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_owned()
    } else {
        format!("{path}.{name}")
    }
}

fn shown(mut schema: Value) -> String {
    if let Some(map) = schema.as_object_mut() {
        map.remove("$schema");
    }
    let text = schema.to_string();
    if text.chars().count() <= MAX_SHOWN {
        return text;
    }
    text.chars().take(MAX_SHOWN).chain("...".chars()).collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn check(writer: &Value, reader: &Value) -> Vec<String> {
        issues((&writer.to_string(), &[]), (&reader.to_string(), &[])).unwrap()
    }

    fn event(field: &Value) -> Value {
        json!({"type": "object", "properties": {"f": field}})
    }

    #[test]
    fn breaking_changes_are_found_with_their_field() {
        let string = json!({"type": "string"});
        for (old, new, field) in [
            (
                json!({"type": "array", "items": string}),
                json!({"type": "array", "items": {"type": "integer"}}),
                "'f[]'",
            ),
            (string.clone(), json!({"type": "integer"}), "'f'"),
            (string.clone(), json!({"enum": ["a"]}), "'f'"),
            (
                string.clone(),
                json!({"type": "string", "maxLength": 5}),
                "'f'",
            ),
            (
                string.clone(),
                json!({"type": "string", "pattern": "^a"}),
                "'f'",
            ),
            (json!({}), string.clone(), "'f'"),
            (json!({"enum": ["a", "b"]}), json!({"enum": ["a"]}), "'f'"),
            (
                json!({"type": "integer", "minimum": 0}),
                json!({"type": "integer", "minimum": 1}),
                "'f'",
            ),
            (
                json!({"anyOf": [string, {"type": "null"}]}),
                string.clone(),
                "'f'",
            ),
            (
                json!({"type": "object", "properties": {"g": string}}),
                json!({"type": "object", "properties": {"g": string}, "required": ["g"]}),
                "'f.g': newly required",
            ),
        ] {
            let found = check(&event(&old), &event(&new));
            assert_eq!(found.len(), 1, "{old} -> {new}: {found:?}");
            assert!(found[0].contains(field), "{old} -> {new}: {found:?}");
            assert_eq!(check(&event(&new), &event(&new)), [""; 0]);
        }
        let closed = json!({"type": "object", "additionalProperties": false});
        assert_eq!(check(&json!({"type": "object"}), &closed).len(), 1);
        assert_eq!(check(&closed, &json!({"type": "object"})), [""; 0]);
    }

    #[test]
    fn references_are_followed() {
        let with = |key: &str, kind: &str| {
            let item = json!({"type": "object", "properties": {
                "id": {"type": kind}, "parent": {"$ref": format!("#/{key}/Item%3C1%3E")}
            }});
            let mut schema = event(&json!({"$ref": format!("#/{key}/Item%3C1%3E")}));
            schema[key] = json!({"Item<1>": item});
            schema
        };
        for key in ["$defs", "definitions"] {
            let found = check(&with(key, "string"), &with(key, "integer"));
            assert!(found[0].contains("'f.id'"), "{found:?}");
            assert_eq!(check(&with(key, "integer"), &with(key, "number")), [""; 0]);
        }
        // Another name and another place for the same definition change nothing.
        let moved = with("definitions", "string");
        assert_eq!(check(&with("$defs", "string"), &moved), [""; 0]);

        let root = |kind: &str| json!({"properties": {"v": {"type": kind}, "next": {"$ref": "#"}}});
        assert_eq!(check(&root("string"), &root("string")), [""; 0]);
        let found = check(&root("string"), &root("integer"));
        assert!(found.iter().any(|f| f.contains("'v'")), "{found:?}");

        let registered = |kind: &str| {
            vec![ResolvedReference {
                name: "item.json".to_owned(),
                schema_type: SchemaType::Json,
                raw_schema: json!({"$defs": {"id": {"type": kind}},
                    "properties": {"id": {"$ref": "#/$defs/id"}}})
                .to_string(),
            }]
        };
        let order = event(&json!({"$ref": "item.json"})).to_string();
        let found = issues(
            (&order, &registered("string")),
            (&order, &registered("integer")),
        );
        assert!(found.unwrap()[0].contains("'f.id'"));
    }

    #[test]
    fn new_fields_and_defaults_are_allowed() {
        let string = json!({"type": "string"});
        let old = event(&event(&string));
        let mut new = old.clone();
        new["properties"]["f"]["properties"]["g"] = json!({"type": "integer", "default": 1});
        new["properties"]["f"]["required"] = json!(["g"]);
        new["properties"]["h"] = json!({"type": "integer"});
        assert_eq!(check(&old, &new), [""; 0]);

        // A field that the old version declares elsewhere is not new.
        let base = json!({"$defs": {"Base": {"properties": {"a": string}}},
            "allOf": [{"$ref": "#/$defs/Base"}, {"properties": {"b": string}}]});
        let mut moved = base.clone();
        moved["$defs"]["Base"]["properties"]["b"] = json!({"type": "integer"});
        assert_eq!(check(&base, &moved).len(), 1);

        // The same definition name for another type is not enough to call its fields new.
        let old = json!({"$defs": {"X": {"properties": {}}, "Y": {"properties": {"p": string}}},
            "properties": {"f": {"$ref": "#/$defs/Y"}, "x": {"$ref": "#/$defs/X"}}});
        let new = json!({"$defs": {"X": {"properties": {"p": {"type": "integer"}}}},
            "properties": {"f": {"$ref": "#/$defs/X"}, "x": {"$ref": "#/$defs/X"}}});
        let found = check(&old, &new);
        assert_eq!(found.len(), 1);
        assert!(found[0].contains("'f.p'"), "{found:?}");
    }

    #[test]
    fn what_cannot_be_compared_is_not_compatible() {
        let dynamic = |kind: &str| json!({"$defs": {"n": {"$dynamicAnchor": "n", "type": kind}}, "$dynamicRef": "#n"});
        assert_eq!(check(&dynamic("string"), &dynamic("string")), [""; 0]);
        assert_eq!(check(&dynamic("string"), &dynamic("integer")).len(), 1);

        let chain = |length: usize, last: &str| {
            let mut definitions = Map::new();
            for i in 0..length {
                let next = json!({"$ref": format!("#/$defs/{}", i + 1)});
                definitions.insert(i.to_string(), json!({"properties": {"n": next}}));
            }
            definitions.insert(length.to_string(), json!({"type": last}));
            json!({"$ref": "#/$defs/0", "$defs": definitions})
        };
        // The references of a schema must not exhaust the stack of the broker.
        for length in [MAX_DEFINITIONS - 10, 5 * MAX_DEFINITIONS] {
            let found = check(&chain(length, "string"), &chain(length, "integer"));
            assert_ne!(found, [""; 0]);
        }
    }

    /// Each pair reported as compatible is checked with the validator and sample events.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn compatible_readers_accept_the_events_of_the_writer() {
        let kind = |k: &str| json!({"type": "object", "properties": {"k": {"const": k}}, "required": ["k"]});
        let mut schemas = vec![json!(true), json!(false), json!({})];
        for t in [
            "string", "integer", "number", "boolean", "null", "array", "object",
        ] {
            schemas.push(json!({"type": t}));
            if t != "null" {
                schemas.push(json!({"type": [t, "null"]}));
            }
            schemas.push(json!({"type": "array", "items": {"type": t}}));
            schemas.push(json!({"type": "object", "additionalProperties": {"type": t}}));
        }
        schemas.extend([
            json!({"enum": ["a", "abc", 2, null]}),
            json!({"const": "abc"}),
            json!({"type": "string", "minLength": 2}),
            json!({"type": "string", "maxLength": 2}),
            json!({"type": "string", "pattern": "^a"}),
            json!({"type": "number", "minimum": 2}),
            json!({"type": "number", "exclusiveMinimum": 2}),
            json!({"type": "integer", "maximum": 2, "multipleOf": 2}),
            json!({"type": "array", "minItems": 1, "uniqueItems": true}),
            json!({"type": "array", "maxItems": 1}),
            json!({"type": "array", "contains": {"type": "string"}}),
            json!({"type": "array", "prefixItems": [{"type": "string"}], "items": false}),
            json!({"type": "object", "required": ["k"]}),
            json!({"type": "object", "maxProperties": 0}),
            json!({"type": "object", "properties": {"k": true}, "additionalProperties": false}),
            json!({"type": "object", "properties": {"k": true}, "unevaluatedProperties": false}),
            json!({"type": "object", "patternProperties": {"^k": {"type": "string"}}}),
            json!({"type": "object", "propertyNames": {"maxLength": 1}}),
            json!({"type": "object", "dependentRequired": {"k": ["n"]}}),
            json!({"oneOf": [kind("a"), kind("b")]}),
            json!({"oneOf": [kind("a"), kind("b"), kind("c")]}),
            json!({"anyOf": [{"type": "string"}, {"type": "integer"}]}),
            json!({"oneOf": [{"type": "integer"}, {"type": "number"}]}),
            json!({"allOf": [{"type": "integer"}, {"minimum": 1}]}),
            json!({"not": {"type": "string"}}),
            json!({"if": {"type": "string"}, "then": {"minLength": 2}, "else": {"type": "null"}}),
        ]);
        let samples = [
            json!(null),
            json!(true),
            json!(0),
            json!(1),
            json!(2),
            json!(4),
            json!(2.5),
            json!(""),
            json!("a"),
            json!("abc"),
            json!("bcd"),
            json!([]),
            json!(["a"]),
            json!([1]),
            json!(["a", 1]),
            json!([1, 1]),
            json!([null]),
            json!([2.5]),
            json!([[]]),
            json!([{}]),
            json!([true]),
            json!({}),
            json!({"k": "a"}),
            json!({"k": "b"}),
            json!({"k": "c"}),
            json!({"k": 1}),
            json!({"k": "a", "n": 1}),
            json!({"key": null}),
            json!({"k": null}),
            json!({"k": []}),
            json!({"k": {}}),
            json!({"k": 2.5}),
            json!({"k": true}),
            json!({"n": "a"}),
        ];
        let source = |schema: &Value| Source::parse(&schema.to_string(), &[]).unwrap();
        let accepted: Vec<Vec<bool>> = schemas
            .iter()
            .map(|schema| {
                let validator = jsonschema::validator_for(schema).unwrap();
                samples.iter().map(|s| validator.is_valid(s)).collect()
            })
            .collect();
        let mut compatible = 0;
        for (w, writer) in schemas.iter().enumerate() {
            for (r, reader) in schemas.iter().enumerate() {
                let found = compare(&source(writer), &source(reader), Duration::ZERO);
                if found != Ok(Vec::new()) {
                    assert_ne!(w, r, "{writer}: {found:?}");
                    continue;
                }
                compatible += 1;
                for (i, sample) in samples.iter().enumerate() {
                    assert!(
                        !accepted[w][i] || accepted[r][i],
                        "{writer} -> {reader} is reported as compatible, but refuses {sample}"
                    );
                }
            }
        }
        assert!(compatible > 2 * schemas.len(), "{compatible}");
    }
}
