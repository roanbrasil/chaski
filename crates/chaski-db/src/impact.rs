//! Pure impact checks for a filtered, ascending top-k query. The caller computes
//! eligibility and rank with the same predicate and units as the original query, or describes the
//! query with [`RankedQuery`] and sends the properties of the entities.
use crate::graph_algo::{PropertyFilter, matches_all_filters, resolve_dot_path};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::HashSet;

/// One projected row. Ties are ordered by stable identifier.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RankedRow {
    /// Stable entity ID.
    pub id: String,
    /// Lower is better, for example distance in metres.
    pub rank: u64,
    /// Only fields used in the returned answer.
    pub projection: Value,
}
impl RankedRow {
    fn key(&self) -> (u64, &str) {
        (self.rank, &self.id)
    }
}

/// Complete post-change evaluation for one entity.
#[derive(Debug, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    /// The entity satisfies the current predicate.
    Eligible {
        /// Recomputed rank and selected fields.
        row: RankedRow,
    },
    /// The entity was deleted or no longer passes the predicate.
    Excluded {
        /// Changed entity.
        id: String,
    },
    /// Query-owner evaluation of both images. A null image means ineligible.
    Transition {
        /// Stable entity ID, even when both images are ineligible.
        id: String,
        /// Eligible row before the change.
        before: Option<RankedRow>,
        /// Eligible row after the change.
        after: Option<RankedRow>,
    },
    /// A policy, predicate or ranking change can affect the entire candidate set.
    PolicyChanged,
    /// Missing information.
    Unknown,
}

/// An ordered snapshot and one update in the same query scope.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImpactRequest {
    /// Maximum length of a complete answer.
    pub k: usize,
    /// Prior ordered rows.
    pub rows: Vec<RankedRow>,
    /// Revision of the result.
    pub revision: u64,
    /// Revision immediately before applying this change.
    pub previous_revision: u64,
    /// Post-image projected by the query owner.
    pub change: Change,
}

/// Reason for keeping or revalidating an answer.
#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Impact {
    /// Existing rows and ranks remain valid.
    Keep,
    /// A returned row changed or disappeared.
    SelectedChanged,
    /// A new qualifying row enters the result.
    EntersRanking,
    /// Query owner must refresh before reuse.
    Revalidate,
}

impl ImpactRequest {
    /// Evaluate one event without querying a backing store. Invalid snapshots
    /// or non-contiguous change history always request revalidation.
    #[must_use]
    pub fn evaluate(&self) -> Impact {
        let mut ids = HashSet::new();
        if self.revision != self.previous_revision
            || self.k == 0
            || self.rows.len() > self.k
            || self
                .rows
                .iter()
                .any(|r| r.id.trim().is_empty() || !ids.insert(&r.id))
            || self.rows.windows(2).any(|w| w[0].key() >= w[1].key())
        {
            return Impact::Revalidate;
        }
        let (id, after) = match &self.change {
            Change::Unknown | Change::PolicyChanged => return Impact::Revalidate,
            Change::Excluded { id } => (id, None),
            Change::Eligible { row } => (&row.id, Some(row)),
            Change::Transition { id, before, after } => {
                let selected = self.rows.iter().find(|r| r.id == *id);
                if before.iter().chain(after).any(|r| r.id != *id)
                    || (selected.is_some() && selected != before.as_ref())
                    || (selected.is_none() && before.as_ref().is_some_and(|r| self.qualifies(r)))
                {
                    return Impact::Revalidate;
                }
                (id, after.as_ref())
            }
        };
        if id.trim().is_empty() {
            return Impact::Revalidate;
        }
        match self.rows.iter().find(|r| r.id == *id) {
            Some(old) if Some(old) != after => Impact::SelectedChanged,
            None if after.is_some_and(|r| self.qualifies(r)) => Impact::EntersRanking,
            _ => Impact::Keep,
        }
    }

    fn qualifies(&self, row: &RankedRow) -> bool {
        self.rows.len() < self.k || self.rows.last().is_some_and(|last| row.key() < last.key())
    }
}

/// Direction of one sort field.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Smallest value first.
    #[default]
    Ascending,
    /// Largest value first.
    Descending,
}

/// One sort field.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OrderBy {
    /// Dot-separated property path.
    pub field: String,
    /// Direction of the sort.
    #[serde(default)]
    pub direction: Direction,
}

/// A top-k query over the properties of entities. Ties are ordered by ascending identifier.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RankedQuery {
    /// Maximum length of a complete answer.
    pub k: usize,
    /// Conditions that all have to hold.
    #[serde(default)]
    pub filters: Vec<PropertyFilter>,
    /// Sort fields, the most important first. Numbers and strings can be sorted.
    pub order: Vec<OrderBy>,
    /// Properties that the answer shows.
    #[serde(default)]
    pub projection: Vec<String>,
}

/// The state of an entity. Only the properties that the query uses are needed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Entity {
    /// Stable identifier.
    pub id: String,
    /// Properties. Send `null` for one without a value. An absent one counts as unknown.
    pub properties: Value,
}

/// A change of one entity, or of the query itself. `null` stands for an entity that does not exist.
#[derive(Debug, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum EntityChange {
    /// Insert, update or removal with the state on both sides.
    Transition {
        /// Stable identifier.
        id: String,
        /// Properties before the change.
        before: Option<Value>,
        /// Properties after the change.
        after: Option<Value>,
    },
    /// Only the new state is known.
    Current {
        /// Stable identifier.
        id: String,
        /// Properties after the change.
        after: Option<Value>,
    },
    /// The query or a policy behind it changed.
    PolicyChanged,
    /// Missing information.
    Unknown,
}

/// The answer to a query and one change.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryImpactRequest {
    /// The query that gave the answer.
    pub query: RankedQuery,
    /// The answer in its order.
    pub rows: Vec<Entity>,
    /// Revision of the answer.
    pub revision: u64,
    /// Revision immediately before this change. Late and repeated changes do not match.
    pub previous_revision: u64,
    /// What changed.
    pub change: EntityChange,
}

impl QueryImpactRequest {
    /// Evaluate one change without querying a backing store. Everything that cannot be decided
    /// from the request asks for a revalidation.
    #[must_use]
    pub fn evaluate(&self) -> Impact {
        self.ranked()
            .map_or(Impact::Revalidate, |request| request.evaluate())
    }

    /// Replaces sort values by their position among all values of this request.
    fn ranked(&self) -> Option<ImpactRequest> {
        let (id, before, after) = match &self.change {
            EntityChange::Transition { id, before, after } => (id, before.as_ref(), after.as_ref()),
            EntityChange::Current { id, after } => (id, None, after.as_ref()),
            EntityChange::PolicyChanged | EntityChange::Unknown => return None,
        };
        let query = &self.query;
        let candidates = self
            .rows
            .iter()
            .map(|row| Candidate::new(query, &row.id, &row.properties))
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        // The answer cannot hold an entity that the query excludes.
        let rows = candidates.into_iter().collect::<Option<Vec<_>>>()?;
        let before = before
            .map_or(Ok(None), |p| Candidate::new(query, id, p))
            .ok()?;
        let after = after
            .map_or(Ok(None), |p| Candidate::new(query, id, p))
            .ok()?;

        let mut keys: Vec<&[&Value]> = rows
            .iter()
            .chain(&before)
            .chain(&after)
            .map(|c| c.order.as_slice())
            .collect();
        if query.order.is_empty()
            || !(0..query.order.len())
                .all(|n| comparable(&keys.iter().map(|key| key[n]).collect::<Vec<_>>()))
        {
            return None;
        }
        keys.sort_by(|a, b| query.compare(a, b));
        keys.dedup_by(|a, b| query.compare(a, b).is_eq());
        let ranked = |candidate: &Candidate<'_>| RankedRow {
            id: candidate.id.to_owned(),
            rank: keys.partition_point(|key| query.compare(key, &candidate.order).is_lt()) as u64,
            projection: candidate.projection.clone(),
        };
        let after = after.as_ref().map(ranked);
        let change = match (&self.change, after) {
            (EntityChange::Transition { .. }, after) => Change::Transition {
                id: id.clone(),
                before: before.as_ref().map(ranked),
                after,
            },
            (_, Some(row)) => Change::Eligible { row },
            (_, None) => Change::Excluded { id: id.clone() },
        };
        Some(ImpactRequest {
            k: query.k,
            rows: rows.iter().map(ranked).collect(),
            revision: self.revision,
            previous_revision: self.previous_revision,
            change,
        })
    }
}

impl RankedQuery {
    fn compare(&self, a: &[&Value], b: &[&Value]) -> Ordering {
        for ((a, b), by) in a.iter().zip(b).zip(&self.order) {
            let order = compare(a, b);
            let order = match by.direction {
                Direction::Ascending => order,
                Direction::Descending => order.reverse(),
            };
            if order.is_ne() {
                return order;
            }
        }
        Ordering::Equal
    }
}

/// A property that the query uses is absent.
struct MissingField;

/// An entity that passes the filters.
struct Candidate<'a> {
    id: &'a str,
    order: Vec<&'a Value>,
    projection: Value,
}

impl<'a> Candidate<'a> {
    /// `None` if the query excludes the entity.
    fn new(
        query: &RankedQuery,
        id: &'a str,
        properties: &'a Value,
    ) -> Result<Option<Self>, MissingField> {
        let get = |field: &str| resolve_dot_path(properties, field).ok_or(MissingField);
        for filter in &query.filters {
            get(&filter.field)?;
        }
        if !matches_all_filters(properties, &query.filters) {
            return Ok(None);
        }
        let order = query.order.iter().map(|by| get(&by.field));
        let projection = query.projection.iter().map(|field| get(field).cloned());
        Ok(Some(Self {
            id,
            order: order.collect::<Result<_, _>>()?,
            projection: projection.collect::<Result<Value, _>>()?,
        }))
    }
}

/// Integers up to this size are exact as `f64`.
const EXACT: i128 = 1 << 53;

fn integer(value: &Value) -> Option<i128> {
    let signed = value.as_i64().map(i128::from);
    signed.or_else(|| value.as_u64().map(i128::from))
}

/// Whether all values can be put into one order.
fn comparable(values: &[&Value]) -> bool {
    let integers = values.iter().map(|v| integer(v));
    values.iter().all(|v| v.is_string())
        || integers.clone().all(|n| n.is_some())
        || (values.iter().all(|v| v.is_number())
            && integers.flatten().all(|n| (-EXACT..=EXACT).contains(&n)))
}

/// Orders two values that are [`comparable`]. Strings are compared by their bytes.
fn compare(a: &Value, b: &Value) -> Ordering {
    match (a.as_str(), b.as_str(), integer(a), integer(b)) {
        (Some(a), Some(b), ..) => a.cmp(b),
        (.., Some(a), Some(b)) => a.cmp(&b),
        _ => a
            .as_f64()
            .partial_cmp(&b.as_f64())
            .unwrap_or(Ordering::Equal),
    }
}
