//! Pure impact checks for a filtered, ascending top-k query. The caller computes
//! eligibility and rank with the same predicate and units as the original query.
use serde::{Deserialize, Serialize};
use serde_json::Value;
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
    /// Missing information or a change to the ranking function or policy.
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
        match &self.change {
            Change::Unknown => Impact::Revalidate,
            Change::Excluded { id } if id.trim().is_empty() => Impact::Revalidate,
            Change::Excluded { id } if ids.contains(id) => Impact::SelectedChanged,
            Change::Excluded { .. } => Impact::Keep,
            Change::Eligible { row } => {
                if row.id.trim().is_empty() {
                    return Impact::Revalidate;
                }
                if let Some(old) = self.rows.iter().find(|r| r.id == row.id) {
                    if old == row {
                        Impact::Keep
                    } else {
                        Impact::SelectedChanged
                    }
                } else if self.rows.len() < self.k
                    || self.rows.last().is_some_and(|last| row.key() < last.key())
                {
                    Impact::EntersRanking
                } else {
                    Impact::Keep
                }
            }
        }
    }
}
