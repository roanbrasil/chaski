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
