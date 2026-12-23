//! Replicated consumer-group state.
//!
//! In cluster mode every change to a group's progress is one Raft control entry applied in log
//! order on every member: the cursor, the in-flight leases, acknowledgements and their receipts.
//! The leader decides every timestamp and identifier, so applying an entry is deterministic.
//! After a change of leader the new leader holds the same cursors and leases and redelivers the
//! unacknowledged records once their visibility timeout passes.
//!
//! Only the leader dispatches, acknowledges and repositions. A follower refuses with
//! [`LogError::NotLeader`] so that clients reconnect to the leader.

use chaski_log::{InFlightRecord, LogError, LogResult, MetaStore, RaftNode, StreamId};
use serde::{Deserialize, Serialize};

use super::Broker;
use crate::error::BrokerResult;

pub(super) const CONSUMER_OP: &str = "consumer.op";

/// Outcomes remembered for proposers that have not collected them yet.
const OUTCOME_LIMIT: usize = 8192;

/// One change of a consumer group's durable state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum ConsumerOp {
    /// Advance the cursor from `expected` to `next` and store the lease, if any.
    Dispatch {
        stream: StreamId,
        group: String,
        partition: u32,
        expected: Option<u64>,
        next: u64,
        lease: Option<InFlightRecord>,
    },
    /// Replace a lease only while it is still the one the leader saw.
    Renew {
        stream: StreamId,
        group: String,
        old: InFlightRecord,
        new: InFlightRecord,
    },
    /// Drop a lease without a receipt (dead-lettered or expired record).
    Remove {
        stream: StreamId,
        group: String,
        delivery_id: String,
    },
    /// Acknowledge a lease. A timestamp also stores the audit receipt.
    Ack {
        stream: StreamId,
        group: String,
        delivery_id: String,
        receipt_at_ns: Option<i64>,
    },
    /// Position a group by hand.
    SetCursor {
        stream: StreamId,
        group: String,
        partition: u32,
        sequence: u64,
    },
}

impl ConsumerOp {
    /// Applies the change to `meta`. The flag tells whether it took effect.
    ///
    /// Replaying an entry after a restart is harmless: a repeated dispatch finds the cursor
    /// already moved, a repeated renewal or acknowledgement finds the lease gone.
    pub(super) fn apply(&self, meta: &MetaStore) -> LogResult<bool> {
        match self {
            Self::Dispatch {
                stream,
                group,
                partition,
                expected,
                next,
                lease,
            } => meta.dispatch(stream, group, *partition, *expected, *next, lease.as_ref()),
            Self::Renew {
                stream,
                group,
                old,
                new,
            } => meta.renew(stream, group, old, new),
            Self::Remove {
                stream,
                group,
                delivery_id,
            }
            | Self::Ack {
                stream,
                group,
                delivery_id,
                receipt_at_ns: None,
            } => Ok(meta.remove_in_flight(stream, group, delivery_id)?.is_some()),
            Self::Ack {
                stream,
                group,
                delivery_id,
                receipt_at_ns: Some(at),
            } => meta.ack_with_receipt(stream, group, delivery_id, *at),
            Self::SetCursor {
                stream,
                group,
                partition,
                sequence,
            } => meta
                .set_cursor(stream, group, *partition, *sequence)
                .map(|()| true),
        }
    }
}

/// Outcomes of applied entries, keyed by Raft index, for the proposer on the leader.
#[derive(Debug, Default)]
pub(super) struct Outcomes(std::sync::Mutex<std::collections::HashMap<u64, bool>>);

impl Outcomes {
    pub(super) fn record(&self, index: u64, took_effect: bool) {
        let mut map = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.len() >= OUTCOME_LIMIT {
            // Followers and abandoned proposals never collect theirs.
            map.clear();
        }
        map.insert(index, took_effect);
    }

    fn take(&self, index: u64) -> Option<bool> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&index)
    }
}

impl Broker {
    /// Proposes `op` and returns whether it took effect once a majority applied it.
    pub(super) async fn propose_consumer_op(
        &self,
        node: &std::sync::Arc<RaftNode>,
        op: &ConsumerOp,
    ) -> BrokerResult<bool> {
        let body = serde_json::to_string(op).map_err(LogError::from)?;
        let index = node.propose_control(CONSUMER_OP.to_owned(), body).await?;
        self.replication
            .outcomes
            .take(index)
            .ok_or_else(|| LogError::Raft(format!("entry {index} has no applied outcome")).into())
    }

    /// Advances a group by one lease. Cluster mode replicates it; otherwise the commit queue batches it.
    pub(super) async fn group_dispatch(
        &self,
        id: &StreamId,
        group: &str,
        cursor: u64,
        lease: &InFlightRecord,
    ) -> BrokerResult<bool> {
        if let Some(node) = self.raft() {
            let op = ConsumerOp::Dispatch {
                stream: id.clone(),
                group: group.to_owned(),
                partition: lease.partition,
                expected: Some(cursor),
                next: lease.sequence,
                lease: Some(lease.clone()),
            };
            return self.propose_consumer_op(node, &op).await;
        }
        Ok(self.commits.dispatch(id, group, cursor, lease).await?)
    }

    /// Moves a cursor without a lease (initial position, skipped or expired records).
    pub(super) async fn group_advance(
        &self,
        id: &StreamId,
        group: &str,
        partition: u32,
        expected: Option<u64>,
        next: u64,
    ) -> BrokerResult<bool> {
        if let Some(node) = self.raft() {
            let op = ConsumerOp::Dispatch {
                stream: id.clone(),
                group: group.to_owned(),
                partition,
                expected,
                next,
                lease: None,
            };
            return self.propose_consumer_op(node, &op).await;
        }
        Ok(self
            .meta
            .dispatch(id, group, partition, expected, next, None)?)
    }

    /// Replaces a lease with a fresh delivery attempt.
    pub(super) async fn group_renew(
        &self,
        id: &StreamId,
        group: &str,
        old: &InFlightRecord,
        new: &InFlightRecord,
    ) -> BrokerResult<bool> {
        if let Some(node) = self.raft() {
            let op = ConsumerOp::Renew {
                stream: id.clone(),
                group: group.to_owned(),
                old: old.clone(),
                new: new.clone(),
            };
            return self.propose_consumer_op(node, &op).await;
        }
        Ok(self.meta.renew(id, group, old, new)?)
    }

    /// Drops a lease that will not be delivered again.
    pub(super) async fn group_remove(
        &self,
        id: &StreamId,
        group: &str,
        delivery_id: &str,
    ) -> BrokerResult<bool> {
        if let Some(node) = self.raft() {
            let op = ConsumerOp::Remove {
                stream: id.clone(),
                group: group.to_owned(),
                delivery_id: delivery_id.to_owned(),
            };
            return self.propose_consumer_op(node, &op).await;
        }
        Ok(self
            .meta
            .remove_in_flight(id, group, delivery_id)?
            .is_some())
    }

    /// Positions a group by hand.
    pub(super) async fn group_set_cursor(
        &self,
        id: &StreamId,
        group: &str,
        partition: u32,
        sequence: u64,
    ) -> BrokerResult<()> {
        if let Some(node) = self.raft() {
            let op = ConsumerOp::SetCursor {
                stream: id.clone(),
                group: group.to_owned(),
                partition,
                sequence,
            };
            self.propose_consumer_op(node, &op).await?;
            return Ok(());
        }
        Ok(self.meta.set_cursor(id, group, partition, sequence)?)
    }

    /// Acknowledges a lease, with an audit receipt when ACK auditing is on.
    pub(super) async fn group_ack(
        &self,
        id: &StreamId,
        group: &str,
        delivery_id: &str,
        receipt_at_ns: Option<i64>,
    ) -> BrokerResult<bool> {
        if let Some(node) = self.raft() {
            let op = ConsumerOp::Ack {
                stream: id.clone(),
                group: group.to_owned(),
                delivery_id: delivery_id.to_owned(),
                receipt_at_ns,
            };
            return self.propose_consumer_op(node, &op).await;
        }
        Ok(match receipt_at_ns {
            Some(at) => {
                self.commits
                    .ack_with_receipt(id, group, delivery_id, at)
                    .await?
            }
            None => self.commits.ack(id, group, delivery_id).await?,
        })
    }
}
