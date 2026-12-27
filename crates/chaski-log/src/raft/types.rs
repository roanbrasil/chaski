//! openraft type configuration and the messages exchanged by peers.

use std::fmt;
use std::sync::Arc;

use openraft::entry::EntryPayload;
use openraft::raft::{AppendError, AppendResult, ConflictHint, VoteRequest, VoteResponse};
use openraft::type_config::alias::{CommittedLeaderIdOf, LogIdOf, MembershipOf, VoteOf};
use serde::{Deserialize, Serialize};

use super::{NodeId, RaftCommand, RaftEntry};
use crate::types::AppendReceipt;

/// Kind of the empty entry a new leader appends.
const NOOP: &str = "raft.noop";
/// Kind of the entry that carries the cluster membership.
const MEMBERSHIP: &str = "raft.membership";
/// Control kinds with this prefix belong to the consensus layer.
pub(super) const RESERVED: &str = "raft.";

/// A proposed command. Shared, so a rejected proposal can be tried again without a copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal(pub Arc<RaftCommand>);

impl fmt::Display for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.0.as_ref(), f)
    }
}

impl fmt::Display for RaftCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AppendBatch {
                stream,
                partition,
                records,
                ..
            } => write!(
                f,
                "append {} record(s) to {}/{}:{partition}",
                records.len(),
                stream.namespace,
                stream.name
            ),
            Self::Control { kind, .. } => write!(f, "control {kind}"),
        }
    }
}

/// Result of applying one append entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Applied {
    /// The records were stored.
    Stored(AppendReceipt),
    /// The entry repeated an earlier append and stored nothing.
    Repeated(AppendReceipt),
    /// The entry reused a key with other content and stored nothing.
    Conflict {
        /// Digest of the append that owns the key.
        expected: String,
        /// Digest of the rejected append.
        actual: String,
    },
    /// The partition did not continue at the sequence the entry asked for. Nothing was stored.
    Moved {
        /// Sequence that the entry asked for.
        expected: u64,
        /// Sequence at which the partition continues.
        next: u64,
    },
}

openraft::declare_raft_types!(
    /// The openraft types used by [`super::RaftNode`].
    pub TypeConfig:
        D = Proposal,
        R = Option<Applied>,
        NodeId = u64,
        Node = openraft::EmptyNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
        Entry = RaftEntry,
);

/// Term of the leader that created an entry.
pub type LeaderTerm = CommittedLeaderIdOf<TypeConfig>;
pub(super) type LogId = LogIdOf<TypeConfig>;
pub(super) type Vote = VoteOf<TypeConfig>;
pub(super) type Membership = MembershipOf<TypeConfig>;

pub(super) fn log_id(term: u64, index: u64) -> LogId {
    LogId::new_term_index(term, index)
}

impl RaftEntry {
    /// The entry every member writes at index 0: the fixed list of members.
    pub(super) fn bootstrap(membership: &Membership) -> Self {
        openraft::entry::RaftEntry::new(log_id(0, 0), EntryPayload::Membership(membership.clone()))
    }

    /// Whether openraft added this entry on its own.
    pub(super) fn is_internal(&self) -> bool {
        matches!(self.command.as_ref(), RaftCommand::Control { kind, .. } if kind.starts_with(RESERVED))
    }

    pub(super) fn approx_bytes(&self) -> usize {
        self.command.approx_bytes()
    }
}

impl fmt::Display for RaftEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}: {}", self.term, self.index, self.command)
    }
}

impl openraft::entry::RaftEntry for RaftEntry {
    type CommittedLeaderId = CommittedLeaderIdOf<TypeConfig>;
    type Payload = EntryPayload<Proposal, Membership>;

    fn new(log_id: LogId, payload: Self::Payload) -> Self {
        let internal = |kind: &str, body: String| {
            Arc::new(RaftCommand::Control {
                kind: kind.to_owned(),
                body,
            })
        };
        let command = match payload {
            EntryPayload::Normal(proposal) => proposal.0,
            EntryPayload::Blank => internal(NOOP, String::new()),
            // Encoding a map of integers cannot fail; an empty body would be refused on read.
            EntryPayload::Membership(m) => {
                internal(MEMBERSHIP, serde_json::to_string(&m).unwrap_or_default())
            }
        };
        Self {
            index: log_id.index,
            term: log_id.leader_id,
            command,
        }
    }

    fn log_id_parts(&self) -> (&CommittedLeaderIdOf<TypeConfig>, u64) {
        (&self.term, self.index)
    }

    fn get_membership(&self) -> Option<Membership> {
        match self.command.as_ref() {
            RaftCommand::Control { kind, body } if kind == MEMBERSHIP => {
                serde_json::from_str(body).ok()
            }
            _ => None,
        }
    }
}

/// Raft `RequestVote` RPC arguments.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteRequest {
    /// Only asks whether the vote would be granted; the responder changes nothing.
    pub pre_vote: bool,
    /// The candidate's vote and last log entry.
    pub request: VoteRequest<TypeConfig>,
}

impl RequestVoteRequest {
    /// A binding vote request of `candidate_id` for `term`.
    #[must_use]
    pub fn new(term: u64, candidate_id: NodeId, last_log_index: u64, last_log_term: u64) -> Self {
        Self {
            pre_vote: false,
            request: VoteRequest::new(
                Vote::new(term, candidate_id),
                Some(log_id(last_log_term, last_log_index)),
            ),
        }
    }
}

/// Raft `RequestVote` RPC reply.
pub type RequestVoteResponse = VoteResponse<TypeConfig>;

/// Raft `AppendEntries` RPC arguments (used for both heartbeats and replication).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesRequest {
    /// The leader's vote, the new entries and where they go.
    pub request: openraft::raft::AppendEntriesRequest<TypeConfig>,
    /// Lowest index that every member has matched, as the leader knows it; `0` when it does not
    /// know. Entries above it may still be needed by some member.
    #[serde(default)]
    pub safe_index: u64,
}

/// Raft `AppendEntries` RPC reply.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    /// Whether the follower holds every entry of the request durably.
    pub success: bool,
    /// Last entry the follower holds in common with the request, on success.
    matched: Option<LogId>,
    /// Highest index the follower has applied to its own store.
    pub applied: u64,
    /// The `prev_log_id` the follower does not hold, and what it holds instead.
    conflict: Option<(LogId, Vec<LogId>)>,
    /// A vote the follower holds that outranks the sender's.
    higher_vote: Option<Vote>,
    /// Why the follower could not process the request.
    pub error: Option<String>,
}

impl AppendEntriesResponse {
    pub(super) fn new(result: AppendResult<TypeConfig>, applied: u64) -> Self {
        let mut reply = Self {
            applied,
            ..Self::default()
        };
        match result {
            Ok(matched) => {
                reply.success = true;
                reply.matched = matched;
            }
            Err(AppendError::HigherVote(vote)) => reply.higher_vote = Some(vote),
            Err(AppendError::Conflict { log_id, hint }) => {
                reply.conflict = Some((log_id, hint.map_or_else(Vec::new, |h| h.log_ids)));
            }
        }
        reply
    }

    pub(super) fn failed(error: impl fmt::Display) -> Self {
        Self {
            error: Some(error.to_string()),
            ..Self::default()
        }
    }

    pub(super) fn into_result(self) -> Result<AppendResult<TypeConfig>, String> {
        if let Some(error) = self.error {
            return Err(error);
        }
        if self.success {
            return Ok(Ok(self.matched));
        }
        if let Some(vote) = self.higher_vote {
            return Ok(Err(AppendError::HigherVote(vote)));
        }
        let (log_id, held) = self.conflict.ok_or("reply without a result")?;
        let hint = (!held.is_empty()).then(|| ConflictHint::new(held));
        Ok(Err(AppendError::Conflict { log_id, hint }))
    }
}
