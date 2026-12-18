//! Compare a normalized intent with a committed effect without dropping events.
//! The host supplies authorized evidence and advances the entity revision on
//! each actual state transition, including reversals.

/// Host-normalized business intent. The effect must include action parameters.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent<'a> {
    /// Tenant and authorization scope.
    pub scope: &'a str,
    /// Stable business entity, resolved across providers.
    pub entity: &'a str,
    /// Business occurrence, distinct from delivery ID.
    pub occurrence: &'a str,
    /// State revision at which this effect applies.
    pub revision: u64,
    /// Canonical action and all effect-relevant parameters.
    pub effect: &'a str,
    /// Source event time in milliseconds.
    pub event_ms: u64,
    /// Source identity plus original event ID.
    pub evidence: (&'a str, &'a str),
}

/// Explicit host policy for reusing a completed effect.
#[derive(Clone, Debug)]
pub struct ReusePolicy<'a> {
    /// Exact effect eligible for reuse.
    pub effect: &'a str,
    /// Maximum forward distance between event times.
    pub window_ms: u64,
}

/// Advice only. All paths preserve the caller's original evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    /// Keep separate and apply the normal processing policy.
    Independent,
    /// Conflicting, incomplete or late evidence needs reconciliation.
    Review,
    /// Same source delivery, identical normalized record.
    Replay,
    /// Same completed effect corroborated by another event.
    Corroborated,
}

/// Compare only with a confirmed committed effect from a trusted ledger.
/// This function cannot grant access, commit an effect or acknowledge delivery.
#[must_use]
pub fn compare(
    committed: &Intent<'_>,
    incoming: &Intent<'_>,
    policy: Option<&ReusePolicy<'_>>,
) -> Decision {
    if [committed, incoming].iter().any(|i| {
        [
            i.scope,
            i.entity,
            i.occurrence,
            i.effect,
            i.evidence.0,
            i.evidence.1,
        ]
        .iter()
        .any(|v| v.trim().is_empty())
    }) {
        return Decision::Review;
    }
    if committed.scope != incoming.scope {
        return Decision::Independent;
    }
    let replay = committed.evidence == incoming.evidence;
    if replay && committed != incoming {
        return Decision::Review;
    }
    if committed.entity != incoming.entity {
        return Decision::Independent;
    }
    if incoming.revision < committed.revision || incoming.event_ms < committed.event_ms {
        return Decision::Review;
    }
    if committed.occurrence != incoming.occurrence || committed.revision != incoming.revision {
        return Decision::Independent;
    }
    if committed.effect != incoming.effect {
        return Decision::Review;
    }
    let Some(rule) = policy else {
        return Decision::Independent;
    };
    if rule.effect != incoming.effect || incoming.event_ms - committed.event_ms > rule.window_ms {
        return Decision::Independent;
    }
    if replay {
        Decision::Replay
    } else {
        Decision::Corroborated
    }
}
