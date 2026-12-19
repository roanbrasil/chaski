//! Consumer-side planning for a bounded, ordered delivery batch.
//! Retain the original log and acknowledge every delivery only after durable success.

/// A refused delivery remains owned by the caller, including its ACK handle.
#[derive(Debug, PartialEq, Eq)]
pub enum Rejected<T> {
    /// Already released, or the sequence space has ended.
    Past(T),
    /// Already waiting for a gap to close.
    Duplicate(T),
    /// No space for another future delivery.
    Full(T),
}

/// One contiguous sequence domain per buffer. Never skips gaps or sends ACKs.
#[derive(Debug)]
pub struct SequenceBuffer<T> {
    next: Option<u64>,
    capacity: usize,
    pending: std::collections::BTreeMap<u64, T>,
}

impl<T> SequenceBuffer<T> {
    /// Start at the first delivery after the durable checkpoint.
    #[must_use]
    pub fn new(expected: u64, capacity: usize) -> Self {
        Self {
            next: Some(expected),
            capacity,
            pending: std::collections::BTreeMap::new(),
        }
    }

    /// Release the contiguous prefix. The expected item always fits.
    ///
    /// # Errors
    /// Returns the original item for old, duplicate or excess future deliveries.
    pub fn offer(&mut self, sequence: u64, item: T) -> Result<Vec<T>, Rejected<T>> {
        let Some(next) = self.next else {
            return Err(Rejected::Past(item));
        };
        if sequence < next {
            return Err(Rejected::Past(item));
        }
        if sequence > next {
            if self.pending.contains_key(&sequence) {
                return Err(Rejected::Duplicate(item));
            }
            if self.pending.len() >= self.capacity {
                return Err(Rejected::Full(item));
            }
            self.pending.insert(sequence, item);
            return Ok(Vec::new());
        }
        let mut ready = vec![item];
        self.next = next.checked_add(1);
        while let Some(n) = self.next {
            let Some(value) = self.pending.remove(&n) else {
                break;
            };
            ready.push(value);
            self.next = n.checked_add(1);
        }
        Ok(ready)
    }

    /// Recover all held deliveries when abandoning a gap or changing assignment.
    pub fn into_pending(self) -> impl Iterator<Item = T> {
        self.pending.into_values()
    }
}

#[cfg(test)]
mod sequence_tests {
    use super::*;
    #[test]
    fn gap_and_capacity() {
        let mut b = SequenceBuffer::new(3, 2);
        assert_eq!(b.offer(5, 50), Ok(vec![]));
        assert_eq!(b.offer(4, 40), Ok(vec![]));
        assert_eq!(b.offer(4, 41), Err(Rejected::Duplicate(41)));
        assert_eq!(b.offer(6, 60), Err(Rejected::Full(60)));
        assert_eq!(b.offer(3, 30), Ok(vec![30, 40, 50]));
        assert_eq!(b.offer(3, 31), Err(Rejected::Past(31)));
        assert_eq!(b.offer(7, 70), Ok(vec![]));
        assert_eq!(b.into_pending().collect::<Vec<_>>(), [70]);
    }
    #[test]
    fn zero_capacity_and_no_wrap() {
        let mut b = SequenceBuffer::new(u64::MAX - 1, 0);
        assert_eq!(b.offer(u64::MAX, 2), Err(Rejected::Full(2)));
        assert_eq!(b.offer(u64::MAX - 1, 1), Ok(vec![1]));
        assert_eq!(b.offer(u64::MAX, 2), Ok(vec![2]));
        assert_eq!(b.offer(0, 3), Err(Rejected::Past(3)));
    }
}

/// Default to preserving every transition, including for audit groups.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Policy {
    #[default]
    EveryEvent,
    LatestSnapshot,
}

/// A trusted consumer classifies complete snapshots. Use None for deltas,
/// commands, audit events, missing metadata and unknown contracts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot<'a> {
    /// Includes tenant, stream, partition and state contract version.
    pub scope: &'a str,
    pub entity: &'a str,
    pub revision: u64,
}

/// Each slice covers all individual deliveries for one operation.
/// Apply the last delivery in the slice. On failure leave the whole slice
/// pending and stop. Use a durable revision guard on retries after partial ACKs.
///
/// Only adjacent snapshots of the same key with increasing revisions can
/// replace each other. Changes of scope or entity always break a run.
pub fn batches<'a, T>(
    deliveries: &'a [T],
    policy: Policy,
    classify: impl Fn(&'a T) -> Option<Snapshot<'a>>,
) -> impl Iterator<Item = &'a [T]> {
    let mut remaining = deliveries;
    std::iter::from_fn(move || {
        let first = remaining.first()?;
        let mut count = 1;
        if policy == Policy::LatestSnapshot
            && let Some(mut prev) = classify(first)
            && !prev.scope.trim().is_empty()
            && !prev.entity.trim().is_empty()
        {
            for item in &remaining[1..] {
                let Some(next) = classify(item) else { break };
                if next.scope != prev.scope
                    || next.entity != prev.entity
                    || next.revision <= prev.revision
                {
                    break;
                }
                count += 1;
                prev = next;
            }
        }
        let (group, rest) = remaining.split_at(count);
        remaining = rest;
        Some(group)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(revision: u64) -> Snapshot<'static> {
        Snapshot {
            scope: "org/orders/0/v1",
            entity: "a",
            revision,
        }
    }

    #[test]
    fn audit_never_invokes_classifier() {
        let log = [1, 2, 3];
        assert_eq!(batches(&log, Policy::default(), |_| panic!()).count(), 3);
    }

    #[test]
    fn barriers_preserve_all_transitions_and_isolate_keys() {
        let log = [
            Some(state(1)),
            Some(state(2)),
            None,
            None,
            Some(state(3)),
            Some(state(3)),
            Some(state(1)),
            Some(Snapshot {
                scope: "other",
                entity: "a",
                revision: 2,
            }),
            Some(Snapshot {
                scope: "other",
                entity: "b",
                revision: 3,
            }),
            Some(Snapshot {
                scope: "",
                entity: "b",
                revision: 4,
            }),
            Some(Snapshot {
                scope: "",
                entity: "b",
                revision: 5,
            }),
        ];
        let sizes: Vec<_> = batches(&log, Policy::LatestSnapshot, |e| *e)
            .map(<[_]>::len)
            .collect();
        assert_eq!(sizes, [2, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
    }

    #[test]
    fn overload_and_redelivery_preserve_individual_ack_coverage() {
        let mut log: Vec<_> = (0..10000).map(|r| Some(state(r))).collect();
        log.push(None);
        log.extend((10000..20000).map(|r| Some(state(r))));
        let groups: Vec<_> = batches(&log, Policy::LatestSnapshot, |e| *e).collect();
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].last(), Some(&Some(state(9999))));
        assert_eq!(groups[1], [None]);
        for acked in [0, 5000, 9999, 10000, 10001, 20001] {
            let replay: Vec<_> = batches(&log[acked..], Policy::LatestSnapshot, |e| *e)
                .flatten()
                .copied()
                .collect();
            assert_eq!(replay, log[acked..]);
        }
    }
}
