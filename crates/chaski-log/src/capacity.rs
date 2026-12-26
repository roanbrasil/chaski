//! Per-store reservations. No mutex is held across an append or await.
use crate::{LogError, LogRecord, LogResult, StreamId};
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

/// How long one look at a disk with plenty of room serves other appends.
const READING_AGE: Duration = Duration::from_millis(10);
/// Plenty of room: more than a disk can take within [`READING_AGE`].
const ROOMY: u64 = 1 << 30;

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Limits {
    force_sync: bool,
    warning: u64,
    pressure: u64,
    critical: u64,
    stop: u64,
    resume: u64,
    reserve_bytes: u64,
    percent_below_bytes: u64,
    namespaces: HashMap<String, u64>,
    streams: HashMap<String, u64>,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            force_sync: false,
            warning: 70,
            pressure: 85,
            critical: 95,
            stop: 99,
            resume: 97,
            reserve_bytes: 1 << 20,
            percent_below_bytes: 1 << 30,
            namespaces: HashMap::new(),
            streams: HashMap::new(),
        }
    }
}
#[derive(Debug, Default)]
struct State {
    level: u8,
    pending: u64,
    writers: usize,
    charged: HashMap<StreamId, u64>,
    reading: Option<Reading>,
}
/// Size and free bytes of the volume, less everything admitted since.
#[derive(Debug, Clone, Copy)]
struct Reading {
    at: Instant,
    total: u64,
    free: u64,
}
#[derive(Debug)]
pub(crate) struct Capacity {
    limits: Limits,
    state: Mutex<State>,
}
pub(crate) struct Ticket<'a> {
    owner: &'a Capacity,
    stream: &'a StreamId,
    bytes: u64,
}
impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let mut s = self
            .owner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.writers -= 1;
        s.pending -= self.bytes;
        if let Some(n) = s.charged.get_mut(self.stream) {
            *n -= self.bytes;
            if *n == 0 {
                s.charged.remove(self.stream);
            }
        }
    }
}

#[cfg(unix)]
fn space(root: &Path) -> LogResult<(u64, u64)> {
    let fs = rustix::fs::statvfs(root).map_err(std::io::Error::from)?;
    if fs.f_files != 0 && fs.f_favail == 0 {
        return Err(LogError::Capacity("no_inodes"));
    }
    Ok((
        fs.f_blocks.saturating_mul(fs.f_frsize),
        fs.f_bavail.saturating_mul(fs.f_frsize),
    ))
}
#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
fn space(_: &Path) -> LogResult<(u64, u64)> {
    Ok((u64::MAX, u64::MAX))
}

// Scan only explicitly quota-limited scopes. Count logical segment bytes,
// including headers and all partitions, without following directory links.
fn usage(dir: &Path, depth: u8) -> LogResult<u64> {
    let mut total = 0_u64;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        if ty.is_dir() && depth > 0 {
            total = total.saturating_add(usage(&entry.path(), depth - 1)?);
        } else if ty.is_file() && entry.path().extension().is_some_and(|s| s == "seg") {
            total = total.saturating_add(entry.metadata()?.len());
        }
    }
    Ok(total)
}

impl Capacity {
    pub(crate) fn force_sync(&self) -> bool {
        self.limits.force_sync
    }
    pub(crate) fn has_quotas(&self) -> bool {
        !self.limits.namespaces.is_empty() || !self.limits.streams.is_empty()
    }
    pub(crate) fn load() -> LogResult<Self> {
        let limits = match std::env::var("CHASKI_STORAGE_LIMITS") {
            Ok(text) => serde_json::from_str(&text)?,
            Err(std::env::VarError::NotPresent) => Limits::default(),
            Err(_) => {
                return Err(LogError::InvalidArgument(
                    "invalid CHASKI_STORAGE_LIMITS".into(),
                ));
            }
        };
        Self::new(limits)
    }

    fn new(limits: Limits) -> LogResult<Self> {
        let l = &limits;
        if !(l.warning < l.pressure
            && l.pressure < l.critical
            && l.critical < l.stop
            && l.stop <= 100
            && l.resume < l.stop)
        {
            return Err(LogError::InvalidArgument(
                "invalid storage thresholds".into(),
            ));
        }
        Ok(Self {
            limits,
            state: Mutex::default(),
        })
    }

    pub(crate) fn admit<'a>(
        &'a self,
        root: &Path,
        id: &'a StreamId,
        batch: &[LogRecord],
    ) -> LogResult<Ticket<'a>> {
        // Worst case one new segment header, plus frame metadata and both sparse indexes.
        let size = batch.iter().fold(32_u64, |n, r| {
            n.saturating_add(64 + (r.key.len() + r.headers.len() + r.payload.len()) as u64)
        });
        let bytes = size.saturating_add(32 * batch.len() as u64);
        let lock = || {
            self.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let recent = lock().reading.filter(|r| self.still_valid(r));
        let fresh = match recent {
            Some(_) => None,
            // Asking the file system must not hold up other streams.
            None => Some((Instant::now(), space(root)?)),
        };
        let mut s = lock();
        if let Some((at, (total, free))) = fresh {
            s.reading = Some(Reading { at, total, free });
        }
        let Some(mut reading) = s.reading else {
            return Err(LogError::Capacity("disk_reserve"));
        };
        self.check_volume(&mut s, reading.total, reading.free, bytes)?;
        reading.free = reading.free.saturating_sub(bytes);
        s.reading = Some(reading);
        let limits = &self.limits;
        if !limits.namespaces.is_empty() || !limits.streams.is_empty() {
            let ns = root.join(&id.namespace);
            if let Some(max) = limits.namespaces.get(&id.namespace) {
                let reserved: u64 = s
                    .charged
                    .iter()
                    .filter(|(key, _)| key.namespace == id.namespace)
                    .map(|(_, n)| n)
                    .sum();
                if usage(&ns, 2)?.saturating_add(reserved).saturating_add(size) > *max {
                    return Err(LogError::Capacity("namespace_quota"));
                }
            }
            if let Some(max) = limits.streams.get(&format!("{}/{}", id.namespace, id.name))
                && usage(&ns.join(&id.name), 1)?
                    .saturating_add(s.charged.get(id).copied().unwrap_or_default())
                    .saturating_add(size)
                    > *max
            {
                return Err(LogError::Capacity("stream_quota"));
            }
            *s.charged.entry(id.clone()).or_default() += bytes;
        }
        s.writers += 1;
        s.pending += bytes;
        Ok(Ticket {
            owner: self,
            stream: id,
            bytes,
        })
    }

    /// Near any limit, every append looks at the disk again.
    fn still_valid(&self, reading: &Reading) -> bool {
        let limit = self.limits.reserve_bytes.saturating_add(ROOMY);
        reading.free >= limit.max(self.limits.percent_below_bytes)
            && reading.at.elapsed() < READING_AGE
    }

    fn check_volume(&self, s: &mut State, total: u64, free: u64, bytes: u64) -> LogResult<()> {
        let l = &self.limits;
        let available = free.saturating_sub(s.pending);
        // A nearly full large disk still has room, so percentages count only when space is short.
        let used = if available >= l.percent_below_bytes {
            0
        } else {
            total.saturating_sub(available).saturating_mul(100) / total.max(1)
        };
        let level = if used >= l.stop
            || (s.level == 4 && used > l.resume)
            || available <= l.reserve_bytes
        {
            4
        } else if used >= l.critical {
            3
        } else if used >= l.pressure {
            2
        } else {
            u8::from(used >= l.warning)
        };
        if level != s.level {
            tracing::warn!(level, used, available, "storage pressure changed");
            s.level = level;
        }
        if level == 4 || available.saturating_sub(l.reserve_bytes) < bytes {
            return Err(LogError::Capacity("disk_reserve"));
        }
        if (level == 3 && s.writers >= 2) || (level == 2 && s.writers >= 8) {
            return Err(LogError::Capacity("storage_pressure"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pressure_reserve_and_recovery() -> LogResult<()> {
        let gate = Capacity::new(Limits {
            reserve_bytes: 1,
            ..Limits::default()
        })?;
        let mut state = State {
            writers: 8,
            ..State::default()
        };
        assert!(gate.check_volume(&mut state, 1000, 150, 10).is_err());
        state.writers = 2;
        assert!(gate.check_volume(&mut state, 1000, 50, 10).is_err());
        state.writers = 0;
        assert!(gate.check_volume(&mut state, 1000, 5, 1).is_err());
        assert!(gate.check_volume(&mut state, 1000, 15, 1).is_err());
        gate.check_volume(&mut state, 1000, 40, 5)?;
        assert!(gate.check_volume(&mut state, 1000, 40, 40).is_err());
        gate.check_volume(&mut state, 1 << 40, 2 << 30, 1)?;
        assert_eq!(state.level, 0);
        Ok(())
    }
    #[test]
    fn a_reading_serves_others_only_with_plenty_of_room() -> LogResult<()> {
        let gate = Capacity::new(Limits::default())?;
        let at = Instant::now();
        let total = 1 << 40;
        let roomy = Reading {
            at,
            total,
            free: 3 << 30,
        };
        assert!(gate.still_valid(&roomy));
        assert!(!gate.still_valid(&Reading {
            free: ROOMY,
            ..roomy
        }));
        std::thread::sleep(READING_AGE);
        assert!(!gate.still_valid(&roomy));
        Ok(())
    }
    #[test]
    fn quotas_include_pending_and_existing_bytes() -> LogResult<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let a = StreamId::new("team", "a");
        let b = StreamId::new("team", "b");
        for path in ["team/a/p0000", "team/b/p0000"] {
            std::fs::create_dir_all(root.join(path))?;
        }
        let policy = Capacity::new(Limits {
            namespaces: HashMap::from([("team".to_owned(), 200)]),
            streams: HashMap::from([(a.key(), 120)]),
            ..Limits::default()
        })?;
        let records = [LogRecord {
            payload: bytes::Bytes::new(),
            headers: bytes::Bytes::new(),
            key: bytes::Bytes::new(),
            timestamp_ns: 0,
            ttl_ms: 0,
            deliver_at_ns: 0,
        }];
        let ticket = policy.admit(root, &b, &records)?;
        assert!(matches!(
            policy.admit(root, &a, &records),
            Err(LogError::Capacity("namespace_quota"))
        ));
        drop(ticket);
        std::fs::write(root.join("team/a/p0000/1.seg"), [0; 32])?;
        assert!(matches!(
            policy.admit(root, &a, &records),
            Err(LogError::Capacity("stream_quota"))
        ));
        policy.admit(root, &b, &records)?;
        Ok(())
    }
}
