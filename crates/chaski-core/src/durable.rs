//! Durable control-plane registries such as schedules, pipes and webhooks.
//!
//! A [`Registry`] keeps named records in memory and saves every change before it becomes visible.
//! In a cluster a change is one Raft entry with only the records it touches. Every member applies
//! the entries in log order, so a registration survives the loss of the node that accepted it.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chaski_log::snapshot::StoreWriter;
use chaski_log::{LogError, LogResult};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::warn;
use uuid::Uuid;

use crate::broker::{Broker, ControlHandler};
use crate::error::{BrokerError, BrokerResult};

/// Kind prefix of the Raft entries that change a registry.
pub const REGISTRY_KIND: &str = "registry.";
const CLUSTER_PREFIX: &str = "cluster.";
/// Identifiers of applied changes kept so that a proposer finds its own.
const KEEP_APPLIED: usize = 256;

/// Key-value storage that commits before returning.
pub trait RegistryStore: std::fmt::Debug + Send + Sync {
    /// Reads the bytes saved under `key`.
    ///
    /// # Errors
    /// Returns a description of the storage failure.
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String>;

    /// Durably replaces the bytes saved under `key`.
    ///
    /// # Errors
    /// Returns a description of the storage failure.
    fn write(&self, key: &str, value: &[u8]) -> Result<(), String>;

    /// Protects a value that leaves this store, for example in the Raft log.
    ///
    /// # Errors
    /// Returns why the value cannot be protected.
    fn seal(&self, _key: &str, value: &[u8]) -> Result<Vec<u8>, String> {
        Ok(value.to_vec())
    }

    /// Opens what [`Self::seal`] returned on any member.
    ///
    /// # Errors
    /// Returns why the value cannot be opened, for example another encryption key.
    fn unseal(&self, _key: &str, value: Vec<u8>) -> Result<Vec<u8>, String> {
        Ok(value)
    }

    /// Fixes the values under keys that begin with `prefix`, in the form in which they are stored.
    ///
    /// # Errors
    /// Returns a description of the storage failure. The default cannot export.
    fn export(&self, _prefix: &str) -> Result<StoreWriter, String> {
        Err("this store does not support snapshots".to_owned())
    }
}

/// A [`RegistryStore`] with one row for each record, for collections that grow.
pub trait RecordStore: RegistryStore {
    /// Every saved key.
    ///
    /// # Errors
    /// Returns a description of the storage failure.
    fn keys(&self) -> Result<Vec<String>, String>;

    /// Durably removes `keys` in one transaction. Unknown keys are ignored.
    ///
    /// # Errors
    /// Returns a description of the storage failure.
    fn remove(&self, keys: &[String]) -> Result<(), String>;
}

/// Where one registry keeps its records. The default keeps nothing, for tests and embedding.
#[derive(Debug, Clone, Default)]
pub struct Durable(Option<Place>);

#[derive(Debug, Clone)]
struct Place {
    store: Arc<dyn RegistryStore>,
    key: &'static str,
    cluster: Option<Arc<RegistryControl>>,
}

impl Durable {
    /// Saves the registry in `store` under `key`.
    #[must_use]
    pub fn new(store: Arc<dyn RegistryStore>, key: &'static str) -> Self {
        Self(Some(Place {
            store,
            key,
            cluster: None,
        }))
    }

    /// Replicates the registry `key` through `control`.
    #[must_use]
    pub fn replicated(control: Arc<RegistryControl>, key: &'static str) -> Self {
        Self(Some(Place {
            store: Arc::clone(&control.store),
            key,
            cluster: Some(control),
        }))
    }
}

fn load<T: DeserializeOwned + Default>(store: &dyn RegistryStore, key: &str) -> Result<T, String> {
    store.read(key)?.map_or_else(
        || Ok(T::default()),
        |bytes| serde_json::from_slice(&bytes).map_err(|e| e.to_string()),
    )
}

fn save<T: Serialize>(store: &dyn RegistryStore, key: &str, value: &T) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    store.write(key, &bytes)
}

type Records<T> = HashMap<String, T>;

/// Named records that outlive the process, and in a cluster also the node.
pub struct Registry<T> {
    records: Arc<RwLock<Records<T>>>,
    place: Option<Place>,
    changing: tokio::sync::Mutex<()>,
}

impl<T> std::fmt::Debug for Registry<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("place", &self.place)
            .finish_non_exhaustive()
    }
}

impl<T> Default for Registry<T> {
    fn default() -> Self {
        Self {
            records: Arc::default(),
            place: None,
            changing: tokio::sync::Mutex::default(),
        }
    }
}

impl<T> Registry<T>
where
    T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// Restores the records saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if records exist but cannot be read.
    pub fn open(durable: Durable) -> BrokerResult<Self> {
        let Some(place) = durable.0 else {
            return Ok(Self::default());
        };
        let failed = |e| BrokerError::ControlPlane(format!("cannot restore '{}': {e}", place.key));
        let records = Arc::new(RwLock::new(HashMap::new()));
        if let Some(cluster) = &place.cluster {
            cluster.follow(place.key, &records).map_err(failed)?;
        } else {
            *write(&records) = load(place.store.as_ref(), place.key).map_err(failed)?;
        }
        Ok(Self {
            records,
            place: Some(place),
            changing: tokio::sync::Mutex::default(),
        })
    }

    /// Reads the records. Do not block in `read`.
    pub fn read<R>(&self, read: impl FnOnce(&Records<T>) -> R) -> R {
        read(&self.records.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// A copy of one record.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<T> {
        self.read(|records| records.get(id).cloned())
    }

    /// Updates counters in memory only. The next saved change of the record includes them.
    pub fn note(&self, id: &str, update: impl FnOnce(&mut T)) {
        if let Some(record) = write(&self.records).get_mut(id) {
            update(record);
        }
    }

    /// Changes records in memory only, for state that a restart may forget.
    pub fn update<R>(&self, update: impl FnOnce(&mut Records<T>) -> R) -> R {
        update(&mut write(&self.records))
    }

    /// Fails on a member of a cluster that does not lead, so that a caller goes to the leader.
    ///
    /// # Errors
    /// Returns [`LogError::NotLeader`] in that case.
    pub async fn ready_leader(&self) -> BrokerResult<()> {
        match self.place.as_ref().and_then(|place| place.cluster.as_ref()) {
            Some(cluster) => cluster.broker()?.ready_leader().await,
            None => Ok(()),
        }
    }

    /// Replaces all records in memory only, for registries saved by other means.
    pub fn replace(&self, records: HashMap<String, T>) {
        *write(&self.records) = records;
    }

    /// Adds a record in memory only.
    pub fn put(&self, id: String, record: T) {
        write(&self.records).insert(id, record);
    }

    /// Applies `change` to a copy of the records, saves it, and only then makes it visible. An
    /// acknowledged change thus survives a restart, and a failed one is not half applied.
    ///
    /// # Errors
    /// Returns the error of `change`, or a storage error. In a cluster also `NotLeader`,
    /// `NoQuorum`, or [`BrokerError::ControlPlane`] if another change was applied first.
    pub async fn change<R: Send>(
        &self,
        change: impl FnOnce(&mut Records<T>) -> BrokerResult<R> + Send,
    ) -> BrokerResult<R> {
        let _changing = self.changing.lock().await;
        let Some(place) = &self.place else {
            let mut records = write(&self.records);
            let mut next = records.clone();
            let out = change(&mut next)?;
            *records = next;
            return Ok(out);
        };
        let failed = |e| BrokerError::ControlPlane(format!("cannot save '{}': {e}", place.key));
        let Some(cluster) = &place.cluster else {
            let mut records = write(&self.records);
            let mut next = records.clone();
            let out = change(&mut next)?;
            save(place.store.as_ref(), place.key, &next).map_err(failed)?;
            *records = next;
            return Ok(out);
        };
        let broker = cluster.broker()?;
        // Read what earlier leaders acknowledged before deciding.
        broker.ready_leader().await?;
        let (base, before) = cluster
            .with_section(place.key, |section| {
                (section.saved.revision, self.read(Clone::clone))
            })
            .map_err(failed)?;
        let mut next = before.clone();
        let out = change(&mut next)?;
        let entry = Change::between(base, &before, &next).map_err(|e| failed(e.to_string()))?;
        if !entry.is_empty() {
            cluster.propose(&broker, place.key, &entry).await?;
        }
        Ok(out)
    }
}

fn write<T>(records: &RwLock<Records<T>>) -> std::sync::RwLockWriteGuard<'_, Records<T>> {
    records.write().unwrap_or_else(PoisonError::into_inner)
}

/// One replicated change of a registry.
#[derive(Debug, Serialize, Deserialize)]
struct Change {
    id: String,
    /// Revision of the registry that this change was decided on.
    base: u64,
    puts: BTreeMap<String, Value>,
    removes: Vec<String>,
}

impl Change {
    fn between<T: Serialize>(
        base: u64,
        before: &Records<T>,
        next: &Records<T>,
    ) -> serde_json::Result<Self> {
        let mut puts = BTreeMap::new();
        for (id, record) in next {
            let value = serde_json::to_value(record)?;
            let old = before.get(id).map(serde_json::to_value).transpose()?;
            if old.as_ref() != Some(&value) {
                puts.insert(id.clone(), value);
            }
        }
        let removes = before.keys().filter(|id| !next.contains_key(*id));
        Ok(Self {
            id: Uuid::now_v7().to_string(),
            base,
            puts,
            removes: removes.cloned().collect(),
        })
    }

    fn is_empty(&self) -> bool {
        self.puts.is_empty() && self.removes.is_empty()
    }
}

/// The replicated state of one registry as it is stored.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Saved {
    revision: u64,
    records: BTreeMap<String, Value>,
}

/// Brings the memory of one registry up to date.
trait Follower: Send + Sync {
    fn apply(&self, change: &Change) -> serde_json::Result<()>;
}

impl<T: DeserializeOwned + Send + Sync> Follower for RwLock<Records<T>> {
    fn apply(&self, change: &Change) -> serde_json::Result<()> {
        let puts = change
            .puts
            .iter()
            .map(|(id, value)| Ok((id.clone(), T::deserialize(value)?)))
            .collect::<serde_json::Result<Vec<_>>>()?;
        let mut records = write(self);
        for id in &change.removes {
            records.remove(id);
        }
        records.extend(puts);
        drop(records);
        Ok(())
    }
}

#[derive(Default)]
struct Section {
    saved: Saved,
    applied: VecDeque<String>,
    follower: Option<Arc<dyn Follower>>,
}

/// Applies replicated registry changes on one member and proposes new ones.
///
/// Give it to the broker as the handler of [`REGISTRY_KIND`] before the node recovers.
pub struct RegistryControl {
    store: Arc<dyn RegistryStore>,
    broker: OnceLock<Weak<Broker>>,
    /// Held while an entry is saved and loaded, so memory always matches the revision.
    sections: Mutex<HashMap<String, Section>>,
}

impl std::fmt::Debug for RegistryControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistryControl")
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl RegistryControl {
    /// Keeps replicated registries in `store`.
    #[must_use]
    pub fn new(store: Arc<dyn RegistryStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            broker: OnceLock::new(),
            sections: Mutex::default(),
        })
    }

    /// Sends later changes through `broker`.
    pub fn attach(&self, broker: &Arc<Broker>) {
        let _ = self.broker.set(Arc::downgrade(broker));
    }

    fn broker(&self) -> BrokerResult<Arc<Broker>> {
        self.broker
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| BrokerError::ControlPlane("the broker is shutting down".to_owned()))
    }

    fn sections(&self) -> MutexGuard<'_, HashMap<String, Section>> {
        self.sections.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn with_section<R>(
        &self,
        key: &str,
        work: impl FnOnce(&mut Section) -> R,
    ) -> Result<R, String> {
        let mut sections = self.sections();
        if !sections.contains_key(key) {
            let section = Section {
                saved: load(self.store.as_ref(), &format!("{CLUSTER_PREFIX}{key}"))?,
                ..Section::default()
            };
            sections.insert(key.to_owned(), section);
        }
        let section = sections.get_mut(key).ok_or("unknown registry")?;
        Ok(work(section))
    }

    /// Loads the replicated records into `records` and keeps them up to date.
    fn follow<T: DeserializeOwned + Send + Sync + 'static>(
        &self,
        key: &str,
        records: &Arc<RwLock<Records<T>>>,
    ) -> Result<(), String> {
        let old: BTreeMap<String, Value> = load(self.store.as_ref(), key)?;
        self.with_section(key, |section| {
            let left: Vec<_> = old
                .keys()
                .filter(|id| !section.saved.records.contains_key(*id))
                .collect();
            if !left.is_empty() {
                // Another member may hold other records under the same names.
                warn!(registry = key, count = left.len(), "records saved before this registry was replicated are not used, register them again");
            }
            for (id, value) in &section.saved.records {
                let record = T::deserialize(value).map_err(|e| e.to_string())?;
                write(records).insert(id.clone(), record);
            }
            section.follower = Some(Arc::clone(records) as _);
            Ok(())
        })?
    }

    async fn propose(&self, broker: &Broker, key: &str, change: &Change) -> BrokerResult<()> {
        let failed = |e: String| BrokerError::ControlPlane(format!("cannot save '{key}': {e}"));
        let kind = format!("{REGISTRY_KIND}{key}");
        let entry = serde_json::to_vec(change).map_err(|e| failed(e.to_string()))?;
        let body = STANDARD.encode(self.store.seal(&kind, &entry).map_err(failed)?);
        broker.replicate_control(&kind, body).await?;
        let applied = self
            .with_section(key, |section| section.applied.contains(&change.id))
            .map_err(failed)?;
        if applied {
            Ok(())
        } else {
            Err(failed("another change was applied first, try again".into()))
        }
    }
}

#[async_trait::async_trait]
impl ControlHandler for RegistryControl {
    async fn apply(&self, kind: &str, body: &str) -> LogResult<()> {
        let key = kind
            .strip_prefix(REGISTRY_KIND)
            .ok_or_else(|| LogError::Raft(format!("unknown registry entry '{kind}'")))?;
        let entry = STANDARD
            .decode(body)
            .map_err(|e| LogError::Raft(format!("damaged entry for registry '{key}': {e}")))?;
        let entry = self.store.unseal(kind, entry).map_err(LogError::Meta)?;
        let change: Change = serde_json::from_slice(&entry)?;
        self.with_section(key, |section| {
            // Also skips an entry that is delivered again after a restart.
            if section.saved.revision != change.base {
                return Ok(());
            }
            let mut records = section.saved.records.clone();
            for id in &change.removes {
                records.remove(id);
            }
            for (id, value) in &change.puts {
                records.insert(id.clone(), value.clone());
            }
            let saved = Saved {
                revision: change.base + 1,
                records,
            };
            save(
                self.store.as_ref(),
                &format!("{CLUSTER_PREFIX}{key}"),
                &saved,
            )
            .map_err(LogError::Meta)?;
            section.saved = saved;
            if let Some(follower) = &section.follower {
                follower.apply(&change)?;
            }
            section.applied.push_back(change.id);
            if section.applied.len() > KEEP_APPLIED {
                section.applied.pop_front();
            }
            Ok(())
        })
        .map_err(LogError::Meta)?
    }

    fn export(&self) -> LogResult<StoreWriter> {
        // Records from before the registry was replicated have no prefix and stay out.
        self.store.export(CLUSTER_PREFIX).map_err(LogError::Meta)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[derive(Debug, Default)]
    struct Memory(Mutex<HashMap<String, Vec<u8>>>);

    impl RegistryStore for Memory {
        fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
        fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
            self.0.lock().unwrap().insert(key.into(), value.into());
            Ok(())
        }
    }

    fn entry(base: u64, puts: &[(&str, u64)], removes: &[&str]) -> String {
        let change = Change {
            id: format!("{base}-{}", puts.len()),
            base,
            puts: puts
                .iter()
                .map(|(id, n)| ((*id).to_owned(), (*n).into()))
                .collect(),
            removes: removes.iter().map(|id| (*id).to_owned()).collect(),
        };
        STANDARD.encode(serde_json::to_vec(&change).unwrap())
    }

    #[tokio::test]
    async fn entries_apply_once_in_order_and_survive_a_restart() {
        let store = Arc::new(Memory::default());
        let control = RegistryControl::new(store.clone());
        // The log is replayed before the registry exists.
        let kind = "registry.numbers";
        control
            .apply(kind, &entry(0, &[("a", 1), ("b", 2)], &[]))
            .await
            .unwrap();
        let durable = Durable::replicated(Arc::clone(&control), "numbers");
        let registry = Registry::<u64>::open(durable).unwrap();
        assert_eq!(registry.get("b"), Some(2));

        let next = entry(1, &[("a", 3)], &["b"]);
        control.apply(kind, &next).await.unwrap();
        // The same entry again, and one decided on an older revision, change nothing.
        control.apply(kind, &next).await.unwrap();
        control
            .apply(kind, &entry(1, &[("a", 9)], &[]))
            .await
            .unwrap();
        assert_eq!((registry.get("a"), registry.get("b")), (Some(3), None));

        let durable = Durable::replicated(RegistryControl::new(store), "numbers");
        let restarted = Registry::<u64>::open(durable).unwrap();
        assert_eq!(restarted.read(HashMap::len), 1);
        assert_eq!(restarted.get("a"), Some(3));
    }

    #[tokio::test]
    async fn a_local_change_is_saved_before_it_is_visible() {
        let store = Arc::new(Memory::default());
        let open = || Registry::<u64>::open(Durable::new(store.clone(), "numbers")).unwrap();
        let registry = open();
        registry
            .change(|map| Ok(map.insert("a".into(), 1)))
            .await
            .unwrap();
        let refused = registry
            .change(|map| {
                map.clear();
                Err::<(), _>(BrokerError::InvalidArgument("no".into()))
            })
            .await;
        assert!(refused.is_err());
        assert_eq!(registry.get("a"), Some(1));
        assert_eq!(open().get("a"), Some(1));
    }
}
