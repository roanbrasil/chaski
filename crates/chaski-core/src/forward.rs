//! Rules that store new events in another stream for each event of a source stream.
//!
//! A rule reads the log of its source stream, so it sees every event, whoever published it. A
//! consumer group keeps its position. The new events have fixed IDs: when an event is read again,
//! the broker recognizes them and stores them once.

use std::sync::{Arc, OnceLock};

use chaski_log::StreamId;
use chaski_proto::v1::CloudEventEnvelope;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::broker::Broker;
use crate::durable::{Durable, Registry};
use crate::error::{BrokerError, BrokerResult};
use crate::runner::{self, Failure, Pass, Source, Worker};

/// How a rule gets on.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Progress {
    /// Events with a result that the target can never accept. They are in the dead letters of the
    /// source.
    #[serde(default)]
    pub rejected_count: u64,
    /// Events that retention removed before the rule read them, or that it cannot read.
    #[serde(default)]
    pub missed_count: u64,
    /// Why the rule is waiting to try an event again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// `false` for a rule of a version that did not keep a position. It starts with new events.
    #[serde(default)]
    pub has_position: bool,
}

/// A saved rule.
pub(crate) trait Rule: Clone + Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Begins the name of the consumer group and the IDs of the results.
    const KIND: &'static str;

    fn id(&self) -> &str;
    fn namespace(&self) -> &str;
    fn source_stream(&self) -> &str;
    fn target_stream(&self) -> &str;

    /// The events to store for `event`. They are the same each time, with the same IDs.
    fn results(&self, event: CloudEventEnvelope) -> Vec<CloudEventEnvelope>;

    /// Counts `events` of the source that had `results` new ones.
    fn count(&mut self, events: u64, results: u64);

    fn progress(&mut self) -> &mut Progress;

    /// Consumer group of the rule, and the start of the IDs of its results.
    fn name(&self) -> String {
        format!("{}:{}", Self::KIND, self.id())
    }

    fn source(&self) -> Source {
        Source {
            stream: StreamId::new(self.namespace(), self.source_stream()),
            group: self.name(),
        }
    }

    /// Whether `event` came out of this rule before, also by way of other rules.
    fn made(&self, event: &CloudEventEnvelope) -> bool {
        event.id.contains(&format!("{}:", self.name()))
    }
}

/// Checks the names of the two streams of a rule.
pub(crate) fn check_streams(source: &str, target: &str) -> BrokerResult<()> {
    if source.trim().is_empty() || target.trim().is_empty() {
        return Err(BrokerError::InvalidArgument(
            "the source stream and the target stream must not be empty".to_owned(),
        ));
    }
    if source == target {
        return Err(BrokerError::InvalidArgument(
            "the source stream and the target stream must differ".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn matches_event_type(filter: Option<&str>, actual: &str) -> bool {
    filter.is_none_or(|pattern| match pattern.strip_suffix('*') {
        Some(prefix) => actual.starts_with(prefix),
        None => actual == pattern,
    })
}

/// The rules of one kind.
pub(crate) struct Rules<R> {
    broker: Arc<Broker>,
    saved: Registry<R>,
    created: Arc<Notify>,
}

impl<R: Rule> Rules<R> {
    pub(crate) fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            saved: Registry::default(),
            created: Arc::default(),
        }
    }

    pub(crate) fn broker(&self) -> &Arc<Broker> {
        &self.broker
    }

    /// Restores the rules saved in `durable` and keeps it up to date.
    pub(crate) fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.saved = Registry::open(durable)?;
        Ok(self)
    }

    /// Starts the work, until the rules are dropped. Call it once.
    pub(crate) fn start(self: &Arc<Self>) {
        runner::supervise(
            self,
            Arc::clone(&self.created),
            |all| all.saved.read(|rules| rules.keys().cloned().collect()),
            |all, id| Forwarder {
                all,
                id,
                rule: OnceLock::new(),
            },
        );
    }

    /// Saves a rule. It works on the events stored from now on.
    pub(crate) async fn create(&self, mut rule: R) -> BrokerResult<R> {
        check_streams(rule.source_stream(), rule.target_stream())?;
        self.broker.ready_leader().await?;
        rule.progress().has_position = true;
        // A rule that replaces one of the same source goes on where that one stopped.
        let source = rule.source();
        let goes_on = self.saved.get(rule.id()).is_some_and(|mut old| {
            old.progress().has_position && old.source().stream == source.stream
        });
        if !goes_on {
            self.broker.start_at_end(&source).await?;
        }
        self.saved
            .change(|rules| Ok(rules.insert(rule.id().to_owned(), rule.clone())))
            .await?;
        self.created.notify_one();
        Ok(rule)
    }

    /// The rules of `namespace`, or all of them, in the order of their IDs.
    pub(crate) fn list(&self, namespace: Option<&str>) -> Vec<R> {
        let mut out: Vec<R> = self.saved.read(|rules| {
            rules
                .values()
                .filter(|rule| namespace.is_none_or(|ns| rule.namespace() == ns))
                .cloned()
                .collect()
        });
        out.sort_by(|a, b| a.id().cmp(b.id()));
        out
    }

    /// Deletes a rule. Returns whether it existed.
    pub(crate) async fn delete(&self, id: &str) -> BrokerResult<bool> {
        self.saved
            .change(|rules| Ok(rules.remove(id).is_some()))
            .await
    }
}

/// One pass of a rule.
struct Forwarder<R> {
    all: Arc<Rules<R>>,
    id: String,
    /// The rule of this pass. A new rule counts from the next one.
    rule: OnceLock<R>,
}

impl<R: Rule> Forwarder<R> {
    /// Stores the rest of the results of an event after one of them was refused for good.
    async fn store_others(
        &self,
        rule: &R,
        mut rest: Vec<CloudEventEnvelope>,
    ) -> Result<u64, BrokerError> {
        let mut new = 0;
        while !rest.is_empty() {
            let stored = self
                .broker()
                .publish_batch(rule.namespace(), rule.target_stream(), rest.clone())
                .await;
            new += stored.confirmed.iter().filter(|c| !c.deduplicated).count() as u64;
            match stored.error.map(Failure::from) {
                None => break,
                Some(Failure::Later(err)) => return Err(err),
                Some(Failure::Never(_)) => {
                    rest.drain(..=stored.confirmed.len().min(rest.len() - 1));
                }
            }
        }
        Ok(new)
    }
}

#[async_trait::async_trait]
impl<R: Rule> Worker for Forwarder<R> {
    fn broker(&self) -> &Arc<Broker> {
        &self.all.broker
    }

    async fn source(&self) -> BrokerResult<Option<Source>> {
        let rules = &self.all.saved;
        let Some(mut rule) = rules.get(&self.id) else {
            return Ok(None);
        };
        let source = rule.source();
        if !rule.progress().has_position && self.broker().accepts_writes() {
            self.broker().start_at_end(&source).await?;
            rules
                .change(|rules| {
                    if let Some(rule) = rules.get_mut(&self.id) {
                        rule.progress().has_position = true;
                    }
                    Ok(())
                })
                .await?;
        }
        let _ = self.rule.set(rule);
        Ok(Some(source))
    }

    async fn work(
        &self,
        _partition: u32,
        events: Vec<(u64, CloudEventEnvelope)>,
    ) -> Result<(), (usize, Failure)> {
        let Some(rule) = self.rule.get() else {
            return Ok(());
        };
        // The place of the event that each result belongs to.
        let (mut places, mut results) = (Vec::new(), Vec::new());
        for (place, (_, event)) in events.into_iter().enumerate() {
            for result in rule.results(event) {
                places.push(place);
                results.push(result);
            }
        }
        let Some(first) = places.first() else {
            return Ok(());
        };
        let (ns, target) = (rule.namespace(), rule.target_stream());
        if let Err(err) = self.broker().ensure_stream(ns, target).await {
            return Err((*first, err.into()));
        }
        // Only an event with several results needs them once more after a failure.
        let several = places.windows(2).any(|pair| pair[0] == pair[1]);
        let again = several.then(|| results.clone());
        let stored = self.broker().publish_batch(ns, target, results).await;
        let (mut new, mut sources, mut last) = (0, 0, None);
        for (outcome, place) in stored.confirmed.iter().zip(&places) {
            if !outcome.deduplicated {
                new += 1;
                sources += u64::from(last != Some(place));
                last = Some(place);
            }
        }
        let failed = stored.error.map(|err| {
            let at = stored.confirmed.len().min(places.len() - 1);
            (at, places[at], Failure::from(err))
        });
        let failed = match (failed, again) {
            (Some((at, place, Failure::Never(why))), Some(mut again)) => {
                let end = places.partition_point(|p| *p <= place);
                again.truncate(end);
                match self.store_others(rule, again.split_off(at + 1)).await {
                    Ok(others) => {
                        new += others;
                        sources += u64::from(others > 0 && last != Some(&place));
                        Some((place, Failure::Never(why)))
                    }
                    Err(err) => Some((place, Failure::Later(err))),
                }
            }
            (failed, _) => failed.map(|(_, place, failure)| (place, failure)),
        };
        if new > 0 {
            self.all
                .saved
                .note(&self.id, |rule| rule.count(sources, new));
        }
        failed.map_or(Ok(()), Err)
    }

    fn finished(&self, pass: Result<&Pass, &BrokerError>) {
        let (rejected, missed, failed) = match pass {
            Ok(pass) => (pass.rejected, pass.missed, pass.failed.clone()),
            Err(err) => (0, 0, Some(err.to_string())),
        };
        let known = self
            .all
            .saved
            .get(&self.id)
            .and_then(|mut rule| rule.progress().last_error.take());
        if rejected == 0 && missed == 0 && failed == known {
            return;
        }
        self.all.saved.note(&self.id, |rule| {
            let progress = rule.progress();
            progress.rejected_count = progress.rejected_count.saturating_add(rejected);
            progress.missed_count = progress.missed_count.saturating_add(missed);
            progress.last_error = failed;
        });
    }
}
