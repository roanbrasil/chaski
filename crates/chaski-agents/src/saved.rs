//! Changes of records that are saved before they are acknowledged.

use std::collections::HashMap;

use chaski_core::{BrokerError, Registry};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{AgentError, AgentResult};

/// Finished records of one kind that stay readable. Each change saves the whole collection.
const KEEP_FINISHED: usize = 1_000;

/// Where a record with two names is saved. No two pairs of names share a key.
pub(crate) fn key(first: &str, second: &str) -> String {
    serde_json::json!([first, second]).to_string()
}

/// Applies `change` to the records and saves them. Nothing changes if `change` or saving fails.
pub(crate) async fn change<T, R: Send>(
    records: &Registry<T>,
    change: impl FnOnce(&mut HashMap<String, T>) -> AgentResult<R> + Send,
) -> AgentResult<R>
where
    T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
{
    let mut refused = None;
    let saved = records
        .change(|records| {
            change(records).map_err(|err| {
                let why = BrokerError::InvalidArgument(err.to_string());
                refused = Some(err);
                why
            })
        })
        .await;
    match refused {
        Some(err) => Err(err),
        None => saved.map_err(AgentError::from),
    }
}

/// Drops the oldest finished records over the limit. `finished` tells when a record finished.
pub(crate) fn forget_finished<T>(
    records: &mut HashMap<String, T>,
    finished: impl Fn(&T) -> Option<i64>,
) {
    let mut done: Vec<(i64, String)> = records
        .iter()
        .filter_map(|(id, record)| Some((finished(record)?, id.clone())))
        .collect();
    done.sort_unstable();
    for (_, id) in done.iter().take(done.len().saturating_sub(KEEP_FINISHED)) {
        records.remove(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_oldest_finished_records_are_forgotten() {
        let mut records: HashMap<String, Option<i64>> = (0..1_002)
            .map(|at| (format!("done-{at}"), Some(at)))
            .collect();
        records.insert("open".to_owned(), None);
        forget_finished(&mut records, |at| *at);
        assert_eq!(records.len(), KEEP_FINISHED + 1);
        assert!(records.contains_key("open") && records.contains_key("done-2"));
        assert!(!records.contains_key("done-1"));
    }
}
