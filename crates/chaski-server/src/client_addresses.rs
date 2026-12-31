//! Names the address of the leader when another member of a quorum cluster refuses a call.
//!
//! Peers reach each other at addresses that clients may not reach, so the operator gives the
//! addresses for clients separately. They are optional: without them an answer stays as it is.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};

use axum::http::{HeaderMap, HeaderValue};
use chaski_core::Broker;
use chaski_log::NodeId;
use tonic::metadata::MetadataValue;
use tonic::{Code, Status};

/// HTTP header, and gRPC metadata of a failed call, with the address of the leader.
pub const LEADER_HEADER: &str = "chaski-leader";

type Addresses = BTreeMap<NodeId, HeaderValue>;

/// Addresses at which clients reach the members of a quorum cluster.
#[derive(Debug)]
pub struct ClientAddresses {
    broker: Arc<Broker>,
    http: RwLock<Addresses>,
    grpc: RwLock<Addresses>,
}

impl ClientAddresses {
    /// Reads `CHASKI_CLUSTER_CLIENT_HTTP` and `CHASKI_CLUSTER_CLIENT_GRPC`, both like
    /// `1=https://host:port,2=...`.
    ///
    /// # Errors
    /// Returns an error if one of them is malformed.
    pub(crate) fn from_env(broker: Arc<Broker>) -> anyhow::Result<Self> {
        let read = |name: &str| parse(name, &std::env::var(name).unwrap_or_default());
        Ok(Self {
            broker,
            http: RwLock::new(read("CHASKI_CLUSTER_CLIENT_HTTP")?),
            grpc: RwLock::new(read("CHASKI_CLUSTER_CLIENT_GRPC")?),
        })
    }

    /// Replaces the addresses, in the form of the two environment variables.
    ///
    /// # Errors
    /// Returns an error, and changes nothing, if one of them is malformed.
    pub fn set(&self, http: &str, grpc: &str) -> anyhow::Result<()> {
        let (http, grpc) = (parse("http", http)?, parse("grpc", grpc)?);
        *self.http.write().unwrap_or_else(PoisonError::into_inner) = http;
        *self.grpc.write().unwrap_or_else(PoisonError::into_inner) = grpc;
        Ok(())
    }

    /// Address of the leader, if another member leads and its address is known.
    fn leader(&self, addresses: &RwLock<Addresses>) -> Option<HeaderValue> {
        let node = self.broker.raft()?;
        let leader = node.leader_hint().filter(|id| *id != node.node_id())?;
        let addresses = addresses.read().unwrap_or_else(PoisonError::into_inner);
        addresses.get(&leader).cloned()
    }

    /// Adds the address to the headers of an HTTP answer with status 503.
    pub(crate) fn name_http(&self, headers: &mut HeaderMap) {
        if let Some(address) = self.leader(&self.http) {
            headers.insert(LEADER_HEADER, address);
        }
    }

    /// Adds the address to the headers of a gRPC call that failed before its first message.
    pub(crate) fn name_grpc(&self, headers: &mut HeaderMap) {
        let refused = headers
            .get(Status::GRPC_STATUS)
            .is_some_and(|code| Code::from_bytes(code.as_bytes()) == Code::Unavailable);
        if refused && let Some(address) = self.leader(&self.grpc) {
            headers.insert(LEADER_HEADER, address);
        }
    }

    /// Adds the address to the error that ends a gRPC stream.
    pub(crate) fn name_status(&self, mut status: Status) -> Status {
        if status.code() == Code::Unavailable
            && let Some(address) = self.leader(&self.grpc)
            && let Ok(address) = MetadataValue::try_from(address.as_bytes())
        {
            status.metadata_mut().insert(LEADER_HEADER, address);
        }
        status
    }
}

fn parse(name: &str, text: &str) -> anyhow::Result<Addresses> {
    let mut addresses = Addresses::new();
    for entry in text.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let parsed = entry.split_once('=').and_then(|(id, url)| {
            let url = reqwest::Url::parse(url.trim()).ok()?;
            // Every caller sees the address, so it must not carry a credential.
            let usable = matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none();
            let id: NodeId = id.trim().parse().ok()?;
            let url = HeaderValue::from_str(url.as_str().trim_end_matches('/')).ok()?;
            usable.then_some((id, url))
        });
        let (id, url) = parsed.ok_or_else(|| {
            anyhow::anyhow!(
                "{name} needs entries like 1=https://host:port, without a user or password"
            )
        })?;
        anyhow::ensure!(
            addresses.insert(id, url).is_none(),
            "{name} lists node {id} twice"
        );
    }
    Ok(addresses)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::parse;

    #[test]
    fn addresses_are_checked_when_the_server_starts() {
        let found = parse("A", " 1=https://one.example:8443/ , 2=http://[::1]:8080,").unwrap();
        assert_eq!(found[&1], "https://one.example:8443");
        assert_eq!(found[&2], "http://[::1]:8080");
        assert!(parse("A", "").unwrap().is_empty());
        for wrong in [
            "one.example:8443",
            "1=one.example",
            "x=http://a:1",
            "1=ftp://a:1",
            "1=http://user:secret@a:1",
            "1=http://a:1,1=http://b:1",
        ] {
            let error = parse("A", wrong).unwrap_err().to_string();
            assert!(!error.contains("secret"), "{error}");
        }
    }
}
