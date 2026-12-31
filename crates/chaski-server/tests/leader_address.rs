//! A member that refuses a call names the address of the leader.

#![allow(clippy::unwrap_used)]

use std::time::{Duration, Instant};

use chaski_proto::v1::{
    CloudEventEnvelope, ListStreamsRequest, PublishRequest, SubscribeRequest,
    admin_service_client::AdminServiceClient, broker_service_client::BrokerServiceClient,
};
use chaski_server::{
    ClusterConfig, LEADER_HEADER, RunningServer, ServerConfig, spawn_quorum_server,
};
use serde_json::json;
use tempfile::{TempDir, tempdir};
use tokio::sync::oneshot;
use tonic::{Code, Status};

type Member = (RunningServer, oneshot::Sender<()>, TempDir);

async fn member(id: u64) -> Member {
    let dir = tempdir().unwrap();
    let (stop, stopped) = oneshot::channel();
    let config = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
    };
    let cluster = ClusterConfig {
        node_id: id,
        peers: (1..=3)
            .filter(|p| *p != id)
            .map(|p| (p, String::new()))
            .collect(),
        auto_elect_standalone: false,
        auto_elect: true,
        shared_secret: Some("leader-address-secret-for-this-test".to_owned()),
    };
    let server = spawn_quorum_server(config, cluster, async {
        let _ = stopped.await;
    });
    (server.await.unwrap(), stop, dir)
}

/// The leader and a follower that knows it.
async fn roles(members: &[Member]) -> (usize, usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for (leader, (server, ..)) in members.iter().enumerate() {
            let follower = (leader + 1) % members.len();
            let id = server.raft_node.node_id();
            if server.broker.accepts_writes()
                && members[follower].0.raft_node.leader_hint() == Some(id)
            {
                return (leader, follower);
            }
        }
        assert!(Instant::now() < deadline, "no leader that a follower knows");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn event(id: &str) -> PublishRequest {
    PublishRequest {
        namespace: "default".to_owned(),
        stream: "orders".to_owned(),
        event: Some(CloudEventEnvelope {
            id: id.to_owned(),
            event_type: "order.placed".to_owned(),
            ..Default::default()
        }),
    }
}

/// Address that each kind of refused call names on `server`: over HTTP, then over gRPC.
async fn named(server: &RunningServer) -> (Vec<Option<String>>, Vec<Option<String>>) {
    let http = reqwest::Client::new();
    let url = format!("http://{}", server.http_addr);
    let mut over_http = Vec::new();
    for (path, body) in [
        (
            "/v1/namespaces/default/streams/orders/events",
            json!({"id": "h1", "event_type": "order.placed", "payload": {}}),
        ),
        (
            "/admin/v1/streams",
            json!({"namespace": "default", "name": "more", "partitions": 1, "schemaless": true}),
        ),
        (
            "/subjects/orders/versions",
            json!({"schema": "{}", "schemaType": "JSON"}),
        ),
    ] {
        let answer = http
            .post(format!("{url}{path}"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), 503, "{path}");
        let name = answer.headers().get(LEADER_HEADER);
        over_http.push(name.map(|a| a.to_str().unwrap().to_owned()));
    }

    let named = |status: &Status| {
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        let name = status.metadata().get(LEADER_HEADER);
        name.map(|a| a.to_str().unwrap().to_owned())
    };
    let url = format!("http://{}", server.grpc_addr);
    let mut broker = BrokerServiceClient::connect(url.clone()).await.unwrap();
    let one = broker.publish(event("g1")).await.unwrap_err();
    let events = tokio_stream::iter([event("g2")]);
    let mut replies = broker.publish_stream(events).await.unwrap().into_inner();
    let many = replies.message().await.unwrap_err();
    let subscribed = broker
        .subscribe(SubscribeRequest {
            namespace: "default".to_owned(),
            stream: "orders".to_owned(),
            consumer_group: "workers".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    let mut admin = AdminServiceClient::connect(url).await.unwrap();
    admin
        .list_streams(ListStreamsRequest::default())
        .await
        .unwrap();
    (
        over_http,
        vec![named(&one), named(&many), named(&subscribed)],
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_names_the_leader_when_it_refuses_a_call() {
    let members = [member(1).await, member(2).await, member(3).await];
    for (server, ..) in &members {
        for (id, (peer, ..)) in (1..).zip(&members) {
            if id != server.raft_node.node_id() {
                let url = format!("http://{}", peer.http_addr);
                let transport = server.raft_transport.as_ref().unwrap();
                transport.set_peer(id, &url).await;
            }
        }
    }
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (leader, follower) = roles(&members).await;
        let created = http
            .post(format!("http://{}/admin/v1/streams", members[leader].0.http_addr))
            .json(&json!({"namespace": "default", "name": "orders", "partitions": 1, "schemaless": true}))
            .send()
            .await
            .unwrap()
            .status();
        let known = members[follower]
            .0
            .broker
            .stream_metadata("default", "orders");
        if matches!(created.as_u16(), 201 | 409) && known.is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "no stream: {created}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Without the setting an answer has no such field.
    let (_, follower) = roles(&members).await;
    assert_eq!(
        named(&members[follower].0).await,
        (vec![None; 3], vec![None; 3])
    );

    let list = |address: &dyn Fn(&RunningServer) -> String| {
        let entry = |(id, (server, ..)): (u64, &Member)| format!("{id}={}", address(server));
        (1..).zip(&members).map(entry).collect::<Vec<_>>().join(",")
    };
    let http_list = list(&|s| format!("http://{}", s.http_addr));
    let grpc_list = list(&|s| format!("http://{}", s.grpc_addr));
    for (server, ..) in &members {
        server.client_addresses.set(&http_list, &grpc_list).unwrap();
        assert!(server.client_addresses.set("1=nowhere", "").is_err());
    }
    // Under load the leader can change in between: then look at the new one.
    let mut tries = 0;
    let leader = loop {
        let (leader, follower) = roles(&members).await;
        let found = named(&members[follower].0).await;
        let (http, grpc) = (members[leader].0.http_addr, members[leader].0.grpc_addr);
        let expected = (
            vec![Some(format!("http://{http}")); 3],
            vec![Some(format!("http://{grpc}")); 3],
        );
        if found == expected {
            break leader;
        }
        tries += 1;
        assert!(tries < 5, "{found:?} instead of {expected:?}");
    };

    // The address works, and an answer that is no refusal names nobody.
    let url = format!("http://{}", members[leader].0.grpc_addr);
    let mut broker = BrokerServiceClient::connect(url).await.unwrap();
    let stored = broker.publish(event("g1")).await.unwrap();
    assert!(stored.metadata().get(LEADER_HEADER).is_none());
    let (_, follower) = roles(&members).await;
    let read = reqwest::get(format!(
        "http://{}/v1/namespaces/default/streams/orders/events",
        members[follower].0.http_addr
    ));
    let read = read.await.unwrap();
    assert!(read.status() == 200 && read.headers().get(LEADER_HEADER).is_none());

    for (server, stop, _dir) in members {
        stop.send(()).unwrap();
        server.handle.await.unwrap().unwrap();
    }
}
