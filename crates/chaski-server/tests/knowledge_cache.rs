//! Exercise the gateway and the database together over HTTP.
#![allow(clippy::unwrap_used)]
use chaski_server::{ServerConfig, spawn_server};
use serde_json::{Value, json};

async fn start(
    dir: &tempfile::TempDir,
) -> (
    chaski_server::RunningServer,
    tokio::sync::oneshot::Sender<()>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = spawn_server(
        ServerConfig {
            data_dir: dir.path().to_owned(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
        },
        async move {
            let _ = rx.await;
        },
    )
    .await
    .unwrap();
    (server, tx)
}

#[tokio::test]
async fn new_fact_invalidates_both_caches_only_for_its_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let (server, tx) = start(&dir).await;
    let base = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    let query = |ns: &str, temp: f32| {
        http.post(format!("{base}/ai/v1/chat/completions")).header("x-chaski-namespace",ns).json(&json!({"model":"chaski-echo","temperature":temp,"messages":[{"role":"user","content":"nearest hotels"}]}))
    };
    for temp in [0.0, 0.2] {
        let mut ids = Vec::new();
        for ns in ["blue", "green", "blue"] {
            let result = query(ns, temp)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            ids.push(result["id"].as_str().unwrap().to_owned());
        }
        assert_ne!(ids[0], ids[1]);
        assert_eq!(ids[0], ids[2]);
        http.post(format!("{base}/v1/db/nodes"))
            .json(&json!({"namespace":"blue","id":format!("hotel-{temp}"),"content":"New hotel"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        for (i, ns) in ["blue", "green"].iter().enumerate() {
            let result = query(ns, temp)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            assert_eq!(result["id"] == ids[i], i == 1);
        }
    }
    let r = http
        .get(format!("{base}/v1/db/revision?namespace=blue"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(r["committed_revision"], 2);
    tx.send(()).unwrap();
}

#[tokio::test]
async fn committed_revisions_survive_reopen_and_runtime_fences_rotate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("knowledge.redb");
    let open = || chaski_db::ChaskiDb::open(&path, None).unwrap();
    let db = open();
    let initial = db.cache_revision("blue").unwrap();
    let node =
        serde_json::from_value(json!({"id":"a","namespace":"blue","content":"open"})).unwrap();
    db.upsert_node(node).await.unwrap();
    let changed = db.cache_revision("blue").unwrap();
    assert_ne!(initial, changed);
    drop(db);
    let db = open();
    assert_ne!(db.cache_revision("blue").unwrap(), changed);
    assert_eq!(db.committed_revision("blue").unwrap(), 1);
    assert_eq!(db.committed_revision("green").unwrap(), 0);
    assert!(db.delete_node("blue", "a").await.unwrap());
    assert_eq!(db.committed_revision("blue").unwrap(), 2);
}

#[tokio::test]
async fn preview_rechecks_registry_and_contract_on_hits() {
    let dir = tempfile::tempdir().unwrap();
    let (server, tx) = start(&dir).await;
    let base = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    let agents = format!("{base}/admin/v1/agents");
    for (ns, id) in [("blue", "geo"), ("blue", "quality"), ("green", "other")] {
        http.post(&agents)
            .json(&json!({"agent_id":id,"namespace":ns}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let mut body = json!({
        "namespace":"blue","stream_id":"poi-v1","contract_version":"1",
        "intent":"hotel closed","attributes":{"status":"permanent"},
        "subscriptions":(["geo","quality","other"].map(|id|json!({
            "agent_id":id,"interest":"hotel closed","min_similarity":0.8,
            "requires":{"status":"permanent"}
        })))
    });
    let preview = |data: &Value| {
        http.post(format!("{agents}/subscriptions/preview"))
            .json(data)
    };
    let matcher = check_matcher(|| preview(&body)).await;
    for (hit, expected) in [
        (false, json!(["geo", "quality"])),
        (true, json!(["quality"])),
    ] {
        let mut request = preview(&body);
        if hit {
            request = request.header("Chaski-Matcher", matcher.clone());
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.headers()["chaski-matcher"], matcher);
        let out = response
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(out["dry_run"], true);
        assert_eq!(out["cache_hit"], hit);
        assert_eq!(out["candidates"], expected);
        if !hit {
            http.delete(format!("{agents}/blue/geo"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
    }
    body["contract_version"] = json!("2");
    let result = preview(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(result["cache_hit"], false);
    body["subscriptions"][1]["requires"]["status"] = json!("temporary");
    let result = preview(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(result["cache_hit"], false);
    assert_eq!(result["candidates"], json!([]));
    body["namespace"] = json!("");
    assert_eq!(preview(&body).send().await.unwrap().status(), 400);
    let impact = http
        .post(format!("{base}/v1/db/impact"))
        .json(&json!({
            "k":1,"rows":[{"id":"A","rank":1000,"projection":"Hotel A"}],
            "revision":7,"previous_revision":7,
            "change":{"state":"eligible","row":{"id":"B","rank":500,"projection":"Hotel B"}}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(impact, json!({"reason":"enters_ranking","invalidate":true}));
    tx.send(()).unwrap();
}

async fn check_matcher(
    preview: impl Fn() -> reqwest::RequestBuilder,
) -> reqwest::header::HeaderValue {
    let mismatch = preview()
        .header("Chaski-Matcher", "other")
        .send()
        .await
        .unwrap();
    assert_eq!(mismatch.status(), 409);
    let matcher = mismatch.headers()["chaski-matcher"].clone();
    assert_eq!(matcher, "hash-cosine-256-v2");
    assert_eq!(
        preview()
            .header("chaski-matcher", matcher.clone())
            .header("chaski-matcher", "other")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    matcher
}

#[tokio::test]
async fn a_described_query_is_evaluated_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let (server, tx) = start(&dir).await;
    let base = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    for (stars, expected) in [(4, "enters_ranking"), (3, "keep")] {
        let answer = http
            .post(format!("{base}/v1/db/impact/query"))
            .json(&json!({
                "query":{"k":1,"filters":[{"field":"stars","op":"gte","value":4}],"order":[{"field":"m"}],"projection":["name"]},
                "rows":[{"id":"A","properties":{"stars":5,"m":1000,"name":"A"}}],
                "revision":7,"previous_revision":7,
                "change":{"state":"transition","id":"B","before":null,"after":{"stars":stars,"m":500,"name":"B"}}
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(answer["reason"], expected);
        assert_eq!(answer["invalidate"], stars == 4);
    }
    tx.send(()).unwrap();
}

#[tokio::test]
async fn subscriptions_follow_registrations_and_the_meaning_of_negations() {
    let dir = tempfile::tempdir().unwrap();
    let (server, tx) = start(&dir).await;
    let agents = format!("http://{}/admin/v1/agents", server.http_addr);
    let http = reqwest::Client::new();
    let register = |id: &'static str| {
        http.post(&agents)
            .json(&json!({"agent_id":id,"namespace":"blue"}))
            .send()
    };
    let candidates = async |intent: &str, vectors: bool| {
        let mut body = json!({
            "namespace":"blue","stream_id":"payments","contract_version":"1",
            "intent":intent,"attributes":{},
            "subscriptions":[
                {"agent_id":"approved","interest":"payment was approved for order","min_similarity":0.8},
                {"agent_id":"refused","interest":"payment was never approved for order","min_similarity":0.8},
                {"agent_id":"one","interest":"payment was approved for order 1001","min_similarity":0.8}
            ]
        });
        if vectors {
            // A model that sees no difference between the texts.
            let same = json!([1.0, 0.0]);
            body["embeddings"] = json!({"model":"m","revision":"1","query":same,
                "interests":{"approved":same,"refused":same,"one":same}});
        }
        let answer = http
            .post(format!("{agents}/subscriptions/preview"))
            .json(&body);
        let answer = answer.send().await.unwrap().error_for_status().unwrap();
        answer.json::<Value>().await.unwrap()["candidates"].clone()
    };
    for id in ["approved", "refused"] {
        register(id).await.unwrap().error_for_status().unwrap();
    }
    for vectors in [false, true] {
        let first = candidates("payment was approved for order 1001", vectors).await;
        assert_eq!(first, json!(["approved"]));
        let negated = candidates("payment was never approved for order", vectors).await;
        assert_eq!(negated, json!(["refused"]));
    }
    // The cached decision does not hide an agent that registers later.
    register("one").await.unwrap().error_for_status().unwrap();
    for vectors in [false, true] {
        let named = candidates("payment was approved for order 1001", vectors).await;
        assert_eq!(named, json!(["approved", "one"]));
        let other = candidates("payment was approved for order 1002", vectors).await;
        assert_eq!(other, json!(["approved"]));
    }
    tx.send(()).unwrap();
}
