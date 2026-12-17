//! Sequential gRPC round-trip benchmark. Run against an isolated broker.
use bytes::Bytes;
use chaski_client::ChaskiClient;
use chaski_proto::v1::StartPosition;
use std::{
    error::Error,
    time::{Duration, Instant},
};
use tokio::time::timeout;

fn report(label: &str, samples: &mut [u128]) {
    samples.sort_unstable();
    let p = |n: usize| samples[(samples.len() * n).div_ceil(100) - 1];
    println!(
        "{label}_us p50={} p95={} p99={} max={}",
        p(50),
        p(95),
        p(99),
        p(100)
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let endpoint = args
        .next()
        .unwrap_or_else(|| "http://127.0.0.1:50051".into());
    let count: usize = args.next().unwrap_or_else(|| "1000".into()).parse()?;
    let bytes: usize = args.next().unwrap_or_else(|| "1024".into()).parse()?;
    if !(1..=1_000_000).contains(&count) || !(8..=1_048_576).contains(&bytes) {
        return Err("expected 1..1000000 messages of 8..1048576 bytes".into());
    }
    let mut client = ChaskiClient::connect(endpoint).await?;
    let stream = format!(
        "bench-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    );
    client.create_stream("default", &stream, 1, true).await?;
    let mut sub = client
        .subscribe("default", &stream, "bench", StartPosition::Earliest)
        .await?;
    let (mut publish, mut receive, mut ack) = (Vec::new(), Vec::new(), Vec::new());
    let mut start = Instant::now();
    for i in 0..count + 50 {
        let mut data = vec![42u8; bytes];
        data[..8].copy_from_slice(&u64::try_from(i)?.to_le_bytes());
        let data = Bytes::from(data);
        if i == 50 {
            start = Instant::now();
        }
        let sent = Instant::now();
        let receipt = timeout(
            Duration::from_secs(10),
            client.publish_payload("default", &stream, "bench", "key", data.clone()),
        )
        .await??;
        let published = sent.elapsed();
        let item = timeout(Duration::from_secs(10), sub.message())
            .await??
            .ok_or("subscription closed")?;
        let received = sent.elapsed();
        if item.sequence != receipt.sequence || item.event.ok_or("missing event")?.payload != data {
            return Err("unexpected sequence or payload".into());
        }
        let ack_start = Instant::now();
        if !timeout(
            Duration::from_secs(10),
            client.ack("default", &stream, "bench", item.delivery_id),
        )
        .await??
        {
            return Err("ACK rejected".into());
        }
        if i >= 50 {
            publish.push(published.as_micros());
            receive.push(received.as_micros());
            ack.push(ack_start.elapsed().as_micros());
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "stream={stream} n={count} bytes={bytes} warmup=50 fsync=interval sequential_msg_s={:.2}",
        f64::from(u32::try_from(count)?) / elapsed
    );
    report("publish", &mut publish);
    report("publish_to_receive", &mut receive);
    report("ack", &mut ack);
    Ok(())
}
