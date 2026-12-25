//! Export of a stream as newline-delimited JSON, one page at a time.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use chaski_core::{Broker, BrokerError, EventScan};
use chaski_proto::v1::Delivery;
use futures::stream;

/// Sends the events of `scan`, `limit` at most, each as the text that `line` gives it.
///
/// Events keep the log order of their partition. A read error cuts the connection, so the client
/// sees a failed download and not a short file.
pub(crate) fn export(
    broker: Arc<Broker>,
    scan: EventScan,
    limit: Option<usize>,
    line: fn(Delivery) -> Option<String>,
) -> Response {
    let left = limit.map_or(usize::MAX, |l| l.max(1));
    let pages = stream::try_unfold(
        (broker, scan, left),
        move |(broker, mut scan, left)| async move {
            if left == 0 {
                return Ok::<_, BrokerError>(None);
            }
            let Some(page) = scan.next_page(&broker, left).await? else {
                return Ok(None);
            };
            let left = left - page.len();
            let mut text = String::new();
            for record in page.into_iter().filter_map(line) {
                text.push_str(&record);
                text.push('\n');
            }
            Ok(Some((Bytes::from(text), (broker, scan, left))))
        },
    );
    (
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        Body::from_stream(pages),
    )
        .into_response()
}
