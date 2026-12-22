//! Embedded Web Console SPA served directly from the single `chaski-server` binary.

use axum::Router;
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect};
use axum::routing::get;

const INDEX_HTML: &str = include_str!("../../../web/dist/index.html");
const LOGO_JPG: &[u8] = include_bytes!("../../../assets/logo.jpg");

/// Builds the router serving the embedded Chaski Web Console at `/ui` (and `/` redirect).
pub fn build_ui_router() -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::temporary("/ui") }))
        .route("/ui", get(index_html))
        .route("/ui/", get(index_html))
        .route("/ui/logo.jpg", get(logo_jpg))
}

async fn index_html() -> impl IntoResponse {
    (
        [
            (
                "content-security-policy",
                "frame-ancestors 'none'; base-uri 'none'; object-src 'none'",
            ),
            ("x-frame-options", "DENY"),
            ("x-content-type-options", "nosniff"),
            ("referrer-policy", "no-referrer"),
            ("cache-control", "no-store"),
        ],
        Html(INDEX_HTML),
    )
}

async fn logo_jpg() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "image/jpeg")],
        LOGO_JPG,
    )
}
