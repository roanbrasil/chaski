//! Persistent, per-node AI Gateway tariffs.
use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
use chaski_gateway_ai::{AiGateway, ModelPricing};
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Mutex;

type Prices = HashMap<String, ModelPricing>;

#[derive(Clone)]
struct Catalog {
    gateway: Arc<AiGateway>,
    path: PathBuf,
    updates: Arc<Mutex<()>>,
}

pub(crate) async fn router(gateway: Arc<AiGateway>, dir: &Path) -> anyhow::Result<Router> {
    let path = dir.join("ai-pricing.json");
    if path.try_exists()? {
        gateway
            .replace_prices(serde_json::from_slice(&std::fs::read(&path)?)?)
            .await;
    }
    Ok(Router::new()
        .route("/admin/v1/ai/pricing", get(list).put(update))
        .with_state(Catalog {
            gateway,
            path,
            updates: Arc::default(),
        }))
}

async fn list(State(state): State<Catalog>) -> Json<Prices> {
    Json(state.gateway.prices().await)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    model: String,
    pricing: serde_json::Value,
}

async fn update(
    State(state): State<Catalog>,
    Json(change): Json<Change>,
) -> Result<Json<Prices>, StatusCode> {
    if change.model.is_empty()
        || change.model.len() > 256
        || change.model.chars().any(char::is_whitespace)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let _guard = state.updates.lock().await;
    let mut prices = state.gateway.prices().await;
    if change.pricing.is_null() {
        prices.remove(&change.model);
        prices.entry("*".to_owned()).or_default();
    } else {
        let price: ModelPricing =
            serde_json::from_value(change.pricing).map_err(|_| StatusCode::BAD_REQUEST)?;
        if price
            .input_per_1m_usd_micros
            .max(price.output_per_1m_usd_micros)
            > 9_007_199_254_740_991
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        prices.insert(change.model, price);
    }
    let tmp = state.path.with_extension("tmp");
    let bytes = serde_json::to_vec(&prices).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    tokio::fs::write(&tmp, bytes)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    tokio::fs::rename(tmp, &state.path)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    state.gateway.replace_prices(prices.clone()).await;
    Ok(Json(prices))
}
