//! Persistent AI Gateway tariffs. A cluster replicates them; a standalone broker keeps a file.
use axum::{
    Json, Router,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse as _, Response},
    routing::get,
};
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
    /// `None` in a cluster.
    path: Option<PathBuf>,
    updates: Arc<Mutex<()>>,
}

pub(crate) fn router(
    gateway: Arc<AiGateway>,
    dir: &Path,
    replicated: bool,
) -> anyhow::Result<Router> {
    let path = (!replicated).then(|| dir.join("ai-pricing.json"));
    if let Some(path) = &path
        && path.try_exists()?
    {
        gateway.replace_prices(serde_json::from_slice(&std::fs::read(path)?)?);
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
    Json(state.gateway.prices())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    model: String,
    /// `null` removes the price. The field has no default, so leaving it out is an error.
    #[serde(deserialize_with = "Option::deserialize")]
    pricing: Option<ModelPricing>,
}

async fn update(
    State(state): State<Catalog>,
    change: Result<Json<Change>, JsonRejection>,
) -> Result<Json<Prices>, Response> {
    let Json(change) = change.map_err(|rejection| match rejection {
        JsonRejection::JsonDataError(e) => (StatusCode::BAD_REQUEST, e.body_text()).into_response(),
        other => other.into_response(),
    })?;
    save(&state, change).await?;
    Ok(list(State(state)).await)
}

async fn save(state: &Catalog, change: Change) -> Result<(), Response> {
    let invalid = || StatusCode::BAD_REQUEST.into_response();
    if change.model.is_empty()
        || change.model.len() > 256
        || change.model.chars().any(char::is_whitespace)
    {
        return Err(invalid());
    }
    let price = change.pricing;
    if price.is_some_and(|price| {
        price
            .input_per_1m_usd_micros
            .max(price.output_per_1m_usd_micros)
            > 9_007_199_254_740_991
    }) {
        return Err(invalid());
    }
    let Some(path) = &state.path else {
        let saved = state.gateway.change_price(change.model, price).await;
        return saved.map_err(|e| crate::http::HttpError(e).into_response());
    };
    let _guard = state.updates.lock().await;
    let mut prices = state.gateway.prices();
    if let Some(price) = price {
        prices.insert(change.model, price);
    } else {
        prices.remove(&change.model);
        prices.entry("*".to_owned()).or_default();
    }
    let failed = || StatusCode::INTERNAL_SERVER_ERROR.into_response();
    let tmp = path.with_extension("tmp");
    let bytes = serde_json::to_vec(&prices).map_err(|_| failed())?;
    tokio::fs::write(&tmp, bytes).await.map_err(|_| failed())?;
    tokio::fs::rename(tmp, path).await.map_err(|_| failed())?;
    state.gateway.replace_prices(prices);
    Ok(())
}
