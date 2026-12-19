//! Optional local HTTP JSON sidecar mode (`--http 127.0.0.1:8787`) for external apps and AI agents.

use crate::dax::FilterSpec;
use crate::engine::{RouterEngine, SingleQuerySpec};
use anyhow::Result;
use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::net::SocketAddr;

pub fn build_router(engine: RouterEngine) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/discover", post(http_discover))
        .route("/v1/peek", post(http_peek))
        .route("/v1/query", post(http_query))
        .route("/v1/explain", post(http_explain))
        .route("/v1/spotlight", post(http_spotlight))
        .route("/v1/ontology/search", post(http_ont_search))
        .route("/v1/ontology/resolve", post(http_ont_resolve))
        .route("/v1/ontology/lineage", post(http_ont_lineage))
        .route("/v1/ontology/draft", post(http_ont_draft))
        .with_state(engine)
}

pub async fn serve_http(engine: RouterEngine, bind_addr: &str) -> Result<()> {
    let addr: SocketAddr = bind_addr.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    eprintln!("fabric-semantic-router HTTP sidecar listening on http://{addr}");
    axum::serve(listener, build_router(engine)).await?;
    Ok(())
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true, "service": "fabric-semantic-router", "version": env!("CARGO_PKG_VERSION") }))
}

fn err_resp(e: anyhow::Error) -> (StatusCode, Json<Value>) {
    (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e.to_string() })))
}

fn scoped_engine(eng: &RouterEngine, headers: &HeaderMap) -> RouterEngine {
    if let Some(raw) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        let trimmed = raw.trim();
        if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
            let tok = trimmed[7..].trim();
            if !tok.is_empty() {
                return eng.with_bearer_token(tok);
            }
        }
    }
    eng.clone()
}

async fn http_discover(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    eng.discover_filtered(
        body["query"].as_str(),
        body["workspace"].as_str(),
        body["model"].as_str(),
        body["refresh"].as_bool().unwrap_or(false),
    )
    .await
    .map(Json)
    .map_err(err_resp)
}

async fn http_peek(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let model = body["model"].as_str().unwrap_or("");
    let table = body["table"].as_str().unwrap_or("");
    let column = body["column"].as_str().unwrap_or("");
    let limit = body["limit"].as_u64().unwrap_or(50) as usize;
    eng.peek(model, table, column, body["search"].as_str(), limit)
        .await
        .map(Json)
        .map_err(err_resp)
}

async fn http_query(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let specs: Vec<SingleQuerySpec> = if let Some(arr) = body.get("queries") {
        serde_json::from_value(arr.clone()).map_err(|e| err_resp(e.into()))?
    } else {
        vec![serde_json::from_value(body).map_err(|e| err_resp(e.into()))?]
    };
    eng.query_batch(specs).await.map(Json).map_err(err_resp)
}

async fn http_explain(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let model = body["model"].as_str().unwrap_or("");
    let measure = body["measure"].as_str().unwrap_or("");
    let filters: Vec<FilterSpec> = body
        .get("filters")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| err_resp(e.into()))?
        .unwrap_or_default();
    let compare: Vec<FilterSpec> = body
        .get("compare_filters")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| err_resp(e.into()))?
        .unwrap_or_default();
    let top_k = body["top_k"].as_u64().unwrap_or(5) as usize;
    eng.explain(model, measure, filters, compare, body["decompose_by"].as_str(), top_k)
        .await
        .map(Json)
        .map_err(err_resp)
}

async fn http_spotlight(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let model = body["model"].as_str().unwrap_or("");
    eng.export_spotlight(model).await.map(Json).map_err(err_resp)
}

async fn http_ont_search(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let q = body["query"].as_str().unwrap_or("");
    let limit = body["limit"].as_u64().unwrap_or(20) as usize;
    eng.ontology_search(q, body["kind"].as_str(), limit)
        .await
        .map(Json)
        .map_err(err_resp)
}

async fn http_ont_resolve(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let term = body["term"].as_str().unwrap_or("");
    eng.ontology_resolve(term, body["kind"].as_str())
        .await
        .map(Json)
        .map_err(err_resp)
}

async fn http_ont_lineage(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    let id_or_name = body["id_or_name"]
        .as_str()
        .or_else(|| body["name"].as_str())
        .unwrap_or("");
    eng.ontology_lineage(id_or_name)
        .await
        .map(Json)
        .map_err(err_resp)
}

async fn http_ont_draft(
    State(eng): State<RouterEngine>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let eng = scoped_engine(&eng, &headers);
    eng.draft_ontology(body["refresh"].as_bool().unwrap_or(false))
        .await
        .map(Json)
        .map_err(err_resp)
}
