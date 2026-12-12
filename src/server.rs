use crate::app::{Monitor, Snapshot};
use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;

pub type Shared = Arc<Monitor>;

const DASHBOARD_HTML: &str = include_str!("dashboard.html");

#[derive(Deserialize)]
struct HistoryQuery {
    seconds: Option<f64>,
    step: Option<f64>,
}

#[derive(Deserialize)]
struct RequestsQuery {
    limit: Option<usize>,
}

pub fn router(mon: Shared) -> Router {
    Router::new()
        .route("/", get(dashboard))
        .route("/api/now", get(api_now))
        .route("/api/history", get(api_history))
        .route("/api/requests", get(api_requests))
        .route("/api/stream", get(api_stream))
        .route("/metrics", get(own_metrics))
        .route("/health", get(health))
        .with_state(mon)
}

async fn dashboard() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        DASHBOARD_HTML,
    )
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({"status": "ok"}))
}

async fn api_now(State(mon): State<Shared>) -> impl IntoResponse {
    Json(mon.snapshot())
}

async fn api_history(
    State(mon): State<Shared>,
    Query(q): Query<HistoryQuery>,
) -> Response {
    let seconds = q.seconds.unwrap_or(600.0).clamp(1.0, 30.0 * 86400.0);
    let step = q.step.unwrap_or(5.0).max(0.5);
    match mon.store.history(seconds, step) {
        Ok(points) => Json(serde_json::json!({
            "seconds": seconds, "step": step, "points": points
        }))
        .into_response(),
        Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

async fn api_requests(
    State(mon): State<Shared>,
    Query(q): Query<RequestsQuery>,
) -> Response {
    let limit = q.limit.unwrap_or(50).clamp(1, 1000);
    match mon.store.requests(limit) {
        Ok(reqs) => Json(serde_json::json!({ "requests": reqs })).into_response(),
        Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

async fn api_stream(State(mon): State<Shared>) -> Response {
    let stream = futures_util::stream::unfold(mon, |mon| async move {
        tokio::time::sleep(Duration::from_secs_f64(mon.cfg.poll_period_s)).await;
        let snap = mon.snapshot();
        let payload = serde_json::to_string(&snap).unwrap_or_else(|_| "{}".into());
        let chunk = format!("event: now\ndata: {payload}\n\n");
        Some((
            Ok::<_, std::convert::Infallible>(bytes::Bytes::from(chunk)),
            mon,
        ))
    });
    let body = axum::body::Body::from_stream(stream);
    (
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

async fn own_metrics(State(mon): State<Shared>) -> Response {
    let snap: Snapshot = mon.snapshot();
    let mut out = String::new();
    let mut push = |help: &str, kind: &str, name: &str, value: Option<f64>| {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
        out.push_str(&format!("{name} {}\n", num(value)));
    };
    push(
        "Live aggregate decode rate from TensorFold.",
        "gauge",
        "tfmon_decode_tokens_per_second",
        snap.live.decode_tps,
    );
    push(
        "Decode rate from counter deltas over the window.",
        "gauge",
        "tfmon_decode_tokens_per_second_window",
        snap.derived.win_tps,
    );
    push(
        "Decode rounds per second over the window.",
        "gauge",
        "tfmon_decode_rounds_per_second",
        snap.derived.rounds_s,
    );
    push(
        "Generated tokens per decode round.",
        "gauge",
        "tfmon_tokens_per_round",
        snap.derived.tok_round,
    );
    push(
        "Speculative draft acceptance ratio.",
        "gauge",
        "tfmon_mtp_acceptance",
        snap.derived.acceptance,
    );
    push(
        "Requests in prefill or decode.",
        "gauge",
        "tfmon_requests_running",
        snap.running,
    );
    push(
        "Queued requests.",
        "gauge",
        "tfmon_requests_waiting",
        snap.waiting,
    );
    push(
        "Monitor scrape health.",
        "gauge",
        "tfmon_up",
        Some(if snap.error.is_some() { 0.0 } else { 1.0 }),
    );
    for (pool, ratio) in &snap.kv {
        out.push_str(&format!(
            "tfmon_kv_cache_usage_ratio{{pool=\"{pool}\"}} {}\n",
            num(Some(*ratio))
        ));
    }
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        out,
    )
        .into_response()
}

fn num(v: Option<f64>) -> String {
    match v {
        Some(x) if x.is_finite() => format!("{x}"),
        _ => "NaN".to_string(),
    }
}

fn error_response(code: StatusCode, msg: &str) -> Response {
    (code, Json(serde_json::json!({ "error": msg }))).into_response()
}
