mod explain;
mod fingerprint;
mod mcp;
mod security;
mod shipper;
mod store;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use explain::{explain_with_llm, heuristic, Explanation, LlmConfig};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{json, Value};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use store::{Incoming, LogLine};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tower_http::limit::RequestBodyLimitLayer;

const INDEX_HTML: &str = include_str!("../static/index.html");
const MAX_BATCH: usize = 200;
const MAX_REQUEST_BYTES: usize = 1024 * 1024;
const EXPLAINS_PER_HOUR: u32 = 30;

#[derive(Clone)]
struct AppState {
    db: Arc<Mutex<Connection>>,
    live: broadcast::Sender<LogLine>,
    token: Arc<str>,
    llm: LlmConfig,
    http: reqwest::Client,
    explains: Arc<Mutex<ExplainBudget>>,
}

struct ExplainBudget {
    window_start: Instant,
    count: u32,
}

#[derive(Deserialize)]
struct LogQuery {
    q: Option<String>,
    level: Option<String>,
    host: Option<String>,
    service: Option<String>,
    limit: Option<i64>,
}

#[derive(Deserialize)]
struct SummaryQuery {
    from: Option<String>,
    to: Option<String>,
}

#[derive(Deserialize)]
struct IngestBody {
    timestamp: Option<String>,
    ts: Option<String>,
    host: Option<String>,
    service: Option<String>,
    level: Option<String>,
    message: Option<String>,
    msg: Option<String>,
}

#[derive(Deserialize)]
struct SessionBody {
    token: String,
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args_os().skip(1);
    if args.next().is_some_and(|arg| arg == "shipper") {
        if args.next().is_some() {
            eprintln!(
                "usage: hearthbeat shipper (configured through HEARTH_* environment variables)"
            );
            std::process::exit(2);
        }
        if let Err(err) = shipper::run().await {
            eprintln!("hearthbeat shipper: {err}");
            std::process::exit(1);
        }
        return;
    }

    let bind = std::env::var("HEARTH_BIND").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("HEARTH_PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(9471);
    let data_dir = std::env::var("HEARTH_DATA").unwrap_or_else(|_| "data".into());
    std::fs::create_dir_all(&data_dir).unwrap_or_else(|err| {
        eprintln!("could not create {data_dir}: {err}");
        std::process::exit(1);
    });
    let token = load_token(&data_dir);
    let db_path = format!("{data_dir}/hearth.db");
    let conn = store::open(&db_path).unwrap_or_else(|err| {
        eprintln!("could not open {db_path}: {err}");
        std::process::exit(1);
    });
    store::migrate(&conn).unwrap_or_else(|err| {
        eprintln!("could not migrate database: {err}");
        std::process::exit(1);
    });
    let seeded = store::seed_if_empty(&conn).unwrap_or(false);
    let llm = LlmConfig::from_env();
    let (live, _) = broadcast::channel(512);
    let state = AppState {
        db: Arc::new(Mutex::new(conn)),
        live,
        token: Arc::from(token),
        llm,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(25))
            .build()
            .expect("http client"),
        explains: Arc::new(Mutex::new(ExplainBudget {
            window_start: Instant::now(),
            count: 0,
        })),
    };

    let retention_days = store::retention_days_from_env();
    if retention_days > 0 {
        let db = state.db.clone();
        let sweep_secs = store::retention_sweep_secs_from_env();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(sweep_secs));
            loop {
                ticker.tick().await;
                let cutoff = store::retention_cutoff(retention_days);
                let guard = db.lock().unwrap_or_else(|err| err.into_inner());
                match store::sweep_logs_before(&guard, &cutoff) {
                    Ok(stats) if stats.removed_logs > 0 => {
                        eprintln!(
                            "retention sweep removed {} log rows ({} issue groups remain)",
                            stats.removed_logs, stats.groups
                        );
                    }
                    Ok(_) => {}
                    Err(err) => eprintln!("retention sweep failed: {err}"),
                }
            }
        });
        eprintln!(
            "Log retention keeps non-sample rows with ts >= cutoff for the last {retention_days} days (sweep every {sweep_secs}s). Set HEARTH_RETENTION_DAYS=0 to disable."
        );
    }

    let app = Router::new()
        .route("/", get(index))
        .route("/favicon.ico", get(favicon))
        .route("/api/v1/health", get(health))
        .route("/api/v1/session", post(session))
        .route("/api/v1/logs", get(logs))
        .route("/api/v1/ingest", post(ingest))
        .route("/api/v1/groups", get(groups))
        .route("/api/v1/groups/:fp", get(group_detail))
        .route("/api/v1/groups/:fp/explain", post(explain_group))
        .route("/api/v1/summary", get(summary))
        .route("/api/v1/tail", get(tail))
        .route("/api/v1/sample", post(clear_sample).delete(clear_sample))
        .route("/mcp", post(mcp_http))
        .layer(RequestBodyLimitLayer::new(MAX_REQUEST_BYTES))
        .with_state(state);

    let addr = format!("{bind}:{port}");
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .unwrap_or_else(|err| {
            eprintln!("could not bind {addr}: {err}");
            std::process::exit(1);
        });
    eprintln!("Hearthbeat is listening on http://{addr}");
    eprintln!("MCP endpoint: http://{addr}/mcp");
    if seeded {
        eprintln!("Loaded a sample homelab so the UI is not empty. Clear it from the banner.");
    }
    eprintln!("The UI asks for the token in {data_dir}/token, or HEARTH_TOKEN if you set it.");
    if std::env::var("HEARTH_LLM_BASE_URL").ok().is_some() {
        eprintln!("Explanations will try the configured LLM, then fall back to heuristics.");
    } else {
        eprintln!("No HEARTH_LLM_BASE_URL set. Explanations use local heuristics.");
    }
    axum::serve(listener, app).await.unwrap();
}

fn load_token(data_dir: &str) -> String {
    if let Ok(token) = std::env::var("HEARTH_TOKEN") {
        let token = token.trim().to_string();
        if !token.is_empty() {
            return token;
        }
    }
    let path = format!("{data_dir}/token");
    if let Ok(existing) = std::fs::read_to_string(&path) {
        let existing = existing.trim().to_string();
        if !existing.is_empty() {
            return existing;
        }
    }
    let mut bytes = [0u8; 24];
    getrandom::getrandom(&mut bytes).expect("system random");
    let token = hex::encode(bytes);
    if let Err(err) = std::fs::write(&path, &token) {
        eprintln!("could not write {path}: {err}");
        std::process::exit(1);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    token
}

async fn favicon() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "image/svg+xml")],
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><path fill="#e36a3a" d="M16 2c2 6 8 8 8 15a8 8 0 1 1-16 0c0-3 2-5 3-8 1 3 3 4 5 4 0-4 0-8 0-11z"/></svg>"##,
    )
}

async fn index() -> impl IntoResponse {
    (
        [(
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'",
        )],
        Html(INDEX_HTML),
    )
        .into_response()
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    Json(json!({
        "ok": true,
        "auth": "token",
        "llm": state.llm.enabled(),
        "product": "hearthbeat"
    }))
}

async fn session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SessionBody>,
) -> Response {
    if !write_ok(&headers, false) {
        return status_msg(StatusCode::FORBIDDEN, "cross-site write refused");
    }
    if !security::tokens_match(&state.token, body.token.trim()) {
        return status_msg(StatusCode::UNAUTHORIZED, "token did not match");
    }
    let cookie = format!(
        "hearth_token={}; HttpOnly; SameSite=Strict; Path=/; Max-Age=2592000",
        body.token.trim()
    );
    (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie)]).into_response()
}

async fn logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<LogQuery>,
) -> Response {
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let level = query
        .level
        .as_deref()
        .map(fingerprint::normalize_level)
        .unwrap_or_default();
    let level = if query.level.as_deref().unwrap_or("").is_empty() {
        String::new()
    } else {
        level
    };
    let limit = query.limit.unwrap_or(80).clamp(1, 300);
    let db = lock_db(&state);
    match store::search(
        &db,
        query.q.as_deref().unwrap_or(""),
        &level,
        query.host.as_deref().unwrap_or(""),
        query.service.as_deref().unwrap_or(""),
        limit,
    ) {
        Ok(lines) => Json(json!({ "lines": lines })).into_response(),
        Err(err) => status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

async fn ingest(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let cookie_present = session_cookie(&headers).is_some();
    if !write_ok(&headers, cookie_present) {
        return status_msg(StatusCode::FORBIDDEN, "cross-site write refused");
    }
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return status_msg(StatusCode::BAD_REQUEST, "body must be JSON"),
    };
    let items: Vec<Value> = match parsed {
        Value::Array(items) => items,
        other => vec![other],
    };
    if items.is_empty() {
        return status_msg(StatusCode::BAD_REQUEST, "no log lines in the body");
    }
    if items.len() > MAX_BATCH {
        return status_msg(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("send at most {MAX_BATCH} lines per request"),
        );
    }
    let mut incoming = Vec::with_capacity(items.len());
    for item in items {
        let row: IngestBody = match serde_json::from_value(item) {
            Ok(row) => row,
            Err(_) => return status_msg(StatusCode::BAD_REQUEST, "each line needs JSON fields"),
        };
        incoming.push(Incoming {
            ts: row.timestamp.or(row.ts),
            host: row.host.unwrap_or_else(|| "unknown".into()),
            service: row.service.unwrap_or_else(|| "app".into()),
            level: row.level.unwrap_or_else(|| "info".into()),
            message: row.message.or(row.msg).unwrap_or_default(),
        });
    }
    let stored = {
        let db = lock_db(&state);
        match store::insert_many(&db, &incoming, false) {
            Ok(stored) => stored,
            Err(err) => return status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
        }
    };
    for line in &stored {
        let _ = state.live.send(line.clone());
    }
    Json(json!({ "accepted": stored.len() })).into_response()
}

async fn groups(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let db = lock_db(&state);
    match store::list_groups(&db, 100) {
        Ok(groups) => Json(json!({ "groups": groups })).into_response(),
        Err(err) => status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

async fn group_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(fp): Path<String>,
) -> Response {
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    if !mcp::valid_fingerprint(&fp) {
        return status_msg(StatusCode::BAD_REQUEST, "unknown group id");
    }
    let db = lock_db(&state);
    let group = match store::group_by_fingerprint(&db, &fp) {
        Ok(Some(group)) => group,
        Ok(None) => return status_msg(StatusCode::NOT_FOUND, "no group with that fingerprint"),
        Err(err) => return status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    };
    let samples = match store::samples_for(&db, &fp, 12) {
        Ok(samples) => samples,
        Err(err) => return status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    };
    Json(json!({ "group": group, "samples": samples })).into_response()
}

async fn explain_group(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(fp): Path<String>,
) -> Response {
    let cookie_present = session_cookie(&headers).is_some();
    if !write_ok(&headers, cookie_present) {
        return status_msg(StatusCode::FORBIDDEN, "cross-site write refused");
    }
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    if !mcp::valid_fingerprint(&fp) {
        return status_msg(StatusCode::BAD_REQUEST, "unknown group id");
    }
    if !take_explain_budget(&state) {
        return status_msg(
            StatusCode::TOO_MANY_REQUESTS,
            "explain limit reached for this hour",
        );
    }
    let (group, samples) = {
        let db = lock_db(&state);
        let group = match store::group_by_fingerprint(&db, &fp) {
            Ok(Some(group)) => group,
            Ok(None) => return status_msg(StatusCode::NOT_FOUND, "no group with that fingerprint"),
            Err(err) => return status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
        };
        let samples = match store::samples_for(&db, &fp, 12) {
            Ok(samples) => samples,
            Err(err) => return status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
        };
        (group, samples)
    };
    let explanation = build_explanation(&state, &group, &samples).await;
    let encoded = serde_json::to_string(&explanation).unwrap_or_else(|_| "{}".into());
    {
        let db = lock_db(&state);
        if let Err(err) = store::save_explanation(&db, &fp, &encoded) {
            return status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string());
        }
    }
    Json(explanation).into_response()
}

async fn summary(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SummaryQuery>,
) -> Response {
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let (default_from, default_to) = store::default_window();
    let from = query.from.unwrap_or(default_from);
    let to = query.to.unwrap_or(default_to);
    let db = lock_db(&state);
    match store::summary(&db, &from, &to) {
        Ok(summary) => Json(summary).into_response(),
        Err(err) => status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

async fn tail(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let rx = state.live.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(line) => Some(Ok::<Event, Infallible>(
            Event::default()
                .event("log")
                .json_data(line)
                .unwrap_or_else(|_| Event::default().comment("drop")),
        )),
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn clear_sample(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let cookie_present = session_cookie(&headers).is_some();
    if !write_ok(&headers, cookie_present) {
        return status_msg(StatusCode::FORBIDDEN, "cross-site write refused");
    }
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let db = lock_db(&state);
    match store::clear_sample(&db) {
        Ok(removed) => Json(json!({ "removed": removed })).into_response(),
        Err(err) => status_msg(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

async fn mcp_http(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let cookie_present = session_cookie(&headers).is_some();
    if !write_ok(&headers, cookie_present) {
        return status_msg(StatusCode::FORBIDDEN, "cross-site write refused");
    }
    if let Some(response) = require_auth(&state, &headers) {
        return response;
    }
    let payload: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => {
            return Json(json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": "parse error" }
            }))
            .into_response()
        }
    };
    let id = payload.get("id").cloned().unwrap_or(Value::Null);
    let method = payload
        .get("method")
        .and_then(|value| value.as_str())
        .unwrap_or("");
    if method.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }
    let result = match method {
        "initialize" => mcp::server_info(),
        "ping" => json!({}),
        "tools/list" => mcp::tools(),
        "tools/call" => {
            let params = payload.get("params").cloned().unwrap_or(json!({}));
            let name = params
                .get("name")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            match dispatch_tool(&state, name, &args).await {
                Ok(value) => mcp::tool_result(value, false),
                Err(err) => mcp::tool_result(json!({ "error": err }), true),
            }
        }
        _ => {
            return (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32601, "message": "method not found" }
                })),
            )
                .into_response()
        }
    };
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    }))
    .into_response()
}

async fn dispatch_tool(state: &AppState, name: &str, args: &Value) -> Result<Value, String> {
    if name == "explain_error_group" {
        if !take_explain_budget(state) {
            return Err("explain limit reached for this hour".into());
        }
        let payload = {
            let db = lock_db(state);
            mcp::call_data(&db, name, args)?
        };
        let group = serde_json::from_value(payload["group"].clone())
            .map_err(|_| "group payload was not readable".to_string())?;
        let samples: Vec<LogLine> =
            serde_json::from_value(payload["samples"].clone()).unwrap_or_default();
        let explanation = build_explanation(state, &group, &samples).await;
        return Ok(serde_json::to_value(explanation).map_err(|err| err.to_string())?);
    }
    let db = lock_db(state);
    mcp::call_data(&db, name, args)
}

async fn build_explanation(
    state: &AppState,
    group: &store::ErrorGroup,
    samples: &[LogLine],
) -> Explanation {
    if state.llm.enabled() {
        match explain_with_llm(&state.http, &state.llm, group, samples).await {
            Ok(explanation) => return explanation,
            Err(err) => {
                eprintln!("llm explanation failed, using heuristic: {err}");
            }
        }
    }
    heuristic(group, samples)
}

fn take_explain_budget(state: &AppState) -> bool {
    let mut budget = state.explains.lock().unwrap_or_else(|err| err.into_inner());
    if budget.window_start.elapsed() > Duration::from_secs(3600) {
        budget.window_start = Instant::now();
        budget.count = 0;
    }
    if budget.count >= EXPLAINS_PER_HOUR {
        return false;
    }
    budget.count += 1;
    true
}

fn lock_db(state: &AppState) -> std::sync::MutexGuard<'_, Connection> {
    state.db.lock().unwrap_or_else(|err| err.into_inner())
}

fn require_auth(state: &AppState, headers: &HeaderMap) -> Option<Response> {
    let presented = security::bearer_token(
        headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
    )
    .or_else(|| session_cookie(headers));
    match presented {
        Some(token) if security::tokens_match(&state.token, token) => None,
        _ => Some(status_msg(StatusCode::UNAUTHORIZED, "token required")),
    }
}

fn session_cookie(headers: &HeaderMap) -> Option<&str> {
    security::cookie_value(
        headers
            .get(header::COOKIE)
            .and_then(|value| value.to_str().ok()),
        "hearth_token",
    )
}

fn write_ok(headers: &HeaderMap, cookie_present: bool) -> bool {
    let site = headers
        .get("sec-fetch-site")
        .and_then(|value| value.to_str().ok());
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok());
    security::write_allowed(site, origin, cookie_present)
}

fn status_msg(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}
