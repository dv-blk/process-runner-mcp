use std::convert::Infallible;

use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderValue, StatusCode, header},
    response::{
        Html, IntoResponse, Json, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use serde::Deserialize;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use crate::logs::LogStream;
use crate::state::AppState;

/// Build the axum router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index_handler))
        .route("/api/processes", get(list_processes_handler))
        .route("/api/processes/{name}/logs", get(get_logs_handler))
        .route(
            "/api/processes/{name}/logs/stream",
            get(stream_logs_handler),
        )
        .route("/api/processes/{name}/stop", post(stop_process_handler))
        .with_state(state)
}

/// Serve the embedded HTML log viewer.
async fn index_handler() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

/// List all processes as JSON.
async fn list_processes_handler(State(state): State<AppState>) -> impl IntoResponse {
    let mut pm = state.process_manager.lock().await;
    let processes = pm.list().await;
    Json(processes)
}

#[derive(Deserialize)]
pub struct LogsQuery {
    pub lines: Option<usize>,
    pub stream: Option<String>,
}

/// Get recent logs for a process.
/// First checks in-memory ring buffer; falls back to DB for foreign processes.
async fn get_logs_handler(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(query): Query<LogsQuery>,
) -> impl IntoResponse {
    let lines = query.lines.unwrap_or(100);
    let stream_filter = match query.stream.as_deref() {
        Some("stdout") => Some(LogStream::Stdout),
        Some("stderr") => Some(LogStream::Stderr),
        _ => None,
    };

    // Try in-memory ring buffer first (for processes this instance owns)
    {
        let store = state.log_store.lock().await;
        if let Some(proc_logs) = store.get(&name) {
            let log_lines = proc_logs.read_last(lines, stream_filter);
            if !log_lines.is_empty() {
                let result: Vec<_> = log_lines.into_iter().cloned().collect();
                return Json(serde_json::json!({
                    "process": name,
                    "lines": result,
                }))
                .into_response();
            }
        }
    }

    // Fall back to DB (for foreign processes or empty ring buffers)
    match state.db.read_last_logs(&name, lines, stream_filter) {
        Ok(db_lines) if !db_lines.is_empty() => {
            let result: Vec<_> = db_lines
                .iter()
                .map(|l| {
                    serde_json::json!({
                        "timestamp": l.timestamp.to_rfc3339(),
                        "stream": l.stream,
                        "text": l.text,
                    })
                })
                .collect();
            Json(serde_json::json!({
                "process": name,
                "lines": result,
            }))
            .into_response()
        }
        _ => {
            // Check if the process exists at all (in DB)
            let exists = state.db.get_process(&name).ok().flatten().is_some();
            if exists {
                Json(serde_json::json!({
                    "process": name,
                    "lines": [],
                }))
                .into_response()
            } else {
                (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({"error": format!("Process '{}' not found", name)})),
                )
                    .into_response()
            }
        }
    }
}

/// SSE stream of live logs for a process.
async fn stream_logs_handler(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    let store = state.log_store.lock().await;
    let receiver = match store.get(&name) {
        Some(proc_logs) => proc_logs.subscribe(),
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": format!("Process '{}' not found", name)})),
            )
                .into_response();
        }
    };
    drop(store);

    let stream = BroadcastStream::new(receiver).filter_map(|result| match result {
        Ok(line) => {
            let data = serde_json::to_string(&line).unwrap_or_default();
            Some(Ok::<_, Infallible>(Event::default().data(data)))
        }
        Err(_) => None,
    });

    let mut response = Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response();

    // Allow CORS for browser access
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );

    response
}

/// Stop a process via HTTP.
async fn stop_process_handler(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    let mut pm = state.process_manager.lock().await;
    match pm.stop(&name).await {
        Ok(info) => Json(serde_json::json!({"ok": true, "process": info})).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// Start the HTTP server as a background task.
pub async fn start_http_server(state: AppState) -> anyhow::Result<()> {
    let port = state.http_port;
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
    tracing::info!("HTTP log viewer available at http://127.0.0.1:{}", port);

    axum::serve(listener, app).await?;
    Ok(())
}
