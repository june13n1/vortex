use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use tower_http::cors::{AllowOrigin, CorsLayer};
use vortex_core::{DownloadTask, EventBusError, Package, TaskId};

use crate::dto::{
    AddTaskRequest, AnalyzeUrlsRequest, HealthResponse, LinkAnalysisItem, SpeedLimitPayload,
};
use crate::{ApiError, ApiState};

/// Origins allowed to make cross-origin requests: the Tauri webview on every platform,
/// plus the Vite dev server in debug builds.
fn allowed_origins() -> Vec<HeaderValue> {
    let mut origins = vec![
        HeaderValue::from_static("tauri://localhost"),
        HeaderValue::from_static("http://tauri.localhost"),
        HeaderValue::from_static("https://tauri.localhost"),
    ];
    if cfg!(debug_assertions) {
        origins.push(HeaderValue::from_static("http://localhost:1420"));
        origins.push(HeaderValue::from_static("http://127.0.0.1:1420"));
    }
    origins
}

/// Returns `true` when the `Host` header names a loopback address (any port).
///
/// Rejecting other hosts blocks DNS-rebinding attacks, where a hostile domain is
/// re-resolved to 127.0.0.1 so the browser treats requests to the daemon as same-origin.
pub(crate) fn is_loopback_host(host: &str) -> bool {
    let name = if let Some(rest) = host.strip_prefix('[') {
        // IPv6 literal: "[::1]" or "[::1]:17890"
        match rest.split_once(']') {
            Some((inner, _)) => return inner == "::1",
            None => return false,
        }
    } else {
        host.split(':').next().unwrap_or("")
    };
    name == "127.0.0.1" || name.eq_ignore_ascii_case("localhost")
}

fn token_from_query(query: &str) -> Option<&str> {
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix("token="))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn require_auth(
    State(state): State<ApiState>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .is_some_and(is_loopback_host);
    if !host_ok {
        return Err(ApiError::Forbidden("host not allowed".to_string()));
    }

    if req.uri().path() == "/api/health" {
        return Ok(next.run(req).await);
    }

    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .or_else(|| req.uri().query().and_then(token_from_query));

    match presented {
        Some(token) if constant_time_eq(token.as_bytes(), state.auth_token.as_bytes()) => {
            Ok(next.run(req).await)
        }
        _ => Err(ApiError::Unauthorized(
            "missing or invalid API token".to_string(),
        )),
    }
}

/// Builds the Axum router exposing Vortex REST endpoints and `/ws/events` WebSocket stream.
///
/// Every route except `GET /api/health` requires the [`ApiState::auth_token`], requests must
/// carry a loopback `Host` header, and CORS is limited to the desktop webview origins.
pub fn build_router(state: ApiState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(allowed_origins()))
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE])
        .allow_headers([header::CONTENT_TYPE, header::AUTHORIZATION]);

    Router::new()
        .route("/api/health", get(health))
        .route("/api/tasks", get(list_tasks).post(add_task))
        .route("/api/tasks/{id}/pause", post(pause_task))
        .route("/api/tasks/{id}/resume", post(resume_task))
        .route("/api/tasks/{id}", delete(delete_task))
        .route("/api/packages", get(list_packages))
        .route("/api/linkgrabber/analyze", post(analyze_urls))
        .route(
            "/api/settings/speed-limit",
            get(get_speed_limit).put(set_speed_limit),
        )
        .route("/ws/events", get(ws_events))
        // Last layer is outermost: CORS answers preflight OPTIONS before auth runs.
        .layer(middleware::from_fn_with_state(state.clone(), require_auth))
        .layer(cors)
        .with_state(state)
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    })
}

async fn list_tasks(State(state): State<ApiState>) -> Result<Json<Vec<DownloadTask>>, ApiError> {
    let tasks = state.service.list_tasks().await?;
    Ok(Json(tasks))
}

async fn add_task(
    State(state): State<ApiState>,
    Json(req): Json<AddTaskRequest>,
) -> Result<(StatusCode, Json<DownloadTask>), ApiError> {
    let task = state.service.add_task(req).await?;
    Ok((StatusCode::CREATED, Json(task)))
}

async fn pause_task(
    State(state): State<ApiState>,
    Path(id): Path<TaskId>,
) -> Result<StatusCode, ApiError> {
    state.service.pause_task(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn resume_task(
    State(state): State<ApiState>,
    Path(id): Path<TaskId>,
) -> Result<StatusCode, ApiError> {
    state.service.resume_task(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_task(
    State(state): State<ApiState>,
    Path(id): Path<TaskId>,
) -> Result<StatusCode, ApiError> {
    state.service.delete_task(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_packages(State(state): State<ApiState>) -> Result<Json<Vec<Package>>, ApiError> {
    let packages = state.service.list_packages().await?;
    Ok(Json(packages))
}

async fn analyze_urls(
    State(state): State<ApiState>,
    Json(req): Json<AnalyzeUrlsRequest>,
) -> Result<Json<Vec<LinkAnalysisItem>>, ApiError> {
    let items = state.service.analyze_urls(req.urls).await?;
    Ok(Json(items))
}

async fn get_speed_limit(
    State(state): State<ApiState>,
) -> Result<Json<SpeedLimitPayload>, ApiError> {
    let bytes_per_sec = state.service.get_global_speed_limit().await?;
    Ok(Json(SpeedLimitPayload { bytes_per_sec }))
}

async fn set_speed_limit(
    State(state): State<ApiState>,
    Json(payload): Json<SpeedLimitPayload>,
) -> Result<Json<SpeedLimitPayload>, ApiError> {
    state
        .service
        .set_global_speed_limit(payload.bytes_per_sec)
        .await?;
    Ok(Json(payload))
}

async fn ws_events(ws: WebSocketUpgrade, State(state): State<ApiState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_socket(socket, state))
}

async fn handle_ws_socket(mut socket: WebSocket, state: ApiState) {
    let mut subscription = match state.event_bus.subscribe().await {
        Ok(sub) => sub,
        Err(err) => {
            tracing::warn!(error = %err, "failed to subscribe to event bus for websocket client");
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: 1011,
                    reason: "event bus unavailable".into(),
                })))
                .await;
            return;
        }
    };

    loop {
        tokio::select! {
            event_res = subscription.recv() => {
                match event_res {
                    Ok(event) => {
                        match serde_json::to_string(&event) {
                            Ok(json) => {
                                if socket.send(Message::Text(json.into())).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                tracing::error!(error = %err, "failed to serialize domain event");
                            }
                        }
                    }
                    Err(EventBusError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "websocket event subscriber lagged behind");
                        continue;
                    }
                    Err(EventBusError::Closed) => {
                        let _ = socket.send(Message::Close(None)).await;
                        break;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "websocket event subscription terminated");
                        let _ = socket.send(Message::Close(None)).await;
                        break;
                    }
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        tracing::debug!(error = %err, "websocket client receive error");
                        break;
                    }
                }
            }
        }
    }
}
