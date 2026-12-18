use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use tower_http::cors::CorsLayer;
use vortex_core::{DownloadTask, EventBusError, Package, TaskId};

use crate::dto::{
    AddTaskRequest, AnalyzeUrlsRequest, HealthResponse, LinkAnalysisItem, SpeedLimitPayload,
};
use crate::{ApiError, ApiState};

/// Builds the Axum router exposing Vortex REST endpoints and `/ws/events` WebSocket stream.
pub fn build_router(state: ApiState) -> Router {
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
        .layer(CorsLayer::permissive())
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
