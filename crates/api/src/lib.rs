//! Local HTTP/WebSocket/RPC transport layer exposing Vortex daemon capabilities.

pub mod dto;
pub mod routes;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use thiserror::Error;
use tokio::net::TcpListener;
use url::Url;
use vortex_core::{CoreError, DownloadTask, EventBus, Package, PluginError, StorageError, TaskId};

pub use dto::{
    AddTaskRequest, AnalyzeUrlsRequest, ApiErrorResponse, HealthResponse, LinkAnalysisItem,
    SpeedLimitPayload,
};
pub use routes::build_router;

/// Crate-specific errors for local API server configuration, service calls, and transport.
#[derive(Debug, Error)]
pub enum ApiError {
    #[error(transparent)]
    Core(#[from] CoreError),

    #[error("API transport error: {0}")]
    Transport(String),

    #[error("resource not found: {0}")]
    NotFound(String),

    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("unauthorized: {0}")]
    Unauthorized(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    #[error("internal API error: {0}")]
    Internal(String),
}

impl ApiError {
    fn status_code(&self) -> StatusCode {
        match self {
            ApiError::NotFound(_) => StatusCode::NOT_FOUND,
            ApiError::BadRequest(_) => StatusCode::BAD_REQUEST,
            ApiError::Conflict(_) => StatusCode::CONFLICT,
            ApiError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            ApiError::Forbidden(_) => StatusCode::FORBIDDEN,
            ApiError::Transport(_) | ApiError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
            ApiError::Core(core_err) => match core_err {
                CoreError::Storage(StorageError::NotFound(_))
                | CoreError::Plugin(PluginError::NotFound(_)) => StatusCode::NOT_FOUND,
                CoreError::Storage(StorageError::Conflict(_))
                | CoreError::InvalidStateTransition { .. } => StatusCode::CONFLICT,
                CoreError::InvalidUrl(_) | CoreError::Plugin(PluginError::UnsupportedUrl(_)) => {
                    StatusCode::BAD_REQUEST
                }
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            },
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status_code();
        let body = ApiErrorResponse {
            error: self.to_string(),
            code: status.as_u16(),
        };
        (status, Json(body)).into_response()
    }
}

/// Application service contract backing the HTTP/WebSocket API routes.
#[async_trait]
pub trait ApiService: Send + Sync {
    async fn list_tasks(&self) -> Result<Vec<DownloadTask>, ApiError>;
    async fn add_task(&self, req: AddTaskRequest) -> Result<DownloadTask, ApiError>;
    async fn pause_task(&self, id: TaskId) -> Result<(), ApiError>;
    async fn resume_task(&self, id: TaskId) -> Result<(), ApiError>;
    async fn delete_task(&self, id: TaskId) -> Result<(), ApiError>;
    async fn list_packages(&self) -> Result<Vec<Package>, ApiError>;
    async fn analyze_urls(&self, urls: Vec<Url>) -> Result<Vec<LinkAnalysisItem>, ApiError>;
    async fn get_global_speed_limit(&self) -> Result<Option<u64>, ApiError>;
    async fn set_global_speed_limit(&self, bytes_per_sec: Option<u64>) -> Result<(), ApiError>;
}

/// Shared router state injected into Axum handlers.
#[derive(Clone)]
pub struct ApiState {
    pub service: Arc<dyn ApiService>,
    pub event_bus: Arc<dyn EventBus>,
    /// Secret every request except `GET /api/health` must present, either as
    /// `Authorization: Bearer <token>` or (for browser WebSockets, which cannot set
    /// headers) as the `token` query parameter.
    pub auth_token: Arc<str>,
}

/// Generates a fresh random API token (two UUID v4 values, 244 bits from the OS CSPRNG).
pub fn generate_api_token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// Binds to `addr` and serves the API router until `shutdown` resolves.
pub async fn serve(
    addr: SocketAddr,
    state: ApiState,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ApiError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|err| ApiError::Transport(format!("failed to bind {addr}: {err}")))?;
    serve_with_listener(listener, state, shutdown).await
}

/// Serves the API router using an already-bound [`TcpListener`] until `shutdown` resolves.
pub async fn serve_with_listener(
    listener: TcpListener,
    state: ApiState,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ApiError> {
    let router = build_router(state);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|err| ApiError::Transport(format!("API server error: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;
    use tokio::sync::{broadcast, oneshot};
    use uuid::Uuid;
    use vortex_core::{
        DomainEvent, EventBusError, EventSubscription, PluginResult, ResolvedFile, TaskState,
    };

    struct BroadcastEventBus {
        tx: broadcast::Sender<DomainEvent>,
    }

    impl BroadcastEventBus {
        fn new(capacity: usize) -> Self {
            let (tx, _) = broadcast::channel(capacity);
            Self { tx }
        }
    }

    struct BroadcastSubscription {
        rx: broadcast::Receiver<DomainEvent>,
    }

    #[async_trait]
    impl EventSubscription for BroadcastSubscription {
        async fn recv(&mut self) -> Result<DomainEvent, EventBusError> {
            match self.rx.recv().await {
                Ok(event) => Ok(event),
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    Err(EventBusError::Lagged(skipped))
                }
                Err(broadcast::error::RecvError::Closed) => Err(EventBusError::Closed),
            }
        }
    }

    #[async_trait]
    impl EventBus for BroadcastEventBus {
        async fn publish(&self, event: DomainEvent) -> Result<(), EventBusError> {
            let _ = self.tx.send(event);
            Ok(())
        }

        async fn subscribe(&self) -> Result<Box<dyn EventSubscription>, EventBusError> {
            Ok(Box::new(BroadcastSubscription {
                rx: self.tx.subscribe(),
            }))
        }
    }

    #[derive(Default)]
    struct MockStore {
        tasks: Vec<DownloadTask>,
        packages: Vec<Package>,
        speed_limit: Option<u64>,
    }

    struct MockApiService {
        store: Mutex<MockStore>,
    }

    impl MockApiService {
        fn new() -> Self {
            let pkg = Package {
                id: Uuid::new_v4(),
                name: "Test Package".to_string(),
                destination_dir: PathBuf::from("/downloads"),
                task_ids: vec![],
                auto_extract: true,
                extract_password: None,
                comment: None,
                created_at: serde_json::from_str("\"2026-01-01T00:00:00Z\"").unwrap(),
                updated_at: serde_json::from_str("\"2026-01-01T00:00:00Z\"").unwrap(),
            };
            Self {
                store: Mutex::new(MockStore {
                    tasks: vec![],
                    packages: vec![pkg],
                    speed_limit: Some(1_048_576),
                }),
            }
        }
    }

    #[async_trait]
    impl ApiService for MockApiService {
        async fn list_tasks(&self) -> Result<Vec<DownloadTask>, ApiError> {
            let guard = self.store.lock().unwrap();
            Ok(guard.tasks.clone())
        }

        async fn add_task(&self, req: AddTaskRequest) -> Result<DownloadTask, ApiError> {
            let file_name = req.file_name.unwrap_or_else(|| "download.bin".to_string());
            let task = DownloadTask {
                id: Uuid::new_v4(),
                package_id: req.package_id,
                source_url: req.url.clone(),
                resolved_url: Some(req.url),
                file_name,
                destination_dir: req
                    .destination_dir
                    .unwrap_or_else(|| PathBuf::from("/downloads")),
                total_bytes: Some(1024),
                downloaded_bytes: 0,
                state: TaskState::Queued,
                chunks: vec![],
                headers: req.headers,
                checksum: None,
                priority: req.priority.unwrap_or(0),
                max_retries: 3,
                retry_count: 0,
                plugin_id: None,
                created_at: serde_json::from_str("\"2026-01-01T00:00:00Z\"").unwrap(),
                updated_at: serde_json::from_str("\"2026-01-01T00:00:00Z\"").unwrap(),
            };
            let mut guard = self.store.lock().unwrap();
            guard.tasks.push(task.clone());
            Ok(task)
        }

        async fn pause_task(&self, id: TaskId) -> Result<(), ApiError> {
            let mut guard = self.store.lock().unwrap();
            let task = guard
                .tasks
                .iter_mut()
                .find(|t| t.id == id)
                .ok_or_else(|| ApiError::NotFound(format!("task {id} not found")))?;
            task.state = TaskState::Paused;
            Ok(())
        }

        async fn resume_task(&self, id: TaskId) -> Result<(), ApiError> {
            let mut guard = self.store.lock().unwrap();
            let task = guard
                .tasks
                .iter_mut()
                .find(|t| t.id == id)
                .ok_or_else(|| ApiError::NotFound(format!("task {id} not found")))?;
            task.state = TaskState::Downloading;
            Ok(())
        }

        async fn delete_task(&self, id: TaskId) -> Result<(), ApiError> {
            let mut guard = self.store.lock().unwrap();
            let prev_len = guard.tasks.len();
            guard.tasks.retain(|t| t.id != id);
            if guard.tasks.len() == prev_len {
                return Err(ApiError::NotFound(format!("task {id} not found")));
            }
            Ok(())
        }

        async fn list_packages(&self) -> Result<Vec<Package>, ApiError> {
            let guard = self.store.lock().unwrap();
            Ok(guard.packages.clone())
        }

        async fn analyze_urls(&self, urls: Vec<Url>) -> Result<Vec<LinkAnalysisItem>, ApiError> {
            Ok(urls
                .into_iter()
                .map(|url| LinkAnalysisItem {
                    plugin_id: Some("direct-http".to_string()),
                    result: PluginResult::DirectDownload(ResolvedFile {
                        direct_url: url.clone(),
                        file_name: Some("file.zip".to_string()),
                        file_size: Some(42),
                        headers: HashMap::new(),
                        checksum: None,
                        resumable: true,
                        max_connections: Some(4),
                    }),
                    url,
                })
                .collect())
        }

        async fn get_global_speed_limit(&self) -> Result<Option<u64>, ApiError> {
            let guard = self.store.lock().unwrap();
            Ok(guard.speed_limit)
        }

        async fn set_global_speed_limit(&self, bytes_per_sec: Option<u64>) -> Result<(), ApiError> {
            let mut guard = self.store.lock().unwrap();
            guard.speed_limit = bytes_per_sec;
            Ok(())
        }
    }

    const TEST_TOKEN: &str = "test-token-0123456789abcdef";

    fn authed_client() -> reqwest::Client {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_str(&format!("Bearer {TEST_TOKEN}")).unwrap(),
        );
        reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .unwrap()
    }

    async fn raw_status(addr: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await.unwrap();
        status_line
    }

    #[tokio::test]
    async fn rejects_missing_token_foreign_host_and_foreign_origin() {
        let bus = Arc::new(BroadcastEventBus::new(16));
        let (addr, shutdown_tx, handle) = spawn_test_server(bus).await;
        let base = format!("http://{addr}");
        let anon = reqwest::Client::new();

        // No token → 401, and the request never reaches the service.
        let resp = anon.get(format!("{base}/api/tasks")).send().await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
        let resp = anon
            .post(format!("{base}/api/tasks"))
            .json(&serde_json::json!({ "url": "https://example.com/x.bat" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

        // Wrong token → 401.
        let resp = anon
            .get(format!("{base}/api/tasks"))
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

        // WebSocket without token → 401 instead of an upgrade.
        let ws_status = raw_status(
            addr,
            &format!(
                "GET /ws/events HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\n\
                 Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                 Sec-WebSocket-Version: 13\r\n\r\n"
            ),
        )
        .await;
        assert!(ws_status.starts_with("HTTP/1.1 401"), "got: {ws_status}");

        // DNS rebinding: valid token but non-loopback Host → 403.
        let rebind_status = raw_status(
            addr,
            &format!(
                "GET /api/tasks HTTP/1.1\r\nHost: evil.example:{}\r\n\
                 Authorization: Bearer {TEST_TOKEN}\r\nConnection: close\r\n\r\n",
                addr.port()
            ),
        )
        .await;
        assert!(rebind_status.starts_with("HTTP/1.1 403"), "got: {rebind_status}");

        // A web page origin gets no CORS grant, so the browser blocks it.
        let resp = anon
            .request(reqwest::Method::OPTIONS, format!("{base}/api/tasks"))
            .header("Origin", "https://evil.example")
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "content-type")
            .send()
            .await
            .unwrap();
        assert!(resp.headers().get("access-control-allow-origin").is_none());

        // The desktop webview origin is granted.
        let resp = anon
            .request(reqwest::Method::OPTIONS, format!("{base}/api/tasks"))
            .header("Origin", "http://tauri.localhost")
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "content-type,authorization")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("http://tauri.localhost")
        );

        let _ = shutdown_tx.send(());
        handle.await.unwrap();
    }

    #[test]
    fn loopback_host_check() {
        assert!(routes_host_ok("127.0.0.1:17890"));
        assert!(routes_host_ok("localhost"));
        assert!(routes_host_ok("LOCALHOST:1"));
        assert!(routes_host_ok("[::1]:17890"));
        assert!(routes_host_ok("[::1]"));
        assert!(!routes_host_ok("evil.example:17890"));
        assert!(!routes_host_ok("127.0.0.1.evil.example"));
        assert!(!routes_host_ok("localhost.evil.example:80"));
        assert!(!routes_host_ok("[::2]:17890"));
        assert!(!routes_host_ok(""));
    }

    fn routes_host_ok(host: &str) -> bool {
        crate::routes::is_loopback_host(host)
    }

    async fn spawn_test_server(
        event_bus: Arc<dyn EventBus>,
    ) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = ApiState {
            service: Arc::new(MockApiService::new()),
            event_bus,
            auth_token: Arc::from(TEST_TOKEN),
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            serve_with_listener(listener, state, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });
        (addr, shutdown_tx, handle)
    }

    async fn ws_connect(addr: SocketAddr, path: &str) -> BufReader<TcpStream> {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET {path} HTTP/1.1\r\n\
             Host: {addr}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             \r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();

        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await.unwrap();
        assert!(
            status_line.starts_with("HTTP/1.1 101"),
            "expected 101 Switching Protocols, got: {status_line}"
        );
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        reader
    }

    async fn ws_read_text_frame(reader: &mut BufReader<TcpStream>) -> String {
        let mut header = [0u8; 2];
        reader.read_exact(&mut header).await.unwrap();
        let opcode = header[0] & 0x0F;
        assert_eq!(opcode, 0x1, "expected text frame, got opcode {opcode}");
        assert_eq!(header[1] & 0x80, 0, "server frames must not be masked");

        let len = match header[1] & 0x7F {
            126 => {
                let mut buf = [0u8; 2];
                reader.read_exact(&mut buf).await.unwrap();
                u16::from_be_bytes(buf) as usize
            }
            127 => {
                let mut buf = [0u8; 8];
                reader.read_exact(&mut buf).await.unwrap();
                u64::from_be_bytes(buf) as usize
            }
            n => n as usize,
        };

        let mut payload = vec![0u8; len];
        reader.read_exact(&mut payload).await.unwrap();
        String::from_utf8(payload).unwrap()
    }

    #[tokio::test]
    async fn rest_endpoints_and_cors_work_end_to_end() {
        let bus = Arc::new(BroadcastEventBus::new(16));
        let (addr, shutdown_tx, handle) = spawn_test_server(bus).await;
        let base = format!("http://{addr}");
        let client = authed_client();

        // Health is reachable without a token; CORS echoes only the webview origin.
        let health_resp = reqwest::Client::new()
            .get(format!("{base}/api/health"))
            .header("Origin", "tauri://localhost")
            .send()
            .await
            .unwrap();
        assert_eq!(health_resp.status(), reqwest::StatusCode::OK);
        assert_eq!(
            health_resp
                .headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("tauri://localhost")
        );
        let health: HealthResponse = health_resp.json().await.unwrap();
        assert_eq!(health.status, "ok");

        // Add task
        let add_req = AddTaskRequest {
            url: Url::parse("https://example.com/archive.7z").unwrap(),
            destination_dir: None,
            file_name: Some("archive.7z".to_string()),
            package_id: None,
            headers: HashMap::new(),
            priority: Some(5),
        };
        let created: DownloadTask = client
            .post(format!("{base}/api/tasks"))
            .json(&add_req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(created.file_name, "archive.7z");
        assert_eq!(created.state, TaskState::Queued);

        // List tasks
        let tasks: Vec<DownloadTask> = client
            .get(format!("{base}/api/tasks"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, created.id);

        // Pause and resume task
        let pause_status = client
            .post(format!("{base}/api/tasks/{}/pause", created.id))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(pause_status, reqwest::StatusCode::NO_CONTENT);

        let resume_status = client
            .post(format!("{base}/api/tasks/{}/resume", created.id))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(resume_status, reqwest::StatusCode::NO_CONTENT);

        let tasks_after: Vec<DownloadTask> = client
            .get(format!("{base}/api/tasks"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(tasks_after[0].state, TaskState::Downloading);

        // Delete task
        let del_status = client
            .delete(format!("{base}/api/tasks/{}", created.id))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(del_status, reqwest::StatusCode::NO_CONTENT);

        // Missing task returns structured 404
        let missing_resp = client
            .post(format!("{base}/api/tasks/{}/pause", Uuid::new_v4()))
            .send()
            .await
            .unwrap();
        assert_eq!(missing_resp.status(), reqwest::StatusCode::NOT_FOUND);
        let err_body: ApiErrorResponse = missing_resp.json().await.unwrap();
        assert_eq!(err_body.code, 404);

        // Packages
        let packages: Vec<Package> = client
            .get(format!("{base}/api/packages"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(packages.len(), 1);
        assert_eq!(packages[0].name, "Test Package");

        // Linkgrabber analyze
        let analyze_resp: Vec<LinkAnalysisItem> = client
            .post(format!("{base}/api/linkgrabber/analyze"))
            .json(&AnalyzeUrlsRequest {
                urls: vec![Url::parse("https://example.com/file.zip").unwrap()],
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(analyze_resp.len(), 1);
        assert_eq!(analyze_resp[0].plugin_id.as_deref(), Some("direct-http"));

        // Speed limit get & put
        let speed: SpeedLimitPayload = client
            .get(format!("{base}/api/settings/speed-limit"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(speed.bytes_per_sec, Some(1_048_576));

        let updated_speed: SpeedLimitPayload = client
            .put(format!("{base}/api/settings/speed-limit"))
            .json(&SpeedLimitPayload {
                bytes_per_sec: None,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated_speed.bytes_per_sec, None);

        let speed_after: SpeedLimitPayload = client
            .get(format!("{base}/api/settings/speed-limit"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(speed_after.bytes_per_sec, None);

        let _ = shutdown_tx.send(());
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn ws_events_broadcasts_and_handles_lagged_subscribers() {
        // Small capacity (2) to also verify lagged subscriber recovery.
        let bus = Arc::new(BroadcastEventBus::new(2));
        let (addr, shutdown_tx, handle) = spawn_test_server(bus.clone()).await;

        let mut ws_reader = ws_connect(addr, &format!("/ws/events?token={TEST_TOKEN}")).await;

        let event1 = DomainEvent::TaskAdded {
            task_id: Uuid::new_v4(),
            package_id: None,
        };
        let event2 = DomainEvent::TaskProgress {
            task_id: Uuid::new_v4(),
            downloaded_bytes: 512,
            total_bytes: Some(1024),
            speed_bytes_per_sec: 256,
        };

        bus.publish(event1.clone()).await.unwrap();
        bus.publish(event2.clone()).await.unwrap();

        let received1: DomainEvent =
            serde_json::from_str(&ws_read_text_frame(&mut ws_reader).await).unwrap();
        let received2: DomainEvent =
            serde_json::from_str(&ws_read_text_frame(&mut ws_reader).await).unwrap();
        assert_eq!(received1, event1);
        assert_eq!(received2, event2);

        // Overflow channel capacity (2) with 4 rapid events so subscriber experiences Lagged(_).
        for idx in 0..4 {
            bus.publish(DomainEvent::PluginEvent {
                plugin_id: "test".to_string(),
                message: format!("msg-{idx}"),
            })
            .await
            .unwrap();
        }
        // Yield briefly so the server task processes Lagged and forwards remaining messages.
        let text = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            ws_read_text_frame(&mut ws_reader),
        )
        .await
        .expect("timed out waiting for post-lag websocket event");
        let parsed: DomainEvent = serde_json::from_str(&text).unwrap();
        assert!(matches!(parsed, DomainEvent::PluginEvent { .. }));

        drop(ws_reader);
        let _ = shutdown_tx.send(());
        handle.await.unwrap();
    }
}
