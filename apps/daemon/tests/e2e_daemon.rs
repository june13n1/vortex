use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde_json::Value;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use url::Url;
use vortex_api::{
    serve_with_listener, AddTaskRequest, AnalyzeUrlsRequest, LinkAnalysisItem, SpeedLimitPayload,
};
use vortex_core::{DomainEvent, DownloadConfig, DownloadTask, PluginResult, StorageBackend, TaskState};
use vortex_daemon::{DaemonConfig, DaemonService};
use vortex_db::SqliteStorage;

#[derive(Clone)]
struct MockFileState {
    payload: Arc<Vec<u8>>,
    etag: String,
    base_url: String,
}

async fn handle_landing(State(state): State<MockFileState>) -> Html<String> {
    Html(format!(
        r#"<!DOCTYPE html>
<html>
  <body>
    <a href="{}/files/payload.bin">Download payload.bin</a>
  </body>
</html>"#,
        state.base_url
    ))
}

async fn handle_payload_head(State(state): State<MockFileState>) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_LENGTH,
        state.payload.len().to_string().parse().unwrap(),
    );
    headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    headers.insert(header::ETAG, state.etag.parse().unwrap());
    (StatusCode::OK, headers).into_response()
}

async fn handle_payload_get(
    State(state): State<MockFileState>,
    req_headers: HeaderMap,
) -> Response {
    let total = state.payload.len();
    let mut headers = HeaderMap::new();
    headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    headers.insert(header::ETAG, state.etag.parse().unwrap());

    if let Some(range_val) = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some(spec) = range_val.strip_prefix("bytes=") {
            if let Some((start_s, end_s)) = spec.split_once('-') {
                if let (Ok(start), Ok(end)) = (start_s.parse::<usize>(), end_s.parse::<usize>()) {
                    if start <= end && end < total {
                        let slice = state.payload[start..=end].to_vec();
                        headers.insert(
                            header::CONTENT_LENGTH,
                            slice.len().to_string().parse().unwrap(),
                        );
                        headers.insert(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{total}").parse().unwrap(),
                        );
                        return (StatusCode::PARTIAL_CONTENT, headers, Body::from(slice))
                            .into_response();
                    }
                }
            }
        }
        return (StatusCode::RANGE_NOT_SATISFIABLE, headers).into_response();
    }

    headers.insert(header::CONTENT_LENGTH, total.to_string().parse().unwrap());
    (StatusCode::OK, headers, Body::from((*state.payload).clone())).into_response()
}

async fn spawn_mock_file_server(
    payload: Vec<u8>,
) -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock file server");
    let addr = listener.local_addr().expect("mock server addr");
    let base_url = format!("http://127.0.0.1:{}", addr.port());

    let state = MockFileState {
        payload: Arc::new(payload),
        etag: "\"e2e-v1\"".to_string(),
        base_url: base_url.clone(),
    };

    let router = Router::new()
        .route("/landing", get(handle_landing))
        .route(
            "/files/payload.bin",
            get(handle_payload_get).head(handle_payload_head),
        )
        .with_state(state);

    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .expect("mock server failed");
    });

    (base_url, tx, handle)
}

fn authed_client(token: &str) -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_str(&format!("Bearer {token}")).expect("token header"),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .expect("build authed client")
}

async fn ws_connect(addr: SocketAddr, path: &str) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(addr).await.expect("connect ws");
    let req = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\
         \r\n"
    );
    stream.write_all(req.as_bytes()).await.expect("write ws handshake");

    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader
        .read_line(&mut status_line)
        .await
        .expect("read ws status");
    assert!(
        status_line.starts_with("HTTP/1.1 101"),
        "expected 101 Switching Protocols, got: {status_line}"
    );
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.expect("read ws header");
        if line == "\r\n" || line.is_empty() {
            break;
        }
    }
    reader
}

async fn ws_read_text_frame(reader: &mut BufReader<TcpStream>) -> String {
    let mut header = [0u8; 2];
    reader.read_exact(&mut header).await.expect("read ws frame header");
    let opcode = header[0] & 0x0F;
    assert_eq!(opcode, 0x1, "expected text frame, got opcode {opcode}");

    let len = match header[1] & 0x7F {
        126 => {
            let mut buf = [0u8; 2];
            reader.read_exact(&mut buf).await.expect("read len16");
            u16::from_be_bytes(buf) as usize
        }
        127 => {
            let mut buf = [0u8; 8];
            reader.read_exact(&mut buf).await.expect("read len64");
            u64::from_be_bytes(buf) as usize
        }
        n => n as usize,
    };

    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await.expect("read ws payload");
    String::from_utf8(payload).expect("valid utf8 ws frame")
}

#[tokio::test]
async fn daemon_e2e_download_ws_speed_limit_and_sqlite_persistence() {
    let temp = TempDir::new().expect("create temp dir");
    let db_path = temp.path().join("vortex-e2e.db");
    let download_dir = temp.path().join("downloads");
    let examples_plugins_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("plugins")
        .join("examples");

    // 700 KiB payload so multi-chunk Range splitting (min_chunk_size = 128 KiB) exercises multiple workers.
    let expected_payload: Vec<u8> = (0..(700 * 1024))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let (mock_base, mock_shutdown, mock_handle) =
        spawn_mock_file_server(expected_payload.clone()).await;

    let download_config = DownloadConfig {
        min_chunk_size: 128 * 1024,
        max_connections_per_task: 4,
        progress_emit_interval: Duration::from_millis(50),
        persist_interval: Duration::from_millis(100),
        ..Default::default()
    };

    let daemon_config = DaemonConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        db_path: db_path.clone(),
        plugins_dir: Some(examples_plugins_dir),
        plugins_dir_explicit: true,
        default_download_dir: download_dir.clone(),
        max_concurrent_downloads: 2,
        event_bus_capacity: 1024,
        download_config,
        api_token: None,
    };

    let service = DaemonService::start(daemon_config)
        .await
        .expect("start DaemonService");
    assert_eq!(
        service.storage().journal_mode().await.expect("journal_mode"),
        "wal"
    );

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind api listener");
    let api_addr = listener.local_addr().expect("api addr");
    let api_base = format!("http://{api_addr}");
    let (api_shutdown_tx, api_shutdown_rx) = oneshot::channel::<()>();
    let api_state = service.api_state();
    let api_handle = tokio::spawn(async move {
        serve_with_listener(listener, api_state, async move {
            let _ = api_shutdown_rx.await;
        })
        .await
        .expect("serve api");
    });

    let client = authed_client(service.api_token());

    // 1. Connect WebSocket event stream before creating task.
    // Anonymous requests are refused; the authenticated client below carries the token.
    let anon_status = reqwest::Client::new()
        .get(format!("{api_base}/api/tasks"))
        .send()
        .await
        .expect("anonymous list tasks")
        .status();
    assert_eq!(anon_status, reqwest::StatusCode::UNAUTHORIZED);

    let mut ws_reader = ws_connect(
        api_addr,
        &format!("/ws/events?token={}", service.api_token()),
    )
    .await;

    // 2. Verify LinkGrabber plugin analysis resolves HTML landing page via direct_http.js.
    let landing_url = Url::parse(&format!("{mock_base}/landing")).unwrap();
    let analyze_resp: Vec<LinkAnalysisItem> = client
        .post(format!("{api_base}/api/linkgrabber/analyze"))
        .json(&AnalyzeUrlsRequest {
            urls: vec![landing_url],
        })
        .send()
        .await
        .expect("analyze request")
        .error_for_status()
        .expect("analyze 200")
        .json()
        .await
        .expect("parse analyze response");
    assert_eq!(analyze_resp.len(), 1);
    assert_eq!(analyze_resp[0].plugin_id.as_deref(), Some("direct_http"));
    match &analyze_resp[0].result {
        PluginResult::DirectDownload(resolved) => {
            assert_eq!(
                resolved.direct_url.as_str(),
                format!("{mock_base}/files/payload.bin")
            );
            assert_eq!(resolved.file_name.as_deref(), Some("payload.bin"));
        }
        other => panic!("expected DirectDownload from plugin, got {other:?}"),
    }

    // 3. Verify GET / PUT /api/settings/speed-limit roundtrip and persistence.
    let initial_limit: SpeedLimitPayload = client
        .get(format!("{api_base}/api/settings/speed-limit"))
        .send()
        .await
        .expect("get speed limit")
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial_limit.bytes_per_sec, None);

    let put_limit: SpeedLimitPayload = client
        .put(format!("{api_base}/api/settings/speed-limit"))
        .json(&SpeedLimitPayload {
            bytes_per_sec: Some(5_242_880),
        })
        .send()
        .await
        .expect("put speed limit")
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_limit.bytes_per_sec, Some(5_242_880));

    let fetched_limit: SpeedLimitPayload = client
        .get(format!("{api_base}/api/settings/speed-limit"))
        .send()
        .await
        .expect("get updated speed limit")
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched_limit.bytes_per_sec, Some(5_242_880));

    // 4. Add download task via POST /api/tasks (using landing page resolved by plugin!).
    let add_req = AddTaskRequest {
        url: Url::parse(&format!("{mock_base}/landing")).unwrap(),
        destination_dir: Some(download_dir.clone()),
        file_name: Some("downloaded_payload.bin".to_string()),
        package_id: None,
        headers: HashMap::new(),
        priority: Some(10),
    };
    let created: DownloadTask = client
        .post(format!("{api_base}/api/tasks"))
        .json(&add_req)
        .send()
        .await
        .expect("post task")
        .error_for_status()
        .expect("post task 201")
        .json()
        .await
        .expect("parse created task");
    assert_eq!(created.file_name, "downloaded_payload.bin");
    assert_eq!(created.plugin_id.as_deref(), Some("direct_http"));

    // 5. Observe WebSocket events for TaskAdded and eventual TaskStateChanged -> Completed.
    let mut saw_added = false;
    let mut saw_completed_ws = false;
    let ws_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < ws_deadline && !(saw_added && saw_completed_ws) {
        let frame_res = tokio::time::timeout(
            Duration::from_secs(5),
            ws_read_text_frame(&mut ws_reader),
        )
        .await;
        let Ok(frame) = frame_res else {
            break;
        };
        let event: DomainEvent = serde_json::from_str(&frame).expect("parse DomainEvent");
        match event {
            DomainEvent::TaskAdded { task_id, .. } if task_id == created.id => {
                saw_added = true;
            }
            DomainEvent::TaskStateChanged {
                task_id,
                current: TaskState::Completed,
                ..
            } if task_id == created.id => {
                saw_completed_ws = true;
            }
            _ => {}
        }
    }
    assert!(saw_added, "expected TaskAdded event over /ws/events");
    assert!(
        saw_completed_ws,
        "expected TaskStateChanged(Completed) event over /ws/events"
    );

    // 6. Poll GET /api/tasks to confirm final Completed state and bytes.
    let mut final_task: Option<DownloadTask> = None;
    for _ in 0..40 {
        let tasks: Vec<DownloadTask> = client
            .get(format!("{api_base}/api/tasks"))
            .send()
            .await
            .expect("get tasks")
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(found) = tasks.into_iter().find(|t| t.id == created.id) {
            if found.state == TaskState::Completed {
                final_task = Some(found);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let final_task = final_task.expect("task should reach Completed via GET /api/tasks");
    assert_eq!(
        final_task.downloaded_bytes,
        expected_payload.len() as u64
    );
    assert_eq!(
        final_task.total_bytes,
        Some(expected_payload.len() as u64)
    );
    assert!(
        final_task.chunks.len() > 1,
        "expected multi-chunk download, got {} chunks",
        final_task.chunks.len()
    );

    // 7. Verify downloaded bytes on disk match mock payload byte-for-byte.
    let disk_path = download_dir.join("downloaded_payload.bin");
    let disk_bytes = tokio::fs::read(&disk_path)
        .await
        .expect("read downloaded file");
    assert_eq!(disk_bytes, expected_payload);

    // 8. Graceful shutdown of API, DaemonService, and mock server.
    drop(ws_reader);
    let _ = api_shutdown_tx.send(());
    api_handle.await.expect("api handle");
    service.shutdown().await.expect("daemon service shutdown");
    drop(service);
    let _ = mock_shutdown.send(());
    mock_handle.await.expect("mock handle");

    // 9. Re-open SQLite DB directly to verify task & settings persistence on disk.
    let reopened = SqliteStorage::open(&db_path).expect("reopen sqlite db");
    let persisted_task = reopened
        .get_task(created.id)
        .await
        .expect("query persisted task")
        .expect("task must persist in SQLite");
    assert_eq!(persisted_task.state, TaskState::Completed);
    assert_eq!(
        persisted_task.downloaded_bytes,
        expected_payload.len() as u64
    );
    assert_eq!(persisted_task.chunks.len(), final_task.chunks.len());

    let persisted_limit = reopened
        .get_setting("global_speed_limit")
        .await
        .expect("query setting");
    assert_eq!(persisted_limit.as_deref(), Some("5242880"));

    // Sanity check JSON shape matches what frontend expects for TaskState::Completed.
    let serialized = serde_json::to_value(&persisted_task).unwrap();
    assert_eq!(serialized["state"]["status"], Value::String("completed".into()));
}

#[tokio::test]
async fn daemon_e2e_pause_resume_and_delete() {
    let temp = TempDir::new().expect("create temp dir");
    let db_path = temp.path().join("vortex-ctrl.db");
    let download_dir = temp.path().join("downloads");
    let examples_plugins_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("plugins")
        .join("examples");

    // 512 KiB payload so throttled download stays active long enough to pause mid-flight.
    let expected_payload: Vec<u8> = (0..(512 * 1024))
        .map(|i| ((i * 17 + 3) % 251) as u8)
        .collect();
    let (mock_base, mock_shutdown, mock_handle) =
        spawn_mock_file_server(expected_payload.clone()).await;

    let download_config = DownloadConfig {
        min_chunk_size: 128 * 1024,
        max_connections_per_task: 2,
        progress_emit_interval: Duration::from_millis(50),
        persist_interval: Duration::from_millis(50),
        ..Default::default()
    };

    let daemon_config = DaemonConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        db_path: db_path.clone(),
        plugins_dir: Some(examples_plugins_dir),
        plugins_dir_explicit: true,
        default_download_dir: download_dir.clone(),
        max_concurrent_downloads: 1,
        event_bus_capacity: 1024,
        download_config,
        api_token: None,
    };

    let service = DaemonService::start(daemon_config)
        .await
        .expect("start DaemonService");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind api listener");
    let api_addr = listener.local_addr().expect("api addr");
    let api_base = format!("http://{api_addr}");
    let (api_shutdown_tx, api_shutdown_rx) = oneshot::channel::<()>();
    let api_state = service.api_state();
    let api_handle = tokio::spawn(async move {
        serve_with_listener(listener, api_state, async move {
            let _ = api_shutdown_rx.await;
        })
        .await
        .expect("serve api");
    });

    let client = authed_client(service.api_token());

    // Throttle to 64 KiB/s so we can observe Downloading and pause before completion.
    client
        .put(format!("{api_base}/api/settings/speed-limit"))
        .json(&SpeedLimitPayload {
            bytes_per_sec: Some(64 * 1024),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Directly post the binary URL (tests fallback when direct_http.js sees non-HTML content).
    let created: DownloadTask = client
        .post(format!("{api_base}/api/tasks"))
        .json(&AddTaskRequest {
            url: Url::parse(&format!("{mock_base}/files/payload.bin")).unwrap(),
            destination_dir: Some(download_dir.clone()),
            file_name: Some("direct_pausable.bin".to_string()),
            package_id: None,
            headers: HashMap::new(),
            priority: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    // Wait briefly for download to enter Downloading.
    for _ in 0..40 {
        let tasks: Vec<DownloadTask> = client
            .get(format!("{api_base}/api/tasks"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if tasks
            .iter()
            .any(|t| t.id == created.id && t.state == TaskState::Downloading)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Pause task.
    let pause_resp = client
        .post(format!("{api_base}/api/tasks/{}/pause", created.id))
        .send()
        .await
        .unwrap();
    assert_eq!(pause_resp.status(), reqwest::StatusCode::NO_CONTENT);

    let mut paused = false;
    for _ in 0..40 {
        let tasks: Vec<DownloadTask> = client
            .get(format!("{api_base}/api/tasks"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if tasks
            .iter()
            .any(|t| t.id == created.id && t.state == TaskState::Paused)
        {
            paused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(paused, "task should transition to Paused");

    // Lift speed limit and resume.
    client
        .put(format!("{api_base}/api/settings/speed-limit"))
        .json(&SpeedLimitPayload {
            bytes_per_sec: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let resume_resp = client
        .post(format!("{api_base}/api/tasks/{}/resume", created.id))
        .send()
        .await
        .unwrap();
    assert_eq!(resume_resp.status(), reqwest::StatusCode::NO_CONTENT);

    let mut completed = false;
    for _ in 0..80 {
        let tasks: Vec<DownloadTask> = client
            .get(format!("{api_base}/api/tasks"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if tasks
            .iter()
            .any(|t| t.id == created.id && t.state == TaskState::Completed)
        {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(completed, "resumed task should complete");

    let disk_bytes = tokio::fs::read(download_dir.join("direct_pausable.bin"))
        .await
        .unwrap();
    assert_eq!(disk_bytes, expected_payload);

    // Delete task and confirm removal from API and SQLite.
    let del_resp = client
        .delete(format!("{api_base}/api/tasks/{}", created.id))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::NO_CONTENT);

    let tasks_after_delete: Vec<DownloadTask> = client
        .get(format!("{api_base}/api/tasks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!tasks_after_delete.iter().any(|t| t.id == created.id));

    let _ = api_shutdown_tx.send(());
    api_handle.await.unwrap();
    service.shutdown().await.unwrap();
    drop(service);
    let _ = mock_shutdown.send(());
    mock_handle.await.unwrap();

    let reopened = SqliteStorage::open(&db_path).unwrap();
    assert!(reopened.get_task(created.id).await.unwrap().is_none());
}

#[tokio::test]
async fn daemon_recovers_tasks_left_active_by_an_unclean_shutdown() {
    let temp = TempDir::new().expect("create temp dir");
    let db_path = temp.path().join("vortex-recovery.db");
    let download_dir = temp.path().join("downloads");
    let payload: Vec<u8> = (0..(64 * 1024)).map(|i| (i % 251) as u8).collect();
    let (mock_base, mock_shutdown, mock_handle) = spawn_mock_file_server(payload.clone()).await;

    // Simulate a crash: rows still say Downloading/Queued, but no process owns them.
    let now = chrono::Utc::now();
    let mut stale_ids = Vec::new();
    {
        let storage = SqliteStorage::open(&db_path).expect("open db");
        for (name, state) in [
            ("was-downloading.bin", TaskState::Downloading),
            ("was-queued.bin", TaskState::Queued),
        ] {
            let task = DownloadTask {
                id: uuid::Uuid::new_v4(),
                package_id: None,
                source_url: Url::parse(&format!("{mock_base}/files/payload.bin")).unwrap(),
                resolved_url: None,
                file_name: name.to_string(),
                destination_dir: download_dir.clone(),
                total_bytes: None,
                downloaded_bytes: 0,
                state,
                chunks: Vec::new(),
                headers: HashMap::new(),
                checksum: None,
                priority: 0,
                max_retries: 3,
                retry_count: 0,
                plugin_id: None,
                created_at: now,
                updated_at: now,
            };
            storage.upsert_task(&task).await.expect("seed task");
            stale_ids.push(task.id);
        }
    }

    let service = DaemonService::start(DaemonConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        db_path: db_path.clone(),
        plugins_dir: None,
        plugins_dir_explicit: false,
        default_download_dir: download_dir.clone(),
        max_concurrent_downloads: 2,
        event_bus_capacity: 1024,
        download_config: DownloadConfig::default(),
        api_token: None,
    })
    .await
    .expect("start DaemonService");

    for id in &stale_ids {
        let task = service.storage().get_task(*id).await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Paused, "stale task must come back paused");
    }

    // Resume must actually run the download (before the fix it returned Ok and did nothing).
    let api: Arc<dyn vortex_api::ApiService> = service.clone();
    for id in &stale_ids {
        api.resume_task(*id).await.expect("resume recovered task");
    }
    for id in &stale_ids {
        let mut completed = false;
        for _ in 0..200 {
            let task = service.storage().get_task(*id).await.unwrap().unwrap();
            if task.state == TaskState::Completed {
                let bytes = tokio::fs::read(task.destination_dir.join(&task.file_name))
                    .await
                    .expect("read downloaded file");
                assert_eq!(bytes, payload);
                completed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(completed, "resumed task {id} did not complete");
    }

    service.shutdown().await.expect("shutdown");
    let _ = mock_shutdown.send(());
    let _ = mock_handle.await;
}

#[tokio::test]
async fn deleting_an_active_download_does_not_resurrect_it() {
    let temp = TempDir::new().expect("create temp dir");
    let db_path = temp.path().join("vortex-delete.db");
    let download_dir = temp.path().join("downloads");
    let plugins_dir = temp.path().join("plugins"); // empty: plain HTTP download
    std::fs::create_dir_all(&plugins_dir).unwrap();

    let payload: Vec<u8> = (0..(512 * 1024)).map(|i| ((i * 7 + 1) % 251) as u8).collect();
    let (mock_base, mock_shutdown, mock_handle) = spawn_mock_file_server(payload).await;

    let daemon_config = DaemonConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        db_path: db_path.clone(),
        plugins_dir: Some(plugins_dir),
        plugins_dir_explicit: true,
        default_download_dir: download_dir.clone(),
        max_concurrent_downloads: 1,
        event_bus_capacity: 1024,
        download_config: DownloadConfig {
            min_chunk_size: 128 * 1024,
            max_connections_per_task: 2,
            progress_emit_interval: Duration::from_millis(20),
            persist_interval: Duration::from_millis(20),
            ..Default::default()
        },
        api_token: None,
    };
    let service = DaemonService::start(daemon_config).await.expect("start");

    let api: &dyn vortex_api::ApiService = service.as_ref();
    api.set_global_speed_limit(Some(32 * 1024))
        .await
        .expect("throttle");
    let created = api
        .add_task(AddTaskRequest {
            url: Url::parse(&format!("{mock_base}/files/payload.bin")).unwrap(),
            destination_dir: Some(download_dir),
            file_name: Some("doomed.bin".to_string()),
            package_id: None,
            headers: HashMap::new(),
            priority: None,
        })
        .await
        .expect("add task");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let tasks = api.list_tasks().await.unwrap();
        let task = tasks.iter().find(|t| t.id == created.id).expect("task exists");
        if task.state == TaskState::Downloading && task.downloaded_bytes > 0 {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "download never started");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    api.delete_task(created.id).await.expect("delete active task");

    // Give a late worker write every chance to land, then check both views.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !api.list_tasks().await.unwrap().iter().any(|t| t.id == created.id),
        "deleted task reappeared in the task list"
    );

    service.shutdown().await.unwrap();
    drop(service);
    let _ = mock_shutdown.send(());
    mock_handle.await.unwrap();

    let reopened = SqliteStorage::open(&db_path).unwrap();
    assert!(
        reopened.get_task(created.id).await.unwrap().is_none(),
        "deleted task was written back to SQLite"
    );
}
