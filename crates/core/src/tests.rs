use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use bytes::Bytes;
use chrono::Utc;
use tempfile::TempDir;
use tokio::sync::{Mutex, RwLock};
use url::Url;
use uuid::Uuid;

use crate::downloader::{DownloadConfig, DownloadControl, DownloadEngine};
use crate::error::{DownloadError, EventBusError};
use crate::event_bus::BroadcastEventBus;
use crate::models::{DomainEvent, DownloadTask, TaskState};
use crate::queue::QueueManager;
use crate::rate_limiter::{CompositeRateLimiter, TokenBucketLimiter};
use crate::traits::EventBus;

#[derive(Clone)]
struct MockServerState {
    data: Arc<RwLock<Vec<u8>>>,
    etag: Arc<RwLock<String>>,
    support_ranges: Arc<AtomicBool>,
    reject_head_405: Arc<AtomicBool>,
    omit_head_accept_ranges: Arc<AtomicBool>,
    reject_range_429: Arc<AtomicBool>,
    always_429: Arc<AtomicBool>,
    content_disposition: Arc<RwLock<Option<String>>>,
    chunk_delay: Option<Duration>,
    recorded_ranges: Arc<Mutex<Vec<String>>>,
    active_requests: Arc<AtomicUsize>,
    max_observed_concurrent: Arc<AtomicUsize>,
    head_count: Arc<AtomicUsize>,
    get_count: Arc<AtomicUsize>,
}

struct ActiveRequestGuard {
    active: Arc<AtomicUsize>,
}

impl ActiveRequestGuard {
    fn enter(active: Arc<AtomicUsize>, max_observed: &AtomicUsize) -> Self {
        let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
        max_observed.fetch_max(cur, Ordering::SeqCst);
        Self { active }
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

impl MockServerState {
    fn new(data: Vec<u8>, etag: &str) -> Self {
        Self {
            data: Arc::new(RwLock::new(data)),
            etag: Arc::new(RwLock::new(etag.to_string())),
            support_ranges: Arc::new(AtomicBool::new(true)),
            reject_head_405: Arc::new(AtomicBool::new(false)),
            omit_head_accept_ranges: Arc::new(AtomicBool::new(false)),
            reject_range_429: Arc::new(AtomicBool::new(false)),
            always_429: Arc::new(AtomicBool::new(false)),
            content_disposition: Arc::new(RwLock::new(None)),
            chunk_delay: None,
            recorded_ranges: Arc::new(Mutex::new(Vec::new())),
            active_requests: Arc::new(AtomicUsize::new(0)),
            max_observed_concurrent: Arc::new(AtomicUsize::new(0)),
            head_count: Arc::new(AtomicUsize::new(0)),
            get_count: Arc::new(AtomicUsize::new(0)),
        }
    }
}

async fn spawn_mock_server(state: MockServerState) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/file", any(handle_file))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve mock app");
    });
    (addr, handle)
}

async fn handle_file(
    State(state): State<MockServerState>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let data = state.data.read().await.clone();
    let etag = state.etag.read().await.clone();
    let support_ranges = state.support_ranges.load(Ordering::SeqCst);

    if method == Method::HEAD {
        state.head_count.fetch_add(1, Ordering::SeqCst);
        if state.reject_head_405.load(Ordering::SeqCst) {
            return StatusCode::METHOD_NOT_ALLOWED.into_response();
        }
        let mut builder = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, data.len().to_string())
            .header(header::ETAG, etag);
        if !state.omit_head_accept_ranges.load(Ordering::SeqCst) {
            let accept_val = if support_ranges { "bytes" } else { "none" };
            builder = builder.header(header::ACCEPT_RANGES, accept_val);
        }
        if let Some(cd) = state.content_disposition.read().await.as_deref() {
            builder = builder.header(header::CONTENT_DISPOSITION, cd);
        }
        return builder.body(Body::empty()).unwrap();
    }

    if method != Method::GET {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }

    state.get_count.fetch_add(1, Ordering::SeqCst);

    let range_hdr = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    if state.always_429.load(Ordering::SeqCst) && range_hdr.is_some() {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }

    if state.reject_range_429.load(Ordering::SeqCst) && range_hdr.is_some() {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }

    if let Some(ref range_str) = range_hdr {
        state.recorded_ranges.lock().await.push(range_str.clone());
    }

    let total = data.len() as u64;
    let is_probe = range_hdr.as_deref() == Some("bytes=0-0");

    let (status, slice_start, slice_end) = if support_ranges {
        if let Some(ref range_str) = range_hdr {
            if let Some((start, end)) = parse_http_range(range_str, total) {
                (StatusCode::PARTIAL_CONTENT, start, end)
            } else {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                    .body(Body::empty())
                    .unwrap();
            }
        } else {
            (StatusCode::OK, 0, total.saturating_sub(1))
        }
    } else {
        (StatusCode::OK, 0, total.saturating_sub(1))
    };

    let body_slice = if total == 0 {
        Vec::new()
    } else {
        data[slice_start as usize..=slice_end as usize].to_vec()
    };
    let slice_len = body_slice.len();

    let guard = if is_probe {
        None
    } else {
        Some(ActiveRequestGuard::enter(
            state.active_requests.clone(),
            &state.max_observed_concurrent,
        ))
    };

    let delay = if is_probe { None } else { state.chunk_delay };
    let stream = futures_util::stream::unfold(
        (Arc::new(body_slice), 0usize, delay, guard),
        |(buf, offset, delay, guard)| async move {
            if offset >= buf.len() {
                drop(guard);
                return None;
            }
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            let end = (offset + 4096).min(buf.len());
            let chunk = Bytes::copy_from_slice(&buf[offset..end]);
            Some((Ok::<_, Infallible>(chunk), (buf, end, delay, guard)))
        },
    );

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_LENGTH, slice_len.to_string())
        .header(header::ETAG, etag);

    if support_ranges {
        builder = builder.header(header::ACCEPT_RANGES, "bytes");
    }
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {slice_start}-{slice_end}/{total}"),
        );
    }
    if let Some(cd) = state.content_disposition.read().await.as_deref() {
        builder = builder.header(header::CONTENT_DISPOSITION, cd);
    }

    builder.body(Body::from_stream(stream)).unwrap()
}

fn parse_http_range(header_val: &str, total: u64) -> Option<(u64, u64)> {
    let spec = header_val.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    let start = start_s.parse::<u64>().ok()?;
    let end = if end_s.is_empty() {
        total - 1
    } else {
        end_s.parse::<u64>().ok()?.min(total - 1)
    };
    if start > end || start >= total {
        return None;
    }
    Some((start, end))
}

fn make_payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i * 31 + 17) % 251) as u8).collect()
}

fn make_task(addr: SocketAddr, dest_dir: &TempDir, file_name: &str) -> DownloadTask {
    let now = Utc::now();
    DownloadTask {
        id: Uuid::new_v4(),
        package_id: None,
        source_url: Url::parse(&format!("http://{addr}/file")).unwrap(),
        resolved_url: None,
        file_name: file_name.to_string(),
        destination_dir: dest_dir.path().to_path_buf(),
        total_bytes: None,
        downloaded_bytes: 0,
        state: TaskState::Pending,
        chunks: Vec::new(),
        headers: Default::default(),
        checksum: None,
        priority: 0,
        max_retries: 3,
        retry_count: 0,
        plugin_id: None,
        created_at: now,
        updated_at: now,
    }
}

#[tokio::test]
async fn multi_chunk_parallel_download_and_preallocation() {
    let payload = make_payload(256 * 1024);
    let state = MockServerState::new(payload.clone(), "\"v1\"");
    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let bus = Arc::new(BroadcastEventBus::new(128));
    let mut sub = bus.subscribe().await.expect("subscribe");

    let config = DownloadConfig {
        max_connections_per_task: 4,
        min_chunk_size: 32 * 1024,
        progress_emit_interval: Duration::from_millis(10),
        ..Default::default()
    };
    let engine = DownloadEngine::new(config)
        .expect("engine")
        .with_event_bus(bus);

    let tmp = TempDir::new().expect("tempdir");
    let mut task = make_task(addr, &tmp, "parallel.bin");
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);

    engine
        .download(&mut task, rx, None)
        .await
        .expect("parallel download succeeds");

    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.total_bytes, Some(payload.len() as u64));
    assert_eq!(task.downloaded_bytes, payload.len() as u64);
    assert_eq!(task.chunks.len(), 4);
    assert!(task.chunks.iter().all(|c| c.completed));

    let dest_path = tmp.path().join("parallel.bin");
    let meta = tokio::fs::metadata(&dest_path).await.expect("metadata");
    assert_eq!(meta.len(), payload.len() as u64);

    let disk_bytes = tokio::fs::read(&dest_path).await.expect("read file");
    assert_eq!(disk_bytes, payload);

    let ranges = state.recorded_ranges.lock().await.clone();
    assert_eq!(ranges.len(), 4);

    let mut saw_completed_state_event = false;
    while let Ok(ev) = tokio::time::timeout(Duration::from_millis(20), sub.recv()).await {
        if let Ok(DomainEvent::TaskStateChanged {
            current: TaskState::Completed,
            ..
        }) = ev
        {
            saw_completed_state_event = true;
            break;
        }
    }
    assert!(saw_completed_state_event);

    server_handle.abort();
}

#[tokio::test]
async fn interrupted_download_and_resume_verifies_range_continuity() {
    let payload = make_payload(128 * 1024);
    let mut state = MockServerState::new(payload.clone(), "\"etag-resume\"");
    // 32 KB per chunk / 4 KB slices = 8 slices/chunk -> ~120ms per chunk.
    state.chunk_delay = Some(Duration::from_millis(15));
    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let config = DownloadConfig {
        max_connections_per_task: 4,
        min_chunk_size: 16 * 1024,
        progress_emit_interval: Duration::from_millis(10),
        ..Default::default()
    };
    let engine = Arc::new(DownloadEngine::new(config).expect("engine"));

    let tmp = TempDir::new().expect("tempdir");
    let mut task = make_task(addr, &tmp, "resume.bin");
    let (ctrl_tx, ctrl_rx) = tokio::sync::watch::channel(DownloadControl::Run);

    let pause_trigger = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(55)).await;
        let _ = ctrl_tx.send(DownloadControl::Pause);
    });

    let first_res = engine.download(&mut task, ctrl_rx, None).await;
    pause_trigger.await.expect("pause trigger");

    assert!(matches!(first_res, Err(DownloadError::Paused)));
    assert_eq!(task.state, TaskState::Paused);
    assert!(task.downloaded_bytes > 0);
    assert!(task.downloaded_bytes < payload.len() as u64);

    let expected_resume_ranges: Vec<String> = task
        .chunks
        .iter()
        .filter(|c| !c.completed)
        .map(|c| format!("bytes={}-{}", c.start_byte + c.downloaded_bytes, c.end_byte))
        .collect();
    assert!(!expected_resume_ranges.is_empty());

    // Clear recorded ranges and resume without delay.
    state.recorded_ranges.lock().await.clear();
    let (_tx2, rx2) = tokio::sync::watch::channel(DownloadControl::Run);
    engine
        .download(&mut task, rx2, None)
        .await
        .expect("resume succeeds");

    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.downloaded_bytes, payload.len() as u64);
    assert!(task.chunks.iter().all(|c| c.completed));

    let resumed_ranges = state.recorded_ranges.lock().await.clone();
    for expected in &expected_resume_ranges {
        assert!(
            resumed_ranges.contains(expected),
            "expected resume range {expected} in {resumed_ranges:?}"
        );
    }

    let disk_bytes = tokio::fs::read(tmp.path().join("resume.bin"))
        .await
        .expect("read resumed file");
    assert_eq!(disk_bytes, payload);

    server_handle.abort();
}

#[tokio::test]
async fn resume_with_changed_etag_restarts_cleanly() {
    let payload_v1 = make_payload(64 * 1024);
    let payload_v2: Vec<u8> = payload_v1.iter().map(|b| b.wrapping_add(1)).collect();

    let mut state = MockServerState::new(payload_v1.clone(), "\"v1\"");
    state.chunk_delay = Some(Duration::from_millis(15));
    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let config = DownloadConfig {
        max_connections_per_task: 2,
        min_chunk_size: 16 * 1024,
        ..Default::default()
    };
    let engine = DownloadEngine::new(config).expect("engine");
    let tmp = TempDir::new().expect("tempdir");
    let mut task = make_task(addr, &tmp, "etag_change.bin");

    let (ctrl_tx, ctrl_rx) = tokio::sync::watch::channel(DownloadControl::Run);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(45)).await;
        let _ = ctrl_tx.send(DownloadControl::Pause);
    });

    let res = engine.download(&mut task, ctrl_rx, None).await;
    assert!(matches!(res, Err(DownloadError::Paused)));

    // Mutate server payload and ETag while paused.
    *state.data.write().await = payload_v2.clone();
    *state.etag.write().await = "\"v2\"".to_string();

    let (_tx2, rx2) = tokio::sync::watch::channel(DownloadControl::Run);
    engine
        .download(&mut task, rx2, None)
        .await
        .expect("clean restart succeeds");

    assert_eq!(task.state, TaskState::Completed);
    let disk_bytes = tokio::fs::read(tmp.path().join("etag_change.bin"))
        .await
        .expect("read file");
    assert_eq!(disk_bytes, payload_v2);

    server_handle.abort();
}

#[tokio::test]
async fn fallback_to_single_connection_when_accept_ranges_unsupported() {
    let payload = make_payload(128 * 1024);
    let state = MockServerState::new(payload.clone(), "\"no-range\"");
    state.support_ranges.store(false, Ordering::SeqCst);
    state.omit_head_accept_ranges.store(true, Ordering::SeqCst);

    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let config = DownloadConfig {
        max_connections_per_task: 4,
        min_chunk_size: 16 * 1024,
        ..Default::default()
    };
    let engine = DownloadEngine::new(config).expect("engine");
    let tmp = TempDir::new().expect("tempdir");
    let mut task = make_task(addr, &tmp, "single.bin");
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);

    engine
        .download(&mut task, rx, None)
        .await
        .expect("single-connection fallback succeeds");

    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.chunks.len(), 1);
    assert!(task.chunks[0].completed);
    // Probe GET (bytes=0-0) + single download GET (no Range) => 2 GET requests total.
    assert_eq!(state.get_count.load(Ordering::SeqCst), 2);
    assert_eq!(state.recorded_ranges.lock().await.len(), 1);

    let disk_bytes = tokio::fs::read(tmp.path().join("single.bin"))
        .await
        .expect("read file");
    assert_eq!(disk_bytes, payload);

    server_handle.abort();
}

#[tokio::test]
async fn head_405_falls_back_to_get_range_probe() {
    let payload = make_payload(96 * 1024);
    let state = MockServerState::new(payload.clone(), "\"head-405\"");
    state.reject_head_405.store(true, Ordering::SeqCst);
    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let config = DownloadConfig {
        max_connections_per_task: 3,
        min_chunk_size: 16 * 1024,
        ..Default::default()
    };
    let engine = DownloadEngine::new(config).expect("engine");
    let tmp = TempDir::new().expect("tempdir");
    let mut task = make_task(addr, &tmp, "head405.bin");
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);

    engine
        .download(&mut task, rx, None)
        .await
        .expect("download succeeds via GET probe");

    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.chunks.len(), 3);
    assert_eq!(
        tokio::fs::read(tmp.path().join("head405.bin"))
            .await
            .unwrap(),
        payload
    );

    server_handle.abort();
}

#[tokio::test]
async fn token_bucket_rate_limiter_and_dynamic_set_limit() {
    // 1. Verify rate enforcement at 40 KB/s for 32 KB transfer (~0.8s).
    let limiter = Arc::new(TokenBucketLimiter::new(Some(40_000)));
    assert_eq!(limiter.limit().await, Some(40_000));

    let start = Instant::now();
    for _ in 0..4 {
        limiter.acquire(8_000).await;
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed >= Duration::from_millis(650),
        "expected >= 650ms for 32KB @ 40KB/s, got {elapsed:?}"
    );

    // 2. Verify dynamic set_limit speeds up a blocked acquisition promptly.
    let slow_limiter = Arc::new(TokenBucketLimiter::new(Some(2_000)));
    let slow_clone = slow_limiter.clone();
    let acquire_start = Instant::now();
    let handle = tokio::spawn(async move {
        slow_clone.acquire(40_000).await;
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    slow_limiter.set_limit(None).await;
    assert_eq!(slow_limiter.limit().await, None);

    tokio::time::timeout(Duration::from_millis(500), handle)
        .await
        .expect("acquire unblocked quickly after set_limit(None)")
        .expect("task joined");
    assert!(acquire_start.elapsed() < Duration::from_millis(500));

    // 3. Verify Some(0) clamps safely to Some(1).
    slow_limiter.set_limit(Some(0)).await;
    assert_eq!(slow_limiter.limit().await, Some(1));

    // 4. Verify CompositeRateLimiter enforces the stricter of global vs task limit.
    let global = Arc::new(TokenBucketLimiter::unlimited());
    let per_task = Arc::new(TokenBucketLimiter::new(Some(30_000)));
    let composite = CompositeRateLimiter::new(global, Some(per_task));
    let comp_start = Instant::now();
    for _ in 0..3 {
        composite.acquire(6_000).await;
    }
    assert!(comp_start.elapsed() >= Duration::from_millis(450));
}

#[tokio::test]
async fn queue_manager_enforces_max_concurrent_downloads() {
    let payload = make_payload(32 * 1024);
    let mut state = MockServerState::new(payload.clone(), "\"queue-v1\"");
    state.chunk_delay = Some(Duration::from_millis(12));
    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let bus = Arc::new(BroadcastEventBus::new(256));
    let config = DownloadConfig {
        max_connections_per_task: 1,
        min_chunk_size: 16 * 1024,
        progress_emit_interval: Duration::from_millis(20),
        ..Default::default()
    };
    let engine = Arc::new(
        DownloadEngine::new(config)
            .expect("engine")
            .with_event_bus(bus),
    );

    let handle = QueueManager::spawn(engine, 2, 32);
    assert_eq!(handle.max_concurrent_downloads(), 2);

    let tmp = TempDir::new().expect("tempdir");
    let mut task_ids = Vec::new();
    for i in 0..5 {
        let task = make_task(addr, &tmp, &format!("queued_{i}.bin"));
        task_ids.push(task.id);
        handle.enqueue(task).await.expect("enqueue");
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            handle.active_downloads() <= 2,
            "active_downloads exceeded semaphore limit"
        );
        let tasks = handle.list_tasks().await;
        if tasks.iter().all(|t| t.state == TaskState::Completed) && tasks.len() == 5 {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for queue tasks");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let max_concurrent = state.max_observed_concurrent.load(Ordering::SeqCst);
    assert_eq!(
        max_concurrent, 2,
        "expected peak server concurrency == 2, got {max_concurrent}"
    );
    assert_eq!(handle.active_downloads(), 0);

    for (i, id) in task_ids.iter().enumerate() {
        assert_eq!(handle.get_task_state(*id).await, Some(TaskState::Completed));
        let t = handle.get_task(*id).await.expect("task present");
        assert_eq!(t.downloaded_bytes, payload.len() as u64);
        let bytes = tokio::fs::read(tmp.path().join(format!("queued_{i}.bin")))
            .await
            .expect("read queued file");
        assert_eq!(bytes, payload);
    }

    handle
        .set_global_speed_limit(Some(100_000))
        .await
        .expect("set speed limit");
    assert_eq!(handle.global_speed_limit().await, Some(100_000));

    handle.shutdown().await.expect("shutdown");
    server_handle.abort();
}

#[tokio::test]
async fn queue_manager_pause_resume_cancel_and_shutdown() {
    let payload = make_payload(64 * 1024);
    let mut state = MockServerState::new(payload.clone(), "\"queue-ctrl\"");
    state.chunk_delay = Some(Duration::from_millis(20));
    let (addr, server_handle) = spawn_mock_server(state).await;

    let config = DownloadConfig {
        max_connections_per_task: 1,
        min_chunk_size: 16 * 1024,
        ..Default::default()
    };
    let engine = Arc::new(DownloadEngine::new(config).expect("engine"));
    let handle = QueueManager::spawn(engine, 1, 16);

    let tmp = TempDir::new().expect("tempdir");
    let task_a = make_task(addr, &tmp, "a.bin");
    let task_b = make_task(addr, &tmp, "b.bin");
    let id_a = task_a.id;
    let id_b = task_b.id;

    handle.enqueue(task_a).await.unwrap();
    handle.enqueue(task_b).await.unwrap();

    // Cancel task B while it is still queued behind task A.
    handle.cancel(id_b).await.unwrap();
    assert_eq!(handle.get_task_state(id_b).await, Some(TaskState::Cancelled));

    // Pause active task A, verify it transitions to Paused, then resume to completion.
    tokio::time::sleep(Duration::from_millis(50)).await;
    handle.pause(id_a).await.unwrap();

    let pause_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if handle.get_task_state(id_a).await == Some(TaskState::Paused) {
            break;
        }
        assert!(Instant::now() < pause_deadline, "task A did not pause");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    handle.resume(id_a).await.unwrap();

    let done_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if handle.get_task_state(id_a).await == Some(TaskState::Completed) {
            break;
        }
        assert!(Instant::now() < done_deadline, "task A did not complete");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    assert_eq!(
        tokio::fs::read(tmp.path().join("a.bin")).await.unwrap(),
        payload
    );

    handle.shutdown().await.unwrap();
    server_handle.abort();
}

#[tokio::test]
async fn broadcast_event_bus_publish_subscribe_and_lag() {
    let bus = BroadcastEventBus::new(2);
    // Publishing with zero subscribers must succeed.
    bus.publish(DomainEvent::TaskRemoved {
        task_id: Uuid::new_v4(),
    })
    .await
    .expect("publish without subscribers");

    let mut sub = bus.subscribe().await.expect("subscribe");
    let id1 = Uuid::new_v4();
    let id2 = Uuid::new_v4();
    let id3 = Uuid::new_v4();

    bus.publish(DomainEvent::TaskRemoved { task_id: id1 })
        .await
        .unwrap();
    bus.publish(DomainEvent::TaskRemoved { task_id: id2 })
        .await
        .unwrap();
    bus.publish(DomainEvent::TaskRemoved { task_id: id3 })
        .await
        .unwrap();

    assert!(matches!(sub.recv().await, Err(EventBusError::Lagged(1))));
    assert_eq!(
        sub.recv().await.unwrap(),
        DomainEvent::TaskRemoved { task_id: id2 }
    );
    assert_eq!(
        sub.recv().await.unwrap(),
        DomainEvent::TaskRemoved { task_id: id3 }
    );

    drop(bus);
    assert!(matches!(sub.recv().await, Err(EventBusError::Closed)));
}

#[tokio::test]
async fn content_disposition_updates_extensionless_filename() {
    let payload = make_payload(64 * 1024);
    let state = MockServerState::new(payload.clone(), "\"cd-v1\"");
    *state.content_disposition.write().await =
        Some("attachment; filename*=UTF-8''release%20bundle.zip".to_string());
    let (addr, server_handle) = spawn_mock_server(state).await;

    let engine = DownloadEngine::new(DownloadConfig::default()).expect("engine");
    let tmp = TempDir::new().expect("tempdir");
    // Extensionless UUID-like name should be replaced by Content-Disposition filename.
    let mut task = make_task(addr, &tmp, "8a82a77e-3506-447c-b99a-ef9056759879");
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);

    engine
        .download(&mut task, rx, None)
        .await
        .expect("download succeeds");

    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.file_name, "release bundle.zip");
    assert_eq!(
        tokio::fs::read(tmp.path().join("release bundle.zip"))
            .await
            .expect("read renamed file"),
        payload
    );

    server_handle.abort();
}

#[tokio::test]
async fn multi_chunk_429_falls_back_to_single_connection_and_errors_never_become_cancelled() {
    let payload = make_payload(96 * 1024);
    let state = MockServerState::new(payload.clone(), "\"fallback-429\"");
    state.reject_range_429.store(true, Ordering::SeqCst);
    let (addr, server_handle) = spawn_mock_server(state.clone()).await;

    let config = DownloadConfig {
        max_connections_per_task: 4,
        min_chunk_size: 16 * 1024,
        ..Default::default()
    };
    let engine = DownloadEngine::new(config).expect("engine");
    let tmp = TempDir::new().expect("tempdir");
    let mut task = make_task(addr, &tmp, "fallback.bin");
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);

    engine
        .download(&mut task, rx, None)
        .await
        .expect("single-connection fallback succeeds after 429 on Range");

    assert_eq!(task.state, TaskState::Completed);
    assert_eq!(task.chunks.len(), 1);
    assert_eq!(
        tokio::fs::read(tmp.path().join("fallback.bin"))
            .await
            .unwrap(),
        payload
    );

    // Now test when Range AND non-Range fallback both return 404/429 (permanent error):
    // sibling chunk abort MUST NOT overwrite real error with TaskState::Cancelled.
    let fail_state = MockServerState::new(payload, "\"always-429\"");
    fail_state.always_429.store(true, Ordering::SeqCst);
    let (fail_addr, fail_server) = spawn_mock_server(fail_state).await;
    // Actually use a route that always returns 429 even without Range:
    let always_429_app = Router::new().route(
        "/file",
        any(|method: Method| async move {
            if method == Method::HEAD {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_LENGTH, "98304")
                    .header(header::ACCEPT_RANGES, "bytes")
                    .body(Body::empty())
                    .unwrap()
            } else {
                StatusCode::TOO_MANY_REQUESTS.into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hard_fail_addr = listener.local_addr().unwrap();
    let hard_fail_server = tokio::spawn(async move {
        axum::serve(listener, always_429_app).await.unwrap();
    });
    fail_server.abort();
    let _ = fail_addr;

    let mut failing_task = make_task(hard_fail_addr, &tmp, "hardfail.bin");
    let (_tx2, rx2) = tokio::sync::watch::channel(DownloadControl::Run);
    let err = engine
        .download(&mut failing_task, rx2, None)
        .await
        .expect_err("expected failure");
    assert!(matches!(
        err,
        DownloadError::UnexpectedStatus { status: 429, .. }
    ));
    assert!(
        matches!(failing_task.state, TaskState::Failed { .. }),
        "expected TaskState::Failed, got {:?}",
        failing_task.state
    );

    hard_fail_server.abort();
    server_handle.abort();
}

#[tokio::test]
async fn disk_open_failure_transitions_task_to_failed_state() {
    let payload = make_payload(8 * 1024);
    let state = MockServerState::new(payload, "\"disk-err\"");
    let (addr, server_handle) = spawn_mock_server(state).await;

    let engine = DownloadEngine::new(DownloadConfig::default()).expect("engine");
    let tmp = TempDir::new().expect("tempdir");

    // Make the destination *directory* a regular file so no file can be created under it.
    // (A same-named directory at the file path is no longer an error: the engine now picks
    // a free name instead of clobbering whatever is already there.)
    let blocker_file = tmp.path().join("not-a-dir");
    tokio::fs::write(&blocker_file, b"x").await.unwrap();

    let mut task = make_task(addr, &tmp, "blocked.bin");
    task.destination_dir = blocker_file;
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);

    let err = engine
        .download(&mut task, rx, None)
        .await
        .expect_err("expected disk error");
    assert!(matches!(err, DownloadError::Io(_)));
    assert!(
        matches!(task.state, TaskState::Failed { .. }),
        "expected TaskState::Failed on I/O error, got {:?}",
        task.state
    );

    server_handle.abort();
}

#[tokio::test]
async fn queue_manager_can_resume_cancelled_task() {
    let payload = make_payload(32 * 1024);
    let mut state = MockServerState::new(payload.clone(), "\"resume-cancel\"");
    state.chunk_delay = Some(Duration::from_millis(10));
    let (addr, server_handle) = spawn_mock_server(state).await;

    let config = DownloadConfig {
        max_connections_per_task: 1,
        min_chunk_size: 16 * 1024,
        ..Default::default()
    };
    let engine = Arc::new(DownloadEngine::new(config).expect("engine"));
    let handle = QueueManager::spawn(engine, 1, 16);

    let tmp = TempDir::new().expect("tempdir");
    let blocker = make_task(addr, &tmp, "blocker.bin");
    let target = make_task(addr, &tmp, "cancelled_then_resumed.bin");
    let target_id = target.id;

    handle.enqueue(blocker).await.unwrap();
    handle.enqueue(target).await.unwrap();
    handle.cancel(target_id).await.unwrap();
    assert_eq!(
        handle.get_task_state(target_id).await,
        Some(TaskState::Cancelled)
    );

    handle.resume(target_id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if handle.get_task_state(target_id).await == Some(TaskState::Completed) {
            break;
        }
        assert!(Instant::now() < deadline, "resumed cancelled task did not complete");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    assert_eq!(
        tokio::fs::read(tmp.path().join("cancelled_then_resumed.bin"))
            .await
            .unwrap(),
        payload
    );

    handle.shutdown().await.unwrap();
    server_handle.abort();
}

#[tokio::test]
async fn fresh_download_never_overwrites_existing_file_and_same_names_do_not_collide() {
    let payload = make_payload(64 * 1024);
    let state = MockServerState::new(payload.clone(), "\"unique\"");
    let (addr, server_handle) = spawn_mock_server(state).await;

    let engine = DownloadEngine::new(DownloadConfig::default()).expect("engine");
    let tmp = TempDir::new().expect("tempdir");

    // A user file that already sits at the target name must survive untouched.
    let existing = tmp.path().join("setup.exe");
    tokio::fs::write(&existing, b"user data").await.unwrap();

    let mut first = make_task(addr, &tmp, "setup.exe");
    let mut second = make_task(addr, &tmp, "setup.exe");
    let (_tx1, rx1) = tokio::sync::watch::channel(DownloadControl::Run);
    let (_tx2, rx2) = tokio::sync::watch::channel(DownloadControl::Run);

    let (r1, r2) = tokio::join!(
        engine.download(&mut first, rx1, None),
        engine.download(&mut second, rx2, None)
    );
    r1.expect("first download");
    r2.expect("second download");

    assert_eq!(tokio::fs::read(&existing).await.unwrap(), b"user data");
    assert_ne!(first.file_name, "setup.exe");
    assert_ne!(second.file_name, "setup.exe");
    assert_ne!(first.file_name, second.file_name);
    for task in [&first, &second] {
        assert!(
            task.file_name == "setup (1).exe" || task.file_name == "setup (2).exe",
            "unexpected name {}",
            task.file_name
        );
        let bytes = tokio::fs::read(tmp.path().join(&task.file_name)).await.unwrap();
        assert_eq!(bytes, payload);
    }

    server_handle.abort();
}

/// Serves `payload`; the first `fail_first` GETs answer 503.
async fn spawn_flaky_server(
    payload: Vec<u8>,
    fail_first: usize,
) -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let gets = Arc::new(AtomicUsize::new(0));
    let gets_for_route = gets.clone();
    let payload = Arc::new(payload);
    let app = Router::new().route(
        "/file",
        any(move |method: Method| {
            let gets = gets_for_route.clone();
            let payload = payload.clone();
            async move {
                if method == Method::HEAD {
                    // Complete HEAD answer, so the engine does not probe with an extra GET.
                    return Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_LENGTH, payload.len().to_string())
                        .header(header::ACCEPT_RANGES, "none")
                        .body(Body::empty())
                        .unwrap();
                }
                if gets.fetch_add(1, Ordering::SeqCst) < fail_first {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_LENGTH, payload.len().to_string())
                    .body(Body::from(payload.as_ref().clone()))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, gets, handle)
}

fn spawn_queue_with_fast_retries(engine: Arc<DownloadEngine>) -> crate::queue::QueueHandle {
    let (mut manager, handle) = QueueManager::new(engine, 1, 16);
    manager.set_retry_base_delay(Duration::from_millis(10));
    tokio::spawn(manager.run());
    handle
}

async fn wait_for_state(
    handle: &crate::queue::QueueHandle,
    id: Uuid,
    want: impl Fn(&TaskState) -> bool,
    what: &str,
) -> TaskState {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(state) = handle.get_task_state(id).await {
            if want(&state) {
                return state;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn transient_failures_are_retried_automatically_up_to_max_retries() {
    let payload = make_payload(48 * 1024);
    let config = DownloadConfig {
        max_connections_per_task: 1,
        ..Default::default()
    };

    // Two 503s, then success: completes on its own with retry_count == 2.
    let (addr, gets, server) = spawn_flaky_server(payload.clone(), 2).await;
    let engine = Arc::new(DownloadEngine::new(config.clone()).expect("engine"));
    let handle = spawn_queue_with_fast_retries(engine.clone());
    let tmp = TempDir::new().unwrap();
    let task = make_task(addr, &tmp, "flaky.bin");
    let id = task.id;
    handle.enqueue(task).await.unwrap();

    wait_for_state(&handle, id, |s| *s == TaskState::Completed, "retried task to complete").await;
    let done = handle.get_task(id).await.unwrap();
    assert_eq!(done.retry_count, 2);
    assert_eq!(gets.load(Ordering::SeqCst), 3);
    assert_eq!(tokio::fs::read(tmp.path().join("flaky.bin")).await.unwrap(), payload);
    handle.shutdown().await.unwrap();
    server.abort();

    // Always 503 with max_retries = 1: one retry, then it stays Failed.
    let (addr, gets, server) = spawn_flaky_server(payload, usize::MAX).await;
    let handle = spawn_queue_with_fast_retries(engine);
    let mut task = make_task(addr, &tmp, "down.bin");
    task.max_retries = 1;
    let id = task.id;
    handle.enqueue(task).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while gets.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline, "retry never happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await; // room for a wrongful extra retry
    let state = handle.get_task_state(id).await.unwrap();
    assert!(matches!(state, TaskState::Failed { .. }), "got {state:?}");
    assert_eq!(gets.load(Ordering::SeqCst), 2, "exactly one automatic retry");
    assert_eq!(handle.get_task(id).await.unwrap().retry_count, 1);
    handle.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn permanent_failures_are_not_retried() {
    let app = Router::new().route(
        "/file",
        any(|method: Method| async move {
            if method == Method::HEAD {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_LENGTH, "1024")
                    .body(Body::empty())
                    .unwrap()
            } else {
                StatusCode::FORBIDDEN.into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let engine = Arc::new(DownloadEngine::new(DownloadConfig::default()).expect("engine"));
    let handle = spawn_queue_with_fast_retries(engine);
    let tmp = TempDir::new().unwrap();
    let task = make_task(addr, &tmp, "forbidden.bin");
    let id = task.id;
    handle.enqueue(task).await.unwrap();

    wait_for_state(&handle, id, |s| matches!(s, TaskState::Failed { .. }), "403 to fail").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(matches!(handle.get_task_state(id).await, Some(TaskState::Failed { .. })));
    assert_eq!(handle.get_task(id).await.unwrap().retry_count, 0);
    handle.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn resume_sent_right_after_pause_is_not_lost() {
    let payload = make_payload(64 * 1024);
    let mut state = MockServerState::new(payload.clone(), "\"pause-race\"");
    state.chunk_delay = Some(Duration::from_millis(20));
    let (addr, server) = spawn_mock_server(state).await;

    let config = DownloadConfig {
        max_connections_per_task: 1,
        ..Default::default()
    };
    let engine = Arc::new(DownloadEngine::new(config).expect("engine"));
    let handle = QueueManager::spawn(engine, 1, 16);
    let tmp = TempDir::new().unwrap();
    let task = make_task(addr, &tmp, "race.bin");
    let id = task.id;
    handle.enqueue(task).await.unwrap();

    wait_for_state(&handle, id, |s| *s == TaskState::Downloading, "download to start").await;
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Back to back, as a double click on pause/resume would send them: the worker is
    // still stopping when `resume` arrives.
    handle.pause(id).await.unwrap();
    handle.resume(id).await.unwrap();

    wait_for_state(&handle, id, |s| *s == TaskState::Completed, "resumed task to complete").await;
    assert_eq!(tokio::fs::read(tmp.path().join("race.bin")).await.unwrap(), payload);
    handle.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn checksum_is_verified_and_a_mismatch_fails_and_resets_progress() {
    use sha2::Digest;

    let payload = make_payload(40 * 1024);
    let state = MockServerState::new(payload.clone(), "\"checksum\"");
    let (addr, server) = spawn_mock_server(state).await;
    let engine = DownloadEngine::new(DownloadConfig::default()).expect("engine");
    let tmp = TempDir::new().unwrap();

    let digest: String = sha2::Sha256::digest(&payload)
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect();

    // Matching checksum, in an alternative spelling (algorithm name with dash, `=`, upper case).
    let mut ok_task = make_task(addr, &tmp, "good.bin");
    ok_task.checksum = Some(format!("SHA-256={digest}"));
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);
    engine.download(&mut ok_task, rx, None).await.expect("checksum matches");
    assert_eq!(ok_task.state, TaskState::Completed);

    // Wrong checksum: fails, is not retried as transient, and progress is reset so that a
    // resume downloads the file again rather than re-checking the same bytes.
    let mut bad_task = make_task(addr, &tmp, "bad.bin");
    bad_task.checksum = Some(format!("sha256:{}", "0".repeat(64)));
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);
    let err = engine.download(&mut bad_task, rx, None).await.expect_err("mismatch");
    assert!(matches!(err, DownloadError::ChecksumMismatch { .. }), "got {err:?}");
    assert!(!err.is_transient());
    assert!(matches!(bad_task.state, TaskState::Failed { .. }));
    assert_eq!(bad_task.downloaded_bytes, 0);
    assert!(bad_task.chunks.iter().all(|c| c.downloaded_bytes == 0 && !c.completed));

    // An unsupported algorithm is skipped instead of failing a good download.
    let mut md5_task = make_task(addr, &tmp, "md5.bin");
    md5_task.checksum = Some("md5:d41d8cd98f00b204e9800998ecf8427e".to_string());
    let (_tx, rx) = tokio::sync::watch::channel(DownloadControl::Run);
    engine.download(&mut md5_task, rx, None).await.expect("unknown algorithm is skipped");
    assert_eq!(md5_task.state, TaskState::Completed);

    server.abort();
}
