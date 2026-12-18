//! Tauri v2 desktop shell entry module for Vortex.

pub mod commands;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tauri::Manager;
use tracing_subscriber::EnvFilter;
use vortex_core::{DownloadTask, Package, TaskId};
use vortex_daemon::{DaemonConfig, DaemonService};

use crate::commands::{AddTaskRequest, AnalyzedUrlItem, DaemonClient, SpeedLimitSetting};

/// Daemon address and token handed to the webview so it can open `/ws/events` directly.
#[derive(Debug, Clone, serde::Serialize)]
struct ApiConnection {
    base_url: String,
    token: Option<String>,
}

#[tauri::command]
fn get_api_connection(client: tauri::State<'_, DaemonClient>) -> ApiConnection {
    ApiConnection {
        base_url: client.base_url().to_string(),
        token: client.api_token().map(str::to_string),
    }
}

#[tauri::command]
async fn list_tasks(client: tauri::State<'_, DaemonClient>) -> Result<Vec<DownloadTask>, String> {
    commands::list_tasks(&client)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn list_packages(client: tauri::State<'_, DaemonClient>) -> Result<Vec<Package>, String> {
    commands::list_packages(&client)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn add_task(
    client: tauri::State<'_, DaemonClient>,
    request: AddTaskRequest,
) -> Result<DownloadTask, String> {
    commands::add_task(&client, request)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn pause_task(
    client: tauri::State<'_, DaemonClient>,
    task_id: TaskId,
) -> Result<Option<DownloadTask>, String> {
    commands::pause_task(&client, task_id)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn resume_task(
    client: tauri::State<'_, DaemonClient>,
    task_id: TaskId,
) -> Result<Option<DownloadTask>, String> {
    commands::resume_task(&client, task_id)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn delete_task(
    client: tauri::State<'_, DaemonClient>,
    task_id: TaskId,
) -> Result<(), String> {
    commands::delete_task(&client, task_id)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn analyze_urls(
    client: tauri::State<'_, DaemonClient>,
    urls: Vec<String>,
) -> Result<Vec<AnalyzedUrlItem>, String> {
    commands::analyze_urls(&client, urls)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn get_speed_limit(
    client: tauri::State<'_, DaemonClient>,
) -> Result<SpeedLimitSetting, String> {
    commands::get_speed_limit(&client)
        .await
        .map_err(|err| err.to_string())
}

#[tauri::command]
async fn set_speed_limit(
    client: tauri::State<'_, DaemonClient>,
    bytes_per_sec: Option<u64>,
) -> Result<SpeedLimitSetting, String> {
    commands::set_speed_limit(&client, bytes_per_sec)
        .await
        .map_err(|err| err.to_string())
}

fn resolve_daemon_config(app: &tauri::App, api_token: &str) -> DaemonConfig {
    let mut config = DaemonConfig::from_env().unwrap_or_default();
    config.api_token = Some(api_token.to_string());

    if std::env::var_os("VORTEX_DB_PATH").is_none() {
        if let Ok(app_data_dir) = app.path().app_data_dir() {
            config.db_path = app_data_dir.join("vortex.db");
        }
    }

    if std::env::var_os("VORTEX_DOWNLOAD_DIR").is_none() {
        if let Ok(download_dir) = app.path().download_dir() {
            config.default_download_dir = download_dir.join("Vortex");
        }
    }

    if !config.plugins_dir_explicit {
        let mut candidates: Vec<PathBuf> = Vec::new();
        if let Ok(res_dir) = app.path().resource_dir() {
            candidates.push(res_dir.join("resources").join("plugins"));
            candidates.push(res_dir.join("plugins"));
        }
        candidates.push(PathBuf::from("./plugins/examples"));

        if let Some(found) = candidates.into_iter().find(|p| p.is_dir()) {
            config.plugins_dir = Some(found);
        }
    }

    config
}

async fn run_embedded_daemon(
    config: DaemonConfig,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    done_tx: tokio::sync::oneshot::Sender<()>,
) {
    run_embedded_daemon_inner(config, shutdown_rx).await;
    // Dropping or sending both wake the exit handler; send explicitly for clarity.
    let _ = done_tx.send(());
}

async fn run_embedded_daemon_inner(
    config: DaemonConfig,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) {
    let bind_addr = config.bind_addr;
    let listener = match tokio::net::TcpListener::bind(bind_addr).await {
        Ok(listener) => listener,
        Err(err) if err.kind() == std::io::ErrorKind::AddrInUse => {
            tracing::warn!(
                addr = %bind_addr,
                "port already in use; reusing that process as the daemon. Requests will be \
                 rejected unless it was started with the same VORTEX_API_TOKEN"
            );
            return;
        }
        Err(err) => {
            tracing::error!(addr = %bind_addr, error = %err, "failed to bind embedded daemon port");
            return;
        }
    };

    let daemon = match DaemonService::start(config).await {
        Ok(daemon) => daemon,
        Err(err) => {
            tracing::error!(error = %err, "failed to initialize embedded Vortex daemon");
            return;
        }
    };

    tracing::info!(addr = %bind_addr, "embedded Vortex daemon listening");

    let api_state = daemon.api_state();
    let shutdown_signal = async move {
        let _ = shutdown_rx.await;
    };

    if let Err(err) = vortex_api::serve_with_listener(listener, api_state, shutdown_signal).await {
        tracing::error!(error = %err, "embedded Vortex daemon HTTP server exited with error");
    }

    if let Err(err) = daemon.shutdown().await {
        tracing::warn!(error = %err, "embedded Vortex daemon shutdown returned warning");
    }
}

/// Upper bound on how long app exit waits for the embedded daemon to pause and flush.
const DAEMON_SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Initializes and runs the Tauri v2 desktop application with an embedded Vortex daemon.
pub fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    // One token per launch: the embedded daemon requires it and only this process knows it.
    // VORTEX_API_TOKEN overrides it to talk to a separately started daemon.
    let env_config = DaemonConfig::from_env().unwrap_or_default();
    let api_token = env_config
        .api_token
        .clone()
        .unwrap_or_else(vortex_api::generate_api_token);
    let daemon_url = format!("http://{}", env_config.bind_addr);
    let setup_api_token = api_token.clone();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let shutdown_slot: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>> =
        Arc::new(Mutex::new(Some(shutdown_tx)));
    let setup_shutdown_rx = Arc::new(Mutex::new(Some(shutdown_rx)));

    // Signalled once the embedded daemon has paused downloads and flushed progress.
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let setup_done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let done_slot = Arc::new(Mutex::new(Some(done_rx)));

    let app = tauri::Builder::default()
        .manage(DaemonClient::with_token(daemon_url, Some(api_token)))
        .setup(move |app| {
            if let Some(window) = app.get_webview_window("main") {
                match tauri::image::Image::from_bytes(include_bytes!("../icons/128x128.png")) {
                    Ok(icon) => {
                        if let Err(err) = window.set_icon(icon) {
                            tracing::warn!(error = %err, "failed to apply runtime window icon");
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to decode embedded window icon");
                    }
                }
            }
            let config = resolve_daemon_config(app, &setup_api_token);
            let rx = {
                let mut guard = setup_shutdown_rx
                    .lock()
                    .map_err(|_| anyhow::anyhow!("shutdown receiver lock poisoned"))?;
                guard.take()
            };
            let done_tx = setup_done_tx
                .lock()
                .map_err(|_| anyhow::anyhow!("shutdown completion lock poisoned"))?
                .take();
            if let (Some(rx), Some(done_tx)) = (rx, done_tx) {
                tauri::async_runtime::spawn(run_embedded_daemon(config, rx, done_tx));
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            list_tasks,
            list_packages,
            add_task,
            pause_task,
            resume_task,
            delete_task,
            analyze_urls,
            get_speed_limit,
            set_speed_limit,
            get_api_connection,
        ])
        .build(tauri::generate_context!())?;

    let exit_shutdown_slot = Arc::clone(&shutdown_slot);
    app.run(move |app_handle, event| {
        // `RunEvent::Exit` fires when the process is already going away, so async daemon
        // shutdown (pausing workers, flushing chunk progress) never got to finish there.
        // Hold the exit, let the daemon stop cleanly (bounded), then exit for real.
        if let tauri::RunEvent::ExitRequested { api, .. } = &event {
            let shutdown_tx = exit_shutdown_slot.lock().ok().and_then(|mut g| g.take());
            if let Some(tx) = shutdown_tx {
                api.prevent_exit();
                let _ = tx.send(());
                let done_rx = done_slot.lock().ok().and_then(|mut g| g.take());
                let handle = app_handle.clone();
                tauri::async_runtime::spawn(async move {
                    if let Some(done_rx) = done_rx {
                        if tokio::time::timeout(DAEMON_SHUTDOWN_GRACE, done_rx)
                            .await
                            .is_err()
                        {
                            tracing::warn!("embedded daemon did not stop in time; exiting anyway");
                        }
                    }
                    // Second ExitRequested finds the slot empty and is not prevented.
                    handle.exit(0);
                });
            }
        }
    });

    Ok(())
}
