//! Tauri v2 desktop shell entry module for Vortex.

pub mod commands;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tauri::Manager;
use tracing_subscriber::EnvFilter;
use vortex_core::{DownloadTask, Package, TaskId};
use vortex_daemon::{DaemonConfig, DaemonService};

use crate::commands::{AddTaskRequest, AnalyzedUrlItem, DaemonClient, SpeedLimitSetting};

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

fn resolve_daemon_config(app: &tauri::App) -> DaemonConfig {
    let mut config = DaemonConfig::from_env().unwrap_or_default();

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
) {
    let bind_addr = config.bind_addr;
    let listener = match tokio::net::TcpListener::bind(bind_addr).await {
        Ok(listener) => listener,
        Err(err) if err.kind() == std::io::ErrorKind::AddrInUse => {
            tracing::info!(
                addr = %bind_addr,
                "external Vortex daemon already listening; reusing existing instance"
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

/// Initializes and runs the Tauri v2 desktop application with an embedded Vortex daemon.
pub fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let shutdown_slot: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>> =
        Arc::new(Mutex::new(Some(shutdown_tx)));
    let setup_shutdown_rx = Arc::new(Mutex::new(Some(shutdown_rx)));

    let app = tauri::Builder::default()
        .manage(DaemonClient::default_local())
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
            let config = resolve_daemon_config(app);
            let rx = {
                let mut guard = setup_shutdown_rx
                    .lock()
                    .map_err(|_| anyhow::anyhow!("shutdown receiver lock poisoned"))?;
                guard.take()
            };
            if let Some(rx) = rx {
                tauri::async_runtime::spawn(run_embedded_daemon(config, rx));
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
        ])
        .build(tauri::generate_context!())?;

    let exit_shutdown_slot = Arc::clone(&shutdown_slot);
    app.run(move |_app_handle, event| {
        if let tauri::RunEvent::Exit = event {
            if let Ok(mut guard) = exit_shutdown_slot.lock() {
                if let Some(tx) = guard.take() {
                    let _ = tx.send(());
                }
            }
        }
    });

    Ok(())
}
