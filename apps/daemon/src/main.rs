use tracing_subscriber::EnvFilter;
use vortex_daemon::{DaemonConfig, DaemonService};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = DaemonConfig::from_env()?;
    let bind_addr = config.bind_addr;
    let token_was_configured = config.api_token.is_some();
    let token_path = config
        .db_path
        .parent()
        .map(|dir| dir.join("vortex-api.token"))
        .unwrap_or_else(|| "vortex-api.token".into());

    tracing::info!(
        bind_addr = %bind_addr,
        db_path = %config.db_path.display(),
        download_dir = %config.default_download_dir.display(),
        max_concurrent = config.max_concurrent_downloads,
        "starting vortex-daemon"
    );

    let service = DaemonService::start(config).await?;
    if !token_was_configured {
        // A generated token is only useful if clients can read it: store it next to the
        // database (inside the user's own profile by default) instead of logging it.
        std::fs::write(&token_path, service.api_token())?;
        tracing::info!(
            token_file = %token_path.display(),
            "API token written; clients must send it as `Authorization: Bearer <token>`"
        );
    }
    let api_state = service.api_state();

    let serve_result = vortex_api::serve(bind_addr, api_state, async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => tracing::info!("received Ctrl+C, shutting down vortex-daemon"),
            Err(err) => tracing::warn!(error = %err, "failed waiting for Ctrl+C signal"),
        }
    })
    .await;

    if let Err(err) = service.shutdown().await {
        tracing::warn!(error = %err, "daemon shutdown completed with errors");
    }

    serve_result?;
    tracing::info!("vortex-daemon stopped cleanly");
    Ok(())
}
