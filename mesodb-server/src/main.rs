// mesodb-server/src/main.rs

const LOGO: &str = concat!(
    "\x1b[35m",
    r#"
 /░░░░░    /█▀▀▀     /░░░    /░░░    /░░░     /█▀▀█
  ▒ ▒ ▒   │ ▓▓▓     │ ▒_/   │_▒/▒   │-▒_/▒   │ ▓▓▓▓▓
│ ▓ ▓ ▓   │_▒_/     │/_▓    │ ▓ ▓   │ ▓│ ▓   │_▒__/▒
│ █ █ █   │ ░░░░    /███    │ ███   │ ███/   │ ░░░░░
│/  / /   │/___/   │/__/    │/__/   │/__/    │/____/
"#,
    "\x1b[0m"
);

use mimalloc::MiMalloc;
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use futures::TryStreamExt;
use mesodb_core::{db::MesoDb, schema::SchemaMap};
use mesodb_server::{
    config::ServerConfig, flight::MesoFlightServer, routes::build_router, state::AppState,
};
use tokio::{net::TcpListener, sync::watch};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server as TonicServer;

async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            break;
        }
    }
}

#[tokio::main]
async fn main() -> color_eyre::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    println!("{LOGO}");
    color_eyre::install()?;

    let server_config = ServerConfig::load()?;
    let db_path = server_config.db_file_path();

    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    tracing::info!(
        db_path = %db_path.display(),
        profile = ?server_config.storage_profile,
        wal_sync_mode = ?server_config.wal_sync_mode,
        auth_enabled = server_config.api_key.is_some(),
        max_body_bytes = server_config.max_body_bytes,
        default_query_timeout_ms = server_config.default_query_timeout_ms,
        "Initializing MesoDB engine..."
    );

    let db = Arc::new(MesoDb::open(
        &db_path,
        SchemaMap::new(),
        server_config.to_core_config(),
    )?);
    let state = AppState::new(Arc::clone(&db), server_config.clone());

    // Pre-bind both TCP listeners before launching tasks so bind/port errors fail fast.
    let http_listener = TcpListener::bind(server_config.http_addr).await?;
    let http_bound_addr = http_listener.local_addr()?;

    let flight_listener = TcpListener::bind(server_config.flight_addr).await?;
    let flight_bound_addr = flight_listener.local_addr()?;
    let flight_incoming = TcpListenerStream::new(flight_listener).map_ok(|socket| {
        let _ = socket.set_nodelay(true);
        socket
    });

    let app = build_router(Arc::clone(&state));
    let flight_svc = FlightServiceServer::new(MesoFlightServer::from_state(Arc::clone(&state)))
        .max_decoding_message_size(server_config.max_body_bytes);

    // Pre-register Unix SIGTERM handler before spawning so errors propagate via `?` without `.unwrap()`.
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let signal_tx = shutdown_tx.clone();
    let signal_task = tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }

        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }

        tracing::info!("Shutdown signal received; draining HTTP and Arrow Flight servers...");
        let _ = signal_tx.send(true);
    });

    tracing::info!("MesoDB HTTP API online at http://{}", http_bound_addr);
    tracing::info!(
        "MesoDB Arrow Flight RPC online at grpc://{}",
        flight_bound_addr
    );

    let http_rx = shutdown_rx.clone();
    let http_shutdown_tx = shutdown_tx.clone();
    let http_task = async move {
        let res = axum::serve(http_listener, app)
            .with_graceful_shutdown(wait_for_shutdown(http_rx))
            .await;
        if let Err(ref err) = res {
            tracing::error!(error = %err, "HTTP server exited with error; signaling peer shutdown");
        }
        let _ = http_shutdown_tx.send(true);
        res
    };

    let grpc_rx = shutdown_rx;
    let grpc_shutdown_tx = shutdown_tx;
    let grpc_task = async move {
        let res = TonicServer::builder()
            .tcp_nodelay(true)
            .add_service(flight_svc)
            .serve_with_incoming_shutdown(flight_incoming, wait_for_shutdown(grpc_rx))
            .await;
        if let Err(ref err) = res {
            tracing::error!(
                error = %err,
                "Arrow Flight gRPC server exited with error; signaling peer shutdown"
            );
        }
        let _ = grpc_shutdown_tx.send(true);
        res
    };

    let (http_res, grpc_res) = tokio::join!(http_task, grpc_task);
    signal_task.abort();

    tracing::info!("Network listeners drained; flushing and shutting down MesoDB engine...");
    db.shutdown().await?;

    http_res?;
    grpc_res?;

    Ok(())
}
