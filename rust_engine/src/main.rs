#[macro_use]
mod logging;
mod conn;
mod http;
mod metrics;
mod state;
mod writer;

use chrono::Local;
use state::AppState;
use std::{
    error::Error, fs, path::Path, path::PathBuf, sync::Arc, sync::atomic::Ordering, time::Duration,
};
use tokio::{
    net::{TcpListener, UnixListener},
    signal::unix::{SignalKind, signal},
    sync::{mpsc, watch},
    task::JoinSet,
};
use writer::PendingLog;

const WRITER_QUEUE_CAPACITY: usize = 50_000;

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        log_error!("rust engine failed", "error": e.to_string());
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let socket_path = std::env::var("RUST_SOCKET_PATH")
        .unwrap_or_else(|_| "/tmp/io_rust_engine.sock".to_string());
    let log_dir = "./logs";
    let metrics_addr =
        std::env::var("RUST_METRICS_ADDR").unwrap_or_else(|_| "0.0.0.0:9090".to_string());
    let grace = Duration::from_secs(
        std::env::var("RUST_SHUTDOWN_GRACE_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10),
    );

    log_info!("starting rust engine",
        "socket": socket_path, "log_dir": log_dir, "http_addr": metrics_addr,
        "writer_queue_capacity": WRITER_QUEUE_CAPACITY, "shutdown_grace_secs": grace.as_secs());

    metrics::init();
    let state = Arc::new(AppState::new());

    // Register signal handlers before anything can block.
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    if !Path::new(log_dir).exists() {
        fs::create_dir_all(log_dir)?;
    }
    if Path::new(&socket_path).exists() {
        log_info!("removing stale socket file", "socket": socket_path);
        fs::remove_file(&socket_path)?;
    }

    // Operational HTTP endpoints (/metrics, /healthz, /readyz).
    match TcpListener::bind(&metrics_addr).await {
        Ok(listener) => {
            log_info!("http server listening", "addr": metrics_addr, "paths": "/metrics /healthz /readyz");
            tokio::spawn(http::serve(listener, state.clone()));
        }
        Err(e) => {
            log_error!("http server bind failed; metrics and probes unavailable", "addr": metrics_addr, "error": e.to_string());
        }
    }

    // Disk writer.
    let (tx, rx) = mpsc::channel::<PendingLog>(WRITER_QUEUE_CAPACITY);
    let log_file: PathBuf =
        format!("{}/app_{}.log", log_dir, Local::now().format("%Y-%m-%d")).into();
    let writer_task = tokio::spawn(writer::run_writer(log_file, rx, state.clone()));

    // UDS listener.
    let listener = UnixListener::bind(&socket_path)?;
    state.listener_ready.store(true, Ordering::SeqCst);
    log_info!("uds listener ready", "socket": socket_path);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut connections = JoinSet::new();

    let signal_name = loop {
        tokio::select! {
            _ = sigterm.recv() => break "SIGTERM",
            _ = sigint.recv() => break "SIGINT",
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    metrics::RUST_UDS_CONNECTIONS_TOTAL.inc();
                    metrics::RUST_UDS_CONNECTIONS_ACTIVE.inc();
                    log_debug!("uds client connected");
                    let tx = tx.clone();
                    let sd = shutdown_rx.clone();
                    connections.spawn(async move {
                        let (reason, records) = conn::handle_connection(stream, tx, sd).await;
                        metrics::RUST_UDS_CONNECTIONS_ACTIVE.dec();
                        log_debug!("uds client disconnected", "reason": reason.as_str(), "records": records);
                    });
                }
                Err(e) => {
                    metrics::RUST_UDS_ERRORS_TOTAL.with_label_values(&["accept"]).inc();
                    log_warn!("uds accept failed", "error": e.to_string());
                }
            },
            // Reap finished connection tasks so the set does not grow.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    };

    // Graceful shutdown: stop accepting, let connections finish their current
    // record, then let the writer drain its queue, flush and fsync.
    log_info!("shutdown signal received", "signal": signal_name, "open_connections": connections.len());
    state.shutting_down.store(true, Ordering::SeqCst);
    drop(listener);
    if let Err(e) = fs::remove_file(&socket_path) {
        log_warn!("could not remove socket file", "socket": socket_path, "error": e.to_string());
    }
    let _ = shutdown_tx.send(true);

    let drained = tokio::time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        log_warn!("connections did not close within the grace period; aborting them",
            "remaining": connections.len(), "grace_secs": grace.as_secs());
        connections.shutdown().await;
    }

    drop(tx); // last sender: the writer exits after draining its queue
    match tokio::time::timeout(grace, writer_task).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => log_error!("disk writer task panicked", "error": e.to_string()),
        Err(_) => {
            log_error!("disk writer did not finish within the grace period", "grace_secs": grace.as_secs())
        }
    }
    log_info!("shutdown complete");
    Ok(())
}
