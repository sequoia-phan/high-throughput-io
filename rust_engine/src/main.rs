//! Storage engine: accepts newline-delimited JSON records on a Unix socket,
//! appends them to a log file and acknowledges each one.
//!
//! `conn` tasks (one per client) -> bounded channel -> one `writer` task -> file

#[macro_use]
mod logging;
mod config;
mod conn;
mod http;
mod logfile;
mod metrics;
mod state;
mod writer;

use config::Config;
use logfile::LogFiles;
use state::AppState;
use std::{error::Error, fs, path::Path, sync::Arc, sync::atomic::Ordering, time::Duration};
use tokio::{
    net::{TcpListener, UnixListener, UnixStream},
    signal::unix::{Signal, SignalKind, signal},
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use writer::PendingLog;

const WRITER_QUEUE_CAPACITY: usize = 50_000;

#[tokio::main]
async fn main() {
    if let Err(e) = run(Config::from_env()).await {
        log_error!("rust engine failed", "error": e.to_string());
        std::process::exit(1);
    }
}

async fn run(cfg: Config) -> Result<(), Box<dyn Error>> {
    let socket = cfg.socket_path.display().to_string();
    log_info!("starting rust engine",
        "socket": socket, "log_dir": cfg.log_dir.display().to_string(), "http_addr": cfg.http_addr,
        "log_file_max_bytes": cfg.log_limits.max_file_bytes, "log_total_max_bytes": cfg.log_limits.max_total_bytes,
        "writer_queue_capacity": WRITER_QUEUE_CAPACITY, "shutdown_grace_secs": cfg.shutdown_grace.as_secs());

    metrics::init();
    let state = Arc::new(AppState::new());

    // Register signal handlers before anything can block.
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    fs::create_dir_all(&cfg.log_dir)?;
    if cfg.socket_path.exists() {
        log_info!("removing stale socket file", "socket": socket);
        fs::remove_file(&cfg.socket_path)?;
    }

    start_http(&cfg.http_addr, state.clone()).await;

    let files = LogFiles::new(cfg.log_dir.clone(), cfg.log_limits);
    let (tx, rx) = mpsc::channel::<PendingLog>(WRITER_QUEUE_CAPACITY);
    let writer_task = tokio::spawn(writer::run_writer(files, rx, state.clone()));

    let listener = UnixListener::bind(&cfg.socket_path)?;
    state.listener_ready.store(true, Ordering::SeqCst);
    log_info!("uds listener ready", "socket": socket);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut connections = JoinSet::new();
    let signal_name = accept_until_signal(
        &listener,
        &mut connections,
        &tx,
        &shutdown_rx,
        &mut sigterm,
        &mut sigint,
    )
    .await;

    // Graceful shutdown: stop accepting, let connections finish their current
    // record, then let the writer drain its queue, flush and fsync.
    log_info!("shutdown signal received", "signal": signal_name, "open_connections": connections.len());
    state.shutting_down.store(true, Ordering::SeqCst);
    drop(listener);
    remove_socket(&cfg.socket_path);
    let _ = shutdown_tx.send(true);
    close_connections(connections, cfg.shutdown_grace).await;
    drop(tx); // last sender: the writer exits after draining its queue
    stop_writer(writer_task, cfg.shutdown_grace).await;
    log_info!("shutdown complete");
    Ok(())
}

/// Serves /metrics, /healthz and /readyz. A bind failure is logged but does
/// not stop the engine.
async fn start_http(addr: &str, state: Arc<AppState>) {
    match TcpListener::bind(addr).await {
        Ok(listener) => {
            log_info!("http server listening", "addr": addr, "paths": "/metrics /healthz /readyz");
            tokio::spawn(http::serve(listener, state));
        }
        Err(e) => {
            log_error!("http server bind failed; metrics and probes unavailable", "addr": addr, "error": e.to_string());
        }
    }
}

/// Spawns one task per client until SIGTERM or SIGINT; returns the signal name.
async fn accept_until_signal(
    listener: &UnixListener,
    connections: &mut JoinSet<()>,
    tx: &mpsc::Sender<PendingLog>,
    shutdown: &watch::Receiver<bool>,
    sigterm: &mut Signal,
    sigint: &mut Signal,
) -> &'static str {
    loop {
        tokio::select! {
            _ = sigterm.recv() => return "SIGTERM",
            _ = sigint.recv() => return "SIGINT",
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve_client(stream, tx.clone(), shutdown.clone()));
                }
                Err(e) => {
                    metrics::RUST_UDS_ERRORS_TOTAL.with_label_values(&["accept"]).inc();
                    log_warn!("uds accept failed", "error": e.to_string());
                }
            },
            // Reap finished connection tasks so the set does not grow.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

async fn serve_client(
    stream: UnixStream,
    tx: mpsc::Sender<PendingLog>,
    shutdown: watch::Receiver<bool>,
) {
    metrics::RUST_UDS_CONNECTIONS_TOTAL.inc();
    metrics::RUST_UDS_CONNECTIONS_ACTIVE.inc();
    log_debug!("uds client connected");
    let (reason, records) = conn::handle_connection(stream, tx, shutdown).await;
    metrics::RUST_UDS_CONNECTIONS_ACTIVE.dec();
    log_debug!("uds client disconnected", "reason": reason.as_str(), "records": records);
}

fn remove_socket(path: &Path) {
    if let Err(e) = fs::remove_file(path) {
        log_warn!("could not remove socket file", "socket": path.display().to_string(), "error": e.to_string());
    }
}

async fn close_connections(mut connections: JoinSet<()>, grace: Duration) {
    let drained = timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        log_warn!("connections did not close within the grace period; aborting them",
            "remaining": connections.len(), "grace_secs": grace.as_secs());
        connections.shutdown().await;
    }
}

async fn stop_writer(task: JoinHandle<()>, grace: Duration) {
    match timeout(grace, task).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => log_error!("disk writer task panicked", "error": e.to_string()),
        Err(_) => {
            log_error!("disk writer did not finish within the grace period", "grace_secs": grace.as_secs())
        }
    }
}
