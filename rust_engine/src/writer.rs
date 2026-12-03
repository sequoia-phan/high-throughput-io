//! The single disk-writer task: appends records to the log file and replies
//! to each sender after the line is written and flushed.

use crate::metrics;
use crate::state::AppState;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc, oneshot};

pub struct PendingLog {
    pub line: String,
    pub ack: oneshot::Sender<Result<(), String>>,
}

/// Runs until every sender is dropped, then flushes and fsyncs the file.
pub async fn run_writer(path: PathBuf, mut rx: mpsc::Receiver<PendingLog>, state: Arc<AppState>) {
    state.writer_alive.store(true, Ordering::SeqCst);
    let file = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
    {
        Ok(f) => f,
        Err(e) => {
            let msg = format!("open {}: {}", path.display(), e);
            log_error!("cannot open log file; rejecting all records", "path": path.display().to_string(), "error": e.to_string());
            state.set_error(msg.clone());
            // Keep answering so clients get ERR instead of hanging.
            while let Some(pending) = rx.recv().await {
                metrics::RUST_DISK_WRITE_FAILURES_TOTAL.inc();
                let _ = pending.ack.send(Err(msg.clone()));
            }
            state.writer_alive.store(false, Ordering::SeqCst);
            return;
        }
    };
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    state.writer_ready.store(true, Ordering::SeqCst);
    log_info!("disk writer ready", "path": path.display().to_string());

    let mut failure_streak: u64 = 0;
    while let Some(pending) = rx.recv().await {
        metrics::RUST_WRITER_QUEUE_DEPTH.set(rx.len() as i64);

        let result = match writer.write_all(pending.line.as_bytes()).await {
            Err(e) => {
                metrics::RUST_DISK_WRITE_FAILURES_TOTAL.inc();
                Err(format!("write: {e}"))
            }
            Ok(()) => {
                let started = Instant::now();
                match writer.flush().await {
                    Ok(()) => {
                        metrics::RUST_DISK_FLUSH_DURATION.observe(started.elapsed().as_secs_f64());
                        Ok(())
                    }
                    Err(e) => {
                        metrics::RUST_DISK_FLUSH_FAILURES_TOTAL.inc();
                        Err(format!("flush: {e}"))
                    }
                }
            }
        };

        match result {
            Ok(()) => {
                metrics::RUST_WRITE_BYTES_TOTAL.inc_by(pending.line.len() as u64);
                metrics::RUST_RECORDS_WRITTEN_TOTAL.inc();
                if failure_streak > 0 {
                    log_info!("disk writes recovered", "previous_failures": failure_streak);
                    failure_streak = 0;
                }
                state.last_write_ok.store(true, Ordering::SeqCst);
                let _ = pending.ack.send(Ok(()));
            }
            Err(msg) => {
                failure_streak += 1;
                // Log the first failure and then every 1000th to avoid floods.
                if failure_streak == 1 || failure_streak.is_multiple_of(1000) {
                    log_error!("disk write failed", "path": path.display().to_string(), "error": msg, "consecutive_failures": failure_streak);
                }
                state.set_error(msg.clone());
                state.last_write_ok.store(false, Ordering::SeqCst);
                let _ = pending.ack.send(Err(msg));
            }
        }
    }

    metrics::RUST_WRITER_QUEUE_DEPTH.set(0);
    let flushed = writer.flush().await;
    let synced = writer.get_ref().sync_all().await;
    match (flushed, synced) {
        (Ok(()), Ok(())) => {
            log_info!("disk writer stopped; file flushed and synced", "path": path.display().to_string())
        }
        (f, s) => log_error!("disk writer stopped with errors", "path": path.display().to_string(),
            "flush_error": f.err().map(|e| e.to_string()), "sync_error": s.err().map(|e| e.to_string())),
    }
    state.writer_alive.store(false, Ordering::SeqCst);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("rust_engine_test_{}_{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("app.log")
    }

    #[tokio::test]
    async fn writes_acks_and_syncs_on_close() {
        let path = temp_path("writes");
        let state = Arc::new(AppState::new());
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(run_writer(path.clone(), rx, state.clone()));

        for i in 0..3 {
            let (ack_tx, ack_rx) = oneshot::channel();
            tx.send(PendingLog {
                line: format!("line{i}\n"),
                ack: ack_tx,
            })
            .await
            .unwrap();
            assert_eq!(ack_rx.await.unwrap(), Ok(()));
        }
        assert!(
            state.ready().is_err(),
            "listener not bound yet, so not ready"
        );
        state.listener_ready.store(true, Ordering::SeqCst);
        assert!(state.ready().is_ok());

        drop(tx);
        task.await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "line0\nline1\nline2\n"
        );
        assert!(!state.writer_alive.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn open_failure_rejects_records_and_fails_readiness() {
        let path = PathBuf::from("/nonexistent-dir-for-test/app.log");
        let state = Arc::new(AppState::new());
        state.listener_ready.store(true, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(run_writer(path, rx, state.clone()));

        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(PendingLog {
            line: "x\n".into(),
            ack: ack_tx,
        })
        .await
        .unwrap();
        let reply = ack_rx.await.unwrap();
        assert!(reply.unwrap_err().contains("open"));
        let ready = state.ready();
        assert!(ready.unwrap_err().contains("disk writer not ready"));

        drop(tx);
        task.await.unwrap();
    }
}
