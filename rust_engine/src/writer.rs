//! The single disk-writer task: appends records to the log files and replies
//! to each sender after the line is written and flushed.

use crate::logfile::LogFiles;
use crate::metrics;
use crate::state::AppState;
use chrono::Local;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};

pub struct PendingLog {
    pub line: String,
    pub ack: oneshot::Sender<Result<(), String>>,
}

/// Runs until every sender is dropped, then fsyncs the current file. If no file
/// can be opened, records are answered with an error and opening is retried
/// with the next record.
pub async fn run_writer(
    mut files: LogFiles,
    mut rx: mpsc::Receiver<PendingLog>,
    state: Arc<AppState>,
) {
    state.writer_alive.store(true, Ordering::SeqCst);
    let dir = files.dir().display().to_string();
    match files.prepare(Local::now().date_naive()).await {
        Ok(()) => {
            state.writer_ready.store(true, Ordering::SeqCst);
            log_info!("disk writer ready", "dir": dir);
        }
        Err(e) => {
            log_error!("cannot open a log file", "dir": dir, "error": e.to_string());
            state.set_error(format!("open log file in {dir}: {e}"));
        }
    }

    let mut failure_streak: u64 = 0;
    while let Some(pending) = rx.recv().await {
        metrics::RUST_WRITER_QUEUE_DEPTH.set(rx.len() as i64);

        let result = files.append(&pending.line, Local::now().date_naive()).await;
        match &result {
            Ok(()) => {
                metrics::RUST_WRITE_BYTES_TOTAL.inc_by(pending.line.len() as u64);
                metrics::RUST_RECORDS_WRITTEN_TOTAL.inc();
                if failure_streak > 0 {
                    log_info!("disk writes recovered", "previous_failures": failure_streak);
                    failure_streak = 0;
                }
                state.writer_ready.store(true, Ordering::SeqCst);
                state.last_write_ok.store(true, Ordering::SeqCst);
            }
            Err(msg) => {
                failure_streak += 1;
                // Log the first failure and then every 1000th to avoid floods.
                if failure_streak == 1 || failure_streak.is_multiple_of(1000) {
                    log_error!("disk write failed", "dir": dir, "error": msg, "consecutive_failures": failure_streak);
                }
                state.set_error(msg.clone());
                state.last_write_ok.store(false, Ordering::SeqCst);
            }
        }
        let _ = pending.ack.send(result);
    }

    metrics::RUST_WRITER_QUEUE_DEPTH.set(0);
    match files.close().await {
        Ok(()) => log_info!("disk writer stopped; file flushed and synced", "dir": dir),
        Err(e) => {
            log_error!("disk writer stopped; fsync failed", "dir": dir, "error": e.to_string())
        }
    }
    state.writer_alive.store(false, Ordering::SeqCst);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logfile::{Limits, tests::temp_dir};
    use std::path::PathBuf;

    const LIMITS: Limits = Limits {
        max_file_bytes: 1 << 20,
        max_total_bytes: 1 << 24,
    };

    async fn send(tx: &mpsc::Sender<PendingLog>, line: &str) -> Result<(), String> {
        let (ack, reply) = oneshot::channel();
        let line = line.into();
        tx.send(PendingLog { line, ack }).await.unwrap();
        reply.await.unwrap()
    }

    #[tokio::test]
    async fn writes_acks_and_syncs_on_close() {
        let dir = temp_dir("writes");
        let state = Arc::new(AppState::new());
        let (tx, rx) = mpsc::channel(8);
        let files = LogFiles::new(dir.clone(), LIMITS);
        let task = tokio::spawn(run_writer(files, rx, state.clone()));

        for i in 0..3 {
            assert_eq!(send(&tx, &format!("line{i}\n")).await, Ok(()));
        }
        assert!(
            state.ready().is_err(),
            "listener not bound yet, so not ready"
        );
        state.listener_ready.store(true, Ordering::SeqCst);
        assert!(state.ready().is_ok());

        drop(tx);
        task.await.unwrap();
        let file = std::fs::read_dir(&dir).unwrap().next().unwrap().unwrap();
        assert_eq!(
            std::fs::read_to_string(file.path()).unwrap(),
            "line0\nline1\nline2\n"
        );
        assert!(!state.writer_alive.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn open_failure_rejects_records_then_recovers() {
        let dir: PathBuf = temp_dir("open_failure").join("missing");
        let state = Arc::new(AppState::new());
        state.listener_ready.store(true, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(8);
        let files = LogFiles::new(dir.clone(), LIMITS);
        let task = tokio::spawn(run_writer(files, rx, state.clone()));

        assert!(send(&tx, "x\n").await.unwrap_err().contains("open"));
        assert!(state.ready().unwrap_err().contains("disk writer not ready"));

        std::fs::create_dir(&dir).unwrap();
        assert_eq!(send(&tx, "x\n").await, Ok(()));
        assert!(state.ready().is_ok());

        drop(tx);
        task.await.unwrap();
    }
}
