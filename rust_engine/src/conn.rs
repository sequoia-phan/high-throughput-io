//! Per-connection protocol: read one JSON line, hand it to the writer, wait for
//! the result and reply `OK` or `ERR <reason>`, then read the next line.

use crate::metrics;
use crate::writer::PendingLog;
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Debug, Deserialize)]
#[allow(dead_code)] // fields are parsed only to validate the record shape
struct LogEntry {
    client_id: String,
    timestamp: i64,
    level: String,
    message: String,
    #[serde(default)]
    payload: Option<Value>,
}

/// Why a connection ended; used for logging.
#[derive(Debug, PartialEq, Eq)]
pub enum CloseReason {
    ClientClosed,
    Shutdown,
    ReadError,
    ReplyError,
    WriterGone,
}

impl CloseReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            CloseReason::ClientClosed => "client_closed",
            CloseReason::Shutdown => "shutdown",
            CloseReason::ReadError => "read_error",
            CloseReason::ReplyError => "reply_error",
            CloseReason::WriterGone => "writer_gone",
        }
    }
}

/// Serves one client until it disconnects, an I/O error occurs, or shutdown
/// is signalled while the connection is idle (between records). A record that
/// has been read is always answered before shutdown is honoured.
pub async fn handle_connection<S>(
    stream: S,
    tx: mpsc::Sender<PendingLog>,
    mut shutdown: watch::Receiver<bool>,
) -> (CloseReason, u64)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let mut records: u64 = 0;

    loop {
        if *shutdown.borrow() {
            return (CloseReason::Shutdown, records);
        }
        line.clear();
        let read = tokio::select! {
            biased;
            _ = shutdown.changed() => return (CloseReason::Shutdown, records),
            r = reader.read_line(&mut line) => r,
        };
        match read {
            Ok(0) => return (CloseReason::ClientClosed, records),
            Ok(_) => {}
            Err(e) => {
                metrics::RUST_UDS_ERRORS_TOTAL
                    .with_label_values(&["read"])
                    .inc();
                log_warn!("uds read failed", "error": e.to_string());
                return (CloseReason::ReadError, records);
            }
        }

        let reply: String = if serde_json::from_str::<LogEntry>(&line).is_ok() {
            let (ack_tx, ack_rx) = oneshot::channel();
            if tx
                .send(PendingLog {
                    line: line.clone(),
                    ack: ack_tx,
                })
                .await
                .is_err()
            {
                log_error!("disk writer channel closed; dropping connection");
                return (CloseReason::WriterGone, records);
            }
            match ack_rx.await {
                Ok(Ok(())) => {
                    records += 1;
                    "OK\n".to_string()
                }
                Ok(Err(message)) => format!("ERR {}\n", message.replace('\n', " ")),
                Err(_) => return (CloseReason::WriterGone, records),
            }
        } else {
            metrics::RUST_INVALID_LOGS_TOTAL.inc();
            log_debug!("invalid log entry rejected", "bytes": line.len());
            "ERR invalid log entry\n".to_string()
        };

        if let Err(e) = reader.get_mut().write_all(reply.as_bytes()).await {
            metrics::RUST_UDS_ERRORS_TOTAL
                .with_label_values(&["reply"])
                .inc();
            log_warn!("uds reply failed", "error": e.to_string());
            return (CloseReason::ReplyError, records);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, duplex};

    /// A fake writer that acknowledges every record with `result`.
    fn fake_writer(result: Result<(), String>) -> mpsc::Sender<PendingLog> {
        let (tx, mut rx) = mpsc::channel::<PendingLog>(8);
        tokio::spawn(async move {
            while let Some(p) = rx.recv().await {
                let _ = p.ack.send(result.clone());
            }
        });
        tx
    }

    const VALID: &str = r#"{"client_id":"c","timestamp":1,"level":"INFO","message":"m"}"#;

    async fn exchange(input: &str, result: Result<(), String>) -> (String, CloseReason, u64) {
        let (client, server) = duplex(4096);
        let (_sd_tx, sd_rx) = watch::channel(false);
        let task = tokio::spawn(handle_connection(server, fake_writer(result), sd_rx));
        let (mut rd, mut wr) = tokio::io::split(client);
        wr.write_all(input.as_bytes()).await.unwrap();
        wr.shutdown().await.unwrap();
        let mut out = String::new();
        rd.read_to_string(&mut out).await.unwrap();
        let (reason, n) = task.await.unwrap();
        (out, reason, n)
    }

    #[tokio::test]
    async fn replies_ok_per_valid_record() {
        let (out, reason, n) = exchange(&format!("{VALID}\n{VALID}\n"), Ok(())).await;
        assert_eq!(out, "OK\nOK\n");
        assert_eq!(reason, CloseReason::ClientClosed);
        assert_eq!(n, 2);
    }

    #[tokio::test]
    async fn rejects_invalid_json() {
        let before = metrics::RUST_INVALID_LOGS_TOTAL.get();
        let (out, _, n) = exchange("not json\n", Ok(())).await;
        assert_eq!(out, "ERR invalid log entry\n");
        assert_eq!(n, 0);
        assert!(metrics::RUST_INVALID_LOGS_TOTAL.get() > before);
    }

    #[tokio::test]
    async fn forwards_writer_errors() {
        let (out, _, _) = exchange(&format!("{VALID}\n"), Err("flush: disk\nfull".into())).await;
        assert_eq!(out, "ERR flush: disk full\n");
    }

    #[tokio::test]
    async fn idle_connection_closes_on_shutdown() {
        let (_client, server) = duplex(4096);
        let (sd_tx, sd_rx) = watch::channel(false);
        let task = tokio::spawn(handle_connection(server, fake_writer(Ok(())), sd_rx));
        sd_tx.send(true).unwrap();
        let (reason, _) = tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("connection should close promptly")
            .unwrap();
        assert_eq!(reason, CloseReason::Shutdown);
    }
}
