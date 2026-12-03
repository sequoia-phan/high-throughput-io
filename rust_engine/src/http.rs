//! Tiny HTTP/1.1 server for operational endpoints (no web framework needed):
//!
//!   GET /metrics  Prometheus text format
//!   GET /healthz  liveness  (200 / 503, JSON)
//!   GET /readyz   readiness (200 / 503, JSON)

use crate::state::AppState;
use prometheus::{Encoder, TextEncoder};
use serde_json::json;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub struct Response {
    pub status: u16,
    pub content_type: String,
    pub body: Vec<u8>,
}

fn json_response(status: u16, body: serde_json::Value) -> Response {
    Response {
        status,
        content_type: "application/json".into(),
        body: body.to_string().into_bytes(),
    }
}

/// Maps a request line to a response. Pure, so it can be unit-tested.
pub fn route(method: &str, path: &str, state: &AppState) -> Response {
    if method != "GET" {
        return json_response(405, json!({"error": "method not allowed"}));
    }
    // Ignore any query string.
    let path = path.split('?').next().unwrap_or(path);
    match path {
        "/metrics" => {
            let encoder = TextEncoder::new();
            let mut body = Vec::new();
            if let Err(e) = encoder.encode(&prometheus::gather(), &mut body) {
                return json_response(500, json!({"error": e.to_string()}));
            }
            Response {
                status: 200,
                content_type: encoder.format_type().to_string(),
                body,
            }
        }
        "/healthz" => match state.live() {
            Ok(()) => json_response(200, json!({"status": "ok"})),
            Err(reason) => json_response(503, json!({"status": "unhealthy", "reason": reason})),
        },
        "/readyz" => match state.ready() {
            Ok(()) => json_response(200, json!({"status": "ready"})),
            Err(reason) => json_response(503, json!({"status": "not_ready", "reason": reason})),
        },
        _ => json_response(404, json!({"error": "not found"})),
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    }
}

pub async fn serve(listener: TcpListener, state: Arc<AppState>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let state = state.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle(stream, &state).await {
                        log_debug!("http connection failed", "error": e.to_string());
                    }
                });
            }
            Err(e) => {
                log_warn!("http accept failed", "error": e.to_string());
            }
        }
    }
}

async fn handle(mut stream: TcpStream, state: &AppState) -> std::io::Result<()> {
    // Drain the request headers first: closing a socket with unread data
    // makes the kernel send RST instead of FIN.
    let mut request = Vec::new();
    let mut chunk = [0u8; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut chunk).await?;
        if n == 0 || request.len() + n > 8192 {
            return Ok(());
        }
        request.extend_from_slice(&chunk[..n]);
    }

    let head = String::from_utf8_lossy(&request);
    let mut parts = head.lines().next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("/");
    let resp = route(method, path, state);

    let headers = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        resp.status,
        reason_phrase(resp.status),
        resp.content_type,
        resp.body.len(),
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(&resp.body).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn ready_state() -> AppState {
        let s = AppState::new();
        s.listener_ready.store(true, Ordering::SeqCst);
        s.writer_ready.store(true, Ordering::SeqCst);
        s.writer_alive.store(true, Ordering::SeqCst);
        s
    }

    #[test]
    fn readyz_reflects_state() {
        let s = ready_state();
        assert_eq!(route("GET", "/readyz", &s).status, 200);

        s.last_write_ok.store(false, Ordering::SeqCst);
        s.set_error("flush: No space left on device");
        let r = route("GET", "/readyz", &s);
        assert_eq!(r.status, 503);
        assert!(String::from_utf8(r.body).unwrap().contains("No space left"));

        s.last_write_ok.store(true, Ordering::SeqCst);
        s.shutting_down.store(true, Ordering::SeqCst);
        assert_eq!(route("GET", "/readyz", &s).status, 503);
    }

    #[test]
    fn healthz_fails_when_writer_dies() {
        let s = ready_state();
        assert_eq!(route("GET", "/healthz", &s).status, 200);
        s.writer_alive.store(false, Ordering::SeqCst);
        assert_eq!(route("GET", "/healthz", &s).status, 503);
    }

    #[test]
    fn metrics_and_unknown_paths() {
        crate::metrics::init();
        let s = ready_state();
        let r = route("GET", "/metrics?x=1", &s);
        assert_eq!(r.status, 200);
        let body = String::from_utf8(r.body).unwrap();
        assert!(body.contains("rust_write_bytes_total"));
        assert!(body.contains("rust_uds_errors_total{op=\"read\"}"));
        assert_eq!(route("GET", "/nope", &s).status, 404);
        assert_eq!(route("POST", "/metrics", &s).status, 405);
    }

    #[tokio::test]
    async fn serves_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, Arc::new(ready_state())));

        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        assert!(out.starts_with("HTTP/1.1 200 OK"), "{out}");
        assert!(out.ends_with(r#"{"status":"ok"}"#), "{out}");
    }
}
