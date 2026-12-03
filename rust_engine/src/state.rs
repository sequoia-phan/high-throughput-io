//! Process state shared by the listener, the writer and the HTTP endpoints.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Default)]
pub struct AppState {
    /// The UDS socket is bound and accepting connections.
    pub listener_ready: AtomicBool,
    /// The log file is open and the writer task is running.
    pub writer_ready: AtomicBool,
    /// The writer task is running (false once it exits or panics).
    pub writer_alive: AtomicBool,
    /// The most recent write+flush succeeded (true until the first failure).
    pub last_write_ok: AtomicBool,
    /// Shutdown has started.
    pub shutting_down: AtomicBool,
    last_error: Mutex<Option<String>>,
}

impl AppState {
    pub fn new() -> Self {
        let s = Self::default();
        s.last_write_ok.store(true, Ordering::SeqCst);
        s
    }

    pub fn set_error(&self, msg: impl Into<String>) {
        *self.last_error.lock().unwrap() = Some(msg.into());
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    /// Liveness: false only if the writer task died, which a restart fixes.
    pub fn live(&self) -> Result<(), String> {
        if self.writer_ready.load(Ordering::SeqCst) && !self.writer_alive.load(Ordering::SeqCst) {
            return Err("disk writer task exited".into());
        }
        Ok(())
    }

    /// Readiness: socket bound, writer usable, last write succeeded, not shutting down.
    pub fn ready(&self) -> Result<(), String> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err("shutting down".into());
        }
        if !self.listener_ready.load(Ordering::SeqCst) {
            return Err("uds listener not bound".into());
        }
        if !self.writer_ready.load(Ordering::SeqCst) || !self.writer_alive.load(Ordering::SeqCst) {
            return Err(format!(
                "disk writer not ready: {}",
                self.last_error().unwrap_or_else(|| "starting".into())
            ));
        }
        if !self.last_write_ok.load(Ordering::SeqCst) {
            return Err(format!(
                "last disk write failed: {}",
                self.last_error().unwrap_or_default()
            ));
        }
        Ok(())
    }
}
