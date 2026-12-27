//! Settings, read once from the environment at startup.

use crate::logfile::Limits;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, PartialEq, Eq)]
pub struct Config {
    pub socket_path: PathBuf,
    pub log_dir: PathBuf,
    pub log_limits: Limits,
    pub http_addr: String,
    /// Bounds each shutdown phase (closing connections, draining the writer).
    pub shutdown_grace: Duration,
}

impl Config {
    pub fn from_env() -> Self {
        Self::load(|name| std::env::var(name).ok())
    }

    fn load(get: impl Fn(&str) -> Option<String>) -> Self {
        let or = |name: &str, default: &str| get(name).unwrap_or_else(|| default.to_string());
        let mib = |name: &str, default: u64| {
            let n = get(name).and_then(|v| v.parse().ok()).filter(|n| *n > 0);
            n.unwrap_or(default).saturating_mul(1 << 20)
        };
        Self {
            socket_path: or("RUST_SOCKET_PATH", "/tmp/io_rust_engine.sock").into(),
            log_dir: "./logs".into(),
            log_limits: Limits {
                max_file_bytes: mib("RUST_LOG_FILE_MAX_MB", 100),
                max_total_bytes: mib("RUST_LOG_TOTAL_MAX_MB", 1500),
            },
            http_addr: or("RUST_METRICS_ADDR", "0.0.0.0:9090"),
            shutdown_grace: Duration::from_secs(
                get("RUST_SHUTDOWN_GRACE_SECS")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(10),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let c = Config::load(|_| None);
        assert_eq!(c.socket_path, PathBuf::from("/tmp/io_rust_engine.sock"));
        assert_eq!(c.log_dir, PathBuf::from("./logs"));
        assert_eq!(c.http_addr, "0.0.0.0:9090");
        assert_eq!(c.log_limits.max_file_bytes, 100 << 20);
        assert_eq!(c.log_limits.max_total_bytes, 1500 << 20);
        assert_eq!(c.shutdown_grace, Duration::from_secs(10));
    }

    #[test]
    fn environment_overrides() {
        let c = Config::load(|name| match name {
            "RUST_SOCKET_PATH" => Some("/run/x.sock".into()),
            "RUST_SHUTDOWN_GRACE_SECS" => Some("3".into()),
            _ => None,
        });
        assert_eq!(c.socket_path, PathBuf::from("/run/x.sock"));
        assert_eq!(c.shutdown_grace, Duration::from_secs(3));
    }

    #[test]
    fn zero_log_size_falls_back_to_default() {
        let c = Config::load(|name| name.starts_with("RUST_LOG_").then(|| "0".into()));
        assert_eq!(c.log_limits, Config::load(|_| None).log_limits);
    }

    #[test]
    fn invalid_grace_falls_back_to_default() {
        let c = Config::load(|name| (name == "RUST_SHUTDOWN_GRACE_SECS").then(|| "soon".into()));
        assert_eq!(c.shutdown_grace, Duration::from_secs(10));
    }
}
