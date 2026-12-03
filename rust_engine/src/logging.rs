//! Minimal structured (JSON-lines) logging built on serde_json, so no extra
//! logging crates are needed. Level is taken from `RUST_LOG_LEVEL`
//! (debug, info, warn, error; default info).

use serde_json::{Map, Value, json};
use std::io::Write;
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }

    pub fn parse(s: &str) -> Level {
        match s.trim().to_ascii_lowercase().as_str() {
            "debug" => Level::Debug,
            "warn" | "warning" => Level::Warn,
            "error" => Level::Error,
            _ => Level::Info,
        }
    }
}

static MIN_LEVEL: OnceLock<Level> = OnceLock::new();

fn min_level() -> Level {
    *MIN_LEVEL.get_or_init(|| {
        std::env::var("RUST_LOG_LEVEL")
            .map(|v| Level::parse(&v))
            .unwrap_or(Level::Info)
    })
}

/// Builds one log line. `fields` must be a JSON object (or null).
pub fn format_line(level: Level, msg: &str, fields: Value) -> String {
    let mut obj = Map::new();
    obj.insert(
        "time".into(),
        json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
    );
    obj.insert("level".into(), json!(level.as_str()));
    obj.insert("service".into(), json!("rust_engine"));
    obj.insert("msg".into(), json!(msg));
    if let Value::Object(extra) = fields {
        for (k, v) in extra {
            obj.entry(k).or_insert(v);
        }
    }
    Value::Object(obj).to_string()
}

/// Writes one JSON log line to stdout if `level` is enabled.
pub fn log(level: Level, msg: &str, fields: Value) {
    if level < min_level() {
        return;
    }
    let line = format_line(level, msg, fields);
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
}

#[macro_export]
macro_rules! log_debug { ($msg:expr) => { $crate::logging::log($crate::logging::Level::Debug, $msg, serde_json::Value::Null) }; ($msg:expr, $($f:tt)+) => { $crate::logging::log($crate::logging::Level::Debug, $msg, serde_json::json!({$($f)+})) }; }
#[macro_export]
macro_rules! log_info { ($msg:expr) => { $crate::logging::log($crate::logging::Level::Info, $msg, serde_json::Value::Null) }; ($msg:expr, $($f:tt)+) => { $crate::logging::log($crate::logging::Level::Info, $msg, serde_json::json!({$($f)+})) }; }
#[macro_export]
macro_rules! log_warn { ($msg:expr) => { $crate::logging::log($crate::logging::Level::Warn, $msg, serde_json::Value::Null) }; ($msg:expr, $($f:tt)+) => { $crate::logging::log($crate::logging::Level::Warn, $msg, serde_json::json!({$($f)+})) }; }
#[macro_export]
macro_rules! log_error { ($msg:expr) => { $crate::logging::log($crate::logging::Level::Error, $msg, serde_json::Value::Null) }; ($msg:expr, $($f:tt)+) => { $crate::logging::log($crate::logging::Level::Error, $msg, serde_json::json!({$($f)+})) }; }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_is_valid_json_with_fields() {
        let line = format_line(Level::Warn, "disk slow", json!({"path": "/x", "ms": 12}));
        let v: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["level"], "WARN");
        assert_eq!(v["msg"], "disk slow");
        assert_eq!(v["service"], "rust_engine");
        assert_eq!(v["path"], "/x");
        assert_eq!(v["ms"], 12);
        assert!(v["time"].as_str().unwrap().ends_with('Z'));
    }

    #[test]
    fn fields_cannot_override_core_keys() {
        let line = format_line(
            Level::Info,
            "real",
            json!({"msg": "fake", "level": "ERROR"}),
        );
        let v: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["msg"], "real");
        assert_eq!(v["level"], "INFO");
    }

    #[test]
    fn parse_levels() {
        assert_eq!(Level::parse("DEBUG"), Level::Debug);
        assert_eq!(Level::parse("warn"), Level::Warn);
        assert_eq!(Level::parse("bogus"), Level::Info);
    }
}
