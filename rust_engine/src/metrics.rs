//! Prometheus metrics, registered on the default registry.

use prometheus::{
    Histogram, IntCounter, IntCounterVec, IntGauge, register_histogram, register_int_counter,
    register_int_counter_vec, register_int_gauge,
};
use std::sync::LazyLock;

pub static RUST_WRITE_BYTES_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_write_bytes_total",
        "Total log bytes written and flushed by the Rust file writer"
    )
    .unwrap()
});
pub static RUST_RECORDS_WRITTEN_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_records_written_total",
        "Total records written and flushed (each acknowledged with OK)"
    )
    .unwrap()
});
pub static RUST_DISK_FLUSH_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    register_histogram!(
        "rust_disk_flush_duration_seconds",
        "Duration of successful flushes of the buffered log writer",
        vec![
            0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
            0.05, 0.1, 0.25, 0.5, 1.0
        ]
    )
    .unwrap()
});
pub static RUST_DISK_WRITE_FAILURES_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_disk_write_failures_total",
        "Total failed writes into the buffered log writer (includes records rejected because the log file could not be opened)"
    ).unwrap()
});
pub static RUST_DISK_FLUSH_FAILURES_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_disk_flush_failures_total",
        "Total failed flushes of the buffered log writer"
    )
    .unwrap()
});
pub static RUST_LOG_FILES_DELETED_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_log_files_deleted_total",
        "Old log files deleted to stay within the total size limit"
    )
    .unwrap()
});
pub static RUST_INVALID_LOGS_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_invalid_logs_total",
        "Total invalid JSON log entries rejected by the UDS listener"
    )
    .unwrap()
});
pub static RUST_WRITER_QUEUE_DEPTH: LazyLock<IntGauge> = LazyLock::new(|| {
    register_int_gauge!(
        "rust_writer_queue_depth",
        "Records waiting in the channel to the file writer"
    )
    .unwrap()
});
pub static RUST_UDS_CONNECTIONS_ACTIVE: LazyLock<IntGauge> = LazyLock::new(|| {
    register_int_gauge!("rust_uds_connections_active", "Open UDS client connections").unwrap()
});
pub static RUST_UDS_CONNECTIONS_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter!(
        "rust_uds_connections_total",
        "UDS client connections accepted"
    )
    .unwrap()
});
pub static RUST_UDS_ERRORS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    register_int_counter_vec!(
        "rust_uds_errors_total",
        "UDS errors by operation (accept, read, reply)",
        &["op"]
    )
    .unwrap()
});
/// Forces registration so every series is exported (at 0) from startup.
pub fn init() {
    LazyLock::force(&RUST_WRITE_BYTES_TOTAL);
    LazyLock::force(&RUST_RECORDS_WRITTEN_TOTAL);
    LazyLock::force(&RUST_DISK_FLUSH_DURATION);
    LazyLock::force(&RUST_DISK_WRITE_FAILURES_TOTAL);
    LazyLock::force(&RUST_DISK_FLUSH_FAILURES_TOTAL);
    LazyLock::force(&RUST_LOG_FILES_DELETED_TOTAL);
    LazyLock::force(&RUST_INVALID_LOGS_TOTAL);
    LazyLock::force(&RUST_WRITER_QUEUE_DEPTH);
    LazyLock::force(&RUST_UDS_CONNECTIONS_ACTIVE);
    LazyLock::force(&RUST_UDS_CONNECTIONS_TOTAL);
    for op in ["accept", "read", "reply"] {
        RUST_UDS_ERRORS_TOTAL.with_label_values(&[op]);
    }
}
