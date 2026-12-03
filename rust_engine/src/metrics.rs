use lazy_static::lazy_static;
use prometheus::{
    Histogram, IntCounter, IntCounterVec, IntGauge, register_histogram, register_int_counter,
    register_int_counter_vec, register_int_gauge,
};

lazy_static! {
    pub static ref RUST_WRITE_BYTES_TOTAL: IntCounter = register_int_counter!(
        "rust_write_bytes_total",
        "Total log bytes written and flushed by the Rust file writer"
    )
    .unwrap();
    pub static ref RUST_RECORDS_WRITTEN_TOTAL: IntCounter = register_int_counter!(
        "rust_records_written_total",
        "Total records written and flushed (each acknowledged with OK)"
    )
    .unwrap();
    pub static ref RUST_DISK_FLUSH_DURATION: Histogram = register_histogram!(
        "rust_disk_flush_duration_seconds",
        "Duration of successful flushes of the buffered log writer",
        vec![0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]
    )
    .unwrap();
    pub static ref RUST_DISK_WRITE_FAILURES_TOTAL: IntCounter = register_int_counter!(
        "rust_disk_write_failures_total",
        "Total failed writes into the buffered log writer (includes records rejected because the log file could not be opened)"
    )
    .unwrap();
    pub static ref RUST_DISK_FLUSH_FAILURES_TOTAL: IntCounter = register_int_counter!(
        "rust_disk_flush_failures_total",
        "Total failed flushes of the buffered log writer"
    )
    .unwrap();
    pub static ref RUST_INVALID_LOGS_TOTAL: IntCounter = register_int_counter!(
        "rust_invalid_logs_total",
        "Total invalid JSON log entries rejected by the UDS listener"
    )
    .unwrap();
    pub static ref RUST_WRITER_QUEUE_DEPTH: IntGauge = register_int_gauge!(
        "rust_writer_queue_depth",
        "Records waiting in the channel to the file writer"
    )
    .unwrap();
    pub static ref RUST_UDS_CONNECTIONS_ACTIVE: IntGauge = register_int_gauge!(
        "rust_uds_connections_active",
        "Open UDS client connections"
    )
    .unwrap();
    pub static ref RUST_UDS_CONNECTIONS_TOTAL: IntCounter = register_int_counter!(
        "rust_uds_connections_total",
        "UDS client connections accepted"
    )
    .unwrap();
    pub static ref RUST_UDS_ERRORS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "rust_uds_errors_total",
        "UDS errors by operation (accept, read, reply)",
        &["op"]
    )
    .unwrap();
}

/// Forces registration so every series is exported (at 0) from startup.
pub fn init() {
    lazy_static::initialize(&RUST_WRITE_BYTES_TOTAL);
    lazy_static::initialize(&RUST_RECORDS_WRITTEN_TOTAL);
    lazy_static::initialize(&RUST_DISK_FLUSH_DURATION);
    lazy_static::initialize(&RUST_DISK_WRITE_FAILURES_TOTAL);
    lazy_static::initialize(&RUST_DISK_FLUSH_FAILURES_TOTAL);
    lazy_static::initialize(&RUST_INVALID_LOGS_TOTAL);
    lazy_static::initialize(&RUST_WRITER_QUEUE_DEPTH);
    lazy_static::initialize(&RUST_UDS_CONNECTIONS_ACTIVE);
    lazy_static::initialize(&RUST_UDS_CONNECTIONS_TOTAL);
    for op in ["accept", "read", "reply"] {
        RUST_UDS_ERRORS_TOTAL.with_label_values(&[op]);
    }
}
