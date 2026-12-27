// Package observability holds the orchestrator's Prometheus metrics, structured
// logging setup and health/readiness state.
//
// All metrics are registered on an explicit registry (never the global default)
// so tests can build isolated instances. Every label has a small, fixed value
// set: no client IDs, addresses or error strings are used as label values.
package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Label values used for UDS failures. Keep this list closed.
const (
	UDSOpDial     = "dial"
	UDSOpWrite    = "write"
	UDSOpReadAck  = "read_ack"
	UDSOpRejected = "rejected"
	UDSOpMarshal  = "marshal"
	UDSOpCanceled = "canceled"
)

// Metrics groups every orchestrator metric.
type Metrics struct {
	reg prometheus.Registerer

	// gRPC
	GRPCRequests        *prometheus.CounterVec   // method, code
	GRPCRequestErrors   *prometheus.CounterVec   // method, code
	GRPCRequestDuration *prometheus.HistogramVec // method

	// Ingestion throughput
	RecordsReceived prometheus.Counter
	RecordsEnqueued prometheus.Counter
	RecordsDropped  *prometheus.CounterVec // reason
	RecordsWritten  prometheus.Counter
	RecordsFailed   prometheus.Counter
	RecordsRetried  prometheus.Counter

	// Batching
	Batches            *prometheus.CounterVec // result
	BatchFlushDuration *prometheus.HistogramVec
	BatchSize          prometheus.Histogram

	// UDS bridge
	UDSConnects          *prometheus.CounterVec // result
	UDSFailures          *prometheus.CounterVec // op
	UDSConnected         prometheus.Gauge
	UDSRoundTripDuration prometheus.Histogram
}

// NewMetrics creates and registers all orchestrator metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		reg: reg,
		GRPCRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_grpc_requests_total",
			Help: "gRPC requests handled, by method and final gRPC status code.",
		}, []string{"method", "code"}),
		GRPCRequestErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_grpc_request_errors_total",
			Help: "gRPC requests that ended with a non-OK status code, or with an OK status but success=false in the response (code=\"rejected\").",
		}, []string{"method", "code"}),
		GRPCRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ingest_grpc_request_duration_seconds",
			Help:    "gRPC handler latency. For StreamMetrics this is the whole stream's lifetime.",
			Buckets: []float64{.00005, .0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
		}, []string{"method"}),

		RecordsReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_records_received_total",
			Help: "Records received by the gRPC handlers (unary and streaming).",
		}),
		RecordsEnqueued: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_records_enqueued_total",
			Help: "Records accepted into the Go batch queue.",
		}),
		RecordsDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_records_dropped_total",
			Help: "Records not delivered to Rust, by reason: queue_full (refused, and the sender was told) or shutdown (lost).",
		}, []string{"reason"}),
		RecordsWritten: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_records_written_total",
			Help: "Records acknowledged with OK by the Rust engine.",
		}),
		RecordsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_records_failed_total",
			Help: "Records discarded because the Rust engine can never store them (invalid).",
		}),

		RecordsRetried: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_records_retried_total",
			Help: "Records queued for another delivery attempt after a failed flush; one record can count several times.",
		}),

		Batches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_batches_total",
			Help: "Batch flushes to the Rust engine, by result (success, failure).",
		}, []string{"result"}),
		BatchFlushDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ingest_batch_flush_duration_seconds",
			Help:    "Time to send one batch to Rust and receive every acknowledgement, by result.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 10},
		}, []string{"result"}),
		BatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_batch_size_records",
			Help:    "Number of records per flushed batch.",
			Buckets: []float64{1, 10, 100, 500, 1000, 2500, 5000, 10000, 20000},
		}),

		UDSConnects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_uds_connect_attempts_total",
			Help: "Attempts to connect to the Rust Unix socket, by result (success, failure).",
		}, []string{"result"}),
		UDSFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_uds_failures_total",
			Help: "UDS communication failures, by operation (dial, write, read_ack, rejected, marshal, canceled).",
		}, []string{"op"}),
		UDSConnected: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingest_uds_connected",
			Help: "1 if the orchestrator holds an open connection to the Rust engine, else 0.",
		}),
		UDSRoundTripDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_uds_roundtrip_duration_seconds",
			Help:    "Time from writing one record to the Rust socket until its OK acknowledgement.",
			Buckets: []float64{.00001, .000025, .00005, .0001, .00025, .0005, .001, .0025, .005, .01, .05, .1, .5, 1},
		}),
	}

	reg.MustRegister(
		m.GRPCRequests, m.GRPCRequestErrors, m.GRPCRequestDuration,
		m.RecordsReceived, m.RecordsEnqueued, m.RecordsDropped, m.RecordsWritten, m.RecordsFailed, m.RecordsRetried,
		m.Batches, m.BatchFlushDuration, m.BatchSize,
		m.UDSConnects, m.UDSFailures, m.UDSConnected, m.UDSRoundTripDuration,
	)

	// Pre-create known label combinations so series exist (at 0) before the
	// first event; rate() and absent() alerts then behave predictably.
	for _, r := range []string{"queue_full", "shutdown"} {
		m.RecordsDropped.WithLabelValues(r)
	}
	for _, r := range []string{"success", "failure"} {
		m.Batches.WithLabelValues(r)
		m.BatchFlushDuration.WithLabelValues(r)
		m.UDSConnects.WithLabelValues(r)
	}
	for _, op := range []string{UDSOpDial, UDSOpWrite, UDSOpReadAck, UDSOpRejected, UDSOpMarshal, UDSOpCanceled} {
		m.UDSFailures.WithLabelValues(op)
	}
	return m
}

// RegisterQueue exposes queue depth and capacity as gauges computed at scrape
// time, so the hot path pays nothing for them.
func (m *Metrics) RegisterQueue(depth func() int, capacity int) {
	m.reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "ingest_queue_depth",
			Help: "Records currently waiting in the Go batch queue.",
		}, func() float64 { return float64(depth()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "ingest_queue_capacity",
			Help: "Capacity of the Go batch queue.",
		}, func() float64 { return float64(capacity) }),
	)
}

// NewRegistry returns a registry with the standard Go runtime and process
// collectors already registered.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}
