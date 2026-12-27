package orchestrator

import (
	"flag"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/pipeline"
)

// Defaults of the batching settings.
const (
	defaultBatchSize = 2_000
	// Small enough to drain within the shutdown timeout at about 2,000
	// records/s; a full queue makes senders wait, so it does not lose records.
	defaultQueueCapacity = 20_000
	defaultFlushInterval = 50 * time.Millisecond
)

// Config holds the orchestrator's settings.
type Config struct {
	GRPCAddr        string
	OpsAddr         string // /metrics, /healthz, /readyz
	SocketPath      string // Rust engine Unix socket
	LogLevel        string
	PprofAddr       string // empty: profiling off
	ShutdownTimeout time.Duration
	Pipeline        pipeline.Config
}

// LoadConfig reads settings from environment variables and, for the batching
// settings, from command-line flags. A flag wins over the environment variable,
// which wins over the default. Invalid values are errors.
func LoadConfig(args []string, getenv func(string) string, usageOut io.Writer) (Config, error) {
	fs := flag.NewFlagSet("grpc-server", flag.ContinueOnError)
	fs.SetOutput(usageOut)
	batch := fs.String("batch-size", "", fmt.Sprintf("records that trigger a flush (env BATCH_SIZE, default %d)", defaultBatchSize))
	queue := fs.String("queue-capacity", "", fmt.Sprintf("records buffered before new ones are refused (env QUEUE_CAPACITY, default %d)", defaultQueueCapacity))
	interval := fs.String("flush-interval", "", "longest wait before a partial batch is flushed (env FLUSH_INTERVAL, default "+defaultFlushInterval.String()+")")
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	pick := func(flagVal, envName, def string) string {
		if flagVal != "" {
			return flagVal
		}
		if v := getenv(envName); v != "" {
			return v
		}
		return def
	}

	cfg := Config{
		GRPCAddr:   pick("", "GRPC_ADDR", "0.0.0.0:50099"),
		OpsAddr:    pick("", "OPS_HTTP_ADDR", "0.0.0.0:8080"),
		SocketPath: pick("", "RUST_SOCKET_PATH", "/tmp/io_rust_engine.sock"),
		LogLevel:   pick("", "LOG_LEVEL", "info"),
		PprofAddr:  getenv("PPROF_ADDR"),
	}
	var err error
	if cfg.ShutdownTimeout, err = positiveDuration("SHUTDOWN_TIMEOUT", pick("", "SHUTDOWN_TIMEOUT", "20s")); err != nil {
		return Config{}, err
	}
	if cfg.Pipeline.FlushInterval, err = positiveDuration("FLUSH_INTERVAL", pick(*interval, "FLUSH_INTERVAL", defaultFlushInterval.String())); err != nil {
		return Config{}, err
	}
	if cfg.Pipeline.BatchSize, err = positiveInt("BATCH_SIZE", pick(*batch, "BATCH_SIZE", strconv.Itoa(defaultBatchSize))); err != nil {
		return Config{}, err
	}
	if cfg.Pipeline.QueueCapacity, err = positiveInt("QUEUE_CAPACITY", pick(*queue, "QUEUE_CAPACITY", strconv.Itoa(defaultQueueCapacity))); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func positiveInt(name, raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid %s %q: use a positive whole number", name, raw)
	}
	return n, nil
}

func positiveDuration(name, raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid %s %q: use a positive duration such as 50ms or 20s", name, raw)
	}
	return d, nil
}
