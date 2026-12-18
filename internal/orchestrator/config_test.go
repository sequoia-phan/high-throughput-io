package orchestrator

import (
	"io"
	"testing"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/pipeline"
)

func load(args []string, env map[string]string) (Config, error) {
	return LoadConfig(args, func(k string) string { return env[k] }, io.Discard)
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := load(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		GRPCAddr: "0.0.0.0:50099", OpsAddr: "0.0.0.0:8080", SocketPath: "/tmp/io_rust_engine.sock",
		LogLevel: "info", ShutdownTimeout: 20 * time.Second,
		Pipeline: pipeline.Config{BatchSize: 2_000, QueueCapacity: 20_000, FlushInterval: 50 * time.Millisecond},
	}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestLoadConfigPrecedence(t *testing.T) {
	env := map[string]string{"BATCH_SIZE": "100", "FLUSH_INTERVAL": "1s", "QUEUE_CAPACITY": "5000"}
	cfg, err := load([]string{"-batch-size", "777"}, env)
	if err != nil {
		t.Fatal(err)
	}
	want := pipeline.Config{BatchSize: 777, QueueCapacity: 5000, FlushInterval: time.Second}
	if cfg.Pipeline != want {
		t.Fatalf("got %+v, want %+v", cfg.Pipeline, want)
	}
}

func TestLoadConfigQueueIsIndependentOfBatchSize(t *testing.T) {
	cfg, err := load(nil, map[string]string{"BATCH_SIZE": "30"})
	if err != nil || cfg.Pipeline.QueueCapacity != 20_000 {
		t.Fatalf("queue capacity = %d, %v; want 20000", cfg.Pipeline.QueueCapacity, err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for _, env := range []map[string]string{
		{"BATCH_SIZE": "0"}, {"BATCH_SIZE": "many"}, {"QUEUE_CAPACITY": "-1"},
		{"FLUSH_INTERVAL": "50"}, {"SHUTDOWN_TIMEOUT": "0s"},
	} {
		if _, err := load(nil, env); err == nil {
			t.Errorf("%v: expected an error", env)
		}
	}
	if _, err := load([]string{"stray"}, nil); err == nil {
		t.Error("stray argument: expected an error")
	}
}
