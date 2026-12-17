package main

import (
	"context"
	"errors"
	"flag"
	"io/internal/api"
	"io/internal/observability"
	"io/internal/service"
	"io/internal/storage"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on http.DefaultServeMux; served only when PPROF_ADDR is set
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

// ----- flags ---------------------------------------------------------
// NOTE: BATCH_SIZE / -batch-size is applied (troubleshooting); the flush
// interval still uses the fixed value below.
var (
	batchSizeFlag = flag.Int("batch-size", 20_000, "number of entries that trigger a flush")
	flushDurFlag  = flag.Duration("flush-interval", 500*time.Millisecond, "max time to wait before flushing a partial batch")

	batchSizeEnv = func() int {
		if v := os.Getenv("BATCH_SIZE"); v != "" {
			if i, err := strconv.Atoi(v); err == nil && i > 0 {
				return i
			}
		}
		return *batchSizeFlag
	}()
	flushDurEnv = func() time.Duration {
		if v := os.Getenv("FLUSH_INTERVAL"); v != "" {
			if d, err := time.ParseDuration(v); err == nil {
				return d
			}
		}
		return *flushDurFlag
	}()
)

// ---------------------------------------------------------------------

var batchSize = batchSizeEnv

const (
	flushInterval   = 50 * time.Millisecond
	agentTimeout    = 15 * time.Second
	livenessTimeout = 30 * time.Second
)

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	os.Exit(run())
}

func run() int {
	logger := observability.NewLogger(os.Stdout, getenv("LOG_LEVEL", "info"), "orchestrator")
	slog.SetDefault(logger)

	socketPath := getenv("RUST_SOCKET_PATH", "/tmp/io_rust_engine.sock")
	grpcAddr := getenv("GRPC_ADDR", "0.0.0.0:50099")
	opsAddr := getenv("OPS_HTTP_ADDR", "0.0.0.0:8080")
	shutdownTimeout, err := time.ParseDuration(getenv("SHUTDOWN_TIMEOUT", "20s"))
	if err != nil || shutdownTimeout <= 0 {
		logger.Error("invalid SHUTDOWN_TIMEOUT", "value", os.Getenv("SHUTDOWN_TIMEOUT"))
		return 2
	}

	logger.Info("starting orchestrator",
		"grpc_addr", grpcAddr, "ops_addr", opsAddr, "rust_socket", socketPath,
		"batch_size", batchSize, "flush_interval", flushInterval.String(),
		"shutdown_timeout", shutdownTimeout.String())

	reg := observability.NewRegistry()
	metrics := observability.NewMetrics(reg)

	engine := storage.NewUDSEngine(socketPath, metrics, logger)
	pipeline := service.NewBatchProcessor(engine, batchSize, flushInterval, metrics, logger)
	pipeline.Start()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agents := service.NewHealthTracker(agentTimeout, logger)
	agents.Start(ctx)

	health := observability.NewHealth(pipeline.Heartbeat, livenessTimeout,
		observability.Check{Name: "rust_engine", Fn: engine.Ping},
		observability.Check{Name: "pipeline", Fn: pipeline.ReadinessCheck},
	)

	errCh := make(chan error, 2)

	// Opt-in profiling endpoint for troubleshooting (off by default). It uses
	// http.DefaultServeMux on its own listener, so it is never exposed on the
	// ops port. Bind it to localhost, e.g. PPROF_ADDR=127.0.0.1:6060.
	if pprofAddr := os.Getenv("PPROF_ADDR"); pprofAddr != "" {
		go func() {
			logger.Warn("pprof enabled", "addr", pprofAddr, "path", "/debug/pprof/")
			if err := http.ListenAndServe(pprofAddr, nil); err != nil {
				logger.Error("pprof listener failed", "error", err.Error())
			}
		}()
	}

	opsServer := &http.Server{
		Addr:              opsAddr,
		Handler:           observability.NewOpsHandler(reg, health),
		ReadHeaderTimeout: 5 * time.Second,
	}
	opsLis, err := net.Listen("tcp", opsAddr)
	if err != nil {
		logger.Error("ops http listen failed", "addr", opsAddr, "error", err.Error())
		return 1
	}
	go func() {
		logger.Info("ops http server listening", "addr", opsAddr, "paths", "/metrics /healthz /readyz")
		if err := opsServer.Serve(opsLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("grpc listen failed", "addr", grpcAddr, "error", err.Error())
		return 1
	}
	grpcServer := api.NewMetricsServer(pipeline, agents, metrics, logger)
	go func() {
		if err := grpcServer.Serve(grpcLis); err != nil {
			errCh <- err
		}
	}()
	health.SetServing(true)
	logger.Info("orchestrator ready")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	exitCode := 0
	select {
	case sig := <-sigCh:
		logger.Info("shutdown signal received", "signal", sig.String())
	case err := <-errCh:
		logger.Error("server failed, shutting down", "error", err.Error())
		exitCode = 1
	}

	// Shutdown order: fail readiness, stop taking RPCs, drain the queue to
	// Rust, close the socket, and keep /metrics and probes up until last.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()

	health.SetDraining()
	health.SetServing(false)
	grpcServer.Shutdown(shutdownCtx)

	if err := pipeline.Stop(shutdownCtx); err != nil {
		logger.Error("pipeline did not drain before the shutdown deadline", "error", err.Error())
		exitCode = 1
	}
	if err := engine.Close(); err != nil {
		logger.Warn("closing rust engine connection failed", "error", err.Error())
	}
	cancel()

	if err := opsServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("ops http server shutdown incomplete", "error", err.Error())
	}
	logger.Info("shutdown complete", "exit_code", exitCode)
	return exitCode
}
