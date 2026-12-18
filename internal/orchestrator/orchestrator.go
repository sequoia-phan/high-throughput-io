// Package orchestrator wires the gRPC service, the batch pipeline, the Rust
// bridge and the operational HTTP endpoints into one process.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/api"
	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/pipeline"
	"github.com/sequoia-phan/high-throughput-io/internal/presence"
	"github.com/sequoia-phan/high-throughput-io/internal/storage"
)

const (
	agentTimeout    = 15 * time.Second
	livenessTimeout = 30 * time.Second
)

// Run serves until ctx is done or a server fails, then shuts down gracefully
// within cfg.ShutdownTimeout. It returns an error if a server failed or queued
// records could not be drained in time.
func Run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	logger.Info("starting orchestrator",
		"grpc_addr", cfg.GRPCAddr, "ops_addr", cfg.OpsAddr, "rust_socket", cfg.SocketPath,
		"batch_size", cfg.Pipeline.BatchSize, "queue_capacity", cfg.Pipeline.QueueCapacity,
		"flush_interval", cfg.Pipeline.FlushInterval.String(),
		"shutdown_timeout", cfg.ShutdownTimeout.String())

	// Bind both ports before starting anything that would need stopping.
	opsLis, err := net.Listen("tcp", cfg.OpsAddr)
	if err != nil {
		return fmt.Errorf("ops http listen: %w", err)
	}
	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		_ = opsLis.Close()
		return fmt.Errorf("grpc listen: %w", err)
	}
	if cfg.PprofAddr != "" {
		startPprof(cfg.PprofAddr, logger)
	}
	return serve(ctx, cfg, logger, grpcLis, opsLis)
}

// startPprof serves /debug/pprof/ on its own listener, never on the ops port,
// for troubleshooting. Bind it to localhost, e.g. PPROF_ADDR=127.0.0.1:6060.
// A failure is logged and does not stop the orchestrator.
func startPprof(addr string, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Warn("pprof enabled", "addr", addr, "path", "/debug/pprof/")
		if err := srv.ListenAndServe(); err != nil {
			logger.Error("pprof listener failed", "error", err.Error())
		}
	}()
}

func serve(ctx context.Context, cfg Config, logger *slog.Logger, grpcLis, opsLis net.Listener) error {
	reg := observability.NewRegistry()
	metrics := observability.NewMetrics(reg)

	engine := storage.NewUDSEngine(cfg.SocketPath, metrics, logger)
	batches := pipeline.NewBatchProcessor(engine, cfg.Pipeline, metrics, logger)
	batches.Start()

	// Not derived from ctx: agents stay tracked while in-flight RPCs finish.
	trackerCtx, stopTracker := context.WithCancel(context.Background())
	defer stopTracker()
	agents := presence.NewTracker(agentTimeout, logger)
	agents.Start(trackerCtx)

	health := observability.NewHealth(batches.Heartbeat, livenessTimeout,
		observability.Check{Name: "rust_engine", Fn: engine.Ping},
		observability.Check{Name: "pipeline", Fn: batches.ReadinessCheck},
	)

	errCh := make(chan error, 2)
	opsServer := &http.Server{
		Handler:           observability.NewOpsHandler(reg, health),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("ops http server listening", "addr", opsLis.Addr().String(), "paths", "/metrics /healthz /readyz")
		if err := opsServer.Serve(opsLis); !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("ops http server: %w", err)
		}
	}()
	grpcServer := api.NewMetricsServer(batches, agents, metrics, logger)
	go func() {
		if err := grpcServer.Serve(grpcLis); err != nil {
			errCh <- fmt.Errorf("grpc server: %w", err)
		}
	}()
	health.SetServing(true)
	logger.Info("orchestrator ready")

	var result error
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested", "cause", context.Cause(ctx).Error())
	case result = <-errCh:
		logger.Error("server failed, shutting down", "error", result.Error())
	}

	// Shutdown order: fail readiness, stop taking RPCs, drain the queue to
	// Rust, close the socket, and keep /metrics and probes up until last.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	health.SetDraining()
	health.SetServing(false)
	grpcServer.Shutdown(shutdownCtx)
	if err := batches.Stop(shutdownCtx); err != nil {
		result = errors.Join(result, fmt.Errorf("drain queue: %w", err))
	}
	if err := engine.Close(); err != nil {
		logger.Warn("closing rust engine connection failed", "error", err.Error())
	}
	if err := opsServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("ops http server shutdown incomplete", "error", err.Error())
	}
	logger.Info("shutdown complete", "clean", result == nil)
	return result
}
