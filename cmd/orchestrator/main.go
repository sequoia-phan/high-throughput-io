// Command orchestrator receives records over gRPC and forwards them in batches
// to the Rust storage engine. See docs/CONFIGURATION.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/orchestrator"
)

func main() {
	os.Exit(run())
}

func run() int {
	cfg, err := orchestrator.LoadConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "grpc-server:", err)
		return 2
	}

	logger := observability.NewLogger(os.Stdout, cfg.LogLevel, "orchestrator")
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := orchestrator.Run(ctx, cfg, logger); err != nil {
		logger.Error("orchestrator failed", "error", err.Error())
		return 1
	}
	return 0
}
