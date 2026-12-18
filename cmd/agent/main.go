// Command agent pushes this host's CPU and memory usage to the orchestrator.
// See docs/AGENT.md.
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

	"github.com/sequoia-phan/high-throughput-io/internal/agent"
	"github.com/sequoia-phan/high-throughput-io/internal/observability"
)

func main() {
	cfg, err := agent.LoadConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "grpc-agent:", err)
		os.Exit(2)
	}

	logger := observability.NewLogger(os.Stdout, cfg.LogLevel, "agent").With("client_id", cfg.ClientID)
	slog.SetDefault(logger)
	logger.Info("starting agent", "server", cfg.ServerAddr, "interval", cfg.Interval.String())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	agent.New(cfg, logger).Run(ctx)
}
