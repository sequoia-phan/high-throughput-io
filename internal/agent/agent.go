// Package agent collects this host's CPU and memory usage and pushes it to the
// orchestrator over gRPC.
package agent

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/metricspb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	retryDelay   = 5 * time.Second
	probeTimeout = 3 * time.Second
	readyTimeout = 5 * time.Second
	pushTimeout  = 2 * time.Second

	// Pause before re-sending a record the server had no room for; doubles
	// while the server stays full.
	minBackoff = 10 * time.Millisecond
	maxBackoff = time.Second
)

// Agent pushes one record per unary RPC until its context is canceled,
// reconnecting after any failure.
type Agent struct {
	cfg  Config
	host *hostSampler
	log  *slog.Logger

	pending *metricspb.MetricRequest // collected but not accepted yet
}

// New creates an Agent. logger may be nil.
func New(cfg Config, logger *slog.Logger) *Agent {
	if logger == nil {
		logger = slog.Default()
	}
	return &Agent{cfg: cfg, host: newHostSampler("/proc"), log: logger.With("server", cfg.ServerAddr)}
}

// Run pushes records until ctx is done.
func (a *Agent) Run(ctx context.Context) {
	var total int64
	for ctx.Err() == nil {
		conn, err := a.connect(ctx)
		if err != nil {
			if ctx.Err() == nil {
				a.log.Error(err.Error(), "retry_in", retryDelay.String())
				sleepCtx(ctx, retryDelay)
			}
			continue
		}
		a.log.Info("grpc connection established")
		total += a.pushLoop(ctx, metricspb.NewMetricsServiceClient(conn))
		_ = conn.Close()
	}
	a.log.Info("agent stopped", "pushed_total", total)
}

// connect probes the address over plain TCP first, so "nothing is listening"
// and "listening, but not gRPC" give different errors.
func (a *Agent) connect(ctx context.Context) (*grpc.ClientConn, error) {
	a.log.Info("probing server")
	probe, err := (&net.Dialer{Timeout: probeTimeout}).DialContext(ctx, "tcp", a.cfg.ServerAddr)
	if err != nil {
		return nil, fmt.Errorf("tcp probe failed: server not accepting connections: %w", err)
	}
	_ = probe.Close()

	conn, err := grpc.NewClient(a.cfg.ServerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("grpc client creation failed: %w", err)
	}
	conn.Connect()
	if err := waitForReady(ctx, conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("grpc handshake failed: tcp open but http2/grpc not ready: %w", err)
	}
	return conn, nil
}

func waitForReady(ctx context.Context, conn *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	for {
		state := conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure:
			return fmt.Errorf("connection transient failure")
		}
		if !conn.WaitForStateChange(ctx, state) {
			return fmt.Errorf("timeout waiting for ready state")
		}
	}
}

// pushLoop pushes records until a push fails or ctx is done, and returns how
// many succeeded. A record that was not accepted is kept and sent again, after
// a pause if the server is full, or on the next connection.
func (a *Agent) pushLoop(ctx context.Context, client metricspb.MetricsServiceClient) (pushed int64) {
	backoff := minBackoff
	refused := 0
	for ctx.Err() == nil {
		if a.pending == nil {
			a.pending = a.collect()
		}
		err := push(ctx, client, a.pending)
		if status.Code(err) == codes.ResourceExhausted {
			if refused++; refused == 1 {
				a.log.Warn("server queue is full, slowing down")
			}
			sleepCtx(ctx, backoff)
			backoff = min(2*backoff, maxBackoff)
			continue
		}
		if err != nil {
			a.log.Error("push failed, reconnecting", "error", err.Error(), "pushed_on_connection", pushed)
			return pushed
		}
		if refused > 0 {
			a.log.Info("server accepts records again", "refused_pushes", refused)
			refused, backoff = 0, minBackoff
		}
		pushed++
		a.log.Debug("push succeeded", "message", a.pending.Message)
		a.pending = nil
		if a.cfg.Interval > 0 {
			sleepCtx(ctx, a.cfg.Interval)
		}
	}
	return pushed
}

func (a *Agent) collect() *metricspb.MetricRequest {
	return &metricspb.MetricRequest{
		ClientId:  a.cfg.ClientID,
		Timestamp: time.Now().Unix(),
		Level:     "INFO",
		Message:   fmt.Sprintf("CPU: %.2f%%, MEM: %.2f%%", a.host.cpuPercent(), a.host.memPercent()),
	}
}

// push sends one record. Stopping the agent lets an in-flight push finish
// (bounded by pushTimeout) instead of canceling it.
func push(ctx context.Context, client metricspb.MetricsServiceClient, rec *metricspb.MetricRequest) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pushTimeout)
	defer cancel()
	reply, err := client.UploadMetric(ctx, rec)
	if err != nil {
		return fmt.Errorf("UploadMetric RPC failed: %w", err)
	}
	// Do not treat a negative application response as success.
	if !reply.GetSuccess() {
		return fmt.Errorf("server rejected metric: %s", reply.GetErrorMessage())
	}
	return nil
}

// sleepCtx waits for d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
