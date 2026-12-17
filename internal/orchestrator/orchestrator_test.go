package orchestrator

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/metricspb"
	"github.com/sequoia-phan/high-throughput-io/internal/pipeline"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestShutdownDrainsQueue sends records through real sockets, then stops the
// orchestrator before any timer flush: every accepted record must reach the
// engine.
func TestShutdownDrainsQueue(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "rust.sock")
	engineLis, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer engineLis.Close()
	var stored atomic.Int64
	go func() {
		for {
			conn, err := engineLis.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				for sc := bufio.NewScanner(conn); sc.Scan(); {
					if strings.Contains(sc.Text(), "\"client_id\":\"vm1\"") {
						stored.Add(1)
					}
					if _, err := conn.Write([]byte("OK\n")); err != nil {
						return
					}
				}
			}()
		}
	}()

	listen := func() net.Listener {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return lis
	}
	grpcLis, opsLis := listen(), listen()
	cfg := Config{
		SocketPath: socket, ShutdownTimeout: 5 * time.Second,
		Pipeline: pipeline.Config{BatchSize: 1000, QueueCapacity: 1000, FlushInterval: time.Hour},
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfg, slog.New(slog.DiscardHandler), grpcLis, opsLis) }()

	conn, err := grpc.NewClient(grpcLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const records = 25
	for range records {
		if _, err := metricspb.NewMetricsServiceClient(conn).UploadMetric(ctx, &metricspb.MetricRequest{ClientId: "vm1"}); err != nil {
			t.Fatal(err)
		}
	}

	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("did not shut down")
	}
	if n := stored.Load(); n != records {
		t.Fatalf("engine stored %d records, want %d", n, records)
	}
}
