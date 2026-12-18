package storage

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/observability/obstest"

	"github.com/prometheus/client_golang/prometheus"
)

// fakeRust is a Unix socket server that answers each received line using
// reply(n) for the n-th line overall. An empty reply closes the connection.
type fakeRust struct {
	path  string
	lis   net.Listener
	mu    sync.Mutex
	lines []string
	n     int
	reply func(n int) string
}

func newFakeRust(t *testing.T, reply func(n int) string) *fakeRust {
	t.Helper()
	dir, err := os.MkdirTemp("", "uds")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "r.sock")
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeRust{path: path, lis: lis, reply: reply}
	t.Cleanup(func() { lis.Close() })
	go f.serve()
	return f
}

func (f *fakeRust) serve() {
	for {
		conn, err := f.lis.Accept()
		if err != nil {
			return
		}
		go func(c net.Conn) {
			defer c.Close()
			r := bufio.NewReader(c)
			for {
				line, err := r.ReadString('\n')
				if err != nil {
					return
				}
				f.mu.Lock()
				f.lines = append(f.lines, line)
				n := f.n
				f.n++
				f.mu.Unlock()
				resp := f.reply(n)
				if resp == "" {
					return
				}
				if _, err := c.Write([]byte(resp + "\n")); err != nil {
					return
				}
			}
		}(conn)
	}
}

func (f *fakeRust) received() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.lines...)
}

func entries(n int) []LogEntry {
	out := make([]LogEntry, n)
	for i := range out {
		out[i] = LogEntry{ClientID: "c", TimeStamp: int64(i), Level: "INFO", Message: "m"}
	}
	return out
}

func newEngine(path string) (*UDSEngine, *observability.Metrics) {
	m := observability.NewMetrics(prometheus.NewRegistry())
	return NewUDSEngine(path, m, nil), m
}

func TestWriteBatchSuccess(t *testing.T) {
	f := newFakeRust(t, func(int) string { return "OK" })
	e, m := newEngine(f.path)
	defer e.Close()

	if err := e.WriteBatch(context.Background(), entries(3)); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	got := f.received()
	if len(got) != 3 {
		t.Fatalf("want 3 lines, got %d", len(got))
	}
	var first LogEntry
	if err := json.Unmarshal([]byte(got[0]), &first); err != nil || first.ClientID != "c" {
		t.Fatalf("bad wire format %q: %v", got[0], err)
	}
	if v := obstest.Value(m.UDSRoundTripDuration); v != 3 {
		t.Errorf("roundtrip observations = %v, want 3", v)
	}
	if v := obstest.Value(m.UDSConnected); v != 1 {
		t.Errorf("uds_connected = %v, want 1", v)
	}
	if v := obstest.Value(m.UDSConnects.WithLabelValues("success")); v != 1 {
		t.Errorf("connect success = %v, want 1", v)
	}

	// The connection is reused for the next batch.
	if err := e.WriteBatch(context.Background(), entries(2)); err != nil {
		t.Fatal(err)
	}
	if v := obstest.Value(m.UDSConnects.WithLabelValues("success")); v != 1 {
		t.Errorf("expected connection reuse, connects = %v", v)
	}
}

func TestWriteBatchRejected(t *testing.T) {
	f := newFakeRust(t, func(n int) string {
		if n == 1 {
			return "ERR disk full"
		}
		return "OK"
	})
	e, m := newEngine(f.path)
	defer e.Close()

	err := e.WriteBatch(context.Background(), entries(4))
	var be *BatchError
	if !errors.As(err, &be) {
		t.Fatalf("want *BatchError, got %v", err)
	}
	if be.Acked != 1 || be.Op != observability.UDSOpRejected {
		t.Fatalf("got acked=%d op=%s, want 1 rejected", be.Acked, be.Op)
	}
	if AckedCount(err) != 1 {
		t.Fatalf("AckedCount = %d", AckedCount(err))
	}
	if v := obstest.Value(m.UDSFailures.WithLabelValues(observability.UDSOpRejected)); v != 1 {
		t.Errorf("rejected failures = %v", v)
	}
	if v := obstest.Value(m.UDSConnected); v != 0 {
		t.Errorf("connection should be reset, uds_connected = %v", v)
	}
	if len(f.received()) != 2 {
		t.Errorf("records after the rejected one must not be sent; got %d lines", len(f.received()))
	}
}

func TestWriteBatchInvalidRecordIsPermanent(t *testing.T) {
	for reply, permanent := range map[string]bool{"ERR invalid log entry": true, "ERR flush: no space": false} {
		f := newFakeRust(t, func(int) string { return reply })
		e, _ := newEngine(f.path)
		if err := e.WriteBatch(context.Background(), entries(1)); errors.Is(err, ErrInvalidRecord) != permanent {
			t.Errorf("%q: got %v, want permanent=%v", reply, err, permanent)
		}
		e.Close()
	}
}

func TestWriteBatchConnectionClosed(t *testing.T) {
	f := newFakeRust(t, func(int) string { return "" })
	e, m := newEngine(f.path)
	defer e.Close()

	err := e.WriteBatch(context.Background(), entries(2))
	var be *BatchError
	if !errors.As(err, &be) || be.Op != observability.UDSOpReadAck || be.Acked != 0 {
		t.Fatalf("want read_ack failure with 0 acked, got %v", err)
	}
	if v := obstest.Value(m.UDSFailures.WithLabelValues(observability.UDSOpReadAck)); v != 1 {
		t.Errorf("read_ack failures = %v", v)
	}
}

func TestWriteBatchAckTimeout(t *testing.T) {
	f := newFakeRust(t, func(int) string { time.Sleep(500 * time.Millisecond); return "OK" })
	e, _ := newEngine(f.path)
	e.recordTimeout = 50 * time.Millisecond
	defer e.Close()

	start := time.Now()
	err := e.WriteBatch(context.Background(), entries(1))
	if AckedCount(err) != 0 || err == nil {
		t.Fatalf("want timeout error, got %v", err)
	}
	if time.Since(start) > 400*time.Millisecond {
		t.Fatalf("deadline not applied: took %v", time.Since(start))
	}
}

func TestWriteBatchDialFailure(t *testing.T) {
	e, m := newEngine(filepath.Join(t.TempDir(), "missing.sock"))
	err := e.WriteBatch(context.Background(), entries(1))
	if !errors.Is(err, ErrEngineUnavailable) {
		t.Fatalf("want ErrEngineUnavailable, got %v", err)
	}
	if v := obstest.Value(m.UDSFailures.WithLabelValues(observability.UDSOpDial)); v != 1 {
		t.Errorf("dial failures = %v", v)
	}
	if v := obstest.Value(m.UDSConnects.WithLabelValues("failure")); v != 1 {
		t.Errorf("connect failures = %v", v)
	}
}

func TestWriteBatchCanceledContext(t *testing.T) {
	e, m := newEngine(filepath.Join(t.TempDir(), "unused.sock"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.WriteBatch(ctx, entries(1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if v := obstest.Value(m.UDSFailures.WithLabelValues(observability.UDSOpCanceled)); v != 1 {
		t.Errorf("canceled failures = %v", v)
	}
}

func TestPing(t *testing.T) {
	f := newFakeRust(t, func(int) string { return "OK" })
	e, _ := newEngine(f.path)
	if err := e.Ping(context.Background()); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	missing, _ := newEngine(filepath.Join(t.TempDir(), "missing.sock"))
	if err := missing.Ping(context.Background()); !errors.Is(err, ErrEngineUnavailable) {
		t.Fatalf("want ErrEngineUnavailable, got %v", err)
	}
}
