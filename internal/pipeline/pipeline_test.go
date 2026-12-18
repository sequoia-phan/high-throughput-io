package pipeline

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/observability/obstest"
	"github.com/sequoia-phan/high-throughput-io/internal/storage"

	"github.com/prometheus/client_golang/prometheus"
)

// fakeEngine records batches and returns err (if set) from WriteBatch.
type fakeEngine struct {
	mu      sync.Mutex
	batches [][]storage.LogEntry
	err     error
	block   chan struct{} // if non-nil, WriteBatch waits on it
}

func (f *fakeEngine) WriteBatch(ctx context.Context, logs []storage.LogEntry) error {
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, append([]storage.LogEntry(nil), logs...))
	return f.err
}

func (f *fakeEngine) Close() error { return nil }

func (f *fakeEngine) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, b := range f.batches {
		n += len(b)
	}
	return n
}

func newProcessor(e storage.EngineBridge, batchSize int, interval time.Duration) (*BatchProcessor, *observability.Metrics, *prometheus.Registry) {
	reg := prometheus.NewRegistry()
	m := observability.NewMetrics(reg)
	return NewBatchProcessor(e, Config{BatchSize: batchSize, QueueCapacity: batchSize * 10, FlushInterval: interval}, m, nil), m, reg
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSubmitDropsWhenQueueFull(t *testing.T) {
	p, m, reg := newProcessor(&fakeEngine{}, 1, time.Hour) // capacity 10, worker not started
	for i := 0; i < 10; i++ {
		if !p.Submit(storage.LogEntry{}) {
			t.Fatalf("submit %d should be accepted", i)
		}
	}
	if p.Submit(storage.LogEntry{}) {
		t.Fatal("submit to a full queue should be dropped")
	}
	if v := obstest.Value(m.RecordsDropped.WithLabelValues("queue_full")); v != 1 {
		t.Errorf("queue_full drops = %v", v)
	}
	if v := obstest.Value(m.RecordsEnqueued); v != 10 {
		t.Errorf("enqueued = %v", v)
	}
	if v, ok := obstest.Gathered(reg, "ingest_queue_depth"); !ok || v != 10 {
		t.Errorf("ingest_queue_depth = %v (found=%v), want 10", v, ok)
	}
}

func TestFlushBySizeAndTimer(t *testing.T) {
	e := &fakeEngine{}
	p, m, _ := newProcessor(e, 3, 20*time.Millisecond)
	p.Start()
	defer p.Stop(context.Background())

	for i := 0; i < 4; i++ {
		p.Submit(storage.LogEntry{TimeStamp: int64(i)})
	}
	waitFor(t, func() bool { return e.total() == 4 })
	if v := obstest.Value(m.RecordsWritten); v != 4 {
		t.Errorf("written = %v", v)
	}
	if v := obstest.Value(m.Batches.WithLabelValues("success")); v != 2 {
		t.Errorf("successful batches = %v, want 2 (one by size, one by timer)", v)
	}
	if err := p.ReadinessCheck(context.Background()); err != nil {
		t.Errorf("ReadinessCheck: %v", err)
	}
}

func TestFlushFailureAccounting(t *testing.T) {
	e := &fakeEngine{err: &storage.BatchError{Acked: 2, Op: observability.UDSOpRejected, Err: errors.New("ERR disk full")}}
	p, m, _ := newProcessor(e, 5, time.Hour)
	p.Start()
	defer p.Stop(context.Background())

	for i := 0; i < 5; i++ {
		p.Submit(storage.LogEntry{})
	}
	waitFor(t, func() bool { return obstest.Value(m.Batches.WithLabelValues("failure")) == 1 })

	if v := obstest.Value(m.RecordsWritten); v != 2 {
		t.Errorf("written = %v, want 2 acked", v)
	}
	if v := obstest.Value(m.RecordsFailed); v != 1 {
		t.Errorf("failed = %v, want 1 in-flight", v)
	}
	if v := obstest.Value(m.RecordsDropped.WithLabelValues("batch_failed")); v != 2 {
		t.Errorf("batch_failed drops = %v, want 2", v)
	}
}

func TestReadinessFailsAfterConsecutiveFailures(t *testing.T) {
	e := &fakeEngine{err: errors.New("boom")}
	p, m, _ := newProcessor(e, 1, time.Hour)
	p.Start()
	defer p.Stop(context.Background())

	for i := 0; i < unhealthyFlushStreak; i++ {
		p.Submit(storage.LogEntry{})
	}
	waitFor(t, func() bool {
		return obstest.Value(m.Batches.WithLabelValues("failure")) == unhealthyFlushStreak
	})
	err := p.ReadinessCheck(context.Background())
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("want readiness failure mentioning the cause, got %v", err)
	}

	e.mu.Lock()
	e.err = nil
	e.mu.Unlock()
	p.Submit(storage.LogEntry{})
	waitFor(t, func() bool { return obstest.Value(m.Batches.WithLabelValues("success")) == 1 })
	if err := p.ReadinessCheck(context.Background()); err != nil {
		t.Fatalf("readiness should recover after a success: %v", err)
	}
}

func TestStopDrainsQueue(t *testing.T) {
	e := &fakeEngine{block: make(chan struct{})}
	p, _, _ := newProcessor(e, 10, time.Hour)
	p.Start()

	// The first 10 records fill a batch whose flush blocks; the remaining 25
	// stay queued and must be flushed during Stop.
	for i := 0; i < 35; i++ {
		if !p.Submit(storage.LogEntry{TimeStamp: int64(i)}) {
			t.Fatalf("submit %d dropped", i)
		}
	}
	close(e.block)

	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := e.total(); got != 35 {
		t.Fatalf("flushed %d records, want 35", got)
	}
}

func TestStopDeadlineCountsShutdownDrops(t *testing.T) {
	e := &fakeEngine{block: make(chan struct{})} // never unblocks
	p, m, _ := newProcessor(e, 2, time.Hour)
	p.Start()
	for i := 0; i < 6; i++ {
		p.Submit(storage.LogEntry{})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_ = p.Stop(ctx)
	waitFor(t, func() bool { return obstest.Value(m.RecordsDropped.WithLabelValues("shutdown")) > 0 })
}

func TestHeartbeatAdvances(t *testing.T) {
	p, _, _ := newProcessor(&fakeEngine{}, 10, 10*time.Millisecond)
	before := p.Heartbeat()
	p.Start()
	defer p.Stop(context.Background())
	waitFor(t, func() bool { return p.Heartbeat().After(before) })
}
