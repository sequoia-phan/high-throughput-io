// Package pipeline buffers records in memory and flushes them to the storage
// engine in batches.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sequoia-phan/high-throughput-io/internal/observability"
	"github.com/sequoia-phan/high-throughput-io/internal/storage"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// flushTimeout bounds one flush. Records not acknowledged by then are lost,
	// so BatchSize x per-record round trip must fit in it.
	flushTimeout = 5 * time.Second
	// Readiness fails after this many consecutive failed flushes.
	unhealthyFlushStreak = 3
	dropLogInterval      = time.Second
)

// Config sizes a BatchProcessor. All values must be positive.
type Config struct {
	BatchSize     int           // records that trigger a flush
	QueueCapacity int           // records buffered before Submit drops
	FlushInterval time.Duration // longest wait before a partial batch is flushed
}

// BatchProcessor buffers records in a bounded queue and a single worker flushes
// them to the storage engine in batches (by size or by timer).
type BatchProcessor struct {
	cfg     Config
	storage storage.EngineBridge
	buffer  chan storage.LogEntry
	metrics *observability.Metrics
	log     *slog.Logger

	wg       sync.WaitGroup
	stopOnce sync.Once
	stopChan chan struct{}
	stopCtx  context.Context // set before stopChan is closed

	// runCtx bounds every flush; it is canceled when Stop's deadline expires
	// so an in-flight flush cannot outlive the shutdown budget.
	runCtx    context.Context
	cancelRun context.CancelFunc

	heartbeat      atomic.Int64 // unix nanos of the worker's last loop iteration
	failureStreak  atomic.Int64
	lastFlushError atomic.Value // string
	dropsSinceLog  atomic.Int64
}

// NewBatchProcessor creates a processor; call Start to begin flushing. metrics
// and logger may be nil (tests).
func NewBatchProcessor(engine storage.EngineBridge, cfg Config, metrics *observability.Metrics, logger *slog.Logger) *BatchProcessor {
	if metrics == nil {
		metrics = observability.NewMetrics(prometheus.NewRegistry())
	}
	if logger == nil {
		logger = slog.Default()
	}
	p := &BatchProcessor{
		cfg:      cfg,
		storage:  engine,
		buffer:   make(chan storage.LogEntry, cfg.QueueCapacity),
		metrics:  metrics,
		log:      logger.With("component", "pipeline"),
		stopChan: make(chan struct{}),
	}
	p.runCtx, p.cancelRun = context.WithCancel(context.Background())
	p.heartbeat.Store(time.Now().UnixNano())
	metrics.RegisterQueue(func() int { return len(p.buffer) }, cap(p.buffer))
	return p
}

// Start launches the batch worker.
func (p *BatchProcessor) Start() {
	p.wg.Add(1)
	go p.run()
	p.log.Info("batch worker started",
		"batch_size", p.cfg.BatchSize,
		"flush_interval", p.cfg.FlushInterval.String(),
		"queue_capacity", cap(p.buffer))
}

func (p *BatchProcessor) run() {
	defer p.wg.Done()

	batch := make([]storage.LogEntry, 0, p.cfg.BatchSize)
	ticker := time.NewTicker(p.cfg.FlushInterval)
	defer ticker.Stop()
	lastDropLog := time.Now()

	for {
		p.heartbeat.Store(time.Now().UnixNano())
		select {
		case entry := <-p.buffer:
			batch = append(batch, entry)
			if len(batch) >= p.cfg.BatchSize {
				p.flush(p.runCtx, batch, "size")
				batch = batch[:0]
			}
		case now := <-ticker.C:
			if len(batch) > 0 {
				p.flush(p.runCtx, batch, "timer")
				batch = batch[:0]
			}
			if since := now.Sub(lastDropLog); since >= dropLogInterval {
				p.logDrops(since)
				lastDropLog = now
			}
		case <-p.stopChan:
			p.drain(batch)
			return
		}
	}
}

// logDrops summarises the records dropped since the last call, if any.
func (p *BatchProcessor) logDrops(since time.Duration) {
	if n := p.dropsSinceLog.Swap(0); n > 0 {
		p.log.Warn("queue full, records dropped",
			"dropped", n,
			"interval", since.Round(time.Millisecond).String(),
			"queue_capacity", cap(p.buffer))
	}
}

// drain flushes the current batch and everything still queued, until the
// queue is empty or the stop context expires.
func (p *BatchProcessor) drain(batch []storage.LogEntry) {
	ctx := p.stopCtx
	queued := len(p.buffer)
	p.log.Info("draining queue before shutdown", "batch", len(batch), "queued", queued)
	flushed := 0
	for {
		batch = p.fill(batch)
		if len(batch) == 0 {
			p.log.Info("queue drained", "records", flushed)
			return
		}
		if ctx.Err() != nil {
			lost := len(batch) + len(p.buffer)
			p.metrics.RecordsDropped.WithLabelValues("shutdown").Add(float64(lost))
			p.log.Error("shutdown deadline reached, dropping undrained records",
				"dropped", lost, "flushed", flushed, "error", ctx.Err().Error())
			return
		}
		p.flush(ctx, batch, "shutdown")
		flushed += len(batch)
		batch = batch[:0]
	}
}

// fill tops batch up to the batch size with queued records, without waiting.
func (p *BatchProcessor) fill(batch []storage.LogEntry) []storage.LogEntry {
	for len(batch) < p.cfg.BatchSize {
		select {
		case e := <-p.buffer:
			batch = append(batch, e)
		default:
			return batch
		}
	}
	return batch
}

// Submit enqueues entry without blocking. It returns false, and counts a drop,
// when the queue is full.
func (p *BatchProcessor) Submit(entry storage.LogEntry) bool {
	select {
	case p.buffer <- entry:
		p.metrics.RecordsEnqueued.Inc()
		return true
	default:
		p.metrics.RecordsDropped.WithLabelValues("queue_full").Inc()
		p.dropsSinceLog.Add(1)
		return false
	}
}

func (p *BatchProcessor) flush(base context.Context, batch []storage.LogEntry, trigger string) {
	ctx, cancel := context.WithTimeout(base, flushTimeout)
	defer cancel()

	start := time.Now()
	err := p.storage.WriteBatch(ctx, batch)
	elapsed := time.Since(start)
	p.metrics.BatchSize.Observe(float64(len(batch)))

	if err == nil {
		p.metrics.Batches.WithLabelValues("success").Inc()
		p.metrics.BatchFlushDuration.WithLabelValues("success").Observe(elapsed.Seconds())
		p.metrics.RecordsWritten.Add(float64(len(batch)))
		if streak := p.failureStreak.Swap(0); streak > 0 {
			p.log.Info("batch flush recovered", "previous_failures", streak)
		}
		p.log.Debug("batch flushed",
			"records", len(batch), "trigger", trigger, "duration_ms", elapsed.Milliseconds())
		return
	}

	acked := min(storage.AckedCount(err), len(batch))
	failed, discarded := 0, 0
	if acked < len(batch) {
		failed = 1 // the in-flight record: outcome uncertain
		discarded = len(batch) - acked - 1
	}
	p.metrics.Batches.WithLabelValues("failure").Inc()
	p.metrics.BatchFlushDuration.WithLabelValues("failure").Observe(elapsed.Seconds())
	p.metrics.RecordsWritten.Add(float64(acked))
	p.metrics.RecordsFailed.Add(float64(failed))
	p.metrics.RecordsDropped.WithLabelValues("batch_failed").Add(float64(discarded))
	streak := p.failureStreak.Add(1)
	p.lastFlushError.Store(err.Error())

	p.log.Error("batch flush failed",
		"records", len(batch),
		"acked", acked,
		"discarded", discarded,
		"trigger", trigger,
		"duration_ms", elapsed.Milliseconds(),
		"consecutive_failures", streak,
		"error", err.Error())
}

// Heartbeat returns when the worker last made progress.
func (p *BatchProcessor) Heartbeat() time.Time {
	return time.Unix(0, p.heartbeat.Load())
}

// ReadinessCheck fails after several consecutive failed flushes.
func (p *BatchProcessor) ReadinessCheck(context.Context) error {
	if n := p.failureStreak.Load(); n >= unhealthyFlushStreak {
		msg, _ := p.lastFlushError.Load().(string)
		return fmt.Errorf("%d consecutive batch flushes failed: %s", n, msg)
	}
	return nil
}

// ErrStopTimeout is returned by Stop when the worker did not finish in time.
var ErrStopTimeout = errors.New("batch worker did not stop before the deadline")

// Stop signals the worker to drain the queue to storage and waits for it,
// bounded by ctx. Submit must not be called concurrently with or after Stop
// for its records to be delivered.
func (p *BatchProcessor) Stop(ctx context.Context) error {
	p.stopOnce.Do(func() {
		p.stopCtx = ctx
		close(p.stopChan)
	})
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
		p.cancelRun()
		return nil
	case <-ctx.Done():
		p.cancelRun() // abort an in-flight flush so the worker can exit
		return ErrStopTimeout
	}
}
