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
	// flushTimeout bounds one flush; what was not acknowledged by then is
	// retried. BatchSize x per-record round trip should fit in it.
	flushTimeout = 5 * time.Second
	// Readiness fails after this many consecutive failed flushes.
	unhealthyFlushStreak = 3
	dropLogInterval      = time.Second
	// Pause between delivery attempts; doubles while nothing gets through.
	minRetryDelay = 100 * time.Millisecond
	maxRetryDelay = 2 * time.Second
)

// Config sizes a BatchProcessor. All values must be positive.
type Config struct {
	BatchSize     int           // records that trigger a flush
	QueueCapacity int           // records buffered before Submit refuses more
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
	lastDropLog    time.Time // used only by the worker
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

	buf := make([]storage.LogEntry, 0, p.cfg.BatchSize)
	batch := buf
	ticker := time.NewTicker(p.cfg.FlushInterval)
	defer ticker.Stop()
	p.lastDropLog = time.Now()

	for {
		p.beat()
		trigger := ""
		select {
		case entry := <-p.buffer:
			batch = append(batch, entry)
			if len(batch) >= p.cfg.BatchSize {
				trigger = "size"
			}
		case <-ticker.C:
			if len(batch) > 0 {
				trigger = "timer"
			}
		case <-p.stopChan:
			p.drain(batch)
			return
		}
		if trigger == "" {
			continue
		}
		if rest := p.deliver(batch, trigger); len(rest) > 0 {
			p.drain(rest) // only a stop request interrupts delivery
			return
		}
		batch = buf
	}
}

// beat marks the worker as alive and summarises drops at most once per
// dropLogInterval. Only the worker calls it.
func (p *BatchProcessor) beat() {
	now := time.Now()
	p.heartbeat.Store(now.UnixNano())
	if since := now.Sub(p.lastDropLog); since >= dropLogInterval {
		p.lastDropLog = now
		if n := p.dropsSinceLog.Swap(0); n > 0 {
			p.log.Warn("queue full, records refused",
				"dropped", n,
				"interval", since.Round(time.Millisecond).String(),
				"queue_capacity", cap(p.buffer))
		}
	}
}

// deliver flushes batch, retrying what was not acknowledged until nothing is
// left. Meanwhile new records wait in the queue, and Submit refuses them once
// it is full. It returns the undelivered records if Stop is called.
func (p *BatchProcessor) deliver(batch []storage.LogEntry, trigger string) []storage.LogEntry {
	delay := minRetryDelay
	for {
		rest := p.flush(p.runCtx, batch, trigger)
		if len(rest) == 0 {
			return nil
		}
		if len(rest) < len(batch) {
			delay = minRetryDelay // some progress
		}
		p.beat()
		select {
		case <-time.After(delay):
		case <-p.stopChan:
			return rest
		}
		batch, trigger = rest, "retry"
		delay = min(2*delay, maxRetryDelay)
	}
}

// drain delivers batch and everything still queued, until the queue is empty
// or the stop context expires.
func (p *BatchProcessor) drain(batch []storage.LogEntry) {
	ctx := p.stopCtx
	p.log.Info("draining queue before shutdown", "batch", len(batch), "queued", len(p.buffer))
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
		rest := p.flush(ctx, batch, "shutdown")
		flushed += len(batch) - len(rest)
		if len(rest) == len(batch) {
			select {
			case <-time.After(minRetryDelay):
			case <-ctx.Done():
			}
		}
		batch = rest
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

// SubmitWait enqueues entry, waiting for space until ctx is done.
func (p *BatchProcessor) SubmitWait(ctx context.Context, entry storage.LogEntry) error {
	select {
	case p.buffer <- entry:
		p.metrics.RecordsEnqueued.Inc()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Submit enqueues entry without blocking. It returns false, and counts a drop,
// when the queue is full; the caller must tell the sender.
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

// flush sends batch once and returns the records that still need delivery.
// The record that was in flight when a flush failed may have been stored, so
// retrying it can store it twice: delivery is at least once.
func (p *BatchProcessor) flush(base context.Context, batch []storage.LogEntry, trigger string) []storage.LogEntry {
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
		return nil
	}

	acked := min(storage.AckedCount(err), len(batch))
	rest := batch[acked:]
	discarded := 0
	if errors.Is(err, storage.ErrInvalidRecord) && len(rest) > 0 {
		// Retrying cannot help, and would block every record behind it.
		discarded = 1
		rest = rest[1:]
	}
	p.metrics.Batches.WithLabelValues("failure").Inc()
	p.metrics.BatchFlushDuration.WithLabelValues("failure").Observe(elapsed.Seconds())
	p.metrics.RecordsWritten.Add(float64(acked))
	p.metrics.RecordsFailed.Add(float64(discarded))
	p.metrics.RecordsRetried.Add(float64(len(rest)))
	p.lastFlushError.Store(err.Error())
	// A slow engine that still makes progress is not an unhealthy one.
	var streak int64
	if len(rest) == len(batch) {
		streak = p.failureStreak.Add(1)
	} else {
		p.failureStreak.Store(0)
	}

	p.log.Error("batch flush failed",
		"records", len(batch),
		"acked", acked,
		"discarded", discarded,
		"to_retry", len(rest),
		"trigger", trigger,
		"duration_ms", elapsed.Milliseconds(),
		"consecutive_failures", streak,
		"error", err.Error())
	return rest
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
