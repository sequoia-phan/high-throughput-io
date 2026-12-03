package storage

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"io/internal/observability"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	defaultDialTimeout   = 2 * time.Second
	defaultRecordTimeout = 2 * time.Second
	pingCacheTTL         = time.Second
)

// BatchError reports a WriteBatch failure. Acked records were confirmed with
// OK by Rust; the record at index Acked (if any) has an uncertain outcome;
// later records were not sent.
type BatchError struct {
	Acked int
	Op    string // one of the observability.UDSOp* values
	Err   error
}

func (e *BatchError) Error() string {
	return fmt.Sprintf("uds %s failed after %d acknowledged records: %v", e.Op, e.Acked, e.Err)
}

func (e *BatchError) Unwrap() error { return e.Err }

// UDSEngine sends newline-delimited JSON records to the Rust engine over one
// persistent Unix socket connection and waits for an OK per record.
type UDSEngine struct {
	socketPath    string
	dialTimeout   time.Duration
	recordTimeout time.Duration
	metrics       *observability.Metrics
	log           *slog.Logger

	mu     sync.Mutex
	conn   net.Conn
	reader *bufio.Reader

	pingMu  sync.Mutex
	pingAt  time.Time
	pingErr error
}

// NewUDSEngine creates a bridge to the Rust socket at path. metrics and logger
// may be nil (tests); then a private registry / the default logger is used.
func NewUDSEngine(path string, metrics *observability.Metrics, logger *slog.Logger) *UDSEngine {
	if metrics == nil {
		metrics = observability.NewMetrics(prometheus.NewRegistry())
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &UDSEngine{
		socketPath:    path,
		dialTimeout:   defaultDialTimeout,
		recordTimeout: defaultRecordTimeout,
		metrics:       metrics,
		log:           logger.With("component", "uds"),
	}
}

// connectLocked dials Rust if there is no open connection. Caller holds u.mu.
func (u *UDSEngine) connectLocked(ctx context.Context) error {
	if u.conn != nil {
		return nil
	}
	d := net.Dialer{Timeout: u.dialTimeout}
	conn, err := d.DialContext(ctx, "unix", u.socketPath)
	if err != nil {
		u.metrics.UDSConnects.WithLabelValues("failure").Inc()
		u.metrics.UDSFailures.WithLabelValues(observability.UDSOpDial).Inc()
		return fmt.Errorf("%w: dial %s: %v", ErrEngineUnavailable, u.socketPath, err)
	}
	u.metrics.UDSConnects.WithLabelValues("success").Inc()
	u.metrics.UDSConnected.Set(1)
	u.log.Info("connected to rust engine", "socket", u.socketPath)
	u.conn = conn
	u.reader = bufio.NewReader(conn)
	return nil
}

// resetLocked closes the connection. A connection with an uncertain ACK state
// is never reused. Caller holds u.mu.
func (u *UDSEngine) resetLocked() {
	if u.conn != nil {
		_ = u.conn.Close()
		u.log.Warn("closed rust engine connection after error", "socket", u.socketPath)
	}
	u.conn = nil
	u.reader = nil
	u.metrics.UDSConnected.Set(0)
}

func (u *UDSEngine) fail(op string, acked int, err error) error {
	u.metrics.UDSFailures.WithLabelValues(op).Inc()
	return &BatchError{Acked: acked, Op: op, Err: err}
}

// WriteBatch sends logs one record at a time and waits for Rust's OK for each.
// On failure it returns a *BatchError describing how far it got.
func (u *UDSEngine) WriteBatch(ctx context.Context, logs []LogEntry) error {
	u.mu.Lock()
	defer u.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return u.fail(observability.UDSOpCanceled, 0, err)
	}
	if err := u.connectLocked(ctx); err != nil {
		return &BatchError{Acked: 0, Op: observability.UDSOpDial, Err: err}
	}

	for i, entry := range logs {
		if err := ctx.Err(); err != nil {
			u.resetLocked()
			return u.fail(observability.UDSOpCanceled, i, err)
		}

		data, err := json.Marshal(entry)
		if err != nil {
			return u.fail(observability.UDSOpMarshal, i, fmt.Errorf("marshal record %d: %w", i, err))
		}
		data = append(data, '\n')

		deadline := time.Now().Add(u.recordTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		if err := u.conn.SetDeadline(deadline); err != nil {
			u.resetLocked()
			return u.fail(observability.UDSOpWrite, i, fmt.Errorf("set deadline for record %d: %w", i, err))
		}

		start := time.Now()
		for written := 0; written < len(data); {
			n, err := u.conn.Write(data[written:])
			written += n
			if err != nil {
				u.resetLocked()
				return u.fail(observability.UDSOpWrite, i, fmt.Errorf("write record %d: %w", i, err))
			}
			if n == 0 {
				u.resetLocked()
				return u.fail(observability.UDSOpWrite, i, fmt.Errorf("write record %d: %w", i, io.ErrShortWrite))
			}
		}

		response, err := u.reader.ReadString('\n')
		if err != nil {
			u.resetLocked()
			return u.fail(observability.UDSOpReadAck, i, fmt.Errorf("read ack for record %d: %w", i, err))
		}
		if response = strings.TrimSpace(response); response != "OK" {
			u.resetLocked()
			return u.fail(observability.UDSOpRejected, i, fmt.Errorf("rust rejected record %d: %s", i, response))
		}
		u.metrics.UDSRoundTripDuration.Observe(time.Since(start).Seconds())
	}

	if err := u.conn.SetDeadline(time.Time{}); err != nil {
		u.resetLocked()
		// Every record was acknowledged; only the connection is unusable now.
		u.log.Warn("clear socket deadline failed", "error", err.Error())
	}
	return nil
}

// Ping checks that the Rust socket accepts connections, using a separate
// short-lived connection so it never waits behind an in-flight batch. Results
// are cached briefly so frequent probes do not flood Rust with connections.
func (u *UDSEngine) Ping(ctx context.Context) error {
	u.pingMu.Lock()
	defer u.pingMu.Unlock()
	if !u.pingAt.IsZero() && time.Since(u.pingAt) < pingCacheTTL {
		return u.pingErr
	}
	d := net.Dialer{Timeout: u.dialTimeout}
	conn, err := d.DialContext(ctx, "unix", u.socketPath)
	if err != nil {
		u.pingErr = fmt.Errorf("%w: %v", ErrEngineUnavailable, err)
	} else {
		_ = conn.Close()
		u.pingErr = nil
	}
	u.pingAt = time.Now()
	return u.pingErr
}

// Close closes the persistent connection, if any.
func (u *UDSEngine) Close() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.conn == nil {
		return nil
	}
	err := u.conn.Close()
	u.conn = nil
	u.reader = nil
	u.metrics.UDSConnected.Set(0)
	return err
}

// AckedCount returns how many records of a failed batch were acknowledged:
// BatchError.Acked, or 0 for other errors.
func AckedCount(err error) int {
	var be *BatchError
	if errors.As(err, &be) {
		return be.Acked
	}
	return 0
}
