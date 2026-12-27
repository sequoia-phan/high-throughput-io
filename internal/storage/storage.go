// Package storage defines the record model and the bridge to the storage engine.
package storage

import (
	"context"
	"errors"
	"fmt"
)

// LogEntry is one record. Its JSON form is the wire format of the Rust engine
// (rust_engine/src/conn.rs) and the line format of the log file.
type LogEntry struct {
	ClientID  string         `json:"client_id"`
	TimeStamp int64          `json:"timestamp"`
	Level     string         `json:"level"`
	Message   string         `json:"message"`
	Payload   map[string]any `json:"payload,omitempty"`
}

// EngineBridge delivers batches of records to a storage engine.
type EngineBridge interface {
	WriteBatch(ctx context.Context, logs []LogEntry) error
	Close() error
}

// ErrEngineUnavailable is returned when the storage engine cannot be reached.
var ErrEngineUnavailable = errors.New("storage engine unavailable")

// ErrInvalidRecord means the record at index BatchError.Acked can never be
// stored, so retrying it is pointless.
var ErrInvalidRecord = errors.New("invalid record")

// BatchError reports a WriteBatch failure. Acked records were confirmed with
// OK by Rust; the record at index Acked (if any) has an uncertain outcome
// unless Err is ErrInvalidRecord; later records were not sent.
type BatchError struct {
	Acked int
	Op    string // one of the observability.UDSOp* values
	Err   error
}

func (e *BatchError) Error() string {
	return fmt.Sprintf("uds %s failed after %d acknowledged records: %v", e.Op, e.Acked, e.Err)
}

func (e *BatchError) Unwrap() error { return e.Err }

// AckedCount returns how many records of a failed batch were acknowledged:
// BatchError.Acked, or 0 for other errors.
func AckedCount(err error) int {
	var be *BatchError
	if errors.As(err, &be) {
		return be.Acked
	}
	return 0
}
