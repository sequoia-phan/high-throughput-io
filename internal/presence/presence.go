// Package presence tracks which agents are currently pushing records.
package presence

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const checkInterval = 10 * time.Second

// Tracker records when each agent last pushed and logs transitions
// between online and offline.
type Tracker struct {
	mu       sync.Mutex
	lastSeen map[string]time.Time
	offline  map[string]bool
	timeout  time.Duration
	log      *slog.Logger
}

// NewTracker creates a Tracker that reports an agent offline after timeout
// without a push. logger may be nil (tests).
func NewTracker(timeout time.Duration, logger *slog.Logger) *Tracker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Tracker{
		lastSeen: make(map[string]time.Time),
		offline:  make(map[string]bool),
		timeout:  timeout,
		log:      logger.With("component", "agent_health"),
	}
}

// MarkSeen records a push from agent id.
func (t *Tracker) MarkSeen(id string) {
	now := time.Now()
	t.mu.Lock()
	_, known := t.lastSeen[id]
	t.lastSeen[id] = now
	wasOffline := t.offline[id]
	delete(t.offline, id)
	t.mu.Unlock()

	switch {
	case !known:
		t.log.Info("agent connected", "client_id", id)
	case wasOffline:
		t.log.Info("agent back online", "client_id", id)
	}
}

// Start checks for timed-out agents in the background until ctx is done.
func (t *Tracker) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(checkInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				t.checkTimeouts()
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (t *Tracker) checkTimeouts() {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	for id, lastSeen := range t.lastSeen {
		if now.Sub(lastSeen) > t.timeout && !t.offline[id] {
			t.offline[id] = true
			t.log.Warn("agent offline: no push received",
				"client_id", id,
				"last_seen", lastSeen.UTC().Format(time.RFC3339),
				"timeout", t.timeout.String())
		}
	}
}
