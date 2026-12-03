package service

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type HealthStatus string

const (
	StatusOnline  HealthStatus = "ONLINE"
	StatusOffline HealthStatus = "OFFLINE"
)

// HealthTracker records when each agent last pushed and logs transitions
// between online and offline.
type HealthTracker struct {
	mu       sync.RWMutex
	lastSeen map[string]time.Time
	offline  map[string]bool
	timeout  time.Duration
	log      *slog.Logger
}

func NewHealthTracker(timeout time.Duration, logger *slog.Logger) *HealthTracker {
	if logger == nil {
		logger = slog.Default()
	}
	return &HealthTracker{
		lastSeen: make(map[string]time.Time),
		offline:  make(map[string]bool),
		timeout:  timeout,
		log:      logger.With("component", "agent_health"),
	}
}

func (h *HealthTracker) MarkSeen(id string) {
	now := time.Now()
	h.mu.Lock()
	_, known := h.lastSeen[id]
	h.lastSeen[id] = now
	wasOffline := h.offline[id]
	delete(h.offline, id)
	h.mu.Unlock()

	switch {
	case !known:
		h.log.Info("agent connected", "client_id", id)
	case wasOffline:
		h.log.Info("agent back online", "client_id", id)
	}
}

func (h *HealthTracker) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				h.checkHealth()
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (h *HealthTracker) checkHealth() {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	for id, lastSeen := range h.lastSeen {
		if now.Sub(lastSeen) > h.timeout && !h.offline[id] {
			h.offline[id] = true
			h.log.Warn("agent offline: no push received",
				"client_id", id,
				"last_seen", lastSeen.UTC().Format(time.RFC3339),
				"timeout", h.timeout.String())
		}
	}
}

func (h *HealthTracker) GetStatus(id string) HealthStatus {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if lastSeen, ok := h.lastSeen[id]; ok && time.Since(lastSeen) < h.timeout {
		return StatusOnline
	}
	return StatusOffline
}
