package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"
)

// Check reports whether one dependency or component is usable.
type Check struct {
	Name string
	Fn   func(ctx context.Context) error
}

// Health tracks process state for the /healthz (liveness) and /readyz
// (readiness) endpoints.
//
// Liveness only fails when the batch worker has stopped making progress, so a
// restart would actually help. Readiness fails while draining, before the gRPC
// server is serving, or when any registered check fails.
type Health struct {
	draining atomic.Bool
	serving  atomic.Bool

	heartbeat       func() time.Time
	livenessTimeout time.Duration
	checks          []Check
	checkTimeout    time.Duration
	now             func() time.Time
}

// NewHealth creates a Health. heartbeat returns the last time the batch worker
// made progress; if it is older than livenessTimeout, /healthz fails.
func NewHealth(heartbeat func() time.Time, livenessTimeout time.Duration, checks ...Check) *Health {
	return &Health{
		heartbeat:       heartbeat,
		livenessTimeout: livenessTimeout,
		checks:          checks,
		checkTimeout:    time.Second,
		now:             time.Now,
	}
}

// SetServing records whether the gRPC server is accepting requests.
func (h *Health) SetServing(v bool) { h.serving.Store(v) }

// SetDraining marks the process as shutting down; readiness fails from then on.
func (h *Health) SetDraining() { h.draining.Store(true) }

type statusBody struct {
	Status string            `json:"status"`
	Reason string            `json:"reason,omitempty"`
	Checks map[string]string `json:"checks,omitempty"`
}

// Live reports liveness and, if not live, why.
func (h *Health) Live() (bool, string) {
	if h.heartbeat == nil {
		return true, ""
	}
	if age := h.now().Sub(h.heartbeat()); age > h.livenessTimeout {
		return false, "batch worker has made no progress for " + age.Round(time.Second).String()
	}
	return true, ""
}

// Ready runs the readiness checks and returns the overall result plus a
// per-check status map.
func (h *Health) Ready(ctx context.Context) (bool, map[string]string) {
	results := make(map[string]string, len(h.checks)+2)
	ready := true

	if h.draining.Load() {
		results["shutdown"] = "draining"
		ready = false
	}
	if h.serving.Load() {
		results["grpc"] = "ok"
	} else {
		results["grpc"] = "not serving"
		ready = false
	}

	ctx, cancel := context.WithTimeout(ctx, h.checkTimeout)
	defer cancel()
	for _, c := range h.checks {
		if err := c.Fn(ctx); err != nil {
			results[c.Name] = err.Error()
			ready = false
		} else {
			results[c.Name] = "ok"
		}
	}
	return ready, results
}

// LivenessHandler serves /healthz.
func (h *Health) LivenessHandler(w http.ResponseWriter, _ *http.Request) {
	if ok, reason := h.Live(); !ok {
		writeJSON(w, http.StatusServiceUnavailable, statusBody{Status: "unhealthy", Reason: reason})
		return
	}
	writeJSON(w, http.StatusOK, statusBody{Status: "ok"})
}

// ReadinessHandler serves /readyz.
func (h *Health) ReadinessHandler(w http.ResponseWriter, r *http.Request) {
	ready, checks := h.Ready(r.Context())
	if !ready {
		writeJSON(w, http.StatusServiceUnavailable, statusBody{Status: "not_ready", Checks: checks})
		return
	}
	writeJSON(w, http.StatusOK, statusBody{Status: "ready", Checks: checks})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
