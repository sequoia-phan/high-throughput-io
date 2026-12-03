package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLivenessFailsWhenWorkerStalls(t *testing.T) {
	beat := time.Now()
	h := NewHealth(func() time.Time { return beat }, 30*time.Second)

	if ok, _ := h.Live(); !ok {
		t.Fatal("expected live with a fresh heartbeat")
	}
	beat = time.Now().Add(-time.Minute)
	ok, reason := h.Live()
	if ok || !strings.Contains(reason, "no progress") {
		t.Fatalf("expected not live, got ok=%v reason=%q", ok, reason)
	}
}

func TestReadiness(t *testing.T) {
	depErr := errors.New("socket missing")
	var failDep bool
	h := NewHealth(time.Now, time.Minute, Check{Name: "rust_engine", Fn: func(context.Context) error {
		if failDep {
			return depErr
		}
		return nil
	}})

	ready, checks := h.Ready(context.Background())
	if ready || checks["grpc"] != "not serving" {
		t.Fatalf("not ready before serving: got ready=%v checks=%v", ready, checks)
	}

	h.SetServing(true)
	if ready, checks = h.Ready(context.Background()); !ready || checks["rust_engine"] != "ok" {
		t.Fatalf("expected ready, got %v %v", ready, checks)
	}

	failDep = true
	if ready, checks = h.Ready(context.Background()); ready || checks["rust_engine"] != depErr.Error() {
		t.Fatalf("expected dependency failure, got %v %v", ready, checks)
	}

	failDep = false
	h.SetDraining()
	if ready, checks = h.Ready(context.Background()); ready || checks["shutdown"] != "draining" {
		t.Fatalf("expected not ready while draining, got %v %v", ready, checks)
	}
}

func TestOpsHandlerEndpoints(t *testing.T) {
	reg := NewRegistry()
	m := NewMetrics(reg)
	m.RegisterQueue(func() int { return 7 }, 100)
	h := NewHealth(time.Now, time.Minute)
	srv := httptest.NewServer(NewOpsHandler(reg, h))
	defer srv.Close()

	get := func(path string) (int, string) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		return resp.StatusCode, buf.String()
	}

	if code, body := get("/healthz"); code != 200 || !strings.Contains(body, `"ok"`) {
		t.Fatalf("/healthz: %d %s", code, body)
	}
	code, body := get("/readyz")
	if code != 503 {
		t.Fatalf("/readyz before serving: want 503, got %d %s", code, body)
	}
	var parsed statusBody
	if err := json.Unmarshal([]byte(body), &parsed); err != nil || parsed.Status != "not_ready" {
		t.Fatalf("/readyz body: %v %s", err, body)
	}
	h.SetServing(true)
	if code, _ := get("/readyz"); code != 200 {
		t.Fatalf("/readyz after serving: want 200, got %d", code)
	}

	code, body = get("/metrics")
	if code != 200 {
		t.Fatalf("/metrics: %d", code)
	}
	for _, want := range []string{
		"ingest_queue_depth 7",
		"ingest_queue_capacity 100",
		`ingest_records_dropped_total{reason="queue_full"} 0`,
		`ingest_uds_failures_total{op="dial"} 0`,
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
	if code, _ := get("/nope"); code != 404 {
		t.Errorf("unknown path: want 404, got %d", code)
	}
}

func TestParseLevel(t *testing.T) {
	for in, want := range map[string]string{"debug": "DEBUG", "WARN": "WARN", "error": "ERROR", "": "INFO", "bogus": "INFO"} {
		if got := ParseLevel(in).String(); got != want {
			t.Errorf("ParseLevel(%q) = %s, want %s", in, got, want)
		}
	}
}
