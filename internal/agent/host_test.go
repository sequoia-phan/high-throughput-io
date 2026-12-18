package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCPUPercentUsesRecentWindow(t *testing.T) {
	dir := t.TempDir()
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Unix(1000, 0)
	h := newHostSampler(dir)
	h.now = func() time.Time { return now }

	// Since boot: 100 busy of 1000.
	write("cpu 50 0 50 800 100 0 0 0 0 0\ncpu0 1 1 1 1\n")
	if got := h.cpuPercent(); got != 10 {
		t.Fatalf("first sample = %v, want 10 (since boot)", got)
	}

	// 80 more busy ticks and 20 more idle ones.
	write("cpu 130 0 50 820 100 0 0 0 0 0\n")
	now = now.Add(cpuWindow / 2)
	if got := h.cpuPercent(); got != 10 {
		t.Fatalf("inside the window = %v, want the previous value", got)
	}
	now = now.Add(cpuWindow)
	if got := h.cpuPercent(); got != 80 {
		t.Fatalf("after the window = %v, want 80", got)
	}

	write("garbage")
	now = now.Add(cpuWindow)
	if got := h.cpuPercent(); got != 80 {
		t.Fatalf("unreadable input = %v, want the previous value", got)
	}
}

func TestParseMem(t *testing.T) {
	if got := parseMem("MemTotal: 1000 kB\nMemFree: 1 kB\nMemAvailable: 250 kB\n"); got != 75 {
		t.Errorf("got %v, want 75", got)
	}
	if got := parseMem(""); got != 0 {
		t.Errorf("empty input: got %v, want 0", got)
	}
}
