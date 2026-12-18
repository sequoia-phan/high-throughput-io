package presence

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestTrackerLogsTransitionsOnce(t *testing.T) {
	var out bytes.Buffer
	tr := NewTracker(time.Minute, slog.New(slog.NewTextHandler(&out, nil)))

	tr.MarkSeen("vm1")
	tr.MarkSeen("vm1")
	tr.checkTimeouts()
	tr.lastSeen["vm1"] = time.Now().Add(-2 * time.Minute)
	tr.checkTimeouts()
	tr.checkTimeouts()
	tr.MarkSeen("vm1")

	for _, msg := range []string{"agent connected", "agent offline", "agent back online"} {
		if n := strings.Count(out.String(), msg); n != 1 {
			t.Errorf("%q logged %d times, want once:\n%s", msg, n, out.String())
		}
	}
}
