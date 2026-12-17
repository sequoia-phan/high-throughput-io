package agent

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// cpuWindow is the shortest period CPU usage is computed over. The kernel
// counts CPU time in ticks (usually 10 ms), so shorter windows are only noise.
const cpuWindow = time.Second

// hostSampler reads CPU and memory usage from a proc filesystem. It is not
// safe for concurrent use.
type hostSampler struct {
	procDir string
	now     func() time.Time

	lastCPU cpuTimes
	lastAt  time.Time
	cpu     float64
}

// cpuTimes are cumulative ticks since boot, summed over all CPUs.
type cpuTimes struct{ busy, total uint64 }

func newHostSampler(procDir string) *hostSampler {
	return &hostSampler{procDir: procDir, now: time.Now}
}

// cpuPercent returns CPU usage over the last completed window of at least
// cpuWindow. Until the first window completes it returns the average since
// boot. Unreadable input keeps the previous value.
func (h *hostSampler) cpuPercent() float64 {
	now := h.now()
	if !h.lastAt.IsZero() && now.Sub(h.lastAt) < cpuWindow {
		return h.cpu
	}
	data, err := os.ReadFile(filepath.Join(h.procDir, "stat"))
	if err != nil {
		return h.cpu
	}
	cur, err := parseCPU(string(data))
	if err != nil {
		return h.cpu
	}
	// iowait may go backwards slightly, so guard both differences.
	if cur.total > h.lastCPU.total && cur.busy >= h.lastCPU.busy {
		h.cpu = min(100, 100*float64(cur.busy-h.lastCPU.busy)/float64(cur.total-h.lastCPU.total))
	}
	h.lastCPU, h.lastAt = cur, now
	return h.cpu
}

// memPercent returns the share of memory that is not available, or 0 if it
// cannot be read.
func (h *hostSampler) memPercent() float64 {
	data, err := os.ReadFile(filepath.Join(h.procDir, "meminfo"))
	if err != nil {
		return 0
	}
	return parseMem(string(data))
}

// parseCPU reads the aggregate "cpu" line of /proc/stat:
//
//	cpu user nice system idle iowait irq softirq steal guest guest_nice
//
// guest time is already included in user, so it is not added again.
func parseCPU(stat string) (cpuTimes, error) {
	line, _, _ := strings.Cut(stat, "\n")
	fields := strings.Fields(line)
	if len(fields) < 5 || fields[0] != "cpu" {
		return cpuTimes{}, errors.New("no aggregate cpu line")
	}
	var t cpuTimes
	for i, f := range fields[1:min(len(fields), 9)] {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return cpuTimes{}, err
		}
		t.total += v
		if i != 3 && i != 4 { // idle, iowait
			t.busy += v
		}
	}
	return t, nil
}

func parseMem(meminfo string) float64 {
	var total, available float64
	for line := range strings.Lines(meminfo) {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			total, _ = strconv.ParseFloat(fields[1], 64)
		case "MemAvailable:":
			available, _ = strconv.ParseFloat(fields[1], 64)
		}
	}
	if total == 0 {
		return 0
	}
	return (total - available) / total * 100
}
