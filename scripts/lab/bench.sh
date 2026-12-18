#!/usr/bin/env bash
# Load the local lab stack (scripts/lab/stack.sh) and measure it.
#
#   scripts/lab/bench.sh <label> [agents=5] [seconds=30]
#
# Starts N agents with -interval 0, waits 5 s, then for <seconds> records:
# throughput, CPU per process (cores and microseconds per record), drops by
# reason, and a Go CPU profile. Results go to $LAB_DIR/<label>/.
# Read the profile with:  go tool pprof -top -cum $LAB_DIR/<label>/cpu.pprof
set -euo pipefail

LABEL="${1:?usage: bench.sh <label> [agents] [seconds]}"; N="${2:-5}"; SECS="${3:-30}"
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LAB_DIR="${LAB_DIR:-/tmp/hti-lab}"
OUT="$LAB_DIR/$LABEL"; mkdir -p "$OUT"
AGENT="$REPO/bin/release/grpc-agent"
[[ -x "$AGENT" ]] || (cd "$REPO" && go build -o "$AGENT" ./cmd/agent)

GO=$(pgrep -x grpc-server) || { echo "lab stack not running: scripts/lab/stack.sh start" >&2; exit 1; }
RS=$(pgrep -x rust_engine)
HZ=$(getconf CLK_TCK)

metrics()   { curl -s 127.0.0.1:18080/metrics; }
counter()   { metrics | awk -v m="$1" '$1==m {print $2}'; }
cpu_ticks() { awk '{print $14+$15}' "/proc/$1/stat"; }   # utime+stime in clock ticks

pids=()
for i in $(seq "$N"); do
  "$AGENT" -server 127.0.0.1:50199 -id "bench-$i" -interval 0 >"$OUT/agent-$i.log" 2>&1 &
  pids+=("$!")
done
trap 'kill -INT "${pids[@]}" 2>/dev/null || true' EXIT
sleep 5   # warm up

rx0=$(counter ingest_records_received_total); w0=$(counter ingest_records_written_total)
g0=$(cpu_ticks "$GO"); r0=$(cpu_ticks "$RS"); t0=$(date +%s.%N)
curl -s -o "$OUT/cpu.pprof" "127.0.0.1:16060/debug/pprof/profile?seconds=$SECS"
rx1=$(counter ingest_records_received_total); w1=$(counter ingest_records_written_total)
g1=$(cpu_ticks "$GO"); r1=$(cpu_ticks "$RS"); t1=$(date +%s.%N)
metrics | grep -E '^ingest_records_dropped_total' >"$OUT/drops.txt"
grep -c 'batch flush failed' "$LAB_DIR/go.out" >"$OUT/flush_failures.txt" || true

python3 - "$LABEL" "$N" "$rx0" "$rx1" "$w0" "$w1" "$g0" "$g1" "$r0" "$r1" "$t0" "$t1" "$HZ" \
  "$OUT/drops.txt" "$OUT/flush_failures.txt" <<'PY' | tee "$OUT/summary.txt"
import sys
lab, n, rx0, rx1, w0, w1, g0, g1, r0, r1, t0, t1, hz, drops, ff = sys.argv[1:]
dt = float(t1) - float(t0)
rx = (float(rx1) - float(rx0)) / dt
wr = (float(w1) - float(w0)) / dt
go = (int(g1) - int(g0)) / int(hz) / dt
rs = (int(r1) - int(r0)) / int(hz) / dt
print(f"[{lab}] agents={n} window={dt:.1f}s")
print(f"  received (gRPC)   {rx:8.0f} records/s")
print(f"  written (Rust)    {wr:8.0f} records/s")
print(f"  Go CPU            {go:8.2f} cores  ({go / max(rx, 1) * 1e6:5.0f} us per received record)")
print(f"  Rust CPU          {rs:8.2f} cores  ({rs / max(wr, 1) * 1e6:5.0f} us per written record)")
print("  drops since start:", ", ".join(l.split('reason="')[1].replace('"} ', '=').strip() for l in open(drops)))
print("  failed flushes since start:", open(ff).read().strip() or "0")
PY
