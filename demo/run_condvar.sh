#!/usr/bin/env bash
# Scenario: Condition Variables (Producer-Consumer)
# Worker 0 is the producer, workers 1..N are consumers.
# Consumers acquire the lock, wait on "data-ready", then release.
# Producer acquires, signals all, and releases.
# Usage: ./demo/run_condvar.sh [NUM_CONSUMERS]

set -euo pipefail

CONSUMERS=${1:-2}
TOTAL=$((CONSUMERS + 1))

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
DEMO_BIN="$ROOT_DIR/client/target/debug/distor-demo"
LOG_FILE="$SCRIPT_DIR/condvar.log"

echo "=== Condition Variable Scenario ==="
echo "  Consumers: $CONSUMERS"
echo "  Log file:  $LOG_FILE"
echo ""

cargo build --manifest-path "$ROOT_DIR/client/Cargo.toml" --quiet 2>/dev/null

: > "$LOG_FILE"

# Launch consumers first (they wait on the condition)
PIDS=()
for (( i=1; i<=CONSUMERS; i++ )); do
    "$DEMO_BIN" \
        --scenario condvar \
        --worker-id "$i" \
        --workers "$TOTAL" \
        >> "$LOG_FILE" 2>&1 &
    PIDS+=($!)
done

# Launch producer (worker 0) — it waits 500ms to let consumers enqueue
"$DEMO_BIN" \
    --scenario condvar \
    --worker-id 0 \
    --workers "$TOTAL" \
    --hold-ms 200 \
    >> "$LOG_FILE" 2>&1 &
PIDS+=($!)

echo "Launched $TOTAL workers (1 producer + $CONSUMERS consumers): ${PIDS[*]}"
echo "Waiting for completion..."
echo ""

wait "${PIDS[@]}" 2>/dev/null || true

sort -t'|' -k1,1 "$LOG_FILE"
