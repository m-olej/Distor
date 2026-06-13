#!/usr/bin/env bash
# Scenario: Lock Contention
# Multiple workers compete for the same lock in a tight loop.
# Usage: ./demo/run_contention.sh [NUM_WORKERS] [ITERATIONS] [HOLD_MS]

set -euo pipefail

WORKERS=${1:-3}
ITERATIONS=${2:-4}
HOLD_MS=${3:-200}

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
DEMO_BIN="$ROOT_DIR/client/target/debug/distor-demo"
LOG_FILE="$SCRIPT_DIR/contention.log"

echo "=== Lock Contention Scenario ==="
echo "  Workers:    $WORKERS"
echo "  Iterations: $ITERATIONS"
echo "  Hold time:  ${HOLD_MS}ms"
echo "  Log file:   $LOG_FILE"
echo ""

# Build
cargo build --manifest-path "$ROOT_DIR/client/Cargo.toml" --quiet 2>/dev/null

# Clear log
: > "$LOG_FILE"

# Launch workers
PIDS=()
for (( i=0; i<WORKERS; i++ )); do
    "$DEMO_BIN" \
        --scenario contention \
        --worker-id "$i" \
        --workers "$WORKERS" \
        --iterations "$ITERATIONS" \
        --hold-ms "$HOLD_MS" \
        >> "$LOG_FILE" 2>&1 &
    PIDS+=($!)
done

echo "Launched ${#PIDS[@]} workers: ${PIDS[*]}"
echo "Streaming logs (Ctrl-C to stop)..."
echo ""

# Wait for all workers, then show sorted output
wait "${PIDS[@]}" 2>/dev/null || true

# Sort by timestamp for chronological view
sort -t'|' -k1,1 "$LOG_FILE"
