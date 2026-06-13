#!/usr/bin/env bash
# Scenario: Zombie Process (TTL Eviction)
# Worker 0 acquires the lock and gets kill -9'd.
# Worker 1 blocks on acquire and gets the lock after TTL eviction.
# Usage: ./demo/run_zombie.sh [DIE_AFTER_MS] [TTL_WAIT_EXTRA_MS]

set -euo pipefail

DIE_AFTER_MS=${1:-500}
EXTRA_WAIT_MS=${2:-1000}

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
DEMO_BIN="$ROOT_DIR/client/target/debug/distor-demo"
LOG_FILE="$SCRIPT_DIR/zombie.log"

echo "=== Zombie Process (TTL Eviction) Scenario ==="
echo "  Zombie dies after: ${DIE_AFTER_MS}ms"
echo "  Log file:          $LOG_FILE"
echo ""

cargo build --manifest-path "$ROOT_DIR/client/Cargo.toml" --quiet 2>/dev/null

: > "$LOG_FILE"

# Launch the zombie worker (will be killed)
"$DEMO_BIN" \
    --scenario zombie \
    --worker-id 0 \
    --die-after-ms "$DIE_AFTER_MS" \
    >> "$LOG_FILE" 2>&1 &
ZOMBIE_PID=$!

# Give zombie time to acquire
sleep 0.3

# Launch the survivor worker (blocks waiting for the lock)
"$DEMO_BIN" \
    --scenario zombie \
    --worker-id 1 \
    >> "$LOG_FILE" 2>&1 &
SURVIVOR_PID=$!

echo "Zombie PID:   $ZOMBIE_PID"
echo "Survivor PID: $SURVIVOR_PID"
echo ""

# Wait for the zombie to hold the lock, then kill it
DIE_SECS=$(awk "BEGIN {printf \"%.1f\", $DIE_AFTER_MS / 1000.0}")
echo "Waiting ${DIE_SECS}s before kill -9 on zombie..."
sleep "$DIE_SECS"

echo ">>> kill -9 $ZOMBIE_PID (simulating crash)"
echo ""
kill -9 "$ZOMBIE_PID" 2>/dev/null || true

# Log the kill event into the log file
ELAPSED=$(awk "BEGIN {printf \"%.3f\", $DIE_AFTER_MS / 1000.0 + 0.3}")
printf "%7s | \x1b[91m[SCRIPT]\x1b[0m              | KILL  -> kill -9 sent to zombie PID %s\n" \
    "$ELAPSED" "$ZOMBIE_PID" >> "$LOG_FILE"

# Wait for survivor to finish
echo "Waiting for survivor to acquire lock via TTL eviction..."
wait "$SURVIVOR_PID" 2>/dev/null || true

echo ""
sort -t'|' -k1,1 "$LOG_FILE"
