#!/usr/bin/env bash
# Scenario: Reentrancy
# Single worker acquires the same lock recursively to depth 3.
# Usage: ./demo/run_reentrancy.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
DEMO_BIN="$ROOT_DIR/client/target/debug/distor-demo"
LOG_FILE="$SCRIPT_DIR/reentrancy.log"

echo "=== Reentrancy Scenario ==="
echo "  Log file: $LOG_FILE"
echo ""

cargo build --manifest-path "$ROOT_DIR/client/Cargo.toml" --quiet 2>/dev/null

: > "$LOG_FILE"

"$DEMO_BIN" \
    --scenario reentrancy \
    --worker-id 0 \
    --hold-ms 150 \
    >> "$LOG_FILE" 2>&1

cat "$LOG_FILE"
