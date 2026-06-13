#!/usr/bin/env bash
# Master demo runner — executes all scenarios sequentially.
# Usage: ./demo/run_all.sh
#
# Prerequisites:
#   1. Elixir daemon running:  cd server && mix run --no-halt
#   2. Rust client built:      cd client && cargo build

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SEP="$(printf '%.0s=' {1..60})"

run_scenario() {
    local script="$1"
    shift
    echo ""
    echo "$SEP"
    bash "$SCRIPT_DIR/$script" "$@"
    echo "$SEP"
    echo ""
    sleep 1
}

echo "Distor — Distributed Monitor Demo Suite"
echo "$SEP"
echo ""
echo "Make sure the Elixir daemon is running:"
echo "  cd server && mix run --no-halt"
echo ""

run_scenario run_reentrancy.sh
run_scenario run_contention.sh 3 3 150
run_scenario run_condvar.sh 2
run_scenario run_zombie.sh 500

echo ""
echo "All scenarios complete."
