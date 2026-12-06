#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export SYMBOL="${1:-${SYMBOL:-BTCUSDT}}"
export PORT="${PORT:-8000}"
export STATE_DIR="${STATE_DIR:-$SCRIPT_DIR}"
LOG_FILE="${LOG_FILE:-$SCRIPT_DIR/ema_signal_web.log}"
PID_FILE="$SCRIPT_DIR/ema_signal_web.pid"

if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "Web monitor already running with PID $(cat "$PID_FILE")."
  exit 0
fi

nohup python3 "$SCRIPT_DIR/app.py" >>"$LOG_FILE" 2>&1 &
echo $! >"$PID_FILE"
echo "Web monitor started for $SYMBOL on port $PORT (PID $(cat "$PID_FILE"))."
echo "Logs: $LOG_FILE"
