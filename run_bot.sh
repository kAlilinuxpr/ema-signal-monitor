#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SYMBOL="${1:-${SYMBOL:-BTCUSDT}}"
LOG_FILE="${LOG_FILE:-$SCRIPT_DIR/ema_signal_bot.log}"
PID_FILE="$SCRIPT_DIR/ema_signal_bot.pid"
STATE_FILE="$SCRIPT_DIR/.ema_signal_bot_state.json"

if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "Bot already running with PID $(cat "$PID_FILE")."
  exit 1
fi

nohup python3 "$SCRIPT_DIR/ema_signal_bot.py" \
  --symbol "$SYMBOL" \
  --state-file "$STATE_FILE" \
  >>"$LOG_FILE" 2>&1 &

echo $! >"$PID_FILE"
echo "Bot started for $SYMBOL with PID $(cat "$PID_FILE")."
echo "Logs: $LOG_FILE"
