#!/usr/bin/env python3
"""Standalone 15-minute EMA crossover signal bot (alerts only)."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
BINANCE_INTERVAL = "15m"
FAST_EMA_LENGTH = 10
SLOW_EMA_LENGTH = 20
POLL_SECONDS = 30
DEFAULT_ENV_FILE = Path(__file__).with_name(".env")


def load_env_file(env_path: Path = DEFAULT_ENV_FILE) -> None:
    try:
        content = env_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("\"'")
        if key and key not in os.environ:
            os.environ[key] = value


def fetch_closed_candles(symbol: str) -> list[tuple[int, float]]:
    query = urlencode({"symbol": symbol, "interval": BINANCE_INTERVAL, "limit": 250})
    request = Request(
        f"{BINANCE_KLINES_URL}?{query}",
        headers={"User-Agent": "ema-signal-bot/1.0"},
    )
    with urlopen(request, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))

    if not isinstance(payload, list):
        raise RuntimeError(f"Unexpected Binance response: {payload}")

    now_ms = int(time.time() * 1000)
    return [
        (int(candle[6]), float(candle[4]))
        for candle in payload
        if int(candle[6]) < now_ms
    ]


def ema(values: list[float], length: int) -> list[float]:
    if not values:
        return []
    alpha = 2.0 / (length + 1.0)
    result = [values[0]]
    for value in values[1:]:
        result.append(alpha * value + (1.0 - alpha) * result[-1])
    return result


def latest_signal(candles: list[tuple[int, float]]) -> tuple[int, str] | None:
    if len(candles) < 2:
        return None

    closes = [close for _, close in candles]
    fast = ema(closes, FAST_EMA_LENGTH)
    slow = ema(closes, SLOW_EMA_LENGTH)
    previous_fast, current_fast = fast[-2], fast[-1]
    previous_slow, current_slow = slow[-2], slow[-1]

    if previous_fast <= previous_slow and current_fast > current_slow:
        return candles[-1][0], "LONG"
    if previous_fast >= previous_slow and current_fast < current_slow:
        return candles[-1][0], "SHORT"
    return None


def format_close_time(close_time_ms: int) -> str:
    return datetime.fromtimestamp(
        close_time_ms / 1000, tz=timezone.utc
    ).strftime("%Y-%m-%d %H:%M UTC")


def notify(message: str) -> None:
    print(message, flush=True)
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        return

    request = Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=urlencode({"chat_id": chat_id, "text": message}).encode("utf-8"),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urlopen(request, timeout=15) as response:
        result = json.loads(response.read().decode("utf-8"))
    if not result.get("ok"):
        raise RuntimeError(f"Telegram rejected the alert: {result}")


def read_last_processed(state_path: Path, symbol: str) -> int | None:
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
        if state.get("symbol") != symbol:
            return None
        value = state.get("last_closed_candle_ms")
        return int(value) if value is not None else None
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, OSError, TypeError, ValueError) as error:
        raise RuntimeError(f"Cannot read state file {state_path}: {error}") from error


def save_last_processed(state_path: Path, symbol: str, close_time_ms: int) -> None:
    state_path.write_text(
        json.dumps({"symbol": symbol, "last_closed_candle_ms": close_time_ms}) + "\n",
        encoding="utf-8",
    )


def run(symbol: str, state_path: Path) -> None:
    symbol = symbol.upper()
    if not os.getenv("TELEGRAM_BOT_TOKEN") or not os.getenv("TELEGRAM_CHAT_ID"):
        print(
            "TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set; alerts will only be logged locally.",
            file=sys.stderr,
            flush=True,
        )
    last_processed = read_last_processed(state_path, symbol)
    try:
        notify(
            f"EMA signal bot started for {symbol} on {BINANCE_INTERVAL}. "
            f"Signals: EMA {FAST_EMA_LENGTH}/{SLOW_EMA_LENGTH}; alerts only."
        )
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, RuntimeError) as error:
        print(f"Startup alert delivery failed; monitoring will continue: {error}", file=sys.stderr, flush=True)

    while True:
        try:
            candles = fetch_closed_candles(symbol)
            if not candles:
                raise RuntimeError("The data feed returned no closed candles")

            latest_close_time = candles[-1][0]
            if last_processed is None:
                # Establish a baseline on first launch; do not send a stale signal.
                save_last_processed(state_path, symbol, latest_close_time)
                last_processed = latest_close_time
                notify(
                    f"Baseline set at {format_close_time(latest_close_time)}. "
                    "Waiting for the next closed 15-minute candle."
                )
            elif latest_close_time > last_processed:
                signal = latest_signal(candles)
                if signal and signal[0] == latest_close_time:
                    _, direction = signal
                    notify(
                        f"{direction} signal: {symbol}, 15m, "
                        f"EMA {FAST_EMA_LENGTH}/{SLOW_EMA_LENGTH} crossover, "
                        f"candle closed {format_close_time(latest_close_time)}."
                    )
                save_last_processed(state_path, symbol, latest_close_time)
                last_processed = latest_close_time

        except (HTTPError, URLError, TimeoutError, OSError, ValueError, RuntimeError) as error:
            print(f"[{datetime.now(timezone.utc).isoformat()}] {error}", file=sys.stderr, flush=True)

        time.sleep(POLL_SECONDS)


def send_test_alert() -> None:
    if not os.getenv("TELEGRAM_BOT_TOKEN") or not os.getenv("TELEGRAM_CHAT_ID"):
        raise SystemExit(
            "Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in .env first "
            "(see .env.example)."
        )
    notify(
        "EMA signal bot test alert at "
        f"{datetime.now(timezone.utc).isoformat()}."
    )
    print("Test alert sent to Telegram.")


def main() -> None:
    load_env_file()
    parser = argparse.ArgumentParser(
        description="Watch Binance 15-minute candles for EMA 10/20 crossover alerts."
    )
    parser.add_argument(
        "--symbol",
        default="BTCUSDT",
        help="Binance spot symbol to monitor (default: BTCUSDT)",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=Path(".ema_signal_bot_state.json"),
        help="File used to avoid repeating alerts after a restart",
    )
    parser.add_argument(
        "--test-alert",
        action="store_true",
        help="Send a single Telegram test message and exit",
    )
    args = parser.parse_args()
    if args.test_alert:
        send_test_alert()
        return
    run(args.symbol, args.state_file)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("EMA signal bot stopped.", flush=True)
