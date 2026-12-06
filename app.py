#!/usr/bin/env python3
from __future__ import annotations

import json
import os
import sys
import threading
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen

BINANCE_BASE = os.getenv("BINANCE_BASE", "https://api.binance.com").rstrip("/")
BINANCE_KLINES_URL = f"{BINANCE_BASE}/api/v3/klines"
BINANCE_TICKER_URL = f"{BINANCE_BASE}/api/v3/ticker/price"
FAST_EMA_LENGTH = 10
SLOW_EMA_LENGTH = 20
SIGNAL_POLL_SECONDS = 10
PRICE_POLL_SECONDS = 2
DEFAULT_SYMBOL = os.getenv("SYMBOL", "BTCUSDT").upper()
HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "8000"))
STATE_DIR = Path(os.getenv("STATE_DIR", str(Path(__file__).resolve().parent)))
CHART_INTERVALS = ("1m", "5m", "15m", "30m", "1h", "4h", "1d")
DEFAULT_INTERVAL = os.getenv("INTERVAL", "15m")
if DEFAULT_INTERVAL not in CHART_INTERVALS:
    DEFAULT_INTERVAL = "15m"
CHART_CACHE_TTL = 5.0
CHART_CACHE: dict[str, tuple[float, list[dict]]] = {}
CHART_CACHE_LOCK = threading.Lock()
# Strategy: signal when a closed candle closes above/below BOTH EMAs.
# Exit happens on the next opposite signal.
HORIZON_CANDLES = int(os.getenv("HORIZON_CANDLES", "8"))  # kept for compat; exit is by next signal


def signals_file(symbol: str, interval: str) -> Path:
    return STATE_DIR / f".signals_history_{symbol.lower()}_{interval}.json"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def format_close_time(close_time_ms: int) -> str:
    return datetime.fromtimestamp(close_time_ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S UTC"
    )


def fetch_json(url: str) -> object:
    request = Request(url, headers={"User-Agent": "ema-signal-web/1.0"})
    with urlopen(request, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_closed_candles(symbol: str, interval: str) -> list[tuple[int, float, float, float, float]]:
    query = urlencode({"symbol": symbol, "interval": interval, "limit": 300})
    payload = fetch_json(f"{BINANCE_KLINES_URL}?{query}")
    if not isinstance(payload, list):
        raise RuntimeError(f"Unexpected Binance response: {payload}")
    now_ms = int(time.time() * 1000)
    candles = []
    for candle in payload:
        close_time = int(candle[6])
        if close_time < now_ms:
            candles.append((close_time, float(candle[1]), float(candle[2]), float(candle[3]), float(candle[4])))
    return candles


def fetch_live_price(symbol: str) -> float:
    query = urlencode({"symbol": symbol})
    payload = fetch_json(f"{BINANCE_TICKER_URL}?{query}")
    if not isinstance(payload, dict) or "price" not in payload:
        raise RuntimeError(f"Unexpected ticker response: {payload}")
    return float(payload["price"])


def ema(values: list[float], length: int) -> list[float]:
    if not values:
        return []
    alpha = 2.0 / (length + 1.0)
    result = [values[0]]
    for value in values[1:]:
        result.append(alpha * value + (1.0 - alpha) * result[-1])
    return result


def fetch_chart_candles(symbol: str, interval: str, limit: int = 150) -> list[dict]:
    query = urlencode({"symbol": symbol, "interval": interval, "limit": limit})
    payload = fetch_json(f"{BINANCE_KLINES_URL}?{query}")
    if not isinstance(payload, list):
        raise RuntimeError(f"Unexpected Binance response: {payload}")
    now_ms = int(time.time() * 1000)
    candles = []
    for candle in payload:
        close_time = int(candle[6])
        if close_time < now_ms:
            candles.append(
                {
                    "time_ms": close_time,
                    "open": float(candle[1]),
                    "high": float(candle[2]),
                    "low": float(candle[3]),
                    "close": float(candle[4]),
                    "volume": float(candle[5]),
                }
            )
    return candles


def get_chart_data(symbol: str, interval: str) -> list[dict]:
    with CHART_CACHE_LOCK:
        entry = CHART_CACHE.get(interval)
        if entry and time.time() - entry[0] < CHART_CACHE_TTL:
            return entry[1]
        stale = entry[1] if entry else None
    try:
        candles = fetch_chart_candles(symbol, interval)
        closes = [c["close"] for c in candles]
        fast = ema(closes, FAST_EMA_LENGTH)
        slow = ema(closes, SLOW_EMA_LENGTH)
        items = []
        for i, candle in enumerate(candles):
            item = dict(candle)
            item["fast_ema"] = fast[i]
            item["slow_ema"] = slow[i]
            items.append(item)
        with CHART_CACHE_LOCK:
            CHART_CACHE[interval] = (time.time(), items)
        return items
    except Exception:
        if stale is not None:
            return stale
        raise


@dataclass
class Signal:
    id: str
    time_ms: int
    time: str
    direction: str
    symbol: str
    interval: str
    price: float
    fast_ema: float
    slow_ema: float
    note: str
    outcome: str | None = None
    exit_price: float | None = None
    pnl_pct: float | None = None
    resolved_time: str | None = None
    horizon_candles: int = HORIZON_CANDLES


class Monitor:
    def __init__(self, symbol: str, interval: str) -> None:
        self.symbol = symbol
        self.interval = interval
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.listeners: list[list[dict]] = []
        self._last_processed: int | None = None
        self._signal_errors = 0
        self._price_errors = 0
        self.state: dict = {
            "symbol": symbol,
            "interval": interval,
            "fast_ema_length": FAST_EMA_LENGTH,
            "slow_ema_length": SLOW_EMA_LENGTH,
            "status": "starting",
            "last_error": None,
            "last_update": None,
            "last_closed_candle_ms": None,
            "last_closed_candle_time": None,
            "price": None,
            "live_price": None,
            "live_price_time": None,
            "fast_ema": None,
            "slow_ema": None,
            "trend": None,
            "last_signal": None,
            "signals": [],
            "candles": [],
            "price_history": [],
            "stats": {},
        }
        self._load_signals()

    def _signals_file(self) -> Path:
        return signals_file(self.symbol, self.interval)

    def _load_signals(self) -> None:
        # migrate legacy 15m filename
        legacy = STATE_DIR / f".signals_history_{self.symbol.lower()}.json"
        path = self._signals_file()
        try:
            if not path.exists() and self.interval == "15m" and legacy.exists():
                data = json.loads(legacy.read_text(encoding="utf-8"))
            elif path.exists():
                data = json.loads(path.read_text(encoding="utf-8"))
            else:
                data = []
            if isinstance(data, list):
                signals = [s for s in data if isinstance(s, dict) and s.get("symbol") == self.symbol and s.get("interval", "15m") == self.interval]
                for s in signals:
                    s.setdefault("outcome", None)
                    s.setdefault("exit_price", None)
                    s.setdefault("pnl_pct", None)
                    s.setdefault("resolved_time", None)
                    s.setdefault("horizon_candles", HORIZON_CANDLES)
                    s.setdefault("interval", self.interval)
                self.state["signals"] = signals[:200]
                self.state["last_signal"] = signals[0] if signals else None
        except Exception as e:
            print(f"[{utc_now_iso()}] failed to load signals history {self.interval}: {e}", file=sys.stderr, flush=True)

    def _save_signals(self) -> None:
        try:
            self._signals_file().write_text(json.dumps(self.state.get("signals", []), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        except Exception as e:
            print(f"[{utc_now_iso()}] failed to save signals history {self.interval}: {e}", file=sys.stderr, flush=True)

    def _compute_stats(self) -> dict:
        signals = self.state.get("signals", [])
        resolved = [s for s in signals if s.get("outcome") in ("WIN", "LOSS", "DRAW")]
        wins = sum(1 for s in resolved if s.get("outcome") == "WIN")
        losses = sum(1 for s in resolved if s.get("outcome") == "LOSS")
        draws = sum(1 for s in resolved if s.get("outcome") == "DRAW")
        open_count = sum(1 for s in signals if s.get("outcome") in (None, "OPEN"))
        decided = wins + losses
        win_rate = round(wins / decided * 100.0, 1) if decided else None
        pnls = [s.get("pnl_pct") for s in resolved if isinstance(s.get("pnl_pct"), (int, float))]
        total_pnl = round(sum(pnls), 3) if pnls else 0.0
        avg_pnl = round(total_pnl / len(pnls), 3) if pnls else None
        best = round(max(pnls), 3) if pnls else None
        worst = round(min(pnls), 3) if pnls else None
        chron = sorted(resolved, key=lambda s: s.get("time_ms") or 0)
        equity = []
        cum = 0.0
        for s in chron:
            p = s.get("pnl_pct")
            if not isinstance(p, (int, float)):
                continue
            cum += p
            equity.append({"ms": s.get("time_ms"), "time": s.get("time"), "cum": round(cum, 3)})
        return {
            "total": len(signals),
            "resolved": len(resolved),
            "wins": wins,
            "losses": losses,
            "draws": draws,
            "open": open_count,
            "win_rate": win_rate,
            "total_pnl": total_pnl,
            "avg_pnl": avg_pnl,
            "best": best,
            "worst": worst,
            "horizon_candles": HORIZON_CANDLES,
            "equity": equity,
        }

    def _resolve_outcomes(self, candles: list[tuple[int, float, float, float, float]]) -> None:
        # Exit is on the next opposite signal; outcomes are finalized when next signal is recorded.
        # This keeps any legacy OPEN records marked OPEN (no time-based exit).
        changed = False
        for s in self.state.get("signals", []):
            if s.get("outcome") not in (None, "OPEN"):
                continue
            if s.get("outcome") != "OPEN":
                s["outcome"] = "OPEN"
                changed = True
        if changed:
            self.state["stats"] = self._compute_stats()
            self._save_signals()

    def snapshot(self) -> dict:
        with self.lock:
            state = dict(self.state)
            state["stats"] = self._compute_stats()
            return json.loads(json.dumps(state))

    def _publish(self, event: str, data: dict) -> None:
        payload = {"event": event, "data": data}
        for queue in self.listeners:
            queue.append(payload)
        self.cond.notify_all()

    def subscribe(self) -> list[dict]:
        with self.lock:
            queue: list[dict] = []
            self.listeners.append(queue)
            return queue

    def unsubscribe(self, queue: list[dict]) -> None:
        with self.lock:
            if queue in self.listeners:
                self.listeners.remove(queue)

    def wait_for_event(self, queue: list[dict], timeout: float = 15.0) -> dict | None:
        with self.lock:
            if not queue:
                self.cond.wait(timeout=timeout)
            if queue:
                return queue.pop(0)
            return None

    def _set_state(self, **changes: object) -> dict:
        self.state.update(changes)
        self.state["last_update"] = utc_now_iso()
        self.state["stats"] = self._compute_stats()
        snap = json.loads(json.dumps(self.state))
        self._publish("state", snap)
        return snap

    def _record_signal(self, close_time_ms: int, direction: str, price: float, fast_v: float, slow_v: float) -> Signal:
        signal = Signal(
            id=f"{self.symbol}-{self.interval}-{close_time_ms}-{direction}",
            time_ms=close_time_ms,
            time=format_close_time(close_time_ms),
            direction=direction,
            symbol=self.symbol,
            interval=self.interval,
            price=price,
            fast_ema=fast_v,
            slow_ema=slow_v,
            note=f"Close {'above' if direction=='LONG' else 'below'} both EMAs ({FAST_EMA_LENGTH}/{SLOW_EMA_LENGTH}) on closed {self.interval} candle",
        )
        signals = list(self.state.get("signals", []))
        if not signals or signals[0]["id"] != signal.id:
            # close previous open trade on this opposite signal
            if signals:
                prev = signals[0]
                if prev.get("outcome") in (None, "OPEN") and prev.get("direction") in ("LONG","SHORT") and prev.get("direction") != direction:
                    entry = float(prev.get("price") or 0.0)
                    if entry > 0:
                        pnl = (price - entry) / entry * 100.0
                        if prev.get("direction") == "SHORT":
                            pnl = -pnl
                        prev["exit_price"] = price
                        prev["pnl_pct"] = round(pnl, 4)
                        prev["resolved_time"] = format_close_time(close_time_ms)
                        prev["outcome"] = "WIN" if pnl > 0.0001 else "LOSS" if pnl < -0.0001 else "DRAW"
                        prev["exit_reason"] = "next_signal"
            signals.insert(0, asdict(signal))
            self.state["signals"] = signals[:200]
            self.state["last_signal"] = asdict(signal)
            self._save_signals()
            self._publish("signal", asdict(signal))
        return signal

    def _candles_payload(self, candles: list[tuple[int, float, float, float, float]], fast: list[float], slow: list[float]) -> list[dict]:
        items = []
        start = max(0, len(candles) - 80)
        for i in range(start, len(candles)):
            t, o, h, l, c = candles[i]
            items.append({"time_ms": t, "time": format_close_time(t), "open": o, "high": h, "low": l, "close": c, "fast_ema": fast[i], "slow_ema": slow[i]})
        return items

    def _signal_direction_for_candle(self, o: float, c: float, fast_v: float, slow_v: float) -> str | None:
        # LONG when candle closes above BOTH EMAs; SHORT when closes below BOTH EMAs.
        # Only fire when it crosses from the other side (state change) to avoid duplicates.
        above = c > fast_v and c > slow_v
        below = c < fast_v and c < slow_v
        if not above and not below:
            return None
        # require a cross: previous open/position was not already on same side relative to EMAs
        prev_above = o > fast_v and o > slow_v
        prev_below = o < fast_v and o < slow_v
        if above and not prev_above:
            return "LONG"
        if below and not prev_below:
            return "SHORT"
        return None

    def _backfill_signals(self, candles: list[tuple[int, float, float, float, float]], fast: list[float], slow: list[float]) -> None:
        if self.state.get("signals"):
            return
        found: list[dict] = []
        last_dir = None
        for i in range(1, len(candles)):
            _, o, _h, _l, c = candles[i]
            direction = self._signal_direction_for_candle(o, c, fast[i], slow[i])
            if not direction or direction == last_dir:
                continue
            close_time_ms = candles[i][0]
            sig = {
                "id": f"{self.symbol}-{self.interval}-{close_time_ms}-{direction}",
                "time_ms": close_time_ms,
                "time": format_close_time(close_time_ms),
                "direction": direction,
                "symbol": self.symbol,
                "interval": self.interval,
                "price": c,
                "fast_ema": fast[i],
                "slow_ema": slow[i],
                "note": f"Close {'above' if direction=='LONG' else 'below'} both EMAs ({FAST_EMA_LENGTH}/{SLOW_EMA_LENGTH}) on closed {self.interval} candle",
                "outcome": "OPEN",
                "exit_price": None,
                "pnl_pct": None,
                "resolved_time": None,
                "horizon_candles": HORIZON_CANDLES,
                "exit_reason": None,
            }
            # close previous on this new opposite signal
            if found:
                prev = found[-1]
                if prev.get("outcome") == "OPEN" and prev.get("direction") != direction:
                    entry = float(prev.get("price") or 0.0)
                    if entry > 0:
                        pnl = (c - entry) / entry * 100.0
                        if prev.get("direction") == "SHORT":
                            pnl = -pnl
                        prev["exit_price"] = c
                        prev["pnl_pct"] = round(pnl, 4)
                        prev["resolved_time"] = format_close_time(close_time_ms)
                        prev["outcome"] = "WIN" if pnl > 0.0001 else "LOSS" if pnl < -0.0001 else "DRAW"
                        prev["exit_reason"] = "next_signal"
            found.append(sig)
            last_dir = direction
        if found:
            found.sort(key=lambda s: s["time_ms"], reverse=True)
            self.state["signals"] = found[:200]
            self.state["last_signal"] = found[0]

    def _evaluate(self, candles: list[tuple[int, float, float, float, float]]) -> None:
        closes = [c[4] for c in candles]
        fast = ema(closes, FAST_EMA_LENGTH)
        slow = ema(closes, SLOW_EMA_LENGTH)
        if len(fast) < 2 or len(slow) < 2:
            return
        prev_fast, cur_fast = fast[-2], fast[-1]
        prev_slow, cur_slow = slow[-2], slow[-1]
        latest = candles[-1]
        prev = candles[-2]
        latest_close_time = latest[0]
        price = closes[-1]
        trend = "BULLISH" if cur_fast > cur_slow else "BEARISH" if cur_fast < cur_slow else "NEUTRAL"

        cur_above = latest[4] > cur_fast and latest[4] > cur_slow
        cur_below = latest[4] < cur_fast and latest[4] < cur_slow
        prev_above = prev[4] > prev_fast and prev[4] > prev_slow
        prev_below = prev[4] < prev_fast and prev[4] < prev_slow

        with self.lock:
            # Strategy: candle closes above BOTH EMAs => LONG, below BOTH => SHORT.
            # Fire only on state change (cross into that side), so exit is next opposite signal.
            last_dir = None
            for s in self.state.get("signals", []):
                if s.get("direction") in ("LONG","SHORT"):
                    last_dir = s.get("direction")
                    break
            signal = self._signal_direction_for_candle(prev[1], latest[4], cur_fast, cur_slow)
            if signal is None:
                if cur_above and last_dir != "LONG" and not prev_above:
                    signal = "LONG"
                elif cur_below and last_dir != "SHORT" and not prev_below:
                    signal = "SHORT"
            if signal == last_dir:
                signal = None
            if self._last_processed is None:
                self._last_processed = latest_close_time
                self._backfill_signals(candles, fast, slow)
                self._resolve_outcomes(candles)
                self._set_state(status="running", last_error=None, last_closed_candle_ms=latest_close_time,
                                last_closed_candle_time=format_close_time(latest_close_time), price=price,
                                fast_ema=cur_fast, slow_ema=cur_slow, trend=trend,
                                candles=self._candles_payload(candles, fast, slow))
                self._publish("info", {"message": f"Baseline set at {format_close_time(latest_close_time)}. Loaded historical crossovers.", "time": utc_now_iso()})
                return

            is_new_candle = latest_close_time > self._last_processed
            if is_new_candle and signal:
                self._record_signal(latest_close_time, signal, price, cur_fast, cur_slow)
            if is_new_candle:
                self._last_processed = latest_close_time

            self._resolve_outcomes(candles)
            self._set_state(status="running", last_error=None, last_closed_candle_ms=latest_close_time,
                            last_closed_candle_time=format_close_time(latest_close_time), price=price,
                            fast_ema=cur_fast, slow_ema=cur_slow, trend=trend,
                            candles=self._candles_payload(candles, fast, slow))

    def update_live_price(self, live_price: float) -> None:
        with self.lock:
            hist = list(self.state.get("price_history", []))
            point = {"t": utc_now_iso(), "ms": int(time.time() * 1000), "p": live_price}
            hist.append(point)
            self.state["price_history"] = hist[-1200:]
            self.state["live_price"] = live_price
            self.state["live_price_time"] = point["t"]
            self.state["last_update"] = point["t"]
            if self.state.get("status") == "starting":
                self.state["status"] = "running"
            snap = json.loads(json.dumps({"live_price": live_price, "live_price_time": point["t"], "price_history": self.state["price_history"][-300:], "interval": self.interval, "last_update": point["t"]}))
            self._publish("price", snap)

    def run_signal_loop(self) -> None:
        while True:
            delay = SIGNAL_POLL_SECONDS
            try:
                candles = fetch_closed_candles(self.symbol, self.interval)
                if len(candles) < SLOW_EMA_LENGTH + 2:
                    raise RuntimeError("Not enough closed candles from data feed")
                self._evaluate(candles)
                self._signal_errors = 0
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RuntimeError) as error:
                self._signal_errors += 1
                delay = min(SIGNAL_POLL_SECONDS * (2 ** min(self._signal_errors, 5)), 300)
                with self.lock:
                    has_data = self.state.get("last_closed_candle_ms") is not None
                    self.state["status"] = "degraded" if has_data else "error"
                    self.state["last_error"] = str(error)
                    self.state["last_update"] = utc_now_iso()
                    snap = json.loads(json.dumps(self.state))
                    self._publish("state", snap)
                print(f"[{utc_now_iso()}] signal loop {self.interval}: {error} (retry in {delay}s)", file=sys.stderr, flush=True)
            time.sleep(delay)

    def run_forever(self) -> None:
        self.run_signal_loop()


class MonitorManager:
    def __init__(self, symbol: str, intervals: tuple[str, ...]) -> None:
        self.symbol = symbol
        self.monitors = {iv: Monitor(symbol, iv) for iv in intervals}
        self._price_errors = 0

    def get(self, interval: str) -> Monitor:
        return self.monitors.get(interval) or self.monitors[DEFAULT_INTERVAL]

    def _run_price_loop(self) -> None:
        while True:
            delay = PRICE_POLL_SECONDS
            try:
                price = fetch_live_price(self.symbol)
                for mon in self.monitors.values():
                    mon.update_live_price(price)
                self._price_errors = 0
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RuntimeError) as error:
                self._price_errors += 1
                delay = min(PRICE_POLL_SECONDS * (2 ** min(self._price_errors, 5)), 60)
                print(f"[{utc_now_iso()}] price loop: {error} (retry in {delay}s)", file=sys.stderr, flush=True)
            time.sleep(delay)

    def start(self) -> None:
        threading.Thread(target=self._run_price_loop, name="price-loop", daemon=True).start()
        for iv, mon in self.monitors.items():
            threading.Thread(target=mon.run_forever, name=f"ema-monitor-{iv}", daemon=True).start()

MONITOR_MANAGER = MonitorManager(DEFAULT_SYMBOL, CHART_INTERVALS)


def json_bytes(payload: object) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    server_version = "EMASignalWeb/1.0"

    def log_message(self, fmt: str, *args: object) -> None:
        sys.stdout.write("[%s] %s\n" % (utc_now_iso(), fmt % args))
        sys.stdout.flush()

    def _send(self, status: int, content_type: str, body: bytes) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/" or self.path.startswith("/index.html"):
            body = (Path(__file__).with_name("index.html")).read_bytes()
            self._send(200, "text/html; charset=utf-8", body)
            return

        if self.path.startswith("/api/candles"):
            qs = parse_qs(urlparse(self.path).query)
            interval = qs.get("interval", [DEFAULT_INTERVAL])[0]
            if interval not in CHART_INTERVALS:
                interval = DEFAULT_INTERVAL
            try:
                candles = get_chart_data(MONITOR_MANAGER.symbol, interval)
                self._send(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"symbol": MONITOR_MANAGER.symbol, "interval": interval, "candles": candles}),
                )
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RuntimeError) as error:
                self._send(502, "application/json; charset=utf-8", json_bytes({"error": str(error)}))
            return

        if self.path.startswith("/api/state"):
            qs = parse_qs(urlparse(self.path).query)
            interval = qs.get("interval", [DEFAULT_INTERVAL])[0]
            if interval not in CHART_INTERVALS:
                interval = DEFAULT_INTERVAL
            self._send(200, "application/json; charset=utf-8", json_bytes(MONITOR_MANAGER.get(interval).snapshot()))
            return

        if self.path.startswith("/api/health"):
            self._send(200, "application/json; charset=utf-8", json_bytes({"ok": True, "time": utc_now_iso()}))
            return

        if self.path.startswith("/api/events"):
            qs = parse_qs(urlparse(self.path).query)
            interval = qs.get("interval", [DEFAULT_INTERVAL])[0]
            if interval not in CHART_INTERVALS:
                interval = DEFAULT_INTERVAL
            monitor = MONITOR_MANAGER.get(interval)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            queue = monitor.subscribe()
            try:
                initial = json_bytes(monitor.snapshot())
                self.wfile.write(b"event: state\ndata: " + initial + b"\n\n")
                self.wfile.flush()
                last_ping = time.time()
                while True:
                    event = monitor.wait_for_event(queue, timeout=15.0)
                    if event is None:
                        if time.time() - last_ping >= 15:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                            last_ping = time.time()
                        continue
                    name = event["event"]
                    data = json_bytes(event["data"])
                    self.wfile.write(f"event: {name}\n".encode("utf-8"))
                    self.wfile.write(b"data: " + data + b"\n\n")
                    self.wfile.flush()
                    last_ping = time.time()
            except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
                pass
            finally:
                monitor.unsubscribe(queue)
            return

        self._send(404, "application/json; charset=utf-8", json_bytes({"error": "not found"}))


def main() -> None:
    MONITOR_MANAGER.start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"EMA signal web running on http://{HOST}:{PORT} for {DEFAULT_SYMBOL} intervals={','.join(CHART_INTERVALS)}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
