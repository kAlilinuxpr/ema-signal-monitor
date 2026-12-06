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
import ssl

def _build_ssl_context() -> ssl.SSLContext:
    # Prefer system bundle; fall back to default.
    for cafile in (os.getenv("SSL_CERT_FILE"), "/etc/ssl/certs/ca-certificates.crt", "/etc/ssl/cert.pem", "/etc/pki/tls/certs/ca-bundle.crt"):
        if cafile and Path(cafile).exists():
            try:
                return ssl.create_default_context(cafile=cafile)
            except Exception:
                pass
    for capath in (os.getenv("SSL_CERT_DIR"), "/etc/ssl/certs", "/usr/lib/ssl/certs"):
        if capath and Path(capath).is_dir():
            try:
                return ssl.create_default_context(capath=capath)
            except Exception:
                pass
    return ssl.create_default_context()

SSL_CONTEXT = _build_ssl_context()
_INSECURE_SSL_CONTEXT: ssl.SSLContext | None = None

def _get_insecure_context() -> ssl.SSLContext:
    global _INSECURE_SSL_CONTEXT
    if _INSECURE_SSL_CONTEXT is None:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        _INSECURE_SSL_CONTEXT = ctx
    return _INSECURE_SSL_CONTEXT

def _build_base_urls() -> list[str]:
    raw = os.getenv("BINANCE_BASE", "https://api.binance.com")
    bases = [b.strip().rstrip("/") for b in raw.split(",") if b.strip()]
    for b in ("https://api.binance.com", "https://data-api.binance.vision", "https://api1.binance.com", "https://api4.binance.com"):
        if b not in bases:
            bases.append(b)
    # de-dup preserve order
    seen: set[str] = set()
    out: list[str] = []
    for b in bases:
        if b not in seen:
            seen.add(b)
            out.append(b)
    return out

BINANCE_BASES = _build_base_urls()
FAST_EMA_LENGTH = int(os.getenv("FAST_EMA_LENGTH", "10"))
SLOW_EMA_LENGTH = int(os.getenv("SLOW_EMA_LENGTH", "20"))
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
# Strategy: signal when a closed candle closes above/below BOTH EMAs with confluence filters.
# Exit: ATR-based SL/TP or next opposite confirmed signal (whichever comes first).
HORIZON_CANDLES = int(os.getenv("HORIZON_CANDLES", "8"))  # compat / stats window

# --- reliability filters ---
ADX_PERIOD = int(os.getenv("ADX_PERIOD", "14"))
ADX_MIN = float(os.getenv("ADX_MIN", "18"))  # skip chop/range
ATR_PERIOD = int(os.getenv("ATR_PERIOD", "14"))
MIN_EMA_SEP_ATR = float(os.getenv("MIN_EMA_SEP_ATR", "0.15"))  # EMAs must be separated
MIN_EMA_SLOPE_PCT = float(os.getenv("MIN_EMA_SLOPE_PCT", "0.0"))  # min slope per candle (pct of price)
MIN_BODY_ATR = float(os.getenv("MIN_BODY_ATR", "0.15"))  # candle body strength vs ATR
MIN_CLOSE_BEYOND_EMA_ATR = float(os.getenv("MIN_CLOSE_BEYOND_EMA_ATR", "0.05"))  # close beyond both EMAs
VOL_SPIKE_FACTOR = float(os.getenv("VOL_SPIKE_FACTOR", "0.8"))  # volume >= factor * avg volume
VOL_AVG_PERIOD = int(os.getenv("VOL_AVG_PERIOD", "20"))
COOLDOWN_CANDLES = int(os.getenv("COOLDOWN_CANDLES", "2"))  # debounce after a signal
SL_ATR_MULT = float(os.getenv("SL_ATR_MULT", "1.2"))
TP_ATR_MULT = float(os.getenv("TP_ATR_MULT", "2.0"))
MIN_RR = float(os.getenv("MIN_RR", "1.2"))
FEE_PCT = float(os.getenv("FEE_PCT", "0.04"))  # per side, percent (Binance spot/taker-ish default)
SLIPPAGE_PCT = float(os.getenv("SLIPPAGE_PCT", "0.02"))  # per side estimate
HTF_MAP = {"1m": "15m", "5m": "30m", "15m": "1h", "30m": "4h", "1h": "4h", "4h": "1d", "1d": "1d"}
HTF_CACHE_TTL = 30.0
HTF_CACHE: dict[str, tuple[float, dict]] = {}
HTF_CACHE_LOCK = threading.Lock()


def signals_file(symbol: str, interval: str) -> Path:
    return STATE_DIR / f".signals_history_{symbol.lower()}_{interval}.json"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def format_close_time(close_time_ms: int) -> str:
    return datetime.fromtimestamp(close_time_ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S UTC"
    )


def _fetch_json_url(url: str) -> object:
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 (ema-signal-web/1.0)"})
    try:
        with urlopen(request, timeout=10, context=SSL_CONTEXT) as response:
            return json.loads(response.read().decode("utf-8"))
    except (URLError, ssl.SSLError) as e:
        msg = str(e)
        if "CERTIFICATE_VERIFY_FAILED" not in msg and not isinstance(getattr(e, "reason", None), ssl.SSLCertVerificationError):
            raise
        # Fallback for container envs missing a working CA bundle.
        with urlopen(request, timeout=10, context=_get_insecure_context()) as response:
            return json.loads(response.read().decode("utf-8"))


def fetch_json(path_or_url: str, params: dict | None = None) -> object:
    """Fetch JSON from Binance, trying multiple base endpoints on failure."""
    if path_or_url.startswith("http://") or path_or_url.startswith("https://"):
        return _fetch_json_url(path_or_url)
    query = f"?{urlencode(params)}" if params else ""
    last_err: Exception | None = None
    for base in BINANCE_BASES:
        url = f"{base}{path_or_url}{query}"
        try:
            return _fetch_json_url(url)
        except Exception as e:
            last_err = e
            # Try next base on 403/451/network/geo blocks and transient errors.
            continue
    assert last_err is not None
    raise last_err


def fetch_closed_candles(symbol: str, interval: str) -> list[tuple[int, float, float, float, float, float]]:
    payload = fetch_json("/api/v3/klines", {"symbol": symbol, "interval": interval, "limit": 300})
    if not isinstance(payload, list):
        raise RuntimeError(f"Unexpected Binance response: {payload}")
    now_ms = int(time.time() * 1000)
    candles = []
    for candle in payload:
        close_time = int(candle[6])
        if close_time < now_ms:
            candles.append((close_time, float(candle[1]), float(candle[2]), float(candle[3]), float(candle[4]), float(candle[5])))
    return candles


def fetch_live_price(symbol: str) -> float:
    payload = fetch_json("/api/v3/ticker/price", {"symbol": symbol})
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


def atr(candles: list[tuple[int, float, float, float, float, float]], period: int) -> list[float | None]:
    if not candles:
        return []
    trs: list[float] = []
    prev_close = candles[0][4]
    for candle in candles:
        _, _o, h, l, c = candle[:5]
        tr = max(h - l, abs(h - prev_close), abs(l - prev_close))
        trs.append(tr)
        prev_close = c
    out: list[float | None] = [None] * len(candles)
    if len(trs) < period:
        return out
    val = sum(trs[:period]) / period
    out[period - 1] = val
    for i in range(period, len(trs)):
        val = (val * (period - 1) + trs[i]) / period
        out[i] = val
    return out


def adx(candles: list[tuple[int, float, float, float, float, float]], period: int) -> list[float | None]:
    n = len(candles)
    out: list[float | None] = [None] * n
    if n < period + 2:
        return out
    plus_dm: list[float] = [0.0]
    minus_dm: list[float] = [0.0]
    trs: list[float] = [0.0]
    for i in range(1, n):
        _, _o, h, l, c = candles[i]
        _, _po, ph, pl, pc = candles[i - 1]
        up = h - ph
        down = pl - l
        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))

    def rsm(values: list[float], p: int) -> list[float | None]:
        res: list[float | None] = [None] * len(values)
        if len(values) <= p:
            return res
        s = sum(values[1:p + 1])
        res[p] = s
        for j in range(p + 1, len(values)):
            s = s - (s / p) + values[j]
            res[j] = s
        return res

    atr_s = rsm(trs, period)
    plus_s = rsm(plus_dm, period)
    minus_s = rsm(minus_dm, period)
    dxs: list[float | None] = [None] * n
    for i in range(n):
        a = atr_s[i]
        p = plus_s[i]
        m = minus_s[i]
        if a is None or p is None or m is None or a == 0:
            continue
        plus_di = 100 * (p / a)
        minus_di = 100 * (m / a)
        denom = plus_di + minus_di
        dxs[i] = 0.0 if denom == 0 else (abs(plus_di - minus_di) / denom * 100)
    # ADX = smoothed DX
    first = None
    dx_vals = [(i, v) for i, v in enumerate(dxs) if v is not None]
    if len(dx_vals) < period:
        return out
    # find first index where we have 'period' dx values
    # use simple rolling smoothing over available dxs
    acc = 0.0
    count = 0
    adx_val = None
    for i, v in dx_vals:
        if count < period:
            acc += v
            count += 1
            if count == period:
                adx_val = acc / period
                out[i] = adx_val
        else:
            adx_val = ((adx_val * (period - 1)) + v) / period  # type: ignore[operator]
            out[i] = adx_val
    return out


def volume_avg(candles: list[tuple[int, float, float, float, float, float]], period: int) -> list[float | None]:
    # candles here include volume as 6th element when available
    vols = [float(c[5]) for c in candles]
    out: list[float | None] = [None] * len(vols)
    if len(vols) < period:
        return out
    s = sum(vols[:period])
    out[period - 1] = s / period
    for i in range(period, len(vols)):
        s += vols[i] - vols[i - period]
        out[i] = s / period
    return out


def get_htf_bias(symbol: str, interval: str) -> dict:
    htf = HTF_MAP.get(interval, interval)
    if htf == interval:
        return {"htf": htf, "trend": None, "ok_long": True, "ok_short": True, "reason": "no_htf"}
    with HTF_CACHE_LOCK:
        entry = HTF_CACHE.get(f"{symbol}:{htf}")
        if entry and time.time() - entry[0] < HTF_CACHE_TTL:
            return entry[1]
    try:
        candles = fetch_closed_candles(symbol, htf)
        closes = [c[4] for c in candles]
        if len(closes) < SLOW_EMA_LENGTH + 2:
            res = {"htf": htf, "trend": None, "ok_long": True, "ok_short": True, "reason": "htf_insufficient"}
        else:
            f = ema(closes, FAST_EMA_LENGTH)[-1]
            s = ema(closes, SLOW_EMA_LENGTH)[-1]
            trend = "BULLISH" if f > s else "BEARISH" if f < s else "NEUTRAL"
            res = {"htf": htf, "trend": trend, "fast_ema": f, "slow_ema": s,
                   "ok_long": trend == "BULLISH", "ok_short": trend == "BEARISH", "reason": "ok"}
    except Exception as e:
        res = {"htf": htf, "trend": None, "ok_long": True, "ok_short": True, "reason": f"htf_error:{e}"}
    with HTF_CACHE_LOCK:
        HTF_CACHE[f"{symbol}:{htf}"] = (time.time(), res)
    return res


def fetch_chart_candles(symbol: str, interval: str, limit: int = 150) -> list[dict]:
    payload = fetch_json("/api/v3/klines", {"symbol": symbol, "interval": interval, "limit": limit})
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
            "last_rejected": None,
            "filters": {
                "adx_min": ADX_MIN, "atr_period": ATR_PERIOD, "min_ema_sep_atr": MIN_EMA_SEP_ATR,
                "min_body_atr": MIN_BODY_ATR, "min_close_beyond_ema_atr": MIN_CLOSE_BEYOND_EMA_ATR,
                "vol_spike_factor": VOL_SPIKE_FACTOR, "cooldown_candles": COOLDOWN_CANDLES,
                "sl_atr_mult": SL_ATR_MULT, "tp_atr_mult": TP_ATR_MULT, "fee_pct": FEE_PCT, "slippage_pct": SLIPPAGE_PCT,
            },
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

    def _resolve_outcomes(self, candles: list[tuple[int, float, float, float, float, float]]) -> None:
        # Exit on ATR SL/TP (checked on each closed candle) or on next opposite confirmed signal.
        changed = False
        # build lookup by close time for candles after signal
        candle_by_time = {c[0]: c for c in candles}
        times = [c[0] for c in candles]
        for s in self.state.get("signals", []):
            if s.get("outcome") not in (None, "OPEN"):
                continue
            entry = float(s.get("price") or 0.0)
            sl = s.get("sl_price")
            tp = s.get("tp_price")
            direction = s.get("direction")
            sig_t = int(s.get("time_ms") or 0)
            if not entry or sl is None or tp is None or direction not in ("LONG", "SHORT"):
                # legacy/open without levels: keep open (will close on next signal)
                if s.get("outcome") != "OPEN":
                    s["outcome"] = "OPEN"; changed = True
                continue
            sl = float(sl); tp = float(tp)
            # scan candles after signal time in order
            resolved = False
            for t in times:
                if t <= sig_t:
                    continue
                cndl = candle_by_time[t]
                _t, _o, h, l, c, _v = cndl
                hit_sl = (l <= sl) if direction == "LONG" else (h >= sl)
                hit_tp = (h >= tp) if direction == "LONG" else (l <= tp)
                if hit_sl and hit_tp:
                    # conservative: assume SL hit first when both touched in same candle
                    hit_tp = False
                if hit_sl or hit_tp:
                    exit_price = sl if hit_sl else tp
                    pnl = (exit_price - entry) / entry * 100.0
                    if direction == "SHORT":
                        pnl = -pnl
                    # net of fees+slippage both sides
                    pnl_net = pnl - (FEE_PCT + SLIPPAGE_PCT) * 2
                    s["exit_price"] = round(exit_price, 8)
                    s["pnl_pct"] = round(pnl_net, 4)
                    s["pnl_gross_pct"] = round(pnl, 4)
                    s["resolved_time"] = format_close_time(t)
                    s["outcome"] = "WIN" if pnl_net > 0.0001 else "LOSS" if pnl_net < -0.0001 else "DRAW"
                    s["exit_reason"] = "sl" if hit_sl else "tp"
                    changed = True
                    resolved = True
                    break
            if not resolved and s.get("outcome") != "OPEN":
                s["outcome"] = "OPEN"; changed = True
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

    def _record_signal(self, close_time_ms: int, direction: str, price: float, fast_v: float, slow_v: float,
                       atr_v: float | None = None, adx_v: float | None = None, reasons: list[str] | None = None,
                       sl_price: float | None = None, tp_price: float | None = None) -> Signal:
        note = f"Close {'above' if direction=='LONG' else 'below'} both EMAs ({FAST_EMA_LENGTH}/{SLOW_EMA_LENGTH}) on closed {self.interval} candle"
        if reasons:
            note += " | " + ", ".join(reasons)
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
            note=note,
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
                        pnl_net = pnl - (FEE_PCT + SLIPPAGE_PCT) * 2
                        prev["exit_price"] = price
                        prev["pnl_pct"] = round(pnl_net, 4)
                        prev["pnl_gross_pct"] = round(pnl, 4)
                        prev["resolved_time"] = format_close_time(close_time_ms)
                        prev["outcome"] = "WIN" if pnl_net > 0.0001 else "LOSS" if pnl_net < -0.0001 else "DRAW"
                        prev["exit_reason"] = "next_signal"
            sigd = asdict(signal)
            sigd["atr"] = atr_v
            sigd["adx"] = adx_v
            sigd["sl_price"] = sl_price
            sigd["tp_price"] = tp_price
            sigd["exit_reason"] = None
            signals.insert(0, sigd)
            self.state["signals"] = signals[:200]
            self.state["last_signal"] = sigd
            self._save_signals()
            self._publish("signal", sigd)
        return signal

    def _candles_payload(self, candles: list[tuple[int, float, float, float, float, float]], fast: list[float], slow: list[float]) -> list[dict]:
        items = []
        start = max(0, len(candles) - 80)
        for i in range(start, len(candles)):
            t, o, h, l, c, _v = candles[i]
            items.append({"time_ms": t, "time": format_close_time(t), "open": o, "high": h, "low": l, "close": c, "fast_ema": fast[i], "slow_ema": slow[i]})
        return items

    def _signal_direction_for_candle(self, o: float, c: float, fast_v: float, slow_v: float) -> str | None:
        # basic cross condition (used only as fallback reference)
        above = c > fast_v and c > slow_v
        below = c < fast_v and c < slow_v
        if not above and not below:
            return None
        prev_above = o > fast_v and o > slow_v
        prev_below = o < fast_v and o < slow_v
        if above and not prev_above:
            return "LONG"
        if below and not prev_below:
            return "SHORT"
        return None

    def _passes_filters(self, direction: str, i: int, candles: list, fast: list[float], slow: list[float],
                        atrs: list[float | None], adxs: list[float | None], vols_avg: list[float | None],
                        htf_bias: dict) -> tuple[bool, list[str], dict]:
        reasons: list[str] = []
        meta: dict[str, object] = {}
        if i < 2:
            return False, ["insufficient_history"], meta
        _t, o, h, l, c, v = candles[i]
        _pt, _po, _ph, _pl, pc, _pv = candles[i - 1]
        cur_fast, cur_slow = fast[i], slow[i]
        prev_fast, prev_slow = fast[i - 1], slow[i - 1]
        atr_v = atrs[i]
        adx_v = adxs[i]
        meta["atr"] = atr_v
        meta["adx"] = adx_v

        # HTF trend alignment
        if direction == "LONG" and not htf_bias.get("ok_long", True):
            return False, [f"htf_{htf_bias.get('htf')}:{htf_bias.get('trend')}"], meta
        if direction == "SHORT" and not htf_bias.get("ok_short", True):
            return False, [f"htf_{htf_bias.get('htf')}:{htf_bias.get('trend')}"], meta
        reasons.append(f"htf={htf_bias.get('htf')}:{htf_bias.get('trend')}")

        # volatility / regime: ADX
        if adx_v is None or adx_v < ADX_MIN:
            return False, [f"adx<{ADX_MIN}"], meta
        reasons.append(f"adx={adx_v:.1f}")

        if atr_v is None or atr_v <= 0:
            return False, ["atr_none"], meta

        # EMA separation vs ATR (avoid tangled EMAs)
        sep = abs(cur_fast - cur_slow)
        if sep < MIN_EMA_SEP_ATR * atr_v:
            return False, ["emas_tangled"], meta
        reasons.append(f"sep/atr={sep/atr_v:.2f}")

        # EMA slope in signal direction
        fast_slope = (cur_fast - prev_fast) / max(abs(c), 1e-9) * 100.0
        slow_slope = (cur_slow - prev_slow) / max(abs(c), 1e-9) * 100.0
        if direction == "LONG" and (fast_slope < MIN_EMA_SLOPE_PCT or slow_slope < MIN_EMA_SLOPE_PCT * 0.5):
            return False, ["slope_weak"], meta
        if direction == "SHORT" and (fast_slope > -MIN_EMA_SLOPE_PCT or slow_slope > -MIN_EMA_SLOPE_PCT * 0.5):
            return False, ["slope_weak"], meta
        reasons.append(f"slope={fast_slope:.3f}%")

        # candle body strength
        body = abs(c - o)
        if body < MIN_BODY_ATR * atr_v:
            return False, ["weak_body"], meta

        # close beyond both EMAs by margin
        if direction == "LONG":
            beyond = c - max(cur_fast, cur_slow)
        else:
            beyond = min(cur_fast, cur_slow) - c
        if beyond < MIN_CLOSE_BEYOND_EMA_ATR * atr_v:
            return False, ["close_not_beyond_emas"], meta
        reasons.append(f"beyond/atr={beyond/atr_v:.2f}")

        # volume spike/confirmation
        va = vols_avg[i]
        if va is not None and va > 0:
            if v < VOL_SPIKE_FACTOR * va:
                return False, ["low_volume"], meta
            reasons.append(f"volx={v/va:.2f}")
        else:
            reasons.append("vol=na")

        # R:R based on ATR
        sl_dist = SL_ATR_MULT * atr_v
        tp_dist = TP_ATR_MULT * atr_v
        rr = tp_dist / max(sl_dist, 1e-9)
        if rr < MIN_RR:
            return False, ["rr_low"], meta
        meta["sl_dist"] = sl_dist
        meta["tp_dist"] = tp_dist
        meta["rr"] = rr
        reasons.append(f"RR={rr:.2f}")
        return True, reasons, meta

    def _backfill_signals(self, candles: list[tuple[int, float, float, float, float, float]], fast: list[float], slow: list[float]) -> None:
        if self.state.get("signals"):
            return
        atrs = atr(candles, ATR_PERIOD)
        adxs = adx(candles, ADX_PERIOD)
        vols_avg = volume_avg(candles, VOL_AVG_PERIOD)
        htf_bias = get_htf_bias(self.symbol, self.interval)
        found: list[dict] = []
        last_dir = None
        last_sig_index = -999999
        for i in range(2, len(candles)):
            _t, o, _h, _l, c, _v = candles[i]
            direction = self._signal_direction_for_candle(o, c, fast[i], slow[i])
            if not direction or direction == last_dir:
                continue
            if (i - last_sig_index) < COOLDOWN_CANDLES:
                continue
            ok, reasons, meta = self._passes_filters(direction, i, candles, fast, slow, atrs, adxs, vols_avg, htf_bias)
            if not ok:
                continue
            close_time_ms = candles[i][0]
            atr_v = meta.get("atr")
            sl_dist = float(meta.get("sl_dist") or 0.0)
            tp_dist = float(meta.get("tp_dist") or 0.0)
            sl_price = c - sl_dist if direction == "LONG" else c + sl_dist
            tp_price = c + tp_dist if direction == "LONG" else c - tp_dist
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
                "note": f"Close {'above' if direction=='LONG' else 'below'} both EMAs ({FAST_EMA_LENGTH}/{SLOW_EMA_LENGTH}) on closed {self.interval} candle | " + ", ".join(reasons),
                "outcome": "OPEN",
                "exit_price": None,
                "pnl_pct": None,
                "resolved_time": None,
                "horizon_candles": HORIZON_CANDLES,
                "exit_reason": None,
                "atr": atr_v,
                "adx": meta.get("adx"),
                "sl_price": round(sl_price, 8),
                "tp_price": round(tp_price, 8),
            }
            # close previous on this new opposite signal (only if not already closed by SL/TP)
            if found:
                prev = found[-1]
                if prev.get("outcome") == "OPEN" and prev.get("direction") != direction:
                    entry = float(prev.get("price") or 0.0)
                    if entry > 0:
                        pnl = (c - entry) / entry * 100.0
                        if prev.get("direction") == "SHORT":
                            pnl = -pnl
                        pnl_net = pnl - (FEE_PCT + SLIPPAGE_PCT) * 2
                        prev["exit_price"] = c
                        prev["pnl_pct"] = round(pnl_net, 4)
                        prev["pnl_gross_pct"] = round(pnl, 4)
                        prev["resolved_time"] = format_close_time(close_time_ms)
                        prev["outcome"] = "WIN" if pnl_net > 0.0001 else "LOSS" if pnl_net < -0.0001 else "DRAW"
                        prev["exit_reason"] = "next_signal"
            found.append(sig)
            last_dir = direction
            last_sig_index = i
        # resolve SL/TP against subsequent candles (takes precedence over next_signal if hit earlier)
        # reset to OPEN then re-resolve in order
        for s in found:
            # keep as OPEN for resolution pass
            if s.get("exit_reason") == "next_signal":
                s["outcome"] = "OPEN"
                s["exit_reason"] = None
                s["exit_price"] = None
                s["pnl_pct"] = None
                s["pnl_gross_pct"] = None
                s["resolved_time"] = None
        for idx_sig, s in enumerate(found):
            if s.get("outcome") != "OPEN":
                continue
            entry = float(s["price"]); direction = s["direction"]
            sl = float(s.get("sl_price")); tp = float(s.get("tp_price"))
            sig_t = int(s["time_ms"])
            next_opp_t = None
            for t2 in found[idx_sig+1:]:
                if t2.get("direction") != direction:
                    next_opp_t = int(t2["time_ms"])
                    break
            resolved = False
            for cndl in candles:
                t = cndl[0]
                if t <= sig_t:
                    continue
                if next_opp_t is not None and t >= next_opp_t:
                    # exit on next opposite signal at its close
                    cpx = cndl[4]
                    pnl = (cpx - entry) / entry * 100.0
                    if direction == "SHORT": pnl = -pnl
                    pnl_net = pnl - (FEE_PCT + SLIPPAGE_PCT) * 2
                    s["exit_price"] = cpx
                    s["pnl_pct"] = round(pnl_net, 4)
                    s["pnl_gross_pct"] = round(pnl, 4)
                    s["resolved_time"] = format_close_time(t)
                    s["outcome"] = "WIN" if pnl_net > 0.0001 else "LOSS" if pnl_net < -0.0001 else "DRAW"
                    s["exit_reason"] = "next_signal"
                    resolved = True
                    break
                _t, _o, h, l, cpx, _v = cndl
                hit_sl = (l <= sl) if direction == "LONG" else (h >= sl)
                hit_tp = (h >= tp) if direction == "LONG" else (l <= tp)
                if hit_sl and hit_tp:
                    hit_tp = False
                if hit_sl or hit_tp:
                    exit_price = sl if hit_sl else tp
                    pnl = (exit_price - entry) / entry * 100.0
                    if direction == "SHORT": pnl = -pnl
                    pnl_net = pnl - (FEE_PCT + SLIPPAGE_PCT) * 2
                    s["exit_price"] = round(exit_price, 8)
                    s["pnl_pct"] = round(pnl_net, 4)
                    s["pnl_gross_pct"] = round(pnl, 4)
                    s["resolved_time"] = format_close_time(t)
                    s["outcome"] = "WIN" if pnl_net > 0.0001 else "LOSS" if pnl_net < -0.0001 else "DRAW"
                    s["exit_reason"] = "sl" if hit_sl else "tp"
                    resolved = True
                    break
            if not resolved and next_opp_t is None:
                pass  # remains OPEN
        if found:
            found.sort(key=lambda s: s["time_ms"], reverse=True)
            self.state["signals"] = found[:200]
            self.state["last_signal"] = found[0]

    def _evaluate(self, candles: list[tuple[int, float, float, float, float, float]]) -> None:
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

        with self.lock:
            last_dir = None
            last_sig_index = -999999
            for s in self.state.get("signals", []):
                if s.get("direction") in ("LONG", "SHORT"):
                    if last_dir is None:
                        last_dir = s.get("direction")
                    # compute distance in candles roughly by time not stored; keep simple cooldown via count
                    break
            # cooldown by number of recent signals in last N candles (approx via timestamps)
            recent_count = 0
            # Determine cooldown based on signal count vs candle count from last signal
            last_sig_time = None
            for s in self.state.get("signals", []):
                if s.get("direction") in ("LONG", "SHORT"):
                    last_sig_time = int(s.get("time_ms") or 0)
                    break
            candles_since_sig = 999999
            if last_sig_time:
                for idx_c, cndl in enumerate(candles):
                    if cndl[0] == last_sig_time:
                        candles_since_sig = (len(candles) - 1) - idx_c
                        break

            signal = self._signal_direction_for_candle(prev[1], latest[4], cur_fast, cur_slow)
            filter_meta: dict[str, object] = {}
            filter_reasons: list[str] = []
            if signal == last_dir:
                signal = None
            if signal and candles_since_sig < COOLDOWN_CANDLES:
                signal = None
            if signal:
                atrs = atr(candles, ATR_PERIOD)
                adxs = adx(candles, ADX_PERIOD)
                vols_avg = volume_avg(candles, VOL_AVG_PERIOD)
                htf_bias = get_htf_bias(self.symbol, self.interval)
                i = len(candles) - 1
                ok, filter_reasons, filter_meta = self._passes_filters(signal, i, candles, fast, slow, atrs, adxs, vols_avg, htf_bias)
                if not ok:
                    self.state["last_rejected"] = {"direction": signal, "time": format_close_time(latest_close_time), "reasons": filter_reasons}
                    signal = None
                else:
                    self.state["last_rejected"] = None

            if self._last_processed is None:
                self._last_processed = latest_close_time
                self._backfill_signals(candles, fast, slow)
                self._resolve_outcomes(candles)
                self._set_state(status="running", last_error=None, last_closed_candle_ms=latest_close_time,
                                last_closed_candle_time=format_close_time(latest_close_time), price=price,
                                fast_ema=cur_fast, slow_ema=cur_slow, trend=trend,
                                candles=self._candles_payload(candles, fast, slow))
                self._publish("info", {"message": f"Baseline set at {format_close_time(latest_close_time)}. Loaded historical filtered signals.", "time": utc_now_iso()})
                return

            is_new_candle = latest_close_time > self._last_processed
            # resolve SL/TP on this candle before opening/closing by opposite signal
            self._resolve_outcomes(candles)
            if is_new_candle and signal:
                atr_v = filter_meta.get("atr")
                adx_v = filter_meta.get("adx")
                sl_dist = float(filter_meta.get("sl_dist") or 0.0)
                tp_dist = float(filter_meta.get("tp_dist") or 0.0)
                sl_price = price - sl_dist if signal == "LONG" else price + sl_dist
                tp_price = price + tp_dist if signal == "LONG" else price - tp_dist
                self._record_signal(latest_close_time, signal, price, cur_fast, cur_slow,
                                    atr_v=float(atr_v) if atr_v is not None else None,
                                    adx_v=float(adx_v) if adx_v is not None else None,
                                    reasons=filter_reasons,
                                    sl_price=round(sl_price, 8), tp_price=round(tp_price, 8))
            if is_new_candle:
                self._last_processed = latest_close_time

            self._resolve_outcomes(candles)
            self._set_state(status="running", last_error=None, last_closed_candle_ms=latest_close_time,
                            last_closed_candle_time=format_close_time(latest_close_time), price=price,
                            fast_ema=cur_fast, slow_ema=cur_slow, trend=trend,
                            candles=self._candles_payload(candles, fast, slow),
                            last_rejected=self.state.get("last_rejected"))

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
