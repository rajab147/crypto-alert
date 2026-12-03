#!/usr/bin/env python3
"""
orderflow_alerts_1h4h_v7.py - LIVE order-flow BUY/SELL SIGNAL ALERTS (Binance Spot 1h/4h).
v7 CHANGES (swing-based divergence + lower-TF close trigger):
* SWING-BASED DIVERGENCE: no fixed candle count. Divergence is always between TWO swings:
  swing A = last confirmed fractal pivot, swing B = the newest swing (confirmed fractal OR the
  still-forming extreme). Distance between A and B is free (only min/max sanity bounds).
* FORMING SWING: swing B may be the live extreme (fractal_right=1 + use_forming_swing), so the
  signal is no longer 2+ candles late.
* TRIGGER ON LOWER-TF CLOSE (MTF as you suggested):
  4h divergence -> alert only when a 30m candle CLOSES and confirms the reversal
  1h divergence -> alert only when a 15m candle CLOSES and confirms the reversal
  Confirmation = candle colour + candle delta (taker buy-sell) + close beyond previous close.
* REGIME FILTER softened: it no longer kills regular (reversal) divergences, which by nature
  appear in a falling/rising market. Default mode "hidden_only".
* MARKET STRUCTURE (BOS/CHoCH) is intentionally NOT used anywhere.
* HISTORY FIX: forming kline is now included in backfill (live candle used to miss its first
  part -> wrong low/high), CVD-at-extreme taken from the base bar that printed the extreme,
  and trigger candles are seeded from klines so the first close after start works.
* FLOW SIGNALS: thresholds relaxed, per-timeframe MTF frame list (fewer missed signals).

ADDED (this build, confirmation-only, NO gating):
* EMA20 on CLOSED candles per timeframe. Price closing ABOVE ema = bullish, BELOW = bearish.
  Shown as an extra confirmation line in every flow & divergence alert (in place of any
  CHoCH/trend context). It never blocks or alters a signal.
* Helper functions required by market_flow.py (get_json/clean_alert_text/money/dur/hhmm).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import signal
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from typing import Any

import aiohttp
import websockets
from dotenv import load_dotenv

CONFIG: dict[str, Any] = {
    "max_symbols": 50,
    "max_price_change_24h_pct": 25.0,
    "cvd_threshold": 18.0,               # v7: was 25 (signals came after the move)
    "obi_threshold": 0.15,               # v7: was 0.20
    "obi_window_average": True,
    "spread_max_bps": 15.0,
    "eval_interval_sec": 3,
    "warmup_seconds": 5,
    "bucket_seconds": 5,
    "min_window_fill": 0.75,
    "diag_interval_min": 30,
    "div_history_candles": 48,
    "short_window_seconds": 900,
    "short_cvd_threshold": 15.0,         # v7: was 20
    "short_max_move_pct": 0.5,
    "fresh_max_age_sec": 900,
    "mtf_cvd_min_abs_pct": 4.0,
    "mtf_obi_min_abs": 0.04,
    "flow_signals": {"enabled": True},   # set False to receive divergence alerts only
    "ema_period": 20,                    # EMA20 confirmation line (closed candles only)
    "adaptive": {
        "enabled": True, "sample_interval_sec": 30,
        "high_vol_move15": 1.0, "low_vol_move15": 0.25,
        "high_mult": 1.25, "low_mult": 0.80,
    },
    "health": {"silent_limit_sec": 120, "check_interval_sec": 60, "alert_on_silent": True},
    "divergence": {
        "fractal_left": 2,                 # candles needed left of a confirmed swing
        "fractal_right": 1,                # candles needed right (1 = earlier than v6's 2)
        "use_forming_swing": True,         # live extreme can be swing B (earliest signal)
        "min_swing_gap_candles": 2,        # swing A -> swing B sanity bounds (NOT a fixed count)
        "max_swing_gap_candles": 40,
        "regime_mode": "hidden_only",      # "off" | "hidden_only" | "all"
        "regime_tf": "4h",
        "regime_oppose_cvd_pct": 8.0,
        "trigger_max_delay_sec": 180,       # trigger candle must be evaluated this soon after close
        "trigger_require_color": False,    # BUY: close>open, SELL: close<open
        "trigger_require_delta": False,    # BUY: taker buy>sell inside trigger candle
        "trigger_break": "off",            # "off" | "prev_close" | "prev_high" (low for SELL)
    },
    "footprint": {
        "row_bps": 3.0, "keep_candles": 12, "min_rows": 5, "zone_rows": 3,
        "absorb_min_frac": 0.10, "imbalance_ratio": 3.0, "imbalance_min_frac": 0.004,
        "min_stacked": 2, "min_confirms": 1, "flow_zone_rows": 6, "flow_min_ratio": 1.5,
        "required": False,
    },
    "timeframes": {
        "1h": {
            "seconds": 3600, "cooldown_min": 45,
            "div_candle_seconds": [3600], "div_base_seconds": 60,
            "confirm_candle_seconds": 900,        # 1h divergence -> 15m candle close trigger
            "max_recent_move_pct": 1.2,
            "div_max_move_since_swing_pct": 1.5,
            "div_min_price_diff_pct": 0.05,
            "max_swing_age_sec": 18_000,
            "mtf_frames": ["1h", "15m"],
        },
        "4h": {
            "seconds": 14400, "cooldown_min": 180,
            "div_candle_seconds": [14400], "div_base_seconds": 300,
            "confirm_candle_seconds": 1800,       # 4h divergence -> 30m candle close trigger
            "max_recent_move_pct": 2.0,
            "div_max_move_since_swing_pct": 3.0,
            "div_min_price_diff_pct": 0.08,
            "max_swing_age_sec": 72_000,
            "mtf_frames": ["4h", "1h"],
        },
    },
    "max_alerts_per_day": 300,
    "depth_levels": 10,
    "stale_seconds": 10,
    "ws_recv_timeout_sec": 30,
    "reconnect_wipe_after_sec": 120,
    "reconnect_backoff_max_sec": 60,
    "reconnect_fail_alert_after": 3,
    "state_save_interval_sec": 60,
    "http_timeout_sec": 60,
    "http_retries": 3,
    "ntfy_timeout_sec": 10,
}

REST_BASE = os.getenv("BINANCE_REST_BASE", "https://data-api.binance.vision").rstrip("/")
TICKER_URL = REST_BASE + "/api/v3/ticker/24hr"
INFO_URL = REST_BASE + "/api/v3/exchangeInfo"
WS_BASE = os.getenv("BINANCE_WS_BASE", "wss://data-stream.binance.vision/stream")
STATE_FILE = "alerts_state.json"
LOG_FILE = "orderflow.log"

STABLE_BASES = {
    "USDC", "BUSD", "TUSD", "FDUSD", "DAI", "EUR", "GBP", "AEUR", "EURI", "USDP", "USDE",
    "USDS", "USDG", "USD1", "PYUSD", "RLUSD", "RWUSD", "BFUSD", "XUSD", "U", "TRY", "BIDR",
    "UST", "USTC", "USDD", "FRAX", "LUSD", "GUSD", "USDB", "CRVUSD", "GHO", "USDJ",
}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR")

KLINE_INTERVALS = {60: "1m", 180: "3m", 300: "5m", 900: "15m", 1800: "30m", 3600: "1h",
                   7200: "2h", 14400: "4h"}
MTF_FRAME_NAMES = ("4h", "1h", "30m", "15m")


def candle_label(sec: float) -> str:
    return KLINE_INTERVALS.get(int(sec), f"{int(sec)}s")


log = logging.getLogger("orderflow")


def setup_logging() -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fmt.converter = time.gmtime
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fh = RotatingFileHandler(LOG_FILE, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    for h in (fh, ch):
        h.setFormatter(fmt)
        log.addHandler(h)


def utc_day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(), timezone.utc).strftime("%Y-%m-%d")


# ============================ HELPERS (required by market_flow.py) ============================
_EXCH_RE = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.IGNORECASE)
_INST_RE = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


def clean_alert_text(text: str) -> str:
    text = _INST_RE.sub(lambda m: m.group(1) + m.group(2), text)
    text = _EXCH_RE.sub("", text)
    text = re.sub(r"\(\s*\)", "", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return "\n".join(ln.strip() for ln in text.split("\n")).strip()


async def get_json(session: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            async with session.get(url) as resp:
                if resp.status in (418, 429):
                    await asyncio.sleep(2.0 * attempt)
                    continue
                resp.raise_for_status()
                return await resp.json(content_type=None)
        except Exception as exc:  # noqa: BLE001
            last = exc
            await asyncio.sleep(1.0 * attempt)
    raise RuntimeError(f"REST failed: {url}: {last}")


def money(v: float) -> str:
    s = "-" if v < 0 else "+"
    a = abs(float(v))
    if a >= 1e9: return f"{s}${a / 1e9:.2f}B"
    if a >= 1e6: return f"{s}${a / 1e6:.2f}M"
    if a >= 1e3: return f"{s}${a / 1e3:.1f}K"
    return f"{s}${a:.0f}"


def dur(sec: float) -> str:
    sec = float(sec)
    return f"{sec / 3600:.1f}h" if sec >= 3600 else f"{max(sec, 0.0) / 60:.0f}m"


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


# ============================ EMA20 (confirmation only) ============================
class EmaTrend:
    """EMA on CLOSED candles only (no repaint).
    trend = bullish when the last CLOSED candle closed ABOVE the ema,
            bearish when it closed BELOW. Used ONLY as a confirmation line."""
    __slots__ = ("period", "ema", "last_close", "last_ts", "trend", "count")

    def __init__(self, period: int = 20) -> None:
        self.period = max(2, int(period))
        self.ema: float | None = None
        self.last_close = 0.0
        self.last_ts = 0.0
        self.trend: str | None = None
        self.count = 0

    def step(self, close: float, ts: float = 0.0) -> None:
        if self.ema is None:
            self.ema = float(close)
        else:
            k = 2.0 / (self.period + 1.0)
            self.ema = float(close) * k + self.ema * (1.0 - k)
        self.count += 1
        self.last_close = float(close)
        self.last_ts = ts
        self.trend = ("bullish" if self.last_close > self.ema
                      else "bearish" if self.last_close < self.ema
                      else self.trend)

    def ready(self) -> bool:
        return self.count >= self.period

    def line(self) -> str:
        if self.ema is None:
            return "EMA20: warming"
        trend = self.trend or "building"
        return f"EMA20: {self.ema:.8g} | close {self.last_close:.8g} | {trend}"


class AdaptiveThresholds:
    def __init__(self, cfg: dict[str, Any]) -> None:
        a = cfg.get("adaptive", {})
        self.enabled = bool(a.get("enabled", True))
        self.sample_interval = float(a.get("sample_interval_sec", 30))
        self.high_vol = float(a.get("high_vol_move15", 1.0))
        self.low_vol = float(a.get("low_vol_move15", 0.25))
        self.high_mult = float(a.get("high_mult", 1.25))
        self.low_mult = float(a.get("low_mult", 0.80))
        self.base_cvd = float(cfg["cvd_threshold"])
        self.base_short_cvd = float(cfg["short_cvd_threshold"])
        self.base_obi = float(cfg["obi_threshold"])
        self.samples: deque[float] = deque(maxlen=240)
        self.mult = 1.0
        self.regime = "normal"
        self.last_sample = 0.0

    def observe(self, move15: float, now: float) -> None:
        if not self.enabled or move15 >= 999.0:
            return
        if now - self.last_sample < self.sample_interval:
            return
        self.last_sample = now
        self.samples.append(move15)
        if len(self.samples) < 20:
            return
        avg = sum(self.samples) / len(self.samples)
        if avg >= self.high_vol:
            self.mult, self.regime = self.high_mult, "high-vol"
        elif avg <= self.low_vol:
            self.mult, self.regime = self.low_mult, "low-vol"
        else:
            self.mult, self.regime = 1.0, "normal"

    @property
    def cvd(self) -> float: return self.base_cvd * self.mult
    @property
    def short_cvd(self) -> float: return self.base_short_cvd * self.mult
    @property
    def obi(self) -> float: return self.base_obi * self.mult


def validate_config(cfg: dict[str, Any]) -> None:
    errs: list[str] = []

    def num(key: str, lo: float, hi: float | None = None) -> None:
        v = cfg.get(key)
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            errs.append(f"'{key}' must be a number, got {v!r}"); return
        if v < lo or (hi is not None and v > hi):
            errs.append(f"'{key}' must be in [{lo}, {hi}], got {v}")

    if cfg.get("depth_levels") not in (5, 10, 20):
        errs.append(f"depth_levels must be 5, 10 or 20, got {cfg.get('depth_levels')}")
    num("max_symbols", 1, 200)
    num("max_price_change_24h_pct", 0, 100); num("cvd_threshold", 0.1, 90)
    num("obi_threshold", 0.01, 0.95); num("spread_max_bps", 0.1, 200)
    num("eval_interval_sec", 1, 60); num("bucket_seconds", 1, 60)
    num("min_window_fill", 0.1, 1.0); num("short_window_seconds", 60)
    num("short_cvd_threshold", 0.1, 90); num("short_max_move_pct", 0.01, 10)
    num("fresh_max_age_sec", 30); num("max_alerts_per_day", 1); num("stale_seconds", 1)
    num("ema_period", 2, 400)
    if not isinstance(cfg.get("flow_signals"), dict):
        errs.append("flow_signals must be a dict")
    dv = cfg.get("divergence")
    if not isinstance(dv, dict):
        errs.append("divergence must be a dict")
    else:
        for k in ("fractal_left", "fractal_right", "min_swing_gap_candles", "max_swing_gap_candles"):
            v = dv.get(k)
            if not isinstance(v, int) or v < 1:
                errs.append(f"divergence['{k}'] must be int >= 1, got {v!r}")
        if isinstance(dv.get("min_swing_gap_candles"), int) and isinstance(dv.get("max_swing_gap_candles"), int):
            if dv["min_swing_gap_candles"] > dv["max_swing_gap_candles"]:
                errs.append("divergence min_swing_gap_candles > max_swing_gap_candles")
        if dv.get("regime_mode") not in ("off", "hidden_only", "all"):
            errs.append(f"divergence['regime_mode'] invalid: {dv.get('regime_mode')!r}")
        if dv.get("trigger_break") not in ("off", "prev_close", "prev_high"):
            errs.append(f"divergence['trigger_break'] invalid: {dv.get('trigger_break')!r}")
        if dv.get("regime_tf") not in cfg.get("timeframes", {}):
            errs.append(f"divergence['regime_tf'] must be a timeframe key, got {dv.get('regime_tf')!r}")
        for k in ("regime_oppose_cvd_pct", "trigger_max_delay_sec"):
            v = dv.get(k)
            if not isinstance(v, (int, float)) or v <= 0:
                errs.append(f"divergence['{k}'] must be > 0, got {v!r}")
    f = cfg.get("footprint")
    if not isinstance(f, dict):
        errs.append("footprint must be a dict")
    else:
        for k, lo in (("row_bps", 0.1), ("keep_candles", 1), ("min_rows", 1), ("zone_rows", 1),
                      ("imbalance_ratio", 1.01), ("min_stacked", 1), ("min_confirms", 0),
                      ("flow_zone_rows", 1), ("flow_min_ratio", 1.01)):
            v = f.get(k)
            if not isinstance(v, (int, float)) or v < lo:
                errs.append(f"footprint['{k}'] must be >= {lo}, got {v!r}")
        av = f.get("absorb_min_frac")
        if not isinstance(av, (int, float)) or not 0 < av <= 1:
            errs.append(f"footprint['absorb_min_frac'] must be in (0,1], got {av!r}")
    tfs = cfg.get("timeframes")
    if not isinstance(tfs, dict) or not tfs:
        errs.append("timeframes must be a non-empty dict")
    else:
        if "4h" not in tfs:
            errs.append("timeframes must contain '4h' (used for regime display)")
        for name, tf in tfs.items():
            if not isinstance(tf, dict):
                errs.append(f"timeframes['{name}'] must be a dict"); continue
            base = tf.get("div_base_seconds")
            if base not in KLINE_INTERVALS:
                errs.append(f"timeframes['{name}']['div_base_seconds'] must be a kline size")
            for cs in tf.get("div_candle_seconds", []):
                if not isinstance(cs, int) or cs <= 0 or (isinstance(base, int) and base and cs % base):
                    errs.append(f"timeframes['{name}'] div candle {cs} invalid vs base {base}")
            ct = tf.get("confirm_candle_seconds")
            if not isinstance(ct, int) or ct <= 0 or (isinstance(base, int) and base and ct % base):
                errs.append(f"timeframes['{name}']['confirm_candle_seconds'] must be a multiple of base")
            elif ct not in KLINE_INTERVALS:
                errs.append(f"timeframes['{name}']['confirm_candle_seconds'] must be a kline size")
            for fr in tf.get("mtf_frames", []):
                if fr not in MTF_FRAME_NAMES:
                    errs.append(f"timeframes['{name}'] mtf_frames invalid frame {fr!r}")
            for k in ("seconds", "cooldown_min",
                      "max_recent_move_pct", "div_max_move_since_swing_pct",
                      "div_min_price_diff_pct", "max_swing_age_sec"):
                v = tf.get(k)
                if not isinstance(v, (int, float)) or v < 0:
                    errs.append(f"timeframes['{name}']['{k}'] invalid: {v!r}")
    if errs:
        raise ValueError(" | ".join(errs))


class SymbolSelector:
    def __init__(self, cfg: dict[str, Any]) -> None: self.cfg = cfg

    @staticmethod
    def is_excluded_base(base: str, trading_bases: set[str]) -> bool:
        if base in STABLE_BASES or base.startswith("USD"): return True
        if base.endswith("USD") and len(base) > 3: return True
        for suf in LEVERAGED_SUFFIXES:
            if base.endswith(suf) and base[: -len(suf)] in trading_bases: return True
        return False

    async def _get(self, session: aiohttp.ClientSession, url: str) -> Any:
        last: Exception | None = None
        for attempt in range(1, self.cfg["http_retries"] + 1):
            try:
                async with session.get(url) as resp:
                    resp.raise_for_status(); return await resp.json()
            except Exception as exc:
                last = exc
                log.warning("[ENGINE] REST %s failed (attempt %d): %s", url, attempt, exc)
                await asyncio.sleep(2 ** attempt)
        raise RuntimeError(f"REST request failed: {url}: {last}")

    def _check(self, t: dict[str, Any], trading: set[str], trading_bases: set[str]) -> dict[str, Any] | None:
        sym = str(t["symbol"])
        if not sym.endswith("USDT") or sym not in trading: return None
        base = sym[: -len("USDT")]
        if not base or self.is_excluded_base(base, trading_bases): return None
        qv, cnt, chg = float(t["quoteVolume"]), int(t["count"]), float(t["priceChangePercent"])
        if abs(chg) > self.cfg["max_price_change_24h_pct"]: return None
        return {"symbol": sym, "quote_volume": qv, "count": cnt, "change_pct": chg}

    async def select(self, session: aiohttp.ClientSession) -> list[dict[str, Any]]:
        tickers, info = await asyncio.gather(self._get(session, TICKER_URL), self._get(session, INFO_URL))
        symbols = [s for s in info.get("symbols", []) if s.get("status") == "TRADING"]
        ticks: dict[str, float] = {}
        for s in symbols:
            for flt in s.get("filters", []):
                if flt.get("filterType") == "PRICE_FILTER":
                    try: ticks[s["symbol"]] = float(flt.get("tickSize", 0.0))
                    except (TypeError, ValueError): pass
        trading = {s["symbol"] for s in symbols}
        trading_bases = {str(s.get("baseAsset", "")) for s in symbols}
        usdt = [t for t in tickers if str(t.get("symbol", "")).endswith("USDT")]
        picked: list[dict[str, Any]] = []
        for t in usdt:
            try: item = self._check(t, trading, trading_bases)
            except (KeyError, ValueError, TypeError): continue
            if item:
                item["tick"] = ticks.get(item["symbol"], 0.0); picked.append(item)
        picked.sort(key=lambda x: x["quote_volume"], reverse=True)
        picked = picked[: self.cfg["max_symbols"]]
        log.info("[ENGINE] Selected %d symbols after filtering %d total USDT pairs", len(picked), len(usdt))
        for i, p in enumerate(picked, 1):
            log.info("[%s] #%d rank=$%s trades24h=%s change24h=%+.2f%%", p["symbol"], i,
                     f"{p['quote_volume']:,.0f}", f"{p['count']:,}", p["change_pct"])
        return picked


class RollingWindow:
    def __init__(self, seconds: float, bucket_sec: float) -> None:
        self.window, self.bucket = float(seconds), float(bucket_sec); self.reset()

    def reset(self) -> None:
        self.buckets: deque[list[float]] = deque()
        self.buy_vol = self.sell_vol = self.obi_sum = 0.0
        self.count = self.obi_n = 0

    def _current(self, now: float) -> list[float]:
        bid = int(now // self.bucket)
        if not self.buckets or self.buckets[-1][0] != bid:
            self.buckets.append([bid, 0.0, 0.0, 0, 0.0, 0.0, 0])
        return self.buckets[-1]

    def add_trade(self, price: float, quote: float, is_buy: bool, now: float) -> None:
        b = self._current(now)
        if is_buy: b[1] += quote; self.buy_vol += quote
        else: b[2] += quote; self.sell_vol += quote
        b[3] += 1; self.count += 1
        if b[4] == 0.0: b[4] = price
        self.evict(now)

    def add_obi(self, obi: float, now: float) -> None:
        b = self._current(now); b[5] += obi; b[6] += 1
        self.obi_sum += obi; self.obi_n += 1

    def evict(self, now: float) -> None:
        limit = now - self.window
        while self.buckets and (self.buckets[0][0] + 1) * self.bucket <= limit:
            _, buy, sell, cnt, _, osum, on = self.buckets.popleft()
            self.buy_vol -= buy; self.sell_vol -= sell; self.count -= int(cnt)
            self.obi_sum -= osum; self.obi_n -= int(on)
        if self.count <= 0: self.count, self.buy_vol, self.sell_vol = 0, 0.0, 0.0
        if self.obi_n <= 0: self.obi_n, self.obi_sum = 0.0, 0.0

    @property
    def window_volume(self) -> float: return max(self.buy_vol + self.sell_vol, 0.0)
    @property
    def trade_count(self) -> int: return self.count
    @property
    def cvd_pct(self) -> float:
        total = self.buy_vol + self.sell_vol
        return (self.buy_vol - self.sell_vol) / total * 100.0 if total > 0 else 0.0
    @property
    def avg_obi(self) -> float | None: return self.obi_sum / self.obi_n if self.obi_n > 0 else None

    def recent_move_pct(self, last_price: float, last_trade_ts: float, min_fill: float) -> float:
        for b in self.buckets:
            if b[4] > 0:
                if last_trade_ts - b[0] * self.bucket < self.window * min_fill: return 999.0
                return abs(last_price - b[4]) / b[4] * 100.0
        return 999.0


DIV_TEXT = {
    ("BUY", "regular"): "Regular Bullish Divergence (price lower low, CVD higher low)",
    ("BUY", "hidden"): "Hidden Bullish Divergence (price higher low, CVD lower low)",
    ("SELL", "regular"): "Regular Bearish Divergence (price higher high, CVD lower high)",
    ("SELL", "hidden"): "Hidden Bearish Divergence (price lower high, CVD higher high)",
}


class TriggerTracker:
    """OHLC + taker delta of the lower-TF trigger candle (30m for 4h, 15m for 1h).
    Reports each candle exactly once, right after it closes."""
    def __init__(self, sec: float) -> None:
        self.sec = float(sec); self.reset()

    def reset(self) -> None:
        self.cur: dict[str, Any] | None = None
        self.last_closed: dict[str, Any] | None = None
        self.prev_closed: dict[str, Any] | None = None
        self.pending: dict[str, Any] | None = None

    def _close(self) -> None:
        if self.cur is None: return
        self.prev_closed, self.last_closed = self.last_closed, self.cur
        self.pending, self.cur = self.cur, None

    def add_trade(self, price: float, quote: float, is_buy: bool, now: float) -> None:
        cid = int(now // self.sec)
        if self.cur is not None and self.cur["id"] < cid: self._close()
        if self.cur is None:
            consecutive = self.last_closed is not None and self.last_closed["id"] == cid - 1
            partial = (now - cid * self.sec) > 5.0 and not consecutive
            self.cur = {"id": cid, "open": price, "high": price, "low": price, "close": price,
                        "buy": 0.0, "sell": 0.0, "partial": partial}
        c = self.cur
        c["high"] = max(c["high"], price); c["low"] = min(c["low"], price); c["close"] = price
        if is_buy: c["buy"] += quote
        else: c["sell"] += quote

    def poll(self, now: float) -> dict[str, Any] | None:
        cid = int(now // self.sec)
        if self.cur is not None and self.cur["id"] < cid: self._close()
        p, self.pending = self.pending, None
        if p is None or p["id"] != cid - 1: return None
        return p

    def seed(self, rows: list[list[Any]]) -> None:
        """Build trigger candles from base klines so the first close after start works."""
        groups: dict[int, dict[str, Any]] = {}
        order: list[int] = []
        for r in rows:
            cid = int(float(r[0]) // 1000 // self.sec)
            qv, tb = float(r[7]), float(r[10])
            g = groups.get(cid)
            if g is None:
                g = groups[cid] = {"id": cid, "open": float(r[1]), "high": float(r[2]), "low": float(r[3]),
                                   "close": float(r[4]), "buy": 0.0, "sell": 0.0, "partial": False}
                order.append(cid)
            g["high"] = max(g["high"], float(r[2])); g["low"] = min(g["low"], float(r[3]))
            g["close"] = float(r[4]); g["buy"] += tb; g["sell"] += qv - tb
        self.reset()
        now_cid = int(time.time() // self.sec)
        for cid in order:
            g = groups[cid]
            if cid >= now_cid: self.cur = g
            else: self.prev_closed, self.last_closed = self.last_closed, g


class Candle:
    __slots__ = ("id", "open", "high", "low", "close", "cvd_open", "cvd_high", "cvd_low", "cvd_close",
                 "cvd_at_low", "cvd_at_high", "buy", "sell", "high_ts", "low_ts", "high_live",
                 "low_live", "partial", "row", "fp")

    def __init__(self, cid: int, price: float, cvd: float, ts: float, row: float,
                 live: bool, partial: bool = False) -> None:
        self.id = cid
        self.open = self.high = self.low = self.close = price
        self.cvd_open = self.cvd_high = self.cvd_low = self.cvd_close = cvd
        self.cvd_at_low = self.cvd_at_high = cvd
        self.buy = self.sell = 0.0
        self.high_ts = self.low_ts = ts
        self.high_live = self.low_live = live
        self.partial = partial
        self.row = row
        self.fp: dict[int, list[float]] | None = {} if live else None


class CandleSeries:
    def __init__(self, candle_sec: float, history_candles: int, tick: float, fp_cfg: dict[str, Any]) -> None:
        self.candle = float(candle_sec)
        self.max_candles = int(history_candles) + 2
        self.tick = tick if tick > 0 else 1e-8
        self.fp_cfg = fp_cfg
        self.div_cfg = CONFIG.get("divergence", {})
        self.ema = EmaTrend(int(CONFIG.get("ema_period", 20)))
        self.reset()

    def reset(self) -> None:
        self.candles: deque[Candle] = deque(maxlen=self.max_candles)
        self.cum = 0.0
        self.seen = {"low": -1, "high": -1}
        self.ema = EmaTrend(int(CONFIG.get("ema_period", 20)))

    def _row(self, price: float) -> float:
        raw = price * self.fp_cfg["row_bps"] / 10_000.0
        return round(max(self.tick, round(raw / self.tick) * self.tick), 12)

    def load_history(self, rows: list[list[Any]]) -> None:
        """v7: the still-forming kline is INCLUDED (otherwise the live candle misses its first part
        and prints a wrong low/high). CVD at an extreme = CVD at the end of the base bar that
        printed that extreme (much closer to truth than min/max of the bar)."""
        self.reset()
        cum = 0.0
        cur: Candle | None = None
        for r in rows:
            ts = float(r[6]) / 1000.0
            cid = int(float(r[0]) // 1000 // self.candle)
            qv, tb = float(r[7]), float(r[10])
            before, after = cum, cum + 2.0 * tb - qv
            if cur is None or cur.id != cid:
                cur = Candle(cid, float(r[1]), before, ts, 0.0, live=False)
                self.candles.append(cur)
            hi, lo = float(r[2]), float(r[3])
            if hi > cur.high: cur.high, cur.high_ts, cur.cvd_at_high = hi, ts, after
            if lo < cur.low: cur.low, cur.low_ts, cur.cvd_at_low = lo, ts, after
            cur.close = float(r[4])
            cur.cvd_high = max(cur.cvd_high, before, after)
            cur.cvd_low = min(cur.cvd_low, before, after)
            cur.cvd_close = after
            cur.buy += tb; cur.sell += qv - tb
            cum = after
        self.cum = cum
        for c in self.candles: c.row = self._row(c.close)
        # EMA20 seeded from CLOSED candles only (the last one is still forming)
        for c in list(self.candles)[:-1]:
            self.ema.step(c.close, 0.0)

    def add_trade(self, price: float, quote: float, is_buy: bool, now: float) -> None:
        signed = quote if is_buy else -quote
        before = self.cum
        self.cum += signed
        cid = int(now // self.candle)
        c = self.candles[-1] if self.candles else None
        if c is None or c.id != cid:
            if c is not None:
                self.ema.step(c.close, now)     # previous candle just CLOSED
            partial = c is None and (now - cid * self.candle) > 5.0
            c = Candle(cid, price, before, now, self._row(price), live=True, partial=partial)
            self.candles.append(c)
            keep = int(self.fp_cfg["keep_candles"])
            if len(self.candles) > keep:
                self.candles[-keep - 1].fp = None
        if price > c.high:
            c.high, c.high_ts, c.high_live = price, now, True
            c.cvd_at_high = self.cum
        if price < c.low:
            c.low, c.low_ts, c.low_live = price, now, True
            c.cvd_at_low = self.cum
        c.close = price
        c.cvd_close = self.cum
        if self.cum > c.cvd_high: c.cvd_high = self.cum
        if self.cum < c.cvd_low: c.cvd_low = self.cum
        if is_buy: c.buy += quote
        else: c.sell += quote
        if c.fp is None: c.fp = {}
        lvl = int(price // c.row)
        cell = c.fp.get(lvl)
        if cell is None: cell = c.fp[lvl] = [0.0, 0.0]
        cell[1 if is_buy else 0] += quote

    @staticmethod
    def _is_fractal_low(cs: list[Candle], i: int, left: int, right: int) -> bool:
        if i - left < 0 or i + right >= len(cs): return False
        cur = cs[i]
        for k in range(1, left + 1):
            if cur.low > cs[i - k].low: return False
        for k in range(1, right + 1):
            if cur.low >= cs[i + k].low: return False
        return True

    @staticmethod
    def _is_fractal_high(cs: list[Candle], i: int, left: int, right: int) -> bool:
        if i - left < 0 or i + right >= len(cs): return False
        cur = cs[i]
        for k in range(1, left + 1):
            if cur.high < cs[i - k].high: return False
        for k in range(1, right + 1):
            if cur.high <= cs[i + k].high: return False
        return True

    def _confirmed_swings(self, cs: list[Candle], pivot: str, left: int, right: int) -> list[int]:
        out: list[int] = []
        for i in range(left, len(cs) - right):
            if any(cs[j].partial for j in range(i - left, i + right + 1)): continue
            ok = (self._is_fractal_low(cs, i, left, right) if pivot == "low"
                  else self._is_fractal_high(cs, i, left, right))
            if ok: out.append(i)
        return out

    def find_divergences(self) -> list[dict[str, Any]]:
        """v7: divergence between TWO SWINGS (A older, B newest). B is the live/forming extreme if it
        is a local extreme, otherwise the last confirmed fractal. No fixed candle distance."""
        cs = list(self.candles)
        n = len(cs)
        left = int(self.div_cfg.get("fractal_left", 2))
        right = int(self.div_cfg.get("fractal_right", 1))
        min_gap = int(self.div_cfg.get("min_swing_gap_candles", 2))
        max_gap = int(self.div_cfg.get("max_swing_gap_candles", 40))
        use_forming = bool(self.div_cfg.get("use_forming_swing", True))
        out: list[dict[str, Any]] = []
        if n < left + right + 2: return out
        for pivot in ("low", "high"):
            conf = self._confirmed_swings(cs, pivot, left, right)
            last_conf = conf[-1] if conf else -1
            b_idx: int | None = None
            if use_forming:
                start = max(last_conf + 1, left)
                tail = [j for j in range(start, n) if not cs[j].partial]
                if tail:
                    if pivot == "low": j = min(tail, key=lambda k: (cs[k].low, -k))
                    else: j = max(tail, key=lambda k: (cs[k].high, k))
                    if pivot == "low":
                        local = all(cs[j].low <= cs[j - k].low for k in range(1, left + 1) if j - k >= 0)
                    else:
                        local = all(cs[j].high >= cs[j - k].high for k in range(1, left + 1) if j - k >= 0)
                    if local and j > last_conf: b_idx = j
            pairs: list[tuple[int, int]] = []
            if len(conf) >= 2: pairs.append((conf[-2], conf[-1]))     # confirmed A -> confirmed B
            if b_idx is not None and conf: pairs.append((conf[-1], b_idx))  # confirmed A -> forming B
            for a_idx, bi in pairs:
                gap = bi - a_idx
                if gap < min_gap or gap > max_gap: continue
                ref, cand = cs[a_idx], cs[bi]
                if ref.partial or cand.partial or cand.id <= self.seen[pivot]: continue
                if pivot == "low":
                    p1, p2, v1, v2, ts = ref.low, cand.low, ref.cvd_at_low, cand.cvd_at_low, cand.low_ts
                    clean = all(cs[k].low >= min(p1, p2) for k in range(a_idx + 1, bi))
                else:
                    p1, p2, v1, v2, ts = ref.high, cand.high, ref.cvd_at_high, cand.cvd_at_high, cand.high_ts
                    clean = all(cs[k].high <= max(p1, p2) for k in range(a_idx + 1, bi))
                if not clean: continue
                found: tuple[str, str] | None = None
                if pivot == "low":
                    if p2 < p1 and v2 > v1: found = ("BUY", "regular")
                    elif p2 > p1 and v2 < v1: found = ("BUY", "hidden")
                else:
                    if p2 > p1 and v2 < v1: found = ("SELL", "regular")
                    elif p2 < p1 and v2 > v1: found = ("SELL", "hidden")
                if found:
                    out.append({"pivot": pivot, "side": found[0], "kind": found[1], "p1": p1, "p2": p2,
                                "v1": v1, "v2": v2, "ts": ts, "cand": cand, "ref": ref, "gap": gap,
                                "forming": bi > last_conf})
        return out

    def mark(self, d: dict[str, Any]) -> None:
        self.seen[d["pivot"]] = max(self.seen[d["pivot"]], d["cand"].id)

    def flow_footprint_check(self, side: str, last_price: float, f: dict[str, Any]) -> dict[str, Any]:
        res: dict[str, Any] = {"available": False, "ok": False, "ratio": 0.0, "stacked": 0, "row": 0.0}
        c = self.candles[-1] if self.candles else None
        if c is None or not c.fp or c.row <= 0 or c.partial: return res
        fp, z = c.fp, int(f["flow_zone_rows"])
        total = sum(a + b for a, b in fp.values())
        cur = int(last_price // c.row)
        levels = range(cur - z + 1, cur + 1) if side == "BUY" else range(cur, cur + z)

        def vol(level: int, i: int) -> float:
            cell = fp.get(level); return cell[i] if cell else 0.0

        buy = sum(vol(lv, 1) for lv in levels); sell = sum(vol(lv, 0) for lv in levels)
        if total <= 0 or buy + sell < f["imbalance_min_frac"] * total: return res
        res["available"], res["row"] = True, c.row
        mine, other = (buy, sell) if side == "BUY" else (sell, buy)
        res["ratio"] = mine / other if other > 0 else float("inf")
        min_vol, ratio = f["imbalance_min_frac"] * total, f["imbalance_ratio"]
        best = run = 0
        seq = levels if side == "BUY" else reversed(levels)
        for lv in seq:
            if side == "BUY":
                hit = vol(lv, 1) >= min_vol and vol(lv, 1) >= ratio * vol(lv - 1, 0)
            else:
                hit = vol(lv, 0) >= min_vol and vol(lv, 0) >= ratio * vol(lv + 1, 1)
            run = run + 1 if hit else 0
            best = max(best, run)
        res["stacked"] = best
        res["ok"] = res["ratio"] >= f["flow_min_ratio"] and best >= f["min_stacked"]
        return res

    @staticmethod
    def footprint_check(d: dict[str, Any], last_price: float, f: dict[str, Any]) -> dict[str, Any]:
        cand: Candle = d["cand"]
        low = d["pivot"] == "low"
        res: dict[str, Any] = {"available": False, "absorb": False, "stacked": 0, "frac": 0.0,
                               "confirms": 0, "row": cand.row, "span": 0}
        fp = cand.fp
        live = cand.low_live if low else cand.high_live
        if not fp or not live or cand.row <= 0: return res
        lo, hi = min(fp), max(fp)
        res["span"] = hi - lo + 1
        total = sum(s + b for s, b in fp.values())
        if total <= 0 or res["span"] < f["min_rows"]: return res
        res["available"] = True
        z = int(f["zone_rows"]); min_vol = f["imbalance_min_frac"] * total; ratio = f["imbalance_ratio"]

        def vol(level: int, side: int) -> float:
            cell = fp.get(level); return cell[side] if cell else 0.0

        best = run = 0
        if low:
            heavy = sum(vol(lv, 0) for lv in range(lo, lo + z))
            res["frac"] = heavy / total
            res["absorb"] = res["frac"] >= f["absorb_min_frac"] and last_price >= (lo + z) * cand.row
            for lv in range(lo, lo + z + 3):
                ask, bid_below = vol(lv, 1), vol(lv - 1, 0)
                run = run + 1 if (ask >= min_vol and ask >= ratio * bid_below) else 0
                best = max(best, run)
        else:
            heavy = sum(vol(lv, 1) for lv in range(hi - z + 1, hi + 1))
            res["frac"] = heavy / total
            res["absorb"] = res["frac"] >= f["absorb_min_frac"] and last_price < (hi - z + 1) * cand.row
            for lv in range(hi, hi - z - 3, -1):
                bid, ask_above = vol(lv, 0), vol(lv + 1, 1)
                run = run + 1 if (bid >= min_vol and bid >= ratio * ask_above) else 0
                best = max(best, run)
        res["stacked"] = best
        res["confirms"] = int(res["absorb"]) + int(best >= f["min_stacked"])
        return res


class OrderFlowState:
    def __init__(self, symbol: str, timeframes: dict[str, dict[str, Any]], bucket_sec: float, levels: int,
                 div_history: int = 48, short_sec: float = 900.0, tick: float = 0.0,
                 fp_cfg: dict[str, Any] | None = None) -> None:
        self.symbol, self.levels = symbol, levels
        self.windows = {name: RollingWindow(tf["seconds"], bucket_sec) for name, tf in timeframes.items()}
        self.short = RollingWindow(short_sec, bucket_sec)
        self.mtf_windows = {"30m": RollingWindow(1800.0, bucket_sec)}
        fp_cfg = fp_cfg if fp_cfg is not None else CONFIG["footprint"]
        self.candles = {name: {int(sec): CandleSeries(sec, div_history, tick, fp_cfg)
                               for sec in tf["div_candle_seconds"]}
                        for name, tf in timeframes.items()}
        self.trig = {name: TriggerTracker(tf["confirm_candle_seconds"]) for name, tf in timeframes.items()}
        self.reset()

    def reset(self) -> None:
        for w in self.windows.values(): w.reset()
        self.short.reset()
        for w in self.mtf_windows.values(): w.reset()
        for group in self.candles.values():
            for s in group.values(): s.reset()
        for t in self.trig.values(): t.reset()
        self.last_price = 0.0; self.last_trade_ts = 0.0
        self.bid_vol = self.ask_vol = 0.0
        self.best_bid = self.best_ask = 0.0
        self.has_depth = False; self.last_update = 0.0
        self.cside: dict[str, str | None] = {}
        self.cross_ts: dict[str, float] = {}

    def add_trade(self, price: float, qty: float, buyer_is_maker: bool, now: float) -> None:
        quote = price * qty
        is_buy = not buyer_is_maker
        for w in self.windows.values(): w.add_trade(price, quote, is_buy, now)
        self.short.add_trade(price, quote, is_buy, now)
        for w in self.mtf_windows.values(): w.add_trade(price, quote, is_buy, now)
        for group in self.candles.values():
            for s in group.values(): s.add_trade(price, quote, is_buy, now)
        for t in self.trig.values(): t.add_trade(price, quote, is_buy, now)
        self.last_price = price; self.last_trade_ts = now; self.last_update = now

    def update_depth(self, bids: list[list[str]], asks: list[list[str]], now: float) -> None:
        bids, asks = bids[: self.levels], asks[: self.levels]
        bb, ba = float(bids[0][0]), float(asks[0][0])
        if bb <= 0 or ba < bb: raise ValueError("crossed or invalid book")
        self.bid_vol = sum(float(q) for _, q in bids)
        self.ask_vol = sum(float(q) for _, q in asks)
        self.best_bid, self.best_ask, self.has_depth, self.last_update = bb, ba, True, now
        obi = self.obi_now
        for w in self.windows.values(): w.add_obi(obi, now)
        self.short.add_obi(obi, now)
        for w in self.mtf_windows.values(): w.add_obi(obi, now)

    def evict(self, now: float) -> None:
        for w in self.windows.values(): w.evict(now)
        self.short.evict(now)
        for w in self.mtf_windows.values(): w.evict(now)

    def is_stale(self, now: float, limit: float) -> bool:
        return self.last_update == 0.0 or now - self.last_update > limit

    @property
    def obi_now(self) -> float:
        tot = self.bid_vol + self.ask_vol
        return (self.bid_vol - self.ask_vol) / tot if tot > 0 else 0.0

    def obi_for(self, name: str, use_average: bool) -> float:
        if use_average:
            avg = self.windows[name].avg_obi
            if avg is not None: return avg
        return self.obi_now

    @property
    def spread_bps(self) -> float:
        if not self.has_depth: return float("inf")
        mid = (self.best_ask + self.best_bid) / 2.0
        return (self.best_ask - self.best_bid) / mid * 10_000.0

    def recent_move_pct(self, name: str, min_fill: float) -> float:
        return self.windows[name].recent_move_pct(self.last_price, self.last_trade_ts, min_fill)

    def frame_window(self, frame: str) -> RollingWindow | None:
        if frame in self.windows: return self.windows[frame]
        if frame in self.mtf_windows: return self.mtf_windows[frame]
        if frame == "15m": return self.short
        return None


class NtfyAlerter:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.url = os.getenv("NTFY_URL", "").strip()
        self.token = os.getenv("NTFY_TOKEN", "").strip()
        self.session: aiohttp.ClientSession | None = None
        if not self.url:
            log.warning("[ENGINE] ntfy disabled (NTFY_URL not set); alerts are logged only")

    async def start(self) -> None:
        timeout = aiohttp.ClientTimeout(total=self.cfg["ntfy_timeout_sec"])
        self.session = aiohttp.ClientSession(timeout=timeout)

    async def close(self) -> None:
        if self.session and not self.session.closed: await self.session.close()

    async def send(self, title: str, body: str, priority: str = "high", tags: str = "") -> bool:
        if not self.url or self.session is None: return False
        headers = {"Title": title.encode("ascii", "ignore").decode(), "Priority": priority}
        if tags: headers["Tags"] = tags
        if self.token: headers["Authorization"] = f"Bearer {self.token}"
        try:
            async with self.session.post(self.url, data=body.encode("utf-8"), headers=headers) as resp:
                if resp.status >= 300:
                    log.warning("[ENGINE] ntfy HTTP %s for '%s'", resp.status, title); return False
                return True
        except Exception as exc:
            log.warning("[ENGINE] ntfy send failed for '%s': %s", title, exc); return False


class HealthMonitor:
    def __init__(self, cfg: dict[str, Any], alerter: NtfyAlerter) -> None:
        h = cfg.get("health", {})
        self.silent_limit = float(h.get("silent_limit_sec", 120))
        self.check_interval = float(h.get("check_interval_sec", 60))
        self.alert_on_silent = bool(h.get("alert_on_silent", True))
        self.alerter = alerter
        self.spawn: Any = None
        self.start_ts = time.time()
        self.last_msg_ts = 0.0
        self.window_msgs = 0; self.window_trades = 0
        self.total_signals = 0; self.eval_cycles = 0; self.eval_errors = 0
        self.last_check_ts = 0.0; self.last_rate = 0.0
        self.silent_alerted = False

    def note_message(self, kind: str, now: float) -> None:
        self.window_msgs += 1
        if kind == "trade": self.window_trades += 1
        self.last_msg_ts = now; self.silent_alerted = False

    def note_signal(self) -> None: self.total_signals += 1

    def note_eval(self, error: bool = False) -> None:
        self.eval_cycles += 1
        if error: self.eval_errors += 1

    def check(self, now: float, connected: bool) -> None:
        if self.last_check_ts == 0.0: self.last_check_ts = now; return
        elapsed = now - self.last_check_ts
        if elapsed < self.check_interval: return
        self.last_rate = self.window_msgs / max(elapsed, 1.0)
        self.window_msgs = 0; self.last_check_ts = now
        if connected and self.last_msg_ts > 0 and (now - self.last_msg_ts) > self.silent_limit:
            if not self.silent_alerted and self.alert_on_silent and self.spawn is not None:
                self.silent_alerted = True
                gap = now - self.last_msg_ts
                self.spawn(self.alerter.send(
                    "Orderflow bot: data stream silent",
                    f"No WebSocket message for {gap:.0f}s while connected. Bot may be stuck.",
                    "high", "warning"))

    def summary(self, now: float) -> str:
        up = (now - self.start_ts) / 3600.0
        return (f"uptime={up:.1f}h msg_rate={self.last_rate:.1f}/s signals={self.total_signals} "
                f"eval_cycles={self.eval_cycles} eval_errors={self.eval_errors}")


class AlertBook:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg; self.day = utc_day(); self.alerts_today = 0
        self.last_alert: dict[str, float] = {}
        self.today_symbols: dict[str, int] = {}
        self.today_counts: dict[str, int] = {}

    def load(self) -> None:
        if not os.path.exists(STATE_FILE):
            log.info("[ENGINE] No saved state; starting fresh"); return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f: d = json.load(f)
            self.day = str(d.get("day", self.day))
            self.alerts_today = int(d.get("alerts_today", 0))
            self.last_alert = {k: float(v) for k, v in d.get("last_alert", {}).items()}
            self.today_symbols = {k: int(v) for k, v in d.get("today_symbols", {}).items()}
            self.today_counts = {k: int(v) for k, v in d.get("today_counts", {}).items()}
            log.info("[ENGINE] Loaded state: day=%s alerts_today=%d", self.day, self.alerts_today)
        except Exception as exc:
            log.error("[ENGINE] Corrupt state file (%s); starting fresh", exc)

    def snapshot(self) -> dict[str, Any]:
        return {"day": self.day, "alerts_today": self.alerts_today, "last_alert": self.last_alert,
                "today_symbols": self.today_symbols, "today_counts": self.today_counts,
                "saved_at": datetime.now(timezone.utc).isoformat()}

    @staticmethod
    def _write_atomic(data: dict[str, Any]) -> None:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f: json.dump(d
