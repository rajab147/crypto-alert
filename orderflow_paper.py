#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""REAL spot order-flow. Every number = exchange fills / live book. No estimates.
Alerts split into <=540-char messages ending with '·'. 24/7: no window wipes."""
from __future__ import annotations
import asyncio, json, logging, os, re, signal, sys, time
from collections import deque
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from typing import Any
import aiohttp, websockets
from dotenv import load_dotenv

CONFIG: dict[str, Any] = {
    "max_symbols": 60, "min_quote_volume_24h": 10_000_000, "min_trades_24h": 10_000,
    "max_price_change_24h_pct": 30.0, "spread_max_bps": 40.0,
    "eval_interval_sec": 2, "bucket_seconds": 5, "long_bucket_seconds": 30,
    "long_bucket_from_sec": 14400, "short_window_seconds": 900, "fast_window_seconds": 300,
    "depth_levels": 20, "depth_update_ms": 100, "stale_seconds": 45,
    "ws_recv_timeout_sec": 45, "reconnect_backoff_max_sec": 30, "reconnect_fail_alert_after": 3,
    "state_save_interval_sec": 60, "http_timeout_sec": 30, "http_retries": 4,
    "ntfy_timeout_sec": 10, "ntfy_min_gap_sec": 1.2, "msg_max_chars": 540,
    "diag_interval_min": 30, "heartbeat_min": 60, "feed_silent_sec": 180,
    "max_alerts_per_day": 300, "max_alerts_per_symbol_day": 8,
    "symbol_cooldown_min": 30, "symbol_dup_sec": 60,
    "footprint_keep_candles": 12, "footprint_row_bps": 3.0, "footprint_zone_rows": 5,
    "footprint_imbalance_ratio": 2.5, "footprint_imbalance_min_frac": 0.004,
    "footprint_min_stacked": 1, "require_footprint": False,
    "exclude_commodities": True, "exclude_equities": True, "exclude_non_ascii": True,
    "exclude_extra_bases": [], "allowed_bases": None,
    "alert_tz_offset_hours": 5.0, "alert_tz_label": "PKT",
    "rest_schedule": {"enabled": False},
    "sessions": {"enabled": True, "alert_on_change": True,
                 "definitions": {"Asia": [0, 8], "London": [7, 16], "New York": [12, 21]}},
    "orderflow_signals": {
        "enabled": True, "min_volume_usdt": 30_000, "min_trades": 50,
        "timeframes": {"30m": {"seconds": 1800}, "1h": {"seconds": 3600}, "4h": {"seconds": 14400}},
        "rules": {
            "30m+1h": {"enabled": True, "legs": ["30m", "1h"], "cooldown_min": 45,
                       "min_coverage": 0.85, "cvd_pct": {"30m": 4.0, "1h": 3.0},
                       "short_cvd_pct": 3.0, "obi": 0.03, "obi_source": "short",
                       "edge_trigger": True, "rearm_frac": 0.50,
                       "max_move_pct": {"30m": 2.5, "1h": 4.0}, "max_vwap_dist_pct": 1.5},
            "1h_daily": {"enabled": True, "legs": ["1h"], "cooldown_min": 60,
                         "min_coverage": 0.50, "cvd_pct": {"1h": 2.5}, "short_cvd_pct": 2.0,
                         "obi": 0.02, "obi_source": "short", "edge_trigger": False,
                         "rearm_frac": 0.50, "max_move_pct": {}, "max_vwap_dist_pct": 1e9},
            "4h": {"enabled": True, "legs": ["4h"], "cooldown_min": 180,
                   "min_coverage": 0.50, "cvd_pct": {"4h": 8.0}, "short_cvd_pct": 4.0,
                   "obi": 0.05, "obi_source": "4h", "edge_trigger": False,
                   "rearm_frac": 0.50, "max_move_pct": {}, "max_vwap_dist_pct": 1e9},
        },
    },
}

REST_BASE = os.getenv("BINANCE_REST_BASE", "https://data-api.binance.vision").rstrip("/")
WS_BASE = os.getenv("BINANCE_WS_BASE", "wss://data-stream.binance.vision/stream")
TICKER_URL = REST_BASE + "/api/v3/ticker/24hr"
INFO_URL = REST_BASE + "/api/v3/exchangeInfo"
STATE_FILE = os.getenv("ORDERFLOW_STATE_FILE", "alerts_state.json")
WINDOWS_FILE = os.getenv("ORDERFLOW_WINDOWS_FILE", "windows_state.json")
LOG_FILE = os.getenv("ORDERFLOW_LOG_FILE", "orderflow.log")

STABLE_BASES = {"USDC","BUSD","TUSD","FDUSD","DAI","EUR","GBP","AEUR","EURI","USDP","USDE",
    "USDS","USDG","USD1","PYUSD","RLUSD","RWUSD","BFUSD","XUSD","U","TRY","BIDR","UST",
    "USTC","USDD","FRAX","LUSD","GUSD","USDB","CRVUSD","GHO","USDJ"}
COMMODITY_BASES = {"PAXG","XAUT","XAU","XAG","SLV","GLD","IAU","XPT","XPD","PLAT","PALL",
    "USO","WTI","BRENT","NATGAS","CORN","WHEAT","SOYB","COFFEE","SUGAR","COTTON","COPPER"}
EQUITY_STEMS = {"NVDA","TQQQ","SQQQ","QQQ","MSTR","GOOGL","GOOG","SOXL","SOXS","CRCL","INTC",
    "AAPL","MSFT","TSLA","AMZN","META","NFLX","AMD","COIN","HOOD","PLTR","SPY","IWM","DIA",
    "VOO","TLT","HYG","LQD","ARKK","IBIT","FBTC","GBTC","BITX","MU","UNH","JNJ","WMT","JPM",
    "BAC","XOM","CVX","PFE","KO","DIS","BA","GE","ORCL","CRM","ADBE","PYPL","SHOP","UBER"}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR")

log = logging.getLogger("orderflow")
_EXCH_RE = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.IGNORECASE)
_INST_RE = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


def clean_alert_text(text: str) -> str:
    text = _INST_RE.sub(lambda m: m.group(1) + m.group(2), text)
    text = _EXCH_RE.sub("", text)
    text = re.sub(r"\(\s*\)", "", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return "\n".join(ln.strip() for ln in text.split("\n")).strip()


def setup_logging() -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fmt.converter = time.gmtime
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fh = RotatingFileHandler(LOG_FILE, maxBytes=10 * 1024 * 1024, backupCount=3, encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    for h in (fh, ch):
        h.setFormatter(fmt)
        log.addHandler(h)


def utc_day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(), timezone.utc).strftime("%Y-%m-%d")


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M:%S")


def dur(sec: float) -> str:
    sec = max(0.0, float(sec))
    if sec < 90:
        return f"{sec:.0f}s"
    if sec < 5400:
        return f"{sec / 60:.0f}m"
    return f"{sec / 3600:.1f}h"


def money(x: float) -> str:
    a = abs(x)
    if a >= 1_000_000:
        return f"{x / 1_000_000:+.2f}M"
    if a >= 1000:
        return f"{x / 1000:+.1f}k"
    return f"{x:+.0f}"


def band_of(quote: float) -> int:
    if quote < 1000:
        return 0
    if quote < 10_000:
        return 1
    if quote < 100_000:
        return 2
    return 3


def current_sessions(now: float, cfg: dict[str, Any]) -> list[str]:
    hour = datetime.fromtimestamp(now, timezone.utc).hour
    out = []
    for name, rng in cfg.get("definitions", {}).items():
        try:
            s, e = int(rng[0]), int(rng[1])
        except Exception:
            continue
        if (s <= hour < e) if s <= e else (hour >= s or hour < e):
            out.append(name)
    return sorted(out)


class RollingWindow:
    """Bucketed real fills. band nets = fixed USD size classes (exact, not heuristic)."""
    __slots__ = ("window", "bucket", "buckets", "buy", "sell", "n", "pq", "q", "obi_s", "obi_n",
                 "bn", "mx", "start", "last_ts", "last_px")

    def __init__(self, seconds: float, bucket_sec: float) -> None:
        self.window = float(seconds)
        self.bucket = float(bucket_sec)
        self.reset()

    def reset(self) -> None:
        self.buckets: deque[list[Any]] = deque()
        self.buy = self.sell = self.pq = self.q = self.obi_s = 0.0
        self.n = self.obi_n = 0
        self.bn = [0.0, 0.0, 0.0, 0.0]
        self.mx = [0.0, 0.0]
        self.start = self.last_ts = self.last_px = 0.0

    def _cur(self, ts: float) -> list[Any]:
        bid = int(ts // self.bucket)
        if not self.buckets or self.buckets[-1][0] != bid:
            self.buckets.append([bid, 0.0, 0.0, 0, 0.0, 0.0, 0, 0.0, 0.0,
                                 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
        return self.buckets[-1]

    def add_trade(self, price: float, quote: float, is_buy: bool, ts: float) -> None:
        if price <= 0 or quote <= 0:
            return
        if self.start == 0.0:
            self.start = ts
        b = self._cur(ts)
        k = band_of(quote)
        sgn = 1.0 if is_buy else -1.0
        if is_buy:
            b[1] += quote
            self.buy += quote
            if quote > self.mx[0]:
                self.mx[0] = quote
        else:
            b[2] += quote
            self.sell += quote
            if quote > self.mx[1]:
                self.mx[1] = quote
        b[3] += 1
        self.n += 1
        if b[4] == 0.0:
            b[4] = price
        b[5] = price
        pq = price * quote
        b[6] += pq
        b[7] += quote
        self.pq += pq
        self.q += quote
        b[8 + k] += sgn * quote
        self.bn[k] += sgn * quote
        self.last_ts, self.last_px = ts, price
        self.evict(ts)

    def add_obi(self, obi: float, ts: float) -> None:
        if self.start == 0.0:
            self.start = ts
        b = self._cur(ts)
        b[12] += obi
        b[13] += 1
        self.obi_s += obi
        self.obi_n += 1

    def evict(self, now: float) -> None:
        lim = now - self.window
        while self.buckets and (self.buckets[0][0] + 1) * self.bucket <= lim:
            b = self.buckets.popleft()
            self.buy -= b[1]
            self.sell -= b[2]
            self.n -= int(b[3])
            self.pq -= b[6]
            self.q -= b[7]
            self.obi_s -= b[12]
            self.obi_n -= int(b[13])
            for k in range(4):
                self.bn[k] -= b[8 + k]
        if not self.buckets:
            self.start = 0.0
            self.mx = [0.0, 0.0]
            self.n = max(self.n, 0)

    @property
    def vol(self) -> float:
        return max(self.buy + self.sell, 0.0)

    @property
    def delta(self) -> float:
        return self.buy - self.sell

    @property
    def cvd(self) -> float:
        t = self.buy + self.sell
        return (self.buy - self.sell) / t * 100.0 if t > 0 else 0.0

    @property
    def vwap(self) -> float:
        return self.pq / self.q if self.q > 0 else 0.0

    @property
    def first(self) -> float:
        for b in self.buckets:
            if b[4] > 0:
                return b[4]
        return 0.0

    @property
    def avg_obi(self) -> float | None:
        return self.obi_s / self.obi_n if self.obi_n > 0 else None

    def move(self, last: float) -> float:
        f = self.first
        return (last - f) / f * 100.0 if f > 0 and last > 0 else 0.0

    def vwap_dist(self, last: float) -> float:
        v = self.vwap
        return (last - v) / v * 100.0 if v > 0 and last > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"b": list(self.buckets), "s": self.start}

    def load_dict(self, d: dict[str, Any]) -> None:
        self.reset()
        self.buckets = deque([list(x) for x in d.get("b", [])])
        self.start = float(d.get("s", 0.0))
        for b in self.buckets:
            self.buy += b[1]
            self.sell += b[2]
            self.n += int(b[3])
            self.pq += b[6]
            self.q += b[7]
            self.obi_s += b[12]
            self.obi_n += int(b[13])
            for k in range(4):
                self.bn[k] += b[8 + k]
            if b[1] > 0:
                self.mx[0] = max(self.mx[0], b[1])
            if b[2] > 0:
                self.mx[1] = max(self.mx[1], b[2])


class FootprintSeries:
    __slots__ = ("candle", "keep", "tick", "row_bps", "candles")

    def __init__(self, candle_sec: float, keep: int, tick: float, row_bps: float) -> None:
        self.candle = float(candle_sec)
        self.keep = int(keep)
        self.tick = tick if tick > 0 else 1e-8
        self.row_bps = float(row_bps)
        self.candles: deque[dict[str, Any]] = deque(maxlen=self.keep + 2)

    def reset(self) -> None:
        self.candles.clear()

    def _row(self, price: float) -> float:
        raw = price * self.row_bps / 10_000.0
        return round(max(self.tick, round(raw / self.tick) * self.tick), 12)

    def add_trade(self, price: float, quote: float, is_buy: bool, ts: float) -> None:
        cid = int(ts // self.candle)
        c = self.candles[-1] if self.candles else None
        if c is None or c["id"] != cid:
            if c is not None:
                c["partial"] = False
            partial = c is None and (ts - cid * self.candle) > 5.0
            c = {"id": cid, "row": self._row(price), "lv": {}, "tot": 0.0, "partial": partial}
            self.candles.append(c)
        lvl = int(price // c["row"])
        cell = c["lv"].setdefault(lvl, [0.0, 0.0])
        cell[1 if is_buy else 0] += quote
        c["tot"] += quote

    def check(self, side: str, last: float, cfg: dict[str, Any]) -> dict[str, Any]:
        res = {"available": False, "ratio": 0.0, "stacked": 0, "ok": False, "row": 0.0}
        c = self.candles[-1] if self.candles else None
        if c is None or not c["lv"] or c["row"] <= 0 or c["partial"] or c["tot"] <= 0:
            return res
        z = int(cfg["footprint_zone_rows"])
        ratio = float(cfg["footprint_imbalance_ratio"])
        minf = float(cfg["footprint_imbalance_min_frac"])
        cur = int(last // c["row"])
        levels = range(cur - z + 1, cur + 1) if side == "BUY" else range(cur, cur + z)

        def v(lv: int, i: int) -> float:
            cell = c["lv"].get(lv)
            return cell[i] if cell else 0.0

        buy = sum(v(l, 1) for l in levels)
        sell = sum(v(l, 0) for l in levels)
        if buy + sell < minf * c["tot"]:
            return res
        res["available"] = True
        res["row"] = c["row"]
        mine, other = (buy, sell) if side == "BUY" else (sell, buy)
        res["ratio"] = mine / other if other > 0 else 999.0
        minv = minf * c["tot"]
        best = run = 0
        seq = levels if side == "BUY" else reversed(list(levels))
        for lv in seq:
            if side == "BUY":
                hit = v(lv, 1) >= minv and v(lv, 1) >= ratio * v(lv - 1, 0)
            else:
                hit = v(lv, 0) >= minv and v(lv, 0) >= ratio * v(lv + 1, 1)
            run = run + 1 if hit else 0
            best = max(best, run)
        res["stacked"] = best
        res["ok"] = best >= int(cfg["footprint_min_stacked"])
        return res


class FlowState:
    """Spot or futures real order-flow for one symbol."""

    def __init__(self, symbol: str, tfs: dict[str, Any], cfg: dict[str, Any],
                 levels: int, tick: float = 0.0, ct_val: float = 1.0) -> None:
        self.symbol = symbol
        self.levels = int(levels)
        self.ct_val = float(ct_val) if ct_val > 0 else 1.0
        bs = float(cfg["bucket_seconds"])
        lb = float(cfg["long_bucket_seconds"])
        lf = float(cfg["long_bucket_from_sec"])
        self.windows = {n: RollingWindow(tf["seconds"], lb if tf["seconds"] >= lf else bs)
                        for n, tf in tfs.items()}
        self.short = RollingWindow(float(cfg["short_window_seconds"]), bs)
        self.fast = RollingWindow(float(cfg["fast_window_seconds"]), bs)
        self.footprint = FootprintSeries(60.0, int(cfg["footprint_keep_candles"]),
                                         tick, float(cfg["footprint_row_bps"]))
        self.reset()

    def reset(self) -> None:
        for w in self.windows.values():
            w.reset()
        self.short.reset()
        self.fast.reset()
        self.footprint.reset()
        self.last_price = 0.0
        self.last_trade_ts = 0.0
        self.last_book_ts = 0.0
        self.last_update = 0.0
        self.bid_vol = self.ask_vol = 0.0
        self.best_bid = self.best_ask = 0.0
        self.has_depth = False
        self.trade_msgs = self.book_msgs = 0
        self.lat_ms = 0.0

    def add_quote_trade(self, price: float, size: float, is_buy: bool, ts: float,
                        exch_ms: float = 0.0) -> None:
        quote = price * size * self.ct_val
        if quote <= 0:
            return
        for w in self.windows.values():
            w.add_trade(price, quote, is_buy, ts)
        self.short.add_trade(price, quote, is_buy, ts)
        self.fast.add_trade(price, quote, is_buy, ts)
        self.footprint.add_trade(price, quote, is_buy, ts)
        self.last_price = price
        self.last_trade_ts = ts
        self.last_update = ts
        self.trade_msgs += 1
        if exch_ms > 0:
            self.lat_ms = max(0.0, time.time() * 1000.0 - exch_ms)

    def update_depth(self, bids: list[Any], asks: list[Any], now: float) -> None:
        if not bids or not asks:
            return
        bids, asks = bids[:self.levels], asks[:self.levels]
        try:
            bb, ba = float(bids[0][0]), float(asks[0][0])
        except Exception:
            return
        if bb <= 0 or ba < bb:
            return
        self.bid_vol = sum(float(p) * float(q) * self.ct_val for p, q in bids)
        self.ask_vol = sum(float(p) * float(q) * self.ct_val for p, q in asks)
        self.best_bid, self.best_ask, self.has_depth = bb, ba, True
        self.last_book_ts = self.last_update = now
        self.book_msgs += 1
        obi = self.obi_now
        for w in self.windows.values():
            w.add_obi(obi, now)
        self.short.add_obi(obi, now)
        self.fast.add_obi(obi, now)

    def evict(self, now: float) -> None:
        for w in self.windows.values():
            w.evict(now)
        self.short.evict(now)
        self.fast.evict(now)

    @property
    def obi_now(self) -> float:
        t = self.bid_vol + self.ask_vol
        return (self.bid_vol - self.ask_vol) / t if t > 0 else 0.0

    def obi_source(self, src: str) -> float:
        if src == "now":
            return self.obi_now
        w = self.fast if src == "fast" else self.short if src == "short" else self.windows.get(src)
        if w is not None and w.avg_obi is not None:
            return w.avg_obi
        return self.obi_now

    @property
    def spread_bps(self) -> float:
        if not self.has_depth or self.best_bid <= 0:
            return float("inf")
        mid = (self.best_ask + self.best_bid) / 2.0
        return (self.best_ask - self.best_bid) / mid * 10_000.0

    def is_stale(self, now: float, limit: float) -> bool:
        return self.last_update == 0.0 or now - self.last_update > limit

    def to_dict(self) -> dict[str, Any]:
        return {"w": {n: w.to_dict() for n, w in self.windows.items()},
                "s": self.short.to_dict(), "f": self.fast.to_dict(), "p": self.last_price}

    def load_dict(self, d: dict[str, Any]) -> None:
        for n, wd in d.get("w", {}).items():
            if n in self.windows:
                self.windows[n].load_dict(wd)
        if "s" in d:
            self.short.load_dict(d["s"])
        if "f" in d:
            self.fast.load_dict(d["f"])
        self.last_price = float(d.get("p", 0.0))


async def get_json(session: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            async with session.get(url) as resp:
                if resp.status in (418, 429):
                    try:
                        wait = min(float(resp.headers.get("Retry-After", "10")), 120.0)
                    except ValueError:
                        wait = 10.0
                    log.warning("[REST] %s rate-limited, waiting %.0fs", resp.status, wait)
                    await asyncio.sleep(wait)
                    raise RuntimeError(f"rate limited {resp.status}")
                resp.raise_for_status()
                return await resp.json(content_type=None)
        except Exception as exc:
            last = exc
            await asyncio.sleep(min(2.0 * attempt, 10.0))
    raise RuntimeError(f"REST failed {url}: {last}")


class SymbolSelector:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg

    def excluded(self, base: str, trading_bases: set[str]) -> bool:
        c = self.cfg
        if base.upper() in {str(x).upper() for x in c.get("exclude_extra_bases", [])}:
            return True
        if c.get("exclude_non_ascii", True) and not base.isascii():
            return True
        if c.get("exclude_commodities", True) and base in COMMODITY_BASES:
            return True
        if c.get("exclude_equities", True):
            if base in EQUITY_STEMS or (base.endswith("B") and base[:-1] in EQUITY_STEMS):
                return True
        if base in STABLE_BASES or base.startswith("USD"):
            return True
        if base.endswith("USD") and len(base) > 3:
            return True
        for suf in LEVERAGED_SUFFIXES:
            if base.endswith(suf) and base[:-len(suf)] in trading_bases:
                return True
        return False

    async def select(self, session: aiohttp.ClientSession) -> list[dict[str, Any]]:
        tickers, info = await asyncio.gather(get_json(session, TICKER_URL, self.cfg["http_retries"]),
                                             get_json(session, INFO_URL, self.cfg["http_retries"]))
        syms = [s for s in info.get("symbols", []) if s.get("status") == "TRADING"]
        trading = {s["symbol"] for s in syms}
        bases = {str(s.get("baseAsset", "")) for s in syms}
        ticks: dict[str, float] = {}
        for s in syms:
            for f in s.get("filters", []):
                if f.get("filterType") == "PRICE_FILTER":
                    try:
                        ticks[s["symbol"]] = float(f.get("tickSize", 0.0))
                    except (TypeError, ValueError):
                        pass
        allowed = self.cfg.get("allowed_bases")
        allowed = {str(x).upper() for x in allowed} if allowed else None
        picked, skip, skip_pair = [], 0, 0
        for t in tickers:
            sym = str(t.get("symbol", ""))
            if not sym.endswith("USDT") or sym not in trading:
                continue
            base = sym[:-4]
            if not base or self.excluded(base, bases):
                skip += 1
                continue
            if allowed is not None and base.upper() not in allowed:
                skip_pair += 1
                continue
            try:
                qv, cnt, chg = float(t["quoteVolume"]), int(t["count"]), float(t["priceChangePercent"])
            except (KeyError, ValueError, TypeError):
                continue
            if qv < self.cfg["min_quote_volume_24h"] or cnt < self.cfg["min_trades_24h"]:
                continue
            if abs(chg) > self.cfg["max_price_change_24h_pct"]:
                continue
            picked.append({"symbol": sym, "quote_volume": qv, "count": cnt,
                           "change_pct": chg, "tick": ticks.get(sym, 0.0)})
        picked.sort(key=lambda x: x["quote_volume"], reverse=True)
        picked = picked[:int(self.cfg["max_symbols"])]
        log.info("[ENGINE] Selected %d symbols | excluded %d | not-on-both %d",
                 len(picked), skip, skip_pair)
        for i, p in enumerate(picked[:10], 1):
            log.info("[%s] #%d qVol=$%s trades24h=%s", p["symbol"], i,
                     f"{p['quote_volume']:,.0f}", f"{p['count']:,}")
        return picked


class NtfyAlerter:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.url = os.getenv("NTFY_URL", "").strip()
        self.token = os.getenv("NTFY_TOKEN", "").strip()
        self.session: aiohttp.ClientSession | None = None
        self.min_gap = float(cfg["ntfy_min_gap_sec"])
        self._lock: asyncio.Lock | None = None
        self._next = 0.0
        self.sent = self.failed = 0
        if not self.url:
            log.warning("[NTFY] NTFY_URL not set - alerts logged only")

    async def start(self) -> None:
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.cfg["ntfy_timeout_sec"]))
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()

    async def send(self, title: str, body: str, priority: str = "high", tags: str = "") -> bool:
        title = clean_alert_text(title)
        body = clean_alert_text(body)
        if not self.url or self.session is None:
            return False
        headers = {"Title": title.encode("ascii", "ignore").decode(), "Priority": priority}
        if tags:
            headers["Tags"] = tags
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        for attempt in (1, 2):
            if self._lock is not None:
                async with self._lock:
                    wait = self._next - time.monotonic()
                    if wait > 0:
                        await asyncio.sleep(wait)
                    self._next = time.monotonic() + self.min_gap
            try:
                async with self.session.post(self.url, data=body.encode("utf-8"),
                                             headers=headers) as resp:
                    if resp.status == 429 and attempt == 1:
                        try:
                            w = min(float(resp.headers.get("Retry-After", "5")), 30.0)
                        except ValueError:
                            w = 5.0
                        await asyncio.sleep(w)
                        continue
                    if resp.status >= 300:
                        self.failed += 1
                        log.warning("[NTFY] HTTP %s for '%s'", resp.status, title)
                        return False
                    self.sent += 1
                    return True
            except Exception as exc:
                log.warning("[NTFY] send failed '%s': %s", title, exc)
                if attempt == 1:
                    await asyncio.sleep(2.0)
        self.failed += 1
        return False


class AlertBook:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.day = utc_day()
        self.alerts_today = 0
        self.last: dict[str, float] = {}
        self.today_symbols: dict[str, int] = {}
        self.today_counts: dict[str, int] = {}

    def load(self) -> None:
        if not os.path.exists(STATE_FILE):
            log.info("[ENGINE] no saved alert state")
            return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            self.day = str(d.get("day", self.day))
            self.alerts_today = int(d.get("alerts_today", 0))
            self.last = {k: float(v) for k, v in d.get("last", {}).items()}
            self.today_symbols = {k: int(v) for k, v in d.get("today_symbols", {}).items()}
            self.today_counts = {k: int(v) for k, v in d.get("today_counts", {}).items()}
            log.info("[ENGINE] loaded state day=%s alerts_today=%d", self.day, self.alerts_today)
        except Exception as exc:
            log.warning("[ENGINE] corrupt state: %s", exc)

    def snapshot(self) -> dict[str, Any]:
        return {"day": self.day, "alerts_today": self.alerts_today, "last": self.last,
                "today_symbols": self.today_symbols, "today_counts": self.today_counts,
                "saved_at": time.time()}

    def save(self) -> None:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.snapshot(), f)
        os.replace(tmp, STATE_FILE)

    def cooldown(self, key: str, now: float, minutes: float) -> bool:
        return now - self.last.get(key, 0.0) < minutes * 60

    def cap(self) -> bool:
        return self.alerts_today >= self.cfg["max_alerts_per_day"]

    def sym_cap(self, sym: str) -> bool:
        return self.today_symbols.get(sym, 0) >= int(self.cfg["max_alerts_per_symbol_day"])

    def register(self, key: str, sym: str, label: str, now: float) -> None:
        self.alerts_today += 1
        self.last[key] = now
        self.today_symbols[sym] = self.today_symbols.get(sym, 0) + 1
        self.today_counts[label] = self.today_counts.get(label, 0) + 1

    def reset_day(self, day: str) -> None:
        self.day, self.alerts_today = day, 0
        self.today_symbols, self.today_counts = {}, {}
        cut = time.time() - 86400
        self.last = {k: v for k, v in self.last.items() if v > cut}


class Engine:
    def __init__(self) -> None:
        self.cfg = CONFIG
        self.book = AlertBook(self.cfg)
        self.alerter = NtfyAlerter(self.cfg)
        self.states: dict[str, FlowState] = {}
        self.stop = asyncio.Event()
        self.connected = False
        self.last_msg_ts = 0.0
        self.gaps: deque[tuple[float, float]] = deque(maxlen=400)
        self._down_since = 0.0
        self.block_counts: dict[str, int] = {}
        self._bg: set[asyncio.Task[Any]] = set()
        self._session_key: tuple[str, ...] | None = None
        self._armed: dict[str, bool] = {}
        self._silent_since = 0.0
        self._silent_alerted = False
        self._last_hb = 0.0
        self._last_diag = 0.0
        self._last_health = 0.0
        self._msg_win = 0
        self.msg_rate = 0.0
        self.signals = 0
        self.eval_cycles = 0
        self.eval_errors = 0
        self.start_ts = time.time()
        self._http: aiohttp.ClientSession | None = None

    # ---------- plumbing ----------
    def _spawn(self, coro: Any) -> None:
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)

    def request_stop(self, why: str) -> None:
        if not self.stop.is_set():
            log.info("[ENGINE] stop requested (%s)", why)
            self.stop.set()

    async def _sleep_or_stop(self, sec: float) -> bool:
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=max(sec, 0.0))
            return True
        except asyncio.TimeoutError:
            return False

    def _count(self, key: str) -> None:
        self.block_counts[key] = self.block_counts.get(key, 0) + 1

    def _http_session(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            self._http = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.cfg["http_timeout_sec"]))
        return self._http

    def _record_gap(self, a: float, b: float) -> None:
        if b > a and b - a >= 2.0:
            self.gaps.append((a, b))
            log.warning("[FEED] data gap %.0fs recorded (windows kept)", b - a)

    def coverage(self, w: RollingWindow, now: float) -> float:
        if w.start <= 0:
            return 0.0
        a = max(w.start, now - w.window)
        span = now - a
        if span <= 0:
            return 0.0
        lost = 0.0
        for g0, g1 in self.gaps:
            lo, hi = max(a, g0), min(now, g1)
            if hi > lo:
                lost += hi - lo
        return min(1.0, max(0.0, (span - lost) / w.window))

    # ---------- subclass hooks ----------
    def _context_lines(self, sym: str, rname: str, side: str, now: float) -> list[str]:
        return []

    def _extra_alerts(self, sym: str, rname: str, side: str, now: float) -> list[tuple[str, list[str]]]:
        return []

    def _session_extra(self, now: float) -> list[str]:
        return []

    def _trend_allows(self, sym: str, rname: str, side: str, rule: dict[str, Any]) -> tuple[bool, str]:
        return True, ""

    async def _allowed_bases(self, session: aiohttp.ClientSession) -> set[str] | None:
        return None

    async def _start_extra(self) -> None:
        return None

    async def _stop_extra(self) -> None:
        return None

    # ---------- messages (never truncated) ----------
    def _pack(self, lines: list[str], limit: int) -> list[str]:
        limit = max(150, limit - 2)
        parts: list[str] = []
        cur = ""
        for ln in lines:
            if not ln:
                continue
            while len(ln) > limit:
                if cur:
                    parts.append(cur)
                    cur = ""
                parts.append(ln[:limit])
                ln = ln[limit:]
            if cur and len(cur) + 1 + len(ln) > limit:
                parts.append(cur)
                cur = ln
            else:
                cur = f"{cur}\n{ln}" if cur else ln
        if cur:
            parts.append(cur)
        return parts or ["(empty)"]

    def _emit(self, sym: str, title: str, lines: list[str],
              tags: str = "bell", priority: str = "high") -> None:
        parts = self._pack([clean_alert_text(x) for x in lines], int(self.cfg["msg_max_chars"]))
        n = len(parts)
        for i, p in enumerate(parts, 1):
            t = title if n == 1 else f"{title} {i}/{n}"
            body = p + "\n·"
            flat = body.replace("\n", " | ")
            for j in range(0, len(flat), 700):
                log.info("[%s] %s%s %s", sym, t, "" if n == 1 else f" p{i}", flat[j:j + 700])
            self._spawn(self.alerter.send(t, body, priority, tags))

    # ---------- lifecycle ----------
    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_stop, sig.name)
            except NotImplementedError:
                signal.signal(sig, lambda s, f, n=sig.name: loop.call_soon_threadsafe(self.request_stop, n))
        await self.alerter.start()
        await asyncio.to_thread(self.book.load)
        log.info("[SRC] spot REST=%s WS=%s", REST_BASE, WS_BASE)
        try:
            async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=self.cfg["http_timeout_sec"])) as s:
                allowed = await self._allowed_bases(s)
                if allowed:
                    self.cfg["allowed_bases"] = allowed
                    log.info("[ENGINE] pair-universe filter: %d bases", len(allowed))
                picked = await SymbolSelector(self.cfg).select(s)
        except Exception as exc:
            log.error("[ENGINE] symbol selection failed: %s", exc)
            self._emit("SYS", "Bot startup failed", [f"Symbol selection failed: {exc}"[:300]],
                       "warning", "high")
            await self.alerter.close()
            return 1
        if not picked:
            log.error("[ENGINE] no symbols passed filters")
            await self.alerter.close()
            return 1
        tfs = self.cfg["orderflow_signals"]["timeframes"]
        for p in picked:
            self.states[p["symbol"]] = FlowState(p["symbol"], tfs, self.cfg,
                                                 int(self.cfg["depth_levels"]), float(p["tick"]))
        self._load_windows()
        if self.book.day != utc_day():
            await self._rollover()
        await self._start_extra()
        lvl, dms = int(self.cfg["depth_levels"]), int(self.cfg["depth_update_ms"])
        url = WS_BASE + "?streams=" + "/".join(
            f"{p['symbol'].lower()}@aggTrade/{p['symbol'].lower()}@depth{lvl}@{dms}ms" for p in picked)
        log.info("[ENGINE] START v3-real | symbols=%d rules=%s | rest=off | wipes=off | msg<=%dchars",
                 len(picked), ",".join(self.cfg["orderflow_signals"]["rules"]), self.cfg["msg_max_chars"])
        self._emit("SYS", "Bot online", [
            f"Symbols: {len(picked)}",
            f"Rules: {','.join(self.cfg['orderflow_signals']['rules'])}",
            f"Mode: 24/7, no window wipes, gaps measured",
            f"Msg limit: {self.cfg['msg_max_chars']} chars, end marker '·'",
            f"UTC {hhmm(time.time())}"], "white_check_mark", "default")
        tasks = [asyncio.create_task(c) for c in (
            self._ws_loop(url), self._eval_loop(), self._save_loop(),
            self._daily_loop(), self._diag_loop())]
        await self.stop.wait()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._shutdown()
        return 0

    async def _shutdown(self) -> None:
        await self._stop_extra()
        await asyncio.to_thread(self.book.save)
        await asyncio.to_thread(self._save_windows)
        if self._bg:
            await asyncio.wait(self._bg, timeout=self.cfg["ntfy_timeout_sec"])
        await self.alerter.close()
        if self._http and not self._http.closed:
            await self._http.close()
        log.info("[ENGINE] shutdown complete alerts_today=%d", self.book.alerts_today)

    # ---------- persistence ----------
    def _save_windows(self) -> None:
        try:
            data = {"saved_at": time.time(),
                    "states": {s: st.to_dict() for s, st in self.states.items()}}
            tmp = WINDOWS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f)
            os.replace(tmp, WINDOWS_FILE)
        except Exception as exc:
            log.warning("[ENGINE] windows save failed: %s", exc)

    def _load_windows(self) -> None:
        if not os.path.exists(WINDOWS_FILE):
            log.info("[ENGINE] no saved windows; first warmup only")
            return
        try:
            with open(WINDOWS_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            saved = float(d.get("saved_at", 0))
            age = time.time() - saved
            if age > 6 * 3600:
                log.info("[ENGINE] saved windows %.1fh old; fresh start", age / 3600)
                return
            n = 0
            for s, sd in d.get("states", {}).items():
                if s in self.states:
                    self.states[s].load_dict(sd)
                    n += 1
            now = time.time()
            for st in self.states.values():
                st.evict(now)
            if n and age > 5:
                self._record_gap(saved, now)
            log.info("[ENGINE] restored warm windows for %d symbols (age %.1fmin, gap recorded)",
                     n, age / 60)
        except Exception as exc:
            log.warning("[ENGINE] windows load failed: %s", exc)

    # ---------- spot feed ----------
    def _handle_message(self, raw: str | bytes) -> None:
        msg = json.loads(raw)
        stream, data = msg["stream"], msg["data"]
        now = time.time()
        if self._down_since and self.last_msg_ts:
            self._record_gap(self.last_msg_ts, now)
        self._down_since = 0.0
        self.last_msg_ts = now
        self._msg_win += 1
        if self._silent_alerted:
            self._silent_alerted = False
            self._emit("SYS", "Spot feed resumed", [f"Data flowing again | UTC {hhmm(now)}"],
                       "white_check_mark", "default")
        st = self.states.get(stream.split("@", 1)[0].upper())
        if st is None:
            return
        try:
            if "@aggTrade" in stream:
                ex = float(data.get("T") or data.get("E") or 0)
                ts = ex / 1000.0 if 1_500_000_000_000 < ex < (now + 120) * 1000 else now
                st.add_quote_trade(float(data["p"]), float(data["q"]), not bool(data["m"]), ts, ex)
            elif "@depth" in stream:
                st.update_depth(data["bids"], data["asks"], now)
        except (KeyError, ValueError, TypeError, IndexError) as exc:
            log.warning("[FEED] bad message: %s", exc)

    async def _ws_loop(self, url: str) -> None:
        fails = 0
        alerted = False
        while not self.stop.is_set():
            got = False
            try:
                log.info("[ENGINE] connecting spot WS (%d chars)", len(url))
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              max_size=None, close_timeout=5,
                                              open_timeout=20) as ws:
                    self.connected = True
                    fails = 0
                    alerted = False
                    log.info("[ENGINE] spot WS connected")
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=self.cfg["ws_recv_timeout_sec"])
                        got = True
                        try:
                            self._handle_message(raw)
                        except Exception as exc:
                            log.warning("[FEED] parse error: %s", exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("[ENGINE] spot WS error: %s: %s", type(exc).__name__, exc)
            self.connected = False
            if self.stop.is_set():
                break
            if self.last_msg_ts and not self._down_since:
                self._down_since = self.last_msg_ts
            if got:
                delay = 1.0
                fails = 0
            else:
                fails += 1
                delay = min(2.0 ** (fails - 1), self.cfg["reconnect_backoff_max_sec"])
                log.warning("[ENGINE] reconnect #%d in %.0fs", fails, delay)
                if fails >= self.cfg["reconnect_fail_alert_after"] and not alerted:
                    alerted = True
                    self._emit("SYS", "Spot feed down", [
                        f"{fails} reconnect failures", f"Retrying every <={delay:.0f}s",
                        "Windows kept; gap is being measured"], "warning", "high")
            if await self._sleep_or_stop(delay):
                break

    # ---------- evaluation ----------
    async def _eval_loop(self) -> None:
        while not await self._sleep_or_stop(self.cfg["eval_interval_sec"]):
            now = time.time()
            self.eval_cycles += 1
            self._check_session_alert(now)
            self._health(now)
            self._heartbeat(now)
            for sym, st in list(self.states.items()):
                try:
                    self._evaluate(sym, st, now)
                except Exception as exc:
                    self.eval_errors += 1
                    log.exception("[%s] eval error: %s", sym, exc)

    def _global_block(self, st: FlowState, now: float) -> str | None:
        if st.is_stale(now, self.cfg["stale_seconds"]) or st.last_price <= 0:
            return "stale"
        if not st.has_depth:
            return "no_book"
        if st.spread_bps >= self.cfg["spread_max_bps"]:
            return "spread"
        return None

    def _evaluate(self, sym: str, st: FlowState, now: float) -> None:
        st.evict(now)
        gb = self._global_block(st, now)
        if gb:
            self._count(f"all:{gb}")
            return
        ofs = self.cfg["orderflow_signals"]
        if not ofs.get("enabled", True):
            return
        for rname, rule in ofs["rules"].items():
            if rule.get("enabled", True):
                self._check_rule(sym, rname, rule, st, now, ofs)

    def _check_rule(self, sym: str, rname: str, rule: dict[str, Any], st: FlowState,
                    now: float, ofs: dict[str, Any]) -> None:
        legs = list(rule.get("legs", []))
        ws = [st.windows.get(l) for l in legs]
        if not legs or any(w is None for w in ws):
            return
        minc = float(rule.get("min_coverage", 0.5))
        for w in ws:
            if self.coverage(w, now) < minc:
                self._count(f"{rname}:coverage")
                return
            if w.vol < float(ofs["min_volume_usdt"]):
                self._count(f"{rname}:low_volume")
                return
            if w.n < int(ofs["min_trades"]):
                self._count(f"{rname}:low_trades")
                return
        thr = rule.get("cvd_pct", {})
        cvd = {l: w.cvd for l, w in zip(legs, ws)}
        scvd = st.short.cvd
        obi = st.obi_source(str(rule.get("obi_source", "short")))
        sthr, othr = float(rule.get("short_cvd_pct", 0)), float(rule.get("obi", 0))
        if all(cvd[l] >= float(thr.get(l, 0)) for l in legs) and scvd >= sthr and obi >= othr:
            side = "BUY"
        elif all(cvd[l] <= -float(thr.get(l, 0)) for l in legs) and scvd <= -sthr and obi <= -othr:
            side = "SELL"
        else:
            self._count(f"{rname}:flow_weak")
            return
        ok, why = self._trend_allows(sym, rname, side, rule)
        if not ok:
            self._count(f"{rname}:trend_{why}")
            return
        ar = f"{sym}|{rname}"
        lead = legs[0]
        if abs(cvd[lead]) < float(thr.get(lead, 0)) * float(rule.get("rearm_frac", 0.5)):
            self._armed[ar] = True
        if rule.get("edge_trigger", True) and not self._armed.get(ar, True):
            self._count(f"{rname}:already_fired")
            return
        caps = rule.get("max_move_pct", {}) or {}
        for l, w in zip(legs, ws):
            mv = w.move(st.last_price)
            cap = float(caps.get(l, 1e9))
            if (side == "BUY" and mv > cap) or (side == "SELL" and mv < -cap):
                self._count(f"{rname}:extended")
                return
        vd = ws[0].vwap_dist(st.last_price)
        vcap = float(rule.get("max_vwap_dist_pct", 1e9))
        if (side == "BUY" and vd > vcap) or (side == "SELL" and vd < -vcap):
            self._count(f"{rname}:vwap_ext")
            return
        fp = st.footprint.check(side, st.last_price, self.cfg)
        if ofs.get("require_footprint", False) and not fp.get("ok"):
            self._count(f"{rname}:fp_weak")
            return
        key = f"{sym}|{rname}|{side}"
        if self.book.cooldown(key, now, float(rule.get("cooldown_min", 60))):
            self._count(f"{rname}:cooldown")
            return
        skey = f"{sym}|ANY|{side}"
        if self.book.cooldown(skey, now, float(self.cfg["symbol_cooldown_min"])):
            self._count(f"{rname}:sym_dup")
            return
        if now - self.book.last.get(f"{sym}|DUP", 0.0) < float(self.cfg["symbol_dup_sec"]):
            self._count(f"{rname}:dup_sec")
            return
        if self.book.sym_cap(sym):
            self._count(f"{rname}:sym_cap")
            return
        if self.book.cap():
            log.info("[%s] daily cap reached; log only", sym)
            self.book.last[key] = now
            return
        self._armed[ar] = False
        self.book.last[skey] = now
        self.book.last[f"{sym}|DUP"] = now
        self.book.register(key, sym, f"{rname} {side}", now)
        self.signals += 1
        self._count(f"{rname}:signal")
        self._fire(sym, rname, rule, side, st, legs, ws, cvd, scvd, obi, fp, now)

    def _flow_lines(self, st: FlowState, legs: list[str], ws: list[RollingWindow],
                    now: float, prefix: str = "") -> list[str]:
        out = []
        for l, w in zip(legs, ws):
            out.append(f"{prefix}{l} cov{self.coverage(w, now) * 100:.0f}% CVD{w.cvd:+.1f}% "
                       f"px{w.move(st.last_price):+.2f}% v${w.vol / 1000:.0f}k n{w.n}")
            out.append(f"{prefix}{l} in${w.buy / 1000:.0f}k out${w.sell / 1000:.0f}k "
                       f"net{money(w.delta)}")
        return out

    def _fire(self, sym: str, rname: str, rule: dict[str, Any], side: str, st: FlowState,
              legs: list[str], ws: list[RollingWindow], cvd: dict[str, float], scvd: float,
              obi: float, fp: dict[str, Any], now: float) -> None:
        w0 = ws[0]
        lines = [f"{sym} {side} {rname} px {st.last_price:.8g}"]
        lines += self._flow_lines(st, legs, ws, now)
        lines.append(f"15m CVD{scvd:+.1f}% net{money(st.short.delta)} | "
                     f"5m CVD{st.fast.cvd:+.1f}%")
        lines.append(f"OBI {obi:+.3f} now{st.obi_now:+.3f} | spr {st.spread_bps:.1f}bp | "
                     f"vwap{w0.vwap_dist(st.last_price):+.2f}%")
        lines.append(f"Bands {legs[0]} <1k{money(w0.bn[0])} 1-10k{money(w0.bn[1])} "
                     f"10-100k{money(w0.bn[2])} 100k+{money(w0.bn[3])}")
        lines.append(f"Max trade {legs[0]}: buy${w0.mx[0]:,.0f} sell${w0.mx[1]:,.0f}")
        if fp.get("available"):
            lines.append(f"FP {fp['ratio']:.1f}x x{fp['stacked']} "
                         f"{'ok' if fp.get('ok') else 'no'} row{fp['row']:.8g}")
        lines.append(f"UTC {hhmm(now)} | feed {now - st.last_trade_ts:.1f}s | "
                     f"lag {st.lat_ms:.0f}ms")
        tags = "green_circle" if side == "BUY" else "red_circle"
        self._emit(sym, f"{sym} {side} {rname}", lines, tags, "high")
        ctx = self._context_lines(sym, rname, side, now)
        sess = current_sessions(now, self.cfg.get("sessions", {}))
        ctx.append(f"Session: {','.join(sess) or 'none'} | UTC {hhmm(now)}")
        if ctx:
            self._emit(sym, f"{sym} {side} {rname} ctx", ctx, tags, "default")
        for suffix, extra in self._extra_alerts(sym, rname, side, now):
            self._emit(sym, f"{sym} {side} {rname} {suffix}", extra, tags, "default")

    # ---------- sessions / health / heartbeat ----------
    def _check_session_alert(self, now: float) -> None:
        sc = self.cfg.get("sessions", {})
        if not sc.get("enabled", True):
            return
        sess = current_sessions(now, sc)
        key = tuple(sess)
        if key == self._session_key:
            return
        if now - self.start_ts < 10:
            return
        self._session_key = key
        if not sc.get("alert_on_change", True):
            return
        top = sorted(self.states.items(), key=lambda kv: abs(kv[1].short.cvd), reverse=True)[:3]
        lines = [f"Session: {', '.join(sess) or 'none'}", f"UTC {hhmm(now)}",
                 f"Symbols {len(self.states)} | spot {'UP' if self.connected else 'DOWN'}"]
        for s, st in top:
            lines.append(f"{s} 15m{st.short.cvd:+.1f}% OBI{st.obi_now:+.3f} px{st.last_price:.8g}")
        lines += self._session_extra(now)
        self._emit("SESSION", f"Session {', '.join(sess) or 'Off'}", lines, "clock", "default")

    def _health(self, now: float) -> None:
        if now - self._last_health < 60:
            return
        elapsed = max(now - self._last_health, 1.0)
        self.msg_rate = self._msg_win / elapsed
        self._msg_win = 0
        self._last_health = now
        limit = float(self.cfg["feed_silent_sec"])
        silent = self.last_msg_ts > 0 and (now - self.last_msg_ts) > limit
        if silent and not self._silent_alerted:
            self._silent_alerted = True
            self._silent_since = self.last_msg_ts
            self._emit("SYS", "Spot feed silent", [
                f"No data for {now - self.last_msg_ts:.0f}s",
                f"UTC {hhmm(now)} | reconnecting, windows kept"], "warning", "high")

    def _heartbeat(self, now: float) -> None:
        iv = float(self.cfg["heartbeat_min"]) * 60
        if iv <= 0 or now - self._last_hb < iv:
            return
        self._last_hb = now
        live = sum(1 for s in self.states.values() if not s.is_stale(now, self.cfg["stale_seconds"]))
        gap = sum(min(now, g1) - max(now - 3600, g0) for g0, g1 in self.gaps
                  if min(now, g1) > max(now - 3600, g0))
        self._emit("SYS", "Heartbeat", [
            f"UTC {hhmm(now)} | up {(now - self.start_ts) / 3600:.1f}h",
            f"Spot {'UP' if self.connected else 'DOWN'} {self.msg_rate:.0f}msg/s | live {live}/{len(self.states)}",
            f"Alerts today {self.book.alerts_today} | signals {self.signals} | ntfy fail {self.alerter.failed}",
            f"Data lost last 1h: {gap:.0f}s"], "heartbeat", "low")

    async def _diag_loop(self) -> None:
        iv = float(self.cfg["diag_interval_min"]) * 60
        while not await self._sleep_or_stop(iv):
            now = time.time()
            log.info("[DIAG] up=%.1fh rate=%.1f/s signals=%d evals=%d errors=%d connected=%s",
                     (now - self.start_ts) / 3600, self.msg_rate, self.signals,
                     self.eval_cycles, self.eval_errors, self.connected)
            counts, self.block_counts = self.block_counts, {}
            groups: dict[str, dict[str, int]] = {}
            for k, n in counts.items():
                g, r = k.split(":", 1)
                groups.setdefault(g, {})[r] = n
            for g, d in sorted(groups.items()):
                tot = sum(d.values()) or 1
                parts = " ".join(f"{r}={n / tot * 100:.0f}%"
                                 for r, n in sorted(d.items(), key=lambda kv: -kv[1]))
                log.info("[DIAG] %s gates %dmin: %s", g, self.cfg["diag_interval_min"], parts)

    async def _save_loop(self) -> None:
        while not await self._sleep_or_stop(self.cfg["state_save_interval_sec"]):
            await asyncio.to_thread(self.book.save)
            await asyncio.to_thread(self._save_windows)
            log.info("[ENGINE] state saved alerts_today=%d connected=%s",
                     self.book.alerts_today, self.connected)

    async def _rollover(self) -> None:
        label = self.book.day
        top = ", ".join(f"{s}x{n}" for s, n in
                        sorted(self.book.today_symbols.items(), key=lambda kv: -kv[1])[:5]) or "none"
        lines = [f"Day {label} (UTC)", f"Alerts {self.book.alerts_today}", f"Top {top}"]
        lines += [f"{k}: {v}" for k, v in sorted(self.book.today_counts.items())][:8]
        self._emit("SYS", f"Daily summary {label}", lines, "chart_with_upwards_trend", "default")
        self.book.reset_day(utc_day())
        await asyncio.to_thread(self.book.save)

    async def _daily_loop(self) -> None:
        while True:
            now = datetime.now(timezone.utc)
            nxt = (now + timedelta(days=1)).replace(hour=0, minute=0, second=2, microsecond=0)
            if await self._sleep_or_stop((nxt - now).total_seconds()):
                return
            await self._rollover()


def main() -> None:
    load_dotenv()
    setup_logging()
    code = 0
    try:
        code = asyncio.run(Engine().run())
    except KeyboardInterrupt:
        log.info("[ENGINE] interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
