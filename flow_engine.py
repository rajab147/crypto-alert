#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
flow_engine.py  (v4 — STRUCTURE-DRIVEN: 1h/4h/1D CHoCH alerts)

Alert mapping (each timeframe INDEPENDENT):
  1h  CHoCH -> 1h order-flow
  4h  CHoCH -> 30m + 1h order-flow (combined)
  1d  CHoCH -> 1h + 4h order-flow (combined)

Structure : SMC swings + CHoCH/BOS + EMA25
Order flow: footprint / absorption / sweep / volume profile / DOM / OI  (UNCHANGED)
Rules     : relaxed (no score gate, no hard volume gate)
Alert     : ~500-600 words, auto-split into parts, includes SESSION
"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import re
import signal
import sys
import time
from collections import deque, OrderedDict
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from typing import Any

import aiohttp
import websockets
from dotenv import load_dotenv

load_dotenv()


# ========================= CONFIG =========================
def fenv(key: str, default: float) -> float:
    return float(os.getenv(key, str(default)))


def ienv(key: str, default: int) -> int:
    return int(os.getenv(key, str(default)))


def senv(key: str, default: str) -> str:
    return os.getenv(key, default)


def benv(key: str, default: bool) -> bool:
    return os.getenv(key, "1" if default else "0") == "1"


MAX_SYMBOLS = ienv("FE_MAX_SYMBOLS", 35)
DEPTH_LEVELS = ienv("FE_DEPTH_LEVELS", 20)
DEPTH_MS = ienv("FE_DEPTH_MS", 100)
EVAL_SEC = fenv("FE_EVAL_SEC", 1.0)
BUCKET = fenv("FE_BUCKET", 5.0)
LONG_BUCKET = fenv("FE_LONG_BUCKET", 30.0)
STALE_SEC = fenv("FE_STALE_SEC", 45.0)
WARMUP_SEC = fenv("FE_WARMUP_SEC", 5.0)
SPREAD_MAX_BPS = fenv("FE_SPREAD_MAX_BPS", 120.0)
TAPE_MAX = ienv("FE_TAPE_MAX", 20000)
TAPE_BUCKET = fenv("FE_TAPE_BUCKET", 5.0)
TAPE_KEEP = fenv("FE_TAPE_KEEP", 7200.0)
PROF_BUCKET_SEC = fenv("FE_PROF_BUCKET_SEC", 30.0)
BOOT_MIN = ienv("FE_BOOT_MINUTES", 1000)
ALERT_MAX_BYTES = max(400, min(ienv("FE_ALERT_MAX_BYTES", 3500), 4000))
MAX_ALERTS_DAY = ienv("FE_MAX_ALERTS_DAY", 1000)
STRUCT_GAP_MIN = fenv("FE_STRUCT_GAP_MIN", 5.0)
TZ_OFF = fenv("FE_TZ_OFFSET", 5.0)
TZ_LBL = senv("FE_TZ_LABEL", "PKT")
OI_POLL_SEC = fenv("FE_OI_POLL_SEC", 30.0)
WIN_REC_SEC = fenv("FE_WINDOW_RECONCILE_SEC", 60.0)
PROF_REC_SEC = fenv("FE_PROFILE_RECONCILE_SEC", 120.0)
AVG_REC_SEC = fenv("FE_AVG_RECONCILE_SEC", 120.0)
DIAG_SEC = fenv("FE_DIAG_SEC", 300.0)

REST = senv("BINANCE_REST_BASE", "https://data-api.binance.vision").rstrip("/")
WS = senv("BINANCE_WS_BASE", "wss://data-stream.binance.vision/stream").rstrip("/")
HL_REST = senv("HL_REST", "https://api.hyperliquid.xyz/info").strip()
STATE_FILE = senv("FE_STATE_FILE", "flow_engine_state.json")
LOG_FILE = senv("FE_LOG_FILE", "flow_engine.log")

# ---- structure timeframes ONLY (15m removed) ----
STRUCT_FRAMES = {
    "1h": (3600, 400),
    "4h": (14400, 300),
    "1d": (86400, 200),
}

# ---- which order-flow windows feed each structure frame ----
CHOC_FLOW = {
    "1h": ["1h"],
    "4h": ["30m", "1h"],
    "1d": ["1h", "4h"],
}

FRAME_LABEL = {"1h": "1 HOUR", "4h": "4 HOUR", "1d": "DAILY"}

WINDOWS = {
    "1m": 60.0,
    "3m": 180.0,
    "5m": 300.0,
    "15m": 900.0,
    "30m": 1800.0,
    "1h": 3600.0,
    "4h": 14400.0,
}
PROFILE_WINDOWS = {
    "1h": 3600.0,
    "4h": 14400.0,
}

SESSIONS = [("Asia", 0, 8), ("London", 7, 16), ("New York", 12, 21)]

# ---- relaxed thresholds (context only, NOT hard gates) ----
TH = {
    "foot_ratio": 2.5,
    "foot_min_vol": 5000.0,
    "foot_stacked": 2,
    "absorb_share": 0.55,
    "absorb_move_max": 0.35,
    "absorb_obi": 0.006,
    "absorb_min_vol": 20000.0,
    "sweep_tol": 0.0012,
    "reclaim_tol": 0.0008,
    "sweep_look": 3600.0,
    "vp_tol": 0.004,
}

ROW_FIELDS = 13
log = logging.getLogger("fe")


# ========================= LOGGING =========================
def setup_logging() -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fmt.converter = time.gmtime
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fh = RotatingFileHandler(LOG_FILE, maxBytes=8 * 1024 * 1024,
                             backupCount=2, encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    for h in (fh, ch):
        h.setFormatter(fmt)
        log.addHandler(h)


# ========================= WEBSOCKET COMPAT =========================
def _ws_signature() -> tuple[set[str], bool]:
    try:
        sig = inspect.signature(websockets.connect)
    except (TypeError, ValueError):
        return set(), True
    names = set(sig.parameters)
    has_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD
                 for p in sig.parameters.values())
    return names, has_kw


_WS_NAMES, _WS_KW = _ws_signature()


def ws_opts(**kw: Any) -> dict:
    if _WS_KW or not _WS_NAMES:
        return kw
    return {k: v for k, v in kw.items() if k in _WS_NAMES}


# ========================= HELPERS =========================
_EXCH = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.I)
_INST = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


def clean(text: str) -> str:
    text = _INST.sub(lambda m: m.group(1) + m.group(2), text)
    text = _EXCH.sub(" ", text)
    text = re.sub(r"[ \t\r]+", " ", text)
    return "\n".join(ln.strip() for ln in text.split("\n")).strip()


def money(v: float) -> str:
    s = "-" if v < 0 else "+"
    a = abs(float(v))
    if a >= 1e9:
        return f"{s}${a/1e9:.2f}B"
    if a >= 1e6:
        return f"{s}${a/1e6:.2f}M"
    if a >= 1e3:
        return f"{s}${a/1e3:.1f}K"
    return f"{s}${a:.0f}"


def usd(v: float) -> str:
    return money(v)[1:]


def stamp(ts: float, off: float = 0.0) -> str:
    d = datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=float(off))
    return d.strftime("%Y-%m-%d %I:%M:%S %p")


def utc_day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(),
                                  timezone.utc).strftime("%Y-%m-%d")


def active_sessions(now: float) -> list[str]:
    h = datetime.fromtimestamp(now, timezone.utc).hour
    out = []
    for name, a, b in SESSIONS:
        if (a <= h < b) if a <= b else (h >= a or h < b):
            out.append(name)
    return out


def chunk_lines(lines: list[str], budget: int) -> list[list[str]]:
    out: list[list[str]] = []
    cur: list[str] = []
    size = 0
    for ln in lines:
        b = len(ln.encode("utf-8")) + 1
        if b > budget:
            if cur:
                out.append(cur)
                cur, size = [], 0
            step = max(200, budget - 8)
            data = ln.encode("utf-8")
            for i in range(0, len(data), step):
                out.append([data[i:i + step].decode("utf-8", "ignore")])
            continue
        if cur and size + b > budget:
            out.append(cur)
            cur, size = [], 0
        cur.append(ln)
        size += b
    if cur:
        out.append(cur)
    return out or [[""]]


async def get_json(sess: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Exception | None = None
    for a in range(1, retries + 1):
        try:
            async with sess.get(url) as r:
                if r.status in (418, 429):
                    await asyncio.sleep(2.0 * a)
                    continue
                r.raise_for_status()
                return await r.json(content_type=None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last = exc
            await asyncio.sleep(1.0 * a)
    raise RuntimeError(f"REST failed {url}: {last}")


async def post_json(sess: aiohttp.ClientSession, url: str, payload: dict,
                    retries: int = 3) -> Any:
    last: Exception | None = None
    for a in range(1, retries + 1):
        try:
            async with sess.post(url, json=payload) as r:
                if r.status in (418, 429, 503):
                    await asyncio.sleep(2.0 * a)
                    continue
                r.raise_for_status()
                return await r.json(content_type=None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last = exc
            await asyncio.sleep(1.0 * a)
    raise RuntimeError(f"POST failed {url}: {last}")


def parse_exchange_ts(ex_ms: float, now: float) -> float:
    try:
        ex = float(ex_ms or 0.0)
    except (TypeError, ValueError):
        return now
    if 1.5e12 < ex < (now + 120.0) * 1000.0:
        return ex / 1000.0
    return now


# ========================= NTFY =========================
class Ntfy:
    def __init__(self) -> None:
        self.url = senv("NTFY_URL", "").strip()
        self.token = senv("NTFY_TOKEN", "").strip()
        self.sess: aiohttp.ClientSession | None = None
        self._lock: asyncio.Lock | None = None
        self._next = 0.0
        self.gap = fenv("NTFY_GAP_SEC", 2.0)
        if not self.url:
            log.warning("[NTFY] NTFY_URL not set -> alerts logged only")

    async def start(self) -> None:
        self.sess = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25))
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        if self.sess and not self.sess.closed:
            await self.sess.close()

    async def _throttle(self) -> None:
        if self._lock is None:
            return
        async with self._lock:
            w = self._next - time.monotonic()
            if w > 0:
                await asyncio.sleep(w)
            self._next = time.monotonic() + self.gap

    async def send(self, title: str, body: str, prio: str = "high",
                   tags: str = "") -> bool:
        title, body = clean(title), clean(body)
        if not self.url or self.sess is None:
            log.info("[ALERT-LOG] %s | %s", title, body.replace("\n", " | ")[:900])
            return False
        hdr = {"Title": title.encode("ascii", "ignore").decode(), "Priority": prio}
        if tags:
            hdr["Tags"] = tags
        if self.token:
            hdr["Authorization"] = f"Bearer {self.token}"
        for attempt in (1, 2, 3):
            await self._throttle()
            try:
                async with self.sess.post(self.url, data=body.encode("utf-8"),
                                          headers=hdr) as r:
                    if r.status == 429 and attempt < 3:
                        try:
                            w = min(float(r.headers.get("Retry-After", "5")), 30.0)
                        except ValueError:
                            w = 5.0
                        await asyncio.sleep(w)
                        continue
                    if r.status >= 300:
                        log.warning("[NTFY] HTTP %s for %s", r.status, title)
                        return False
                    return True
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("[NTFY] send failed %s: %s", title, exc)
                await asyncio.sleep(2.0 * attempt)
        return False

    async def send_full(self, title: str, lines: list[str], prio: str = "high",
                        tags: str = "") -> bool:
        parts = chunk_lines([clean(x) for x in lines if x is not None],
                            ALERT_MAX_BYTES)
        n = len(parts)
        if n > 1:
            log.info("[NTFY] %s split into %d parts", title, n)
        ok = True
        for i, part in enumerate(parts, 1):
            t = title if n == 1 else f"{title} [{i}/{n}]"
            sent = await self.send(t, "\n".join(part), prio, tags)
            ok = sent and ok
        return ok


# ========================= ROLLING TRADE WINDOW =========================
class Window:
    __slots__ = ("sec", "bucket", "b", "buy", "sell", "count", "start", "last",
                 "wb", "ws", "mb", "ms", "rb", "rs", "pq", "q", "_rec")

    def __init__(self, sec: float, bucket: float) -> None:
        self.sec = float(sec)
        self.bucket = float(bucket)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = self.sell = 0.0
        self.count = 0
        self.start = self.last = 0.0
        self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0
        self.pq = self.q = 0.0
        self._rec = 0.0

    def _cur(self, ts: float) -> list[float]:
        bid = int(ts // self.bucket)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([float(bid), 0.0, 0.0, 0.0, 0.0,
                           0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
        return self.b[-1]

    def add(self, buy: float, sell: float, ts: float, px: float,
            force_mid: bool = False) -> None:
        quote = buy + sell
        if px <= 0 or quote <= 0:
            return
        if self.start == 0.0:
            self.start = ts
        c = self._cur(ts)
        tot = self.buy + self.sell
        if force_mid:
            cat = 1
        elif self.count > 0 and tot > 0:
            avg = tot / self.count
            if quote >= 20.0 * avg:
                cat = 0
            elif quote < 2.0 * avg:
                cat = 2
            else:
                cat = 1
        else:
            cat = 1
        # BUGFIX: both sides can be non-zero (kline bootstrap)
        if buy > 0:
            c[1] += buy
            self.buy += buy
            if cat == 0:
                c[5] += buy
                self.wb += buy
            elif cat == 1:
                c[7] += buy
                self.mb += buy
            else:
                c[9] += buy
                self.rb += buy
        if sell > 0:
            c[2] += sell
            self.sell += sell
            if cat == 0:
                c[6] += sell
                self.ws += sell
            elif cat == 1:
                c[8] += sell
                self.ms += sell
            else:
                c[10] += sell
                self.rs += sell
        c[3] += 1.0
        self.count += 1
        if c[4] == 0.0 and px > 0:
            c[4] = px
        c[11] += px * quote
        c[12] += quote
        self.pq += px * quote
        self.q += quote
        if ts > self.last:
            self.last = ts
        self.evict(ts)

    def reconcile(self) -> None:
        buy = sell = wb = ws = mb = ms = rb = rs = pq = q = 0.0
        count = 0
        for c in self.b:
            buy += c[1]; sell += c[2]; count += int(c[3])
            wb += c[5]; ws += c[6]; mb += c[7]; ms += c[8]
            rb += c[9]; rs += c[10]; pq += c[11]; q += c[12]
        self.buy, self.sell, self.count = buy, sell, count
        self.wb, self.ws = wb, ws
        self.mb, self.ms = mb, ms
        self.rb, self.rs = rb, rs
        self.pq, self.q = pq, q
        if self.b and self.start <= 0:
            self.start = self.b[0][0] * self.bucket
        if not self.b:
            self.start = 0.0

    def evict(self, now: float) -> None:
        lim = now - self.sec
        while self.b and (self.b[0][0] + 1.0) * self.bucket <= lim:
            c = self.b.popleft()
            if len(c) < ROW_FIELDS:
                c = list(c) + [0.0] * (ROW_FIELDS - len(c))
            self.buy -= c[1]; self.sell -= c[2]; self.count -= int(c[3])
            self.wb -= c[5]; self.ws -= c[6]; self.mb -= c[7]; self.ms -= c[8]
            self.rb -= c[9]; self.rs -= c[10]; self.pq -= c[11]; self.q -= c[12]
        if self.count <= 0:
            self.count = 0
            self.buy = self.sell = 0.0
            self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0
            self.pq = self.q = 0.0
        if self.q <= 0:
            self.q = self.pq = 0.0
        if not self.b:
            self.start = 0.0
        if now - self._rec >= WIN_REC_SEC:
            self._rec = now
            self.reconcile()

    def fill(self, now: float) -> float:
        if self.start <= 0:
            return 0.0
        return min(1.0, max(0.0, (now - self.start) / self.sec))

    @property
    def vol(self) -> float:
        return max(self.buy + self.sell, 0.0)

    @property
    def net(self) -> float:
        return self.buy - self.sell

    @property
    def cvd(self) -> float:
        t = self.vol
        return self.net / t * 100.0 if t > 0 else 0.0

    @property
    def whale_net(self) -> float:
        return self.wb - self.ws

    @property
    def mid_net(self) -> float:
        return self.mb - self.ms

    @property
    def retail_net(self) -> float:
        return self.rb - self.rs

    @property
    def avg_trade(self) -> float:
        return self.vol / self.count if self.count > 0 else 0.0

    @property
    def first_px(self) -> float:
        for c in self.b:
            if len(c) > 4 and c[4] > 0:
                return c[4]
        return 0.0

    @property
    def vwap(self) -> float:
        return self.pq / self.q if self.q > 0 else 0.0

    def move(self, last: float) -> float:
        f = self.first_px
        return (last - f) / f * 100.0 if f > 0 and last > 0 else 0.0

    def vwap_dist(self, last: float) -> float:
        v = self.vwap
        return (last - v) / v * 100.0 if v > 0 and last > 0 else 0.0

    def source(self, side: str) -> str:
        sgn = 1.0 if side == "BUY" else -1.0
        w = self.whale_net * sgn
        r = self.retail_net * sgn
        n = abs(self.net)
        if n <= 0:
            return "FLAT"
        share = w / n * 100.0
        if w > 0 and r < 0:
            return f"WHALE vs RETAIL divergence (whale {share:.0f}% of net)"
        if w > 0 and share >= 60:
            return f"WHALE-DRIVEN ({share:.0f}% of net)"
        if r > 0 and r >= abs(w) * 1.5:
            return "RETAIL-DRIVEN (chop risk)"
        return f"MIXED (whale {share:.0f}% of net)"


# ========================= OBI AVERAGE WINDOW =========================
class AvgWindow:
    __slots__ = ("sec", "dq", "sum", "n", "_rec")

    def __init__(self, sec: float) -> None:
        self.sec = float(sec)
        self.dq: deque[tuple[float, float]] = deque()
        self.sum = 0.0
        self.n = 0
        self._rec = 0.0

    def add(self, val: float, ts: float) -> None:
        v = float(val)
        self.dq.append((ts, v))
        self.sum += v
        self.n += 1
        self.evict(ts)

    def evict(self, now: float) -> None:
        lim = now - self.sec
        while self.dq and self.dq[0][0] <= lim:
            _, v = self.dq.popleft()
            self.sum -= v
            self.n -= 1
        if self.n <= 0:
            self.n = 0
            self.sum = 0.0
        if now - self._rec >= AVG_REC_SEC:
            self._rec = now
            self.sum = sum(v for _, v in self.dq)
            self.n = len(self.dq)

    @property
    def avg(self) -> float | None:
        return self.sum / self.n if self.n > 0 else None


# ========================= TRADE TAPE =========================
class Tape:
    __slots__ = ("dq", "b", "bucket", "keep")

    def __init__(self, maxlen: int, bucket: float = TAPE_BUCKET,
                 keep: float = TAPE_KEEP) -> None:
        self.dq: deque[tuple[float, float, float, bool]] = deque(maxlen=maxlen)
        self.b: deque[list[float]] = deque()
        self.bucket = max(float(bucket), 1.0)
        self.keep = max(float(keep), 60.0)

    def add(self, ts: float, px: float, quote: float, is_buy: bool) -> None:
        self.dq.append((ts, px, quote, bool(is_buy)))
        bid = int(ts // self.bucket)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([float(bid), px, ts, px, ts, 1.0])
        else:
            c = self.b[-1]
            if px < c[1]:
                c[1] = px
                c[2] = ts
            if px > c[3]:
                c[3] = px
                c[4] = ts
            c[5] += 1.0
        lim = ts - self.keep
        while self.b and (self.b[0][0] + 1.0) * self.bucket <= lim:
            self.b.popleft()

    def extreme_since(self, sec: float, now: float) -> dict[str, float | int]:
        lim = now - sec
        min_px = max_px = 0.0
        min_ts = max_ts = 0.0
        count = 0
        for c in reversed(self.b):
            if (c[0] + 1.0) * self.bucket <= lim:
                break
            count += int(c[5])
            if min_px <= 0 or c[1] < min_px:
                min_px = c[1]
                min_ts = c[2]
            if max_px <= 0 or c[3] > max_px:
                max_px = c[3]
                max_ts = c[4]
        return {"min_px": min_px, "max_px": max_px,
                "min_ts": min_ts, "max_ts": max_ts, "count": count}

    def price_stats(self, sec: float, width: float, now: float) -> dict[int, list[float]]:
        out: dict[int, list[float]] = {}
        if width <= 0:
            return out
        for ts, px, q, b in reversed(self.dq):
            if ts < now - sec:
                break
            pid = int(round(px / width))
            arr = out.setdefault(pid, [0.0, 0.0, 0.0])
            if b:
                arr[0] += q
            else:
                arr[1] += q
            arr[2] += 1.0
        return out


# ========================= PRICE VOLUME PROFILE =========================
class PriceProfile:
    __slots__ = ("window", "bucket", "width", "buckets", "agg",
                 "buy", "sell", "count", "_rec")

    def __init__(self, window: float, bucket: float) -> None:
        self.window = float(window)
        self.bucket = float(bucket)
        self.width = 0.0
        self.buckets: OrderedDict[int, dict[int, list[float]]] = OrderedDict()
        self.agg: dict[int, list[float]] = {}
        self.buy = self.sell = 0.0
        self.count = 0
        self._rec = 0.0

    def set_width(self, width: float) -> None:
        if self.width <= 0 and width > 0:
            self.width = float(width)

    def add(self, ts: float, px: float, quote: float, is_buy: bool) -> None:
        if self.width <= 0 or px <= 0 or quote <= 0:
            return
        tb = int(ts // self.bucket)
        pid = int(round(px / self.width))
        bucket = self.buckets.setdefault(tb, {})
        arr = bucket.setdefault(pid, [0.0, 0.0, 0.0])
        agg = self.agg.setdefault(pid, [0.0, 0.0, 0.0])
        if is_buy:
            arr[0] += quote
            agg[0] += quote
            self.buy += quote
        else:
            arr[1] += quote
            agg[1] += quote
            self.sell += quote
        arr[2] += 1.0
        agg[2] += 1.0
        self.count += 1
        self.evict(ts)

    def reconcile(self) -> None:
        agg: dict[int, list[float]] = {}
        buy = sell = 0.0
        count = 0
        for levels in self.buckets.values():
            for pid, arr in levels.items():
                a = agg.setdefault(pid, [0.0, 0.0, 0.0])
                a[0] += arr[0]; a[1] += arr[1]; a[2] += arr[2]
                buy += arr[0]; sell += arr[1]; count += int(arr[2])
        self.agg = {p: a for p, a in agg.items()
                    if a[0] > 1e-9 or a[1] > 1e-9 or a[2] > 0}
        self.buy = max(buy, 0.0)
        self.sell = max(sell, 0.0)
        self.count = max(count, 0)

    def evict(self, now: float) -> None:
        lim = now - self.window
        while self.buckets:
            old_tb = next(iter(self.buckets))
            if (old_tb + 1) * self.bucket > lim:
                break
            levels = self.buckets.pop(old_tb)
            for pid, arr in levels.items():
                agg = self.agg.get(pid)
                if not agg:
                    continue
                self.buy -= arr[0]; self.sell -= arr[1]; self.count -= int(arr[2])
                agg[0] -= arr[0]; agg[1] -= arr[1]; agg[2] -= arr[2]
                if agg[0] <= 1e-9 and agg[1] <= 1e-9 and agg[2] <= 0:
                    self.agg.pop(pid, None)
        if self.buy <= 0:
            self.buy = 0.0
        if self.sell <= 0:
            self.sell = 0.0
        if self.count <= 0:
            self.count = 0
        if now - self._rec >= PROF_REC_SEC:
            self._rec = now
            self.reconcile()

    def profile(self) -> dict[str, float | int] | None:
        total = self.buy + self.sell
        if total <= 0 or not self.agg or self.width <= 0:
            return None
        items = sorted(self.agg.items(),
                       key=lambda kv: kv[1][0] + kv[1][1], reverse=True)
        poc_pid, poc_arr = items[0]
        poc_vol = poc_arr[0] + poc_arr[1]
        target = total * 0.70
        cum = 0.0
        selected: set[int] = set()
        for pid, arr in items:
            selected.add(pid)
            cum += arr[0] + arr[1]
            if cum >= target:
                break
        return {"total": total,
                "poc_px": poc_pid * self.width,
                "poc_vol": poc_vol,
                "vah_px": max(selected) * self.width,
                "val_px": min(selected) * self.width,
                "levels": len(self.agg)}


# ========================= DOM =========================
class DOM:
    __slots__ = ("bids", "asks", "bid_vol", "ask_vol", "best_bid", "best_ask",
                 "has_book", "last_book", "book_msgs")

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.bids: list[tuple[float, float]] = []
        self.asks: list[tuple[float, float]] = []
        self.bid_vol = self.ask_vol = 0.0
        self.best_bid = self.best_ask = 0.0
        self.has_book = False
        self.last_book = 0.0
        self.book_msgs = 0

    def set(self, bids, asks, now: float, levels: int) -> None:
        cb: list[tuple[float, float]] = []
        ca: list[tuple[float, float]] = []
        for p, q in bids:
            try:
                fp, fq = float(p), float(q)
            except (TypeError, ValueError):
                continue
            if fp > 0 and fq > 0:
                cb.append((fp, fq))
        for p, q in asks:
            try:
                fp, fq = float(p), float(q)
            except (TypeError, ValueError):
                continue
            if fp > 0 and fq > 0:
                ca.append((fp, fq))
        if not cb or not ca:
            return
        cb.sort(key=lambda x: x[0], reverse=True)
        ca.sort(key=lambda x: x[0])
        self.bids = cb[:levels]
        self.asks = ca[:levels]
        self.bid_vol = sum(p * q for p, q in self.bids)
        self.ask_vol = sum(p * q for p, q in self.asks)
        self.best_bid = self.bids[0][0]
        self.best_ask = self.asks[0][0]
        self.has_book = True
        self.last_book = now
        self.book_msgs += 1

    @property
    def obi_now(self) -> float:
        t = self.bid_vol + self.ask_vol
        return (self.bid_vol - self.ask_vol) / t if t > 0 else 0.0

    @property
    def spread_bps(self) -> float:
        if not self.has_book or self.best_bid <= 0:
            return float("inf")
        mid = (self.best_ask + self.best_bid) / 2.0
        return (self.best_ask - self.best_bid) / mid * 10000.0


# ========================= VENUE STATE =========================
class VenueState:
    def __init__(self, sym: str, base: str, venue: str, tick: float) -> None:
        self.sym = sym
        self.base = base
        self.venue = venue
        self.tick = max(float(tick or 0.0), 1e-8)
        self.win: dict[str, Window] = {
            k: Window(v, BUCKET if v < 3600 else LONG_BUCKET)
            for k, v in WINDOWS.items()
        }
        self.obi: dict[str, AvgWindow] = {
            "1m": AvgWindow(60.0), "5m": AvgWindow(300.0), "15m": AvgWindow(900.0),
        }
        self.tape = Tape(TAPE_MAX)
        self.prof: dict[str, PriceProfile] = {
            k: PriceProfile(v, PROF_BUCKET_SEC) for k, v in PROFILE_WINDOWS.items()
        }
        self.dom = DOM()
        self.bucket_width = 0.0
        self.last_px = 0.0
        self.last_trade = 0.0
        self.trade_msgs = 0

    def ensure_width(self, px: float) -> None:
        if self.bucket_width <= 0 and px > 0:
            self.bucket_width = max(self.tick * 20.0, px * 0.0005, 1e-8)
            for p in self.prof.values():
                p.set_width(self.bucket_width)

    def add_trade(self, px: float, quote: float, is_buy: bool, ts: float) -> None:
        if px <= 0 or quote <= 0:
            return
        self.ensure_width(px)
        buy = quote if is_buy else 0.0
        sell = 0.0 if is_buy else quote
        for w in self.win.values():
            w.add(buy, sell, ts, px)
        self.tape.add(ts, px, quote, is_buy)
        for p in self.prof.values():
            p.add(ts, px, quote, is_buy)
        self.last_px = px
        self.last_trade = ts
        self.trade_msgs += 1

    def set_book(self, bids, asks, now: float) -> None:
        self.dom.set(bids, asks, now, DEPTH_LEVELS)
        obi = self.dom.obi_now
        for aw in self.obi.values():
            aw.add(obi, now)

    def evict(self, now: float) -> None:
        for w in self.win.values():
            w.evict(now)
        for aw in self.obi.values():
            aw.evict(now)
        for p in self.prof.values():
            p.evict(now)


# ========================= RAW OI =========================
class OIBook:
    def __init__(self) -> None:
        self.now: dict[str, dict[str, float]] = {}
        self.hist: dict[str, deque] = {}

    def push(self, base, oi, oracle, mark, funding, day_vol, premium, now) -> None:
        h = self.hist.setdefault(base, deque(maxlen=260))
        h.append((now, oi))
        self.now[base] = {"oi": oi, "oracle": oracle, "mark": mark,
                          "funding": funding, "day_vol": day_vol,
                          "premium": premium, "ts": now}

    def ref(self, base: str, secs: float) -> float | None:
        h = self.hist.get(base)
        if not h or len(h) < 2:
            return None
        target = h[-1][0] - secs
        best = None
        for ts, oi in h:
            if ts <= target:
                best = oi
            else:
                break
        return best if (best is not None and best > 0) else None

    def change_pct(self, base: str, secs: float) -> float | None:
        r = self.ref(base, secs)
        d = self.now.get(base)
        if r is None or not d:
            return None
        return (d["oi"] - r) / r * 100.0

    def lines(self, base: str) -> list[str]:
        d = self.now.get(base)
        if not d:
            return ["OI (RAW): waiting for first exchange poll"]
        oi, oracle = d["oi"], d["oracle"]
        out = [f"OI (RAW): {oi:,.4f} {base} | {usd(oi*oracle)} notional "
               f"(oracle {oracle:.8g})"]
        for secs, label in ((900, "15m"), (3600, "1h")):
            r = self.ref(base, secs)
            if r is None:
                out.append(f"OI change {label}: building history")
            else:
                out.append(f"OI change {label}: {oi-r:+,.4f} {base} "
                           f"({(oi-r)/r*100:+.2f}%) | {money((oi-r)*oracle)}")
        f = d["funding"]
        out.append(f"Funding (RAW hourly): {f*100:+.5f}% | "
                   f"annualised {f*24*365*100:+.2f}%")
        out.append(f"Mark {d['mark']:.8g} | Oracle {oracle:.8g} | "
                   f"Premium {d['premium']*100:+.4f}%")
        out.append(f"24h notional volume (exchange): {usd(d['day_vol'])} | "
                   f"snapshot age {time.time()-d['ts']:.0f}s")
        return out


# ========================= STRUCTURE (SMC + EMA25) =========================
def ema_series(closes: list[float], period: int) -> list[float]:
    if not closes:
        return []
    k = 2.0 / (period + 1.0)
    out = [closes[0]]
    for c in closes[1:]:
        out.append(c * k + out[-1] * (1.0 - k))
    return out


class SwingLayer:
    __slots__ = ("k", "dir", "ext", "ext_ts", "highs", "lows",
                 "trend", "events", "rejected")

    def __init__(self, k: float) -> None:
        self.k = float(k)
        self.dir = 0
        self.ext = 0.0
        self.ext_ts = 0.0
        self.highs: list[dict] = []
        self.lows: list[dict] = []
        self.trend: str | None = None
        self.events: list[dict] = []
        self.rejected = 0

    def update(self, close: float, ts: float, atr: float) -> dict | None:
        thr = self.k * atr
        if thr <= 0:
            return None
        if self.dir == 0:
            self.dir = 1
            self.ext, self.ext_ts = close, ts
            return None
        tol = 0.35 * atr
        new = None
        if self.dir == 1:
            if close > self.ext:
                self.ext, self.ext_ts = close, ts
            elif self.ext - close >= thr:
                prev = self.highs[-1]["price"] if self.highs else None
                sig = True if prev is None else (self.ext - prev > tol)
                sw = {"price": self.ext, "ts": self.ext_ts,
                      "significant": sig, "cvd": None, "atr": atr}
                self.highs.append(sw)
                new = dict(sw, kind="high")
                self.dir = -1
                self.ext, self.ext_ts = close, ts
        else:
            if close < self.ext:
                self.ext, self.ext_ts = close, ts
            elif close - self.ext >= thr:
                prev = self.lows[-1]["price"] if self.lows else None
                sig = True if prev is None else (prev - self.ext > tol)
                sw = {"price": self.ext, "ts": self.ext_ts,
                      "significant": sig, "cvd": None, "atr": atr}
                self.lows.append(sw)
                new = dict(sw, kind="low")
                self.dir = 1
                self.ext, self.ext_ts = close, ts
        return new

    def check_break(self, close, prev, ts, body, avg_body) -> dict | None:
        disp_ok = avg_body > 0 and body >= 0.8 * avg_body
        ratio = body / avg_body if avg_body > 0 else 0.0
        if self.highs:
            h = self.highs[-1]
            if close > h["price"] and prev <= h["price"]:
                if disp_ok and h["significant"]:
                    if self.trend != "bullish":
                        ev = {"type": "bullish", "level": h["price"],
                              "close": close, "ts": ts, "disp": ratio}
                        self.events.append(ev)
                        self.trend = "bullish"
                        return ev
                else:
                    self.rejected += 1
        if self.lows:
            lo = self.lows[-1]
            if close < lo["price"] and prev >= lo["price"]:
                if disp_ok and lo["significant"]:
                    if self.trend != "bearish":
                        ev = {"type": "bearish", "level": lo["price"],
                              "close": close, "ts": ts, "disp": ratio}
                        self.events.append(ev)
                        self.trend = "bearish"
                        return ev
                else:
                    self.rejected += 1
        return None


def compute_structure(candles: list[list[float]]) -> dict[str, Any]:
    atr = avg_body = cum = 0.0
    prev_close: float | None = None
    internal = SwingLayer(1.0)
    swing = SwingLayer(2.5)
    bar_cvd: dict[float, float] = {}
    closes: list[float] = []

    for r in candles:
        ts = float(r[0]) / 1000.0
        o, h, l, c = float(r[1]), float(r[2]), float(r[3]), float(r[4])
        qv = float(r[6]) if len(r) > 6 else 0.0
        tb = float(r[7]) if len(r) > 7 else qv / 2.0
        tr = h - l if prev_close is None else max(h - l, abs(h - prev_close),
                                                   abs(l - prev_close))
        atr = tr if atr <= 0 else (1 - 0.10) * atr + 0.10 * tr
        body = abs(c - o)
        avg_body = body if avg_body <= 0 else (1 - 0.10) * avg_body + 0.10 * body
        pc = c if prev_close is None else prev_close
        cum += 2.0 * tb - qv
        bar_cvd[ts] = cum
        closes.append(c)
        for layer in (internal, swing):
            sw = layer.update(c, ts, atr)
            if sw is not None:
                cv = bar_cvd.get(sw["ts"])
                if sw["kind"] == "high":
                    layer.highs[-1]["cvd"] = cv
                else:
                    layer.lows[-1]["cvd"] = cv
            layer.check_break(c, pc, ts, body, avg_body)
        prev_close = c

    hh = swing.highs[-2:]
    ll = swing.lows[-2:]

    def pair_tol(a, b):
        vals = [float(x.get("atr") or 0.0) for x in (a, b)]
        vals = [v for v in vals if v > 0]
        base = sum(vals) / len(vals) if vals else atr
        return 0.35 * base

    eq_h = len(hh) == 2 and abs(hh[0]["price"] - hh[1]["price"]) <= pair_tol(hh[0], hh[1])
    eq_l = len(ll) == 2 and abs(ll[0]["price"] - ll[1]["price"]) <= pair_tol(ll[0], ll[1])
    regime = ("RANGE" if (eq_h and eq_l)
              else "RANGE_FORMING" if (eq_h or eq_l)
              else "TRENDING")

    def divergence(layer):
        for arr, pivot in ((layer.lows, "low"), (layer.highs, "high")):
            if len(arr) < 2:
                continue
            a, b = arr[-2], arr[-1]
            if a.get("cvd") is None or b.get("cvd") is None:
                continue
            p1, p2, v1, v2 = a["price"], b["price"], a["cvd"], b["cvd"]
            if pivot == "low":
                if p2 < p1 and v2 > v1:
                    return "BULLISH regular (price LL, CVD HL)"
                if p2 > p1 and v2 < v1:
                    return "BULLISH hidden (price HL, CVD LL)"
            else:
                if p2 > p1 and v2 < v1:
                    return "BEARISH regular (price HH, CVD LH)"
                if p2 < p1 and v2 > v1:
                    return "BEARISH hidden (price LH, CVD HH)"
        return None

    es = ema_series(closes, 25)
    ema_val = es[-1] if es else None
    ema_prev = es[-4] if len(es) >= 4 else (es[0] if es else None)
    last_close = closes[-1] if closes else 0.0
    if ema_val is None or len(closes) < 25:
        ema_trend, ema_dist, ema_slope = "warming", 0.0, 0.0
    else:
        ema_trend = ("bullish" if last_close > ema_val
                     else "bearish" if last_close < ema_val else "flat")
        ema_dist = (last_close - ema_val) / ema_val * 100.0 if ema_val > 0 else 0.0
        ema_slope = ((ema_val - ema_prev) / ema_prev * 100.0
                     if ema_prev and ema_prev > 0 else 0.0)

    return {
        "atr": atr, "avg_body": avg_body,
        "internal_trend": internal.trend, "swing_trend": swing.trend,
        "internal_event": internal.events[-1] if internal.events else None,
        "swing_event": swing.events[-1] if swing.events else None,
        "regime": regime,
        "box_high": max(x["price"] for x in hh) if hh else 0.0,
        "box_low": min(x["price"] for x in ll) if ll else 0.0,
        "divergence": divergence(swing),
        "rejected": internal.rejected + swing.rejected,
        "bars": len(candles),
        "ema": ema_val, "ema_trend": ema_trend,
        "ema_dist": ema_dist, "ema_slope": ema_slope,
        "close": last_close,
        "swing_highs": [dict(x) for x in swing.highs[-20:]],
        "swing_lows": [dict(x) for x in swing.lows[-20:]],
    }


# ========================= ENGINE =========================
class Engine:
    def __init__(self) -> None:
        self.ntfy = Ntfy()
        self.oi = OIBook()
        self.stop = asyncio.Event()
        self.spot: dict[str, VenueState] = {}
        self.base_of: dict[str, str] = {}
        self.tick_of: dict[str, float] = {}
        self.struct: dict[str, dict[str, dict]] = {}
        self.struct_levels: dict[str, dict[str, list[dict]]] = {}
        self._sem = asyncio.Semaphore(5)
        self._busy: dict[str, bool] = {}
        self._sess: aiohttp.ClientSession | None = None
        self._bg: set[asyncio.Task] = set()
        self.connected = False
        self.stream_start = time.time()
        self.blocks: dict[str, int] = {}
        self.day = utc_day()
        self.alerts_today = 0
        self.signals = 0
        self.msg_count = 0
        self.eval_cycles = 0
        self.eval_errors = 0
        self._last_diag = 0.0
        self._seen_events: dict[tuple, float] = {}
        self._struct_cd: dict[tuple, float] = {}

    # -------- plumbing --------
    def spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)

    def request_stop(self, why: str) -> None:
        if not self.stop.is_set():
            log.info("[ENGINE] stop requested (%s)", why)
            self.stop.set()

    async def sleep_or_stop(self, s: float) -> bool:
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=max(s, 0.0))
            return True
        except asyncio.TimeoutError:
            return False

    def count(self, k: str) -> None:
        self.blocks[k] = self.blocks.get(k, 0) + 1

    def sess(self) -> aiohttp.ClientSession:
        if self._sess is None or self._sess.closed:
            self._sess = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=45))
        return self._sess

    def save_state(self) -> None:
        try:
            d = {"saved_at": time.time(), "day": self.day,
                 "alerts_today": self.alerts_today}
            tmp = STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, separators=(",", ":"))
            os.replace(tmp, STATE_FILE)
        except Exception as exc:
            log.warning("[STATE] save failed: %s", exc)

    def load_state(self) -> None:
        if not os.path.exists(STATE_FILE):
            return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            if utc_day() == str(d.get("day", "")):
                self.alerts_today = int(d.get("alerts_today", 0))
                self.day = str(d.get("day"))
        except Exception as exc:
            log.warning("[STATE] load failed: %s", exc)

    # -------- universe --------
    @staticmethod
    def excluded(base: str, trading_bases: set[str]) -> bool:
        stables = {"USDC", "BUSD", "TUSD", "FDUSD", "DAI", "EUR", "GBP",
                   "AEUR", "EURI", "USDP", "USDE", "USDS", "USDG", "USD1",
                   "PYUSD", "RLUSD", "BFUSD", "XUSD", "TRY", "UST", "USTC",
                   "USDD", "FRAX", "LUSD", "GUSD", "CRVUSD", "GHO", "USDJ",
                   "USDB", "RWUSD", "U"}
        if not base or not base.isascii() or base[0].isdigit():
            return True
        if base in stables or base.startswith("USD"):
            return True
        if base.endswith("USD") and len(base) > 3:
            return True
        for suf in ("UP", "DOWN", "BULL", "BEAR"):
            if base.endswith(suf) and base[:-len(suf)] in trading_bases:
                return True
        return False

    async def select_symbols(self) -> list[str]:
        s = self.sess()
        tickers, info = await asyncio.gather(
            get_json(s, REST + "/api/v3/ticker/24hr"),
            get_json(s, REST + "/api/v3/exchangeInfo"),
        )
        rows = [x for x in info.get("symbols", []) if x.get("status") == "TRADING"]
        trading = {str(x["symbol"]) for x in rows}
        bases = {str(x.get("baseAsset", "")) for x in rows}
        self.tick_of = {}
        for x in rows:
            sym = str(x.get("symbol", ""))
            if not sym.endswith("USDT"):
                continue
            tick = 0.0
            for filt in x.get("filters", []):
                if filt.get("filterType") == "PRICE_FILTER":
                    try:
                        tick = float(filt.get("tickSize", "0") or 0)
                    except (TypeError, ValueError):
                        tick = 0.0
                    break
            if tick > 0:
                self.tick_of[sym] = tick
        cand: list[tuple[str, float]] = []
        for t in tickers:
            sym = str(t.get("symbol", ""))
            if not sym.endswith("USDT") or sym not in trading:
                continue
            base = sym[:-4]
            if self.excluded(base, bases):
                continue
            try:
                qv = float(t["quoteVolume"])
                cnt = int(t["count"])
                chg = abs(float(t["priceChangePercent"]))
            except (KeyError, ValueError, TypeError):
                continue
            if qv < 3_000_000 or cnt < 3000 or chg > 35:
                continue
            cand.append((sym, qv))
        cand.sort(key=lambda x: x[1], reverse=True)
        picked = [sym for sym, _ in cand[:MAX_SYMBOLS]]
        for sym in picked:
            self.base_of[sym] = sym[:-4]
        log.info("[UNIVERSE] %d symbols", len(picked))
        log.info("[UNIVERSE] %s", ",".join(picked))
        return picked

    # -------- Hyperliquid OI --------
    async def hl_meta(self) -> None:
        try:
            data = await post_json(self.sess(), HL_REST,
                                   {"type": "metaAndAssetCtxs"}, 3)
        except Exception as exc:
            log.warning("[HL] metaAndAssetCtxs failed: %s", exc)
            return
        if not isinstance(data, list) or len(data) < 2:
            return
        uni = data[0].get("universe", [])
        ctxs = data[1]
        now = time.time()
        for i, u in enumerate(uni):
            if i >= len(ctxs):
                break
            name = str(u.get("name", ""))
            if not name or u.get("isDelisted"):
                continue
            c = ctxs[i]
            if not isinstance(c, dict):
                continue
            try:
                oi = float(c.get("openInterest", "0") or 0)
                oracle = float(c.get("oraclePx", "0") or 0)
                mark = float(c.get("markPx", "0") or 0)
                fund = float(c.get("funding", "0") or 0)
                dv = float(c.get("dayNtlVlm", "0") or 0)
                prem = float(c.get("premium") or 0)
            except (TypeError, ValueError):
                continue
            if oracle <= 0:
                continue
            self.oi.push(name, oi, oracle, mark, fund, dv, prem, now)
        log.info("[HL] RAW OI snapshots stored %d", len(self.oi.now))

    async def oi_loop(self) -> None:
        while not self.stop.is_set():
            await self.hl_meta()
            if await self.sleep_or_stop(OI_POLL_SEC):
                return

    # -------- structure fetch --------
    def st(self, sym: str, frame: str) -> dict:
        return self.struct.setdefault(sym, {}).setdefault(
            frame, {"candles": [], "res": None, "due": 0.0})

    async def fetch_klines(self, sym: str, frame: str) -> bool:
        sec, bars = STRUCT_FRAMES[frame]
        s = self.st(sym, frame)
        candles = s["candles"]
        now_ms = int(time.time() * 1000)
        start = (int(candles[-1][0]) + sec * 1000) if candles \
            else now_ms - bars * sec * 1000
        rows: list[Any] = []
        for _ in range(4):
            url = (f"{REST}/api/v3/klines?symbol={sym}&interval={frame}"
                   f"&startTime={start}&limit=1000")
            data = await get_json(self.sess(), url, 3)
            if not isinstance(data, list) or not data:
                break
            rows.extend(data)
            if len(data) < 1000:
                break
            start = int(data[-1][0]) + sec * 1000
        added = False
        for r in rows:
            try:
                if int(r[6]) >= now_ms:
                    continue
                ts = int(r[0])
                if candles and ts <= int(candles[-1][0]):
                    continue
                candles.append([ts, float(r[1]), float(r[2]), float(r[3]),
                                float(r[4]), float(r[5]), float(r[7]),
                                float(r[10])])
                added = True
            except (ValueError, IndexError, TypeError):
                continue
        cutoff = now_ms - bars * sec * 1000
        while candles and int(candles[0][0]) < cutoff:
            candles.pop(0)
        return added

    def merge_levels(self, sym: str, res: dict) -> None:
        lv = self.struct_levels.setdefault(sym, {"highs": [], "lows": []})
        for k, src in (("highs", "swing_highs"), ("lows", "swing_lows")):
            merged = {(round(float(x["price"]), 10), int(x["ts"])): x
                      for x in lv[k] + res.get(src, [])}
            lv[k] = sorted(merged.values(), key=lambda x: x["ts"])[-60:]

    async def refresh_struct(self, sym: str) -> None:
        try:
            async with self._sem:
                for frame in STRUCT_FRAMES:
                    s = self.st(sym, frame)
                    if time.time() < s["due"]:
                        continue
                    try:
                        prev_last = s["candles"][-1][0] if s["candles"] else None
                        added = await self.fetch_klines(sym, frame)
                        if not s["candles"]:
                            s["due"] = time.time() + 60
                            continue
                        if prev_last is not None and not added:
                            s["due"] = (int(s["candles"][-1][0]) / 1000.0
                                        + STRUCT_FRAMES[frame][0] + 5)
                            continue
                        res = await asyncio.to_thread(compute_structure, s["candles"])
                        s["res"] = res
                        s["due"] = (int(s["candles"][-1][0]) / 1000.0
                                    + STRUCT_FRAMES[frame][0] + 5)
                        self.merge_levels(sym, res)
                        sec = STRUCT_FRAMES[frame][0]
                        now = time.time()
                        for layer, key in (("internal", "internal_event"),
                                           ("swing", "swing_event")):
                            ev = res.get(key)
                            if not ev:
                                continue
                            seen_key = (sym, frame, layer)
                            if self._seen_events.get(seen_key) == ev["ts"]:
                                continue
                            self._seen_events[seen_key] = ev["ts"]
                            age = now - ev["ts"]
                            if age <= 2 * sec:
                                self.spawn(self.emit_struct_alert(
                                    sym, frame, layer, ev, res))
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        s["due"] = time.time() + 90
                        log.debug("[SMC] %s %s: %s", sym, frame, exc)
                    await asyncio.sleep(0.04)
        finally:
            self._busy[sym] = False

    # -------- bootstrap --------
    async def bootstrap_spot(self) -> None:
        limit = max(1, min(BOOT_MIN, 1000))
        now = time.time()
        ok = 0
        sem = asyncio.Semaphore(5)

        async def one(v: VenueState) -> None:
            nonlocal ok
            async with sem:
                try:
                    rows = await get_json(
                        self.sess(),
                        f"{REST}/api/v3/klines?symbol={v.sym}&interval=1m&limit={limit}",
                        2)
                except Exception as exc:
                    log.debug("[BOOT] %s: %s", v.sym, exc)
                    return
                if not isinstance(rows, list) or not rows:
                    return
                for r in rows:
                    try:
                        ts = (int(r[0]) + 60000) / 1000.0
                        if ts > now:
                            continue
                        q = float(r[7])
                        tb = float(r[10])
                        px = float(r[4])
                        for w in v.win.values():
                            if ts >= now - w.sec:
                                w.add(tb, max(q - tb, 0.0), ts, px, True)
                    except (ValueError, IndexError, TypeError):
                        continue
                try:
                    v.last_px = float(rows[-1][4])
                except (ValueError, IndexError, TypeError):
                    pass
                ok += 1

        await asyncio.gather(*(one(v) for v in self.spot.values()))
        for v in self.spot.values():
            v.win["1m"].evict(now)
            v.win["5m"].evict(now)
        log.info("[BOOT] spot bootstrap %d/%d symbols", ok, len(self.spot))

    # -------- spot WS --------
    async def spot_ws(self, symbols: list[str]) -> None:
        streams = "/".join(
            f"{s.lower()}@aggTrade/{s.lower()}@depth{DEPTH_LEVELS}@{DEPTH_MS}ms"
            for s in symbols)
        url = WS + "?streams=" + streams
        fails = 0
        while not self.stop.is_set():
            got = False
            try:
                log.info("[SPOT] connecting (%d symbols)", len(symbols))
                async with websockets.connect(
                        url, **ws_opts(ping_interval=20, ping_timeout=20,
                                       max_size=None, close_timeout=5,
                                       open_timeout=25)) as ws:
                    if not self.connected:
                        self.stream_start = time.time()
                    while not self.stop.is_set():
                        raw = await asyncio.wait_for(ws.recv(), timeout=45)
                        if not got:
                            got, fails, self.connected = True, 0, True
                            log.info("[SPOT] WebSocket live")
                        try:
                            self.on_spot(raw)
                        except Exception as exc:
                            log.debug("[SPOT] bad message: %s", exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("[SPOT] ws: %s: %s", type(exc).__name__, exc)
            self.connected = False
            if self.stop.is_set():
                break
            delay = 1.0 if got else min(2.0 ** fails, 60.0)
            if not got:
                fails += 1
            if await self.sleep_or_stop(delay):
                break

    def on_spot(self, raw: Any) -> None:
        m = json.loads(raw)
        stream = str(m.get("stream", ""))
        d = m.get("data", {})
        sym = stream.split("@", 1)[0].upper()
        v = self.spot.get(sym)
        if v is None:
            return
        now = time.time()
        self.msg_count += 1
        if "@aggTrade" in stream:
            try:
                px = float(d["p"])
                base_qty = float(d["q"])
            except (KeyError, TypeError, ValueError):
                return
            quote = px * base_qty
            if px <= 0 or quote <= 0:
                return
            is_buy = not bool(d.get("m", False))
            ts = parse_exchange_ts(float(d.get("T") or 0), now)
            v.add_trade(px, quote, is_buy, ts)
        elif "@depth" in stream:
            v.set_book(d.get("bids", []), d.get("asks", []), now)

    # -------- order-flow checks (UNCHANGED LOGIC) --------
    @staticmethod
    def _stacked_count(pids: list[int]) -> int:
        p = sorted(set(pids))
        best = cur = 0
        prev = None
        for x in p:
            if prev is not None and x == prev + 1:
                cur += 1
            else:
                cur = 1
            best = max(best, cur)
            prev = x
        return best

    def footprint_ok(self, v, side, wref, th, now) -> tuple[bool, dict]:
        if v.bucket_width <= 0:
            return False, {}
        stats = v.tape.price_stats(60.0, v.bucket_width, now)
        if not stats:
            return False, {}
        min_vol = max(float(th["foot_min_vol"]), float(wref.vol) * 0.006)
        ratio = float(th["foot_ratio"])
        floor = max(min_vol * 0.10, 1.0)
        imb_pids: list[int] = []
        top: list[dict] = []
        strongest = 0.0
        if side == "BUY":
            for pid, arr in stats.items():
                buy = arr[0]
                prev_arr = stats.get(pid - 1)
                prev_sell = max(prev_arr[1] if prev_arr else 0.0, floor)
                if buy >= min_vol and buy >= ratio * prev_sell:
                    r = buy / prev_sell
                    imb_pids.append(pid)
                    strongest = max(strongest, r)
                    top.append({"px": pid * v.bucket_width, "buy": buy,
                                "against": prev_sell, "ratio": r})
        else:
            for pid, arr in stats.items():
                sell = arr[1]
                next_arr = stats.get(pid + 1)
                next_buy = max(next_arr[0] if next_arr else 0.0, floor)
                if sell >= min_vol and sell >= ratio * next_buy:
                    r = sell / next_buy
                    imb_pids.append(pid)
                    strongest = max(strongest, r)
                    top.append({"px": pid * v.bucket_width, "sell": sell,
                                "against": next_buy, "ratio": r})
        stacked = self._stacked_count(imb_pids)
        top.sort(key=lambda x: x.get("ratio", 0.0), reverse=True)
        info = {"stacked": stacked, "strongest": strongest,
                "top": top[:3], "levels": len(stats)}
        ok = stacked >= int(th["foot_stacked"]) or strongest >= ratio * 1.75
        return ok, info

    def absorption_ok(self, v, side, wref, th) -> tuple[bool, dict]:
        if wref.vol < float(th["absorb_min_vol"]):
            return False, {}
        sgn = 1.0 if side == "BUY" else -1.0
        move = wref.move(v.last_px) * sgn
        obi = v.dom.obi_now * sgn
        if side == "BUY":
            share = wref.sell / wref.vol if wref.vol > 0 else 0.0
            ok = (share >= float(th["absorb_share"])
                  and move >= -float(th["absorb_move_max"])
                  and obi >= float(th["absorb_obi"]))
            info = {"type": "bullish absorption", "sell_share": share * 100.0,
                    "move_pct": move, "obi": obi}
        else:
            share = wref.buy / wref.vol if wref.vol > 0 else 0.0
            ok = (share >= float(th["absorb_share"])
                  and move <= float(th["absorb_move_max"])
                  and obi <= -float(th["absorb_obi"]))
            info = {"type": "bearish absorption", "buy_share": share * 100.0,
                    "move_pct": move, "obi": obi}
        return ok, info

    def sweep_ok(self, sym, v, side, th, now) -> tuple[bool, dict]:
        levels = self.struct_levels.get(sym, {})
        arr = levels.get("lows" if side == "BUY" else "highs", [])
        if not arr:
            return False, {}
        look = float(th["sweep_look"])
        ext = v.tape.extreme_since(look, now)
        if not ext or ext.get("count", 0) <= 0:
            return False, {}
        tol = float(th["sweep_tol"])
        rec = float(th["reclaim_tol"])
        if side == "BUY":
            min_px = float(ext.get("min_px", 0.0))
            min_ts = float(ext.get("min_ts", 0.0))
            if min_px <= 0 or min_ts <= 0 or now - min_ts > look:
                return False, {}
            for lev in reversed(arr):
                price = float(lev.get("price", 0.0))
                lts = float(lev.get("ts", 0.0))
                if price <= 0 or now - lts > 86400:
                    continue
                if min_px < price * (1.0 - tol) and v.last_px > price * (1.0 + rec):
                    return True, {"type": "bullish liquidity sweep",
                                  "level": price, "level_ts": lts,
                                  "extreme": min_px, "extreme_ts": min_ts,
                                  "reclaim": v.last_px}
        else:
            max_px = float(ext.get("max_px", 0.0))
            max_ts = float(ext.get("max_ts", 0.0))
            if max_px <= 0 or max_ts <= 0 or now - max_ts > look:
                return False, {}
            for lev in reversed(arr):
                price = float(lev.get("price", 0.0))
                lts = float(lev.get("ts", 0.0))
                if price <= 0 or now - lts > 86400:
                    continue
                if max_px > price * (1.0 + tol) and v.last_px < price * (1.0 - rec):
                    return True, {"type": "bearish liquidity sweep",
                                  "level": price, "level_ts": lts,
                                  "extreme": max_px, "extreme_ts": max_ts,
                                  "reclaim": v.last_px}
        return False, {}

    def volume_profile_ok(self, v, side, th) -> tuple[bool, dict]:
        prof = v.prof.get("1h")
        if prof is None:
            return False, {}
        p = prof.profile()
        if not p:
            return False, {}
        px = v.last_px
        tol = float(th["vp_tol"])
        poc = float(p.get("poc_px", 0.0))
        vah = float(p.get("vah_px", 0.0))
        val = float(p.get("val_px", 0.0))
        if px <= 0:
            return False, {}
        near_poc = poc > 0 and abs(px - poc) <= poc * tol
        near_val = val > 0 and abs(px - val) <= val * tol
        near_vah = vah > 0 and abs(px - vah) <= vah * tol
        if side == "BUY":
            ok = near_val or near_poc
            loc = "VAL/POC support" if ok else "inside/above value"
        else:
            ok = near_vah or near_poc
            loc = "VAH/POC resistance" if ok else "inside/below value"
        return ok, {"location": loc, "poc": poc, "vah": vah, "val": val,
                    "total_vol": float(p.get("total", 0.0)),
                    "levels": int(p.get("levels", 0))}

    # -------- formatting helpers --------
    @staticmethod
    def dom_lines(dom: DOM) -> list[str]:
        out = ["DOM ladder (RAW top 5):"]
        for p, q in dom.bids[:5]:
            out.append(f"BID {p:.8g} x {q:.8g} | notional {usd(p*q)}")
        for p, q in dom.asks[:5]:
            out.append(f"ASK {p:.8g} x {q:.8g} | notional {usd(p*q)}")
        out.append(f"OBI now: {dom.obi_now:+.4f} | spread {dom.spread_bps:.2f} bps | "
                   f"bid notional {usd(dom.bid_vol)} | ask notional {usd(dom.ask_vol)}")
        return out

    @staticmethod
    def window_lines(tag: str, w: Window, px: float, now: float) -> list[str]:
        return [
            f"{tag} fill {w.fill(now)*100:.0f}% | vol {usd(w.vol)} | trades {w.count}",
            f"{tag} CVD {w.cvd:+.2f}% | NET {money(w.net)} | move {w.move(px):+.2f}% | "
            f"VWAP dist {w.vwap_dist(px):+.2f}%",
            f"{tag} size: whale {money(w.whale_net)} | mid {money(w.mid_net)} | "
            f"retail {money(w.retail_net)} | avg trade {usd(w.avg_trade)}",
        ]

    # -------- STRUCTURE ALERT --------
    async def emit_struct_alert(self, sym: str, frame: str, layer: str,
                                ev: dict, res: dict) -> None:
        now = time.time()
        v = self.spot.get(sym)
        if v is None:
            return
        cd_key = (sym, frame)
        if now - self._struct_cd.get(cd_key, 0.0) < STRUCT_GAP_MIN * 60:
            self.count("struct_cooldown")
            return
        if self.alerts_today >= MAX_ALERTS_DAY:
            self.count("day_cap")
            return
        self._struct_cd[cd_key] = now

        side = "BUY" if ev["type"] == "bullish" else "SELL"
        label = "CHoCH" if layer == "internal" else "BOS"
        wins = CHOC_FLOW[frame]
        primary = v.win.get(wins[-1])
        base = self.base_of.get(sym, sym)
        sess_names = active_sessions(now)

        lines = [
            f"Symbol: {sym}",
            f"Structure: {FRAME_LABEL[frame]} {label} ({layer}) {ev['type'].upper()}",
            f"Direction: {side}",
            f"Price: {v.last_px:.8g}",
            f"Level broken: {ev['level']:.8g}",
            f"Displacement: {ev.get('disp', 0.0):.2f}x avg body",
            f"Session: {', '.join(sess_names) if sess_names else 'Off-hours'} "
            f"(UTC hour {datetime.fromtimestamp(now, timezone.utc).hour:02d}:00)",
            f"Flow source for this frame: {' + '.join(wins)}",
        ]

        lines.append("--- MARKET STRUCTURE (SMC + EMA25) ---")
        lines.append(f"Regime: {res.get('regime', 'n/a')}")
        lines.append(f"Internal trend: {res.get('internal_trend')} | "
                     f"Swing trend: {res.get('swing_trend')}")
        lines.append(f"EMA25: price {'above' if res.get('ema_trend') == 'bullish' else 'below'} "
                     f"({res.get('ema_dist', 0.0):+.2f}%) | slope {res.get('ema_slope', 0.0):+.3f}% "
                     f"-> {res.get('ema_trend')}")
        lines.append(f"Divergence: {res.get('divergence') or 'none'}")
        lines.append(f"Range box: high {res.get('box_high', 0.0):.8g} | "
                     f"low {res.get('box_low', 0.0):.8g}")
        lines.append(f"Bars analysed: {res.get('bars', 0)} | ATR {res.get('atr', 0.0):.8g}")

        lines.append(f"--- ORDER FLOW ({' + '.join(wins)}) ---")
        tot_net = tot_vol = tot_whale = tot_mid = tot_retail = 0.0
        for wname in wins:
            w = v.win.get(wname)
            if w is None:
                continue
            lines += self.window_lines(wname, w, v.last_px, now)
            lines.append(f"{wname} source: {w.source(side)}")
            tot_net += w.net
            tot_vol += w.vol
            tot_whale += w.whale_net
            tot_mid += w.mid_net
            tot_retail += w.retail_net
        if len(wins) > 1 and tot_vol > 0:
            ccvd = tot_net / tot_vol * 100.0
            cons = "BUY" if tot_net > 0 else "SELL"
            lines.append("--- COMBINED FLOW (merged windows) ---")
            lines.append(f"Combined NET {money(tot_net)} | VOL {usd(tot_vol)} | "
                         f"CVD {ccvd:+.2f}% | consensus {cons}")
            lines.append(f"Combined size: whale {money(tot_whale)} | mid {money(tot_mid)} | "
                         f"retail {money(tot_retail)}")
            aligned = (cons == side)
            lines.append(f"Flow aligned with {label} direction: {'YES' if aligned else 'NO (watch)'}")

        foot_ok, foot_info = self.footprint_ok(v, side, primary, TH, now)
        if foot_ok:
            lines.append("--- FOOTPRINT IMBALANCE (RAW TRADE BUCKETS) ---")
            lines.append(f"Stacked: {foot_info.get('stacked', 0)} | strongest ratio: "
                         f"{foot_info.get('strongest', 0.0):.2f}x | levels: {foot_info.get('levels', 0)}")
            for item in foot_info.get("top", [])[:3]:
                if side == "BUY":
                    lines.append(f"BUY imbalance px {item.get('px', 0):.8g} | "
                                 f"buy {usd(item.get('buy', 0))} vs prev sell "
                                 f"{usd(item.get('against', 0))} | ratio {item.get('ratio', 0):.2f}x")
                else:
                    lines.append(f"SELL imbalance px {item.get('px', 0):.8g} | "
                                 f"sell {usd(item.get('sell', 0))} vs next buy "
                                 f"{usd(item.get('against', 0))} | ratio {item.get('ratio', 0):.2f}x")

        absorb_ok, absorb_info = self.absorption_ok(v, side, primary, TH)
        if absorb_ok:
            lines.append("--- ABSORPTION (RAW VOLUME / PRICE / DOM) ---")
            lines.append(f"Type: {absorb_info.get('type', 'n/a')}")
            if side == "BUY":
                lines.append(f"Sell share {absorb_info.get('sell_share', 0):.1f}% | "
                             f"move {absorb_info.get('move_pct', 0):+.2f}% | supportive OBI "
                             f"{absorb_info.get('obi', 0):+.4f}")
            else:
                lines.append(f"Buy share {absorb_info.get('buy_share', 0):.1f}% | "
                             f"move {absorb_info.get('move_pct', 0):+.2f}% | supportive OBI "
                             f"{absorb_info.get('obi', 0):+.4f}")

        sweep_ok, sweep_info = self.sweep_ok(sym, v, side, TH, now)
        if sweep_ok:
            lines.append("--- LIQUIDITY SWEEP (RAW TRADE EXTREME vs STRUCTURE LEVEL) ---")
            lines.append(f"Type: {sweep_info.get('type', 'n/a')}")
            lines.append(f"Level {sweep_info.get('level', 0):.8g} | extreme "
                         f"{sweep_info.get('extreme', 0):.8g} | reclaim "
                         f"{sweep_info.get('reclaim', 0):.8g} | extreme age "
                         f"{now - float(sweep_info.get('extreme_ts', now)):.0f}s")

        vp_ok, vp_info = self.volume_profile_ok(v, side, TH)
        if vp_ok:
            lines.append("--- VOLUME PROFILE (RAW 1h PRICE VOLUME) ---")
            lines.append(f"Location: {vp_info.get('location', 'n/a')} | POC {vp_info.get('poc', 0):.8g} | "
                         f"VAH {vp_info.get('vah', 0):.8g} | VAL {vp_info.get('val', 0):.8g} | "
                         f"total {usd(vp_info.get('total_vol', 0))} | levels {vp_info.get('levels', 0)}")

        lines += self.dom_lines(v.dom)

        lines.append("--- RAW OI / FUNDING / PREMIUM ---")
        lines += self.oi.lines(base)
        d = self.oi.now.get(base)
        if d and primary is not None:
            move = primary.move(v.last_px)
            chg = self.oi.change_pct(base, 3600)
            if chg is None:
                chg = self.oi.change_pct(base, 900)
            if chg is not None:
                if move > 0.1 and chg > 0:
                    lines.append("OI meaning: price up + OI up = new longs / stronger move")
                elif move > 0.1 and chg < 0:
                    lines.append("OI meaning: price up + OI down = possible short covering / weaker")
                elif move < -0.1 and chg > 0:
                    lines.append("OI meaning: price down + OI up = new shorts / stronger sell pressure")
                elif move < -0.1 and chg < 0:
                    lines.append("OI meaning: price down + OI down = longs exiting / liquidation phase")

        lines.append("--- TIME ---")
        lines.append(f"UTC: {stamp(now, 0.0)}")
        lines.append(f"{TZ_LBL}: {stamp(now, TZ_OFF)}")
        words = sum(len(ln.split()) for ln in lines)
        lines.append(f"Alert words: ~{words} | frame {frame} independent | alerts today {self.alerts_today}")

        title = f"{sym} {FRAME_LABEL[frame]} {label} {side}"
        tags = "green_circle" if side == "BUY" else "red_circle"
        log.info("[STRUCT] %s | layer=%s level=%.8g words=%d",
                 title, layer, ev["level"], words)
        self.alerts_today += 1
        self.signals += 1
        await self.ntfy.send_full(title, lines, "high", tags)

    # -------- eval loop --------
    async def eval_loop(self) -> None:
        while not await self.sleep_or_stop(EVAL_SEC):
            now = time.time()
            for v in self.spot.values():
                v.evict(now)
            if not self.connected:
                self.count("no_feed")
                continue
            self.eval_cycles += 1
            for sym in list(self.spot.keys()):
                try:
                    if not self._busy.get(sym):
                        if any(time.time() >= self.st(sym, f)["due"]
                               for f in STRUCT_FRAMES):
                            self._busy[sym] = True
                            self.spawn(self.refresh_struct(sym))
                except Exception as exc:
                    self.eval_errors += 1
                    log.exception("[EVAL] %s error: %s", sym, exc)
            if now - self._last_diag >= DIAG_SEC:
                self._last_diag = now
                log.info("[DIAG] up=%.1fh signals=%d alerts_today=%d eval=%d err=%d "
                         "spot=%d oi=%d msgs=%d live=%s",
                         (now - self.stream_start) / 3600, self.signals,
                         self.alerts_today, self.eval_cycles, self.eval_errors,
                         len(self.spot), len(self.oi.now), self.msg_count,
                         self.connected)
                counts, self.blocks = self.blocks, {}
                if counts:
                    tot = sum(counts.values()) or 1
                    log.info("[DIAG] gates: %s", " ".join(
                        f"{k}={v/tot*100:.0f}%"
                        for k, v in sorted(counts.items(), key=lambda kv: -kv[1])))

    async def daily_reset(self) -> None:
        while not self.stop.is_set():
            now_dt = datetime.now(timezone.utc)
            nxt = (now_dt + timedelta(days=1)).replace(hour=0, minute=0,
                                                         second=2, microsecond=0)
            if await self.sleep_or_stop((nxt - now_dt).total_seconds()):
                return
            self.day = utc_day()
            self.alerts_today = 0
            await asyncio.to_thread(self.save_state)

    async def save_loop(self) -> None:
        while not await self.sleep_or_stop(60):
            await asyncio.to_thread(self.save_state)

    # -------- run --------
    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_stop, sig.name)
            except NotImplementedError:
                signal.signal(sig, lambda s, f, n=sig.name:
                              loop.call_soon_threadsafe(self.request_stop, n))
        await self.ntfy.start()
        try:
            symbols = await self.select_symbols()
        except Exception as exc:
            log.error("[BOOT] symbol selection failed: %s", exc)
            await self.ntfy.close()
            return 1
        if not symbols:
            log.error("[BOOT] no symbols passed filters")
            await self.ntfy.close()
            return 1
        for sym in symbols:
            base = self.base_of[sym]
            tick = self.tick_of.get(sym, 0.0)
            self.spot[sym] = VenueState(sym, base, "SPOT", tick)
        await self.hl_meta()
        await asyncio.to_thread(self.load_state)
        await self.bootstrap_spot()
        log.info("[BOOT] engine start | spot=%d | eval=%.1fs | depth=%d@%dms | "
                 "alert_budget=%dB | structure=1h/4h/1d SMC+EMA25 | "
                 "flow map 1h->1h, 4h->30m+1h, 1d->1h+4h",
                 len(self.spot), EVAL_SEC, DEPTH_LEVELS, DEPTH_MS, ALERT_MAX_BYTES)
        tasks = [asyncio.create_task(c) for c in (
            self.spot_ws(symbols), self.oi_loop(), self.eval_loop(),
            self.daily_reset(), self.save_loop(),
        )]
        await self.stop.wait()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.to_thread(self.save_state)
        if self._bg:
            await asyncio.wait(self._bg, timeout=15)
        await self.ntfy.close()
        if self._sess and not self._sess.closed:
            await self._sess.close()
        log.info("[ENGINE] shutdown complete | alerts_today=%d", self.alerts_today)
        return 0


def main() -> None:
    setup_logging()
    code = 0
    try:
        code = asyncio.run(Engine().run())
    except KeyboardInterrupt:
        log.info("[ENGINE] interrupted")
    except Exception as exc:
        log.exception("[ENGINE] fatal: %s", exc)
        code = 1
    sys.exit(code)


if __name__ == "__main__":
    main()
