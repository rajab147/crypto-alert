# smc_flow.py

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
smc_flow.py - SMC/ICT CHoCH + EMA20 + SPOT & FUTURES order-flow + RAW OI.
SELF-CONTAINED. No import of orderflow_paper / choch_live.
Spot    : Binance   data-api.binance.vision  / data-stream.binance.vision
Futures : Hyperliquid api.hyperliquid.xyz    / wss://api.hyperliquid.xyz/ws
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
load_dotenv()

# ============================== CONFIG ==============================
MAX_SYMBOLS = int(os.getenv("MAX_SYMBOLS", "50"))
DEPTH_LEVELS = int(os.getenv("DEPTH_LEVELS", "20"))
DEPTH_MS = int(os.getenv("DEPTH_MS", "1000"))          # 1000 = light CPU
EVAL_SEC = float(os.getenv("EVAL_SEC", "3"))
BUCKET = float(os.getenv("BUCKET", "5"))
LONG_BUCKET = float(os.getenv("LONG_BUCKET", "30"))
STALE_SEC = float(os.getenv("STALE_SEC", "45"))
SPREAD_MAX_BPS = float(os.getenv("SPREAD_MAX_BPS", "40"))
WARMUP_SEC = float(os.getenv("WARMUP_SEC", "10"))
MIN_FILL = float(os.getenv("MIN_FILL", "0.80"))
MIN_VOL_USD = float(os.getenv("MIN_VOL_USD", "30000"))
MIN_TRADES = int(os.getenv("MIN_TRADES", "40"))
SHORT_SEC = 900.0
FAST_SEC = 300.0
WHALE_MULT = float(os.getenv("WHALE_MULT", "20"))
RETAIL_MULT = float(os.getenv("RETAIL_MULT", "2"))
EMA_PERIOD = int(os.getenv("EMA_PERIOD", "20"))
INTERNAL_K = float(os.getenv("STRUCT_INTERNAL_K", "1.0"))
SWING_K = float(os.getenv("STRUCT_SWING_K", "2.5"))
EQUAL_TOL_K = float(os.getenv("STRUCT_EQUAL_TOL_K", "0.35"))
DISP_K = float(os.getenv("STRUCT_DISPLACEMENT_K", "0.8"))
USE_DISP = os.getenv("STRUCT_DISPLACEMENT", "1") == "1"
REQ_SIG = os.getenv("STRUCT_SIGNIFICANCE", "1") == "1"
ATR_ALPHA = float(os.getenv("STRUCT_ATR_ALPHA", "0.10"))
BODY_ALPHA = float(os.getenv("STRUCT_BODY_ALPHA", "0.10"))

ALERT_MAX_BYTES = int(os.getenv("ALERT_MAX_BYTES", "700"))
MAX_ALERTS_DAY = int(os.getenv("MAX_ALERTS_DAY", "200"))
MAJOR_CAP_DAY = int(os.getenv("MAJOR_CAP_DAY", "8"))
ALT_CAP_DAY = int(os.getenv("ALT_CAP_DAY", "4"))

TZ_OFF = float(os.getenv("ALERT_TZ_OFFSET", "5"))
TZ_LBL = os.getenv("ALERT_TZ_LABEL", "PKT")
OI_POLL_SEC = float(os.getenv("OI_POLL_SEC", "30"))
FUT_ENABLED = os.getenv("FUT_ENABLED", "1") == "1"
FUT_REQUIRE_OI = os.getenv("FUT_REQUIRE_OI", "1") == "1"
FUT_MIN_VOL = float(os.getenv("FUT_MIN_VOL", "20000"))
FUT_MIN_TRADES = int(os.getenv("FUT_MIN_TRADES", "25"))
FUT_MIN_FILL = float(os.getenv("FUT_MIN_FILL", "0.60"))

REST = os.getenv("BINANCE_REST_BASE", "https://data-api.binance.vision").rstrip("/")
WS = os.getenv("BINANCE_WS_BASE", "wss://data-stream.binance.vision/stream")
HL_REST = os.getenv("HL_REST", "https://api.hyperliquid.xyz/info").strip()
HL_WS = os.getenv("HL_WS", "wss://api.hyperliquid.xyz/ws").strip()
STATE_FILE = os.getenv("SMC_STATE_FILE", "smc_state.json")
LOG_FILE = os.getenv("SMC_LOG_FILE", "smc_flow.log")

MAJORS = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK",
          "TRX", "DOT", "LTC", "SUI", "NEAR", "APT", "BCH", "UNI", "AAVE",
          "ETC", "FIL", "ATOM", "ARB", "OP", "INJ", "TON", "PAXG"]
MAJOR_SET = set(MAJORS)

STABLES = {"USDC", "BUSD", "TUSD", "FDUSD", "DAI", "EUR", "GBP", "AEUR", "EURI",
           "USDP", "USDE", "USDS", "USDG", "USD1", "PYUSD", "RLUSD", "BFUSD",
           "XUSD", "TRY", "UST", "USTC", "USDD", "FRAX", "LUSD", "GUSD", "CRVUSD",
           "GHO", "USDJ", "USDB", "RWUSD", "U"}

COMMODITY = {"PAXG", "XAUT", "XAU", "XAG", "SLV", "GLD", "IAU", "XPT", "XPD"}

EQUITY = {"NVDA", "TQQQ", "SQQQ", "QQQ", "MSTR", "GOOGL", "GOOG", "SOXL", "SOXS",
          "CRCL", "INTC", "AAPL", "MSFT", "TSLA", "AMZN", "META", "NFLX", "AMD",
          "COIN", "HOOD", "PLTR", "SPY", "IWM", "DIA", "VOO", "TLT", "HYG", "LQD",
          "ARKK", "IBIT", "FBTC", "GBTC", "ETHE", "BITX", "MU", "UNH", "JNJ",
          "WMT", "JPM", "BAC", "XOM", "CVX", "PFE", "KO", "DIS", "BA", "GE",
          "ORCL", "CRM", "ADBE", "PYPL", "SHOP", "UBER", "LYFT", "ABNB", "RBLX",
          "DKNG", "SOFI", "AFRM", "UPST", "BRK", "V", "MA"}

LEV_SUFFIX = ("UP", "DOWN", "BULL", "BEAR")
WINDOWS = {"30m": 1800.0, "1h": 3600.0, "4h": 14400.0}
STRUCT_FRAMES = {"1h": (3600, 400), "4h": (14400, 400), "1d": (86400, 300)}

# tier -> rule table. majors = lower % thresholds + USD-net alternate path
RULES: dict[str, dict[str, Any]] = {
    "1h_smc": {
        "legs": ["30m", "1h"], "trend_frame": "1h", "timing_frame": "1h",
        "cooldown": {"major": 30, "alt": 45},
        "cvd": {"major": {"30m": 1.6, "1h": 1.2}, "alt": {"30m": 4.0, "1h": 3.0}},
        "short_cvd": {"major": 1.2, "alt": 3.0},
        "obi": {"major": 0.015, "alt": 0.03},
        "net_usd": {"major": {"30m": 2_000_000, "1h": 3_000_000}, "alt": None},
        "net_floor_pct": {"major": 0.6, "alt": 0.0},
        "max_move": {"major": {"30m": 3.0, "1h": 5.0}, "alt": {"30m": 2.5, "1h": 4.0}},
        "max_vwap": 1.8, "edge": True, "rearm": 0.5,
    },
    "4h_smc": {
        "legs": ["30m", "1h"], "trend_frame": "4h", "timing_frame": "1h",
        "cooldown": {"major": 60, "alt": 90},
        "cvd": {"major": {"30m": 1.6, "1h": 1.2}, "alt": {"30m": 4.0, "1h": 3.0}},
        "short_cvd": {"major": 1.2, "alt": 3.0},
        "obi": {"major": 0.015, "alt": 0.03},
        "net_usd": {"major": {"30m": 2_000_000, "1h": 3_000_000}, "alt": None},
        "net_floor_pct": {"major": 0.6, "alt": 0.0},
        "max_move": {"major": {"30m": 3.5, "1h": 6.0}, "alt": {"30m": 3.0, "1h": 5.0}},
        "max_vwap": 2.5, "edge": True, "rearm": 0.5,
    },
    "1d_smc": {
        "legs": ["1h", "4h"], "trend_frame": "1d", "timing_frame": "4h",
        "cooldown": {"major": 120, "alt": 180},
        "cvd": {"major": {"1h": 1.0, "4h": 2.5}, "alt": {"1h": 2.5, "4h": 8.0}},
        "short_cvd": {"major": 0.8, "alt": 4.0},
        "obi": {"major": 0.010, "alt": 0.05},
        "net_usd": {"major": {"1h": 3_000_000, "4h": 8_000_000}, "alt": None},
        "net_floor_pct": {"major": 0.4, "alt": 0.0},
        "max_move": {"major": {}, "alt": {}},
        "max_vwap": 1e9, "edge": False, "rearm": 0.5,
    },
}

log = logging.getLogger("smc")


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


# ============================== HELPERS ==============================
_EXCH = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.I)
_INST = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


def clean(text: str) -> str:
    text = _INST.sub(lambda m: m.group(1) + m.group(2), text)
    text = _EXCH.sub("", text)
    text = re.sub(r"\(\s*\)", "", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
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


def dur(sec: float) -> str:
    sec = float(sec)
    return f"{sec/3600:.1f}h" if sec >= 3600 else f"{max(sec,0.0)/60:.0f}m"


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


def stamp(ts: float, off: float = 0.0) -> str:
    d = datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=float(off))
    return d.strftime("%Y-%m-%d %I:%M:%S %p")


def utc_day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(),
                                  timezone.utc).strftime("%Y-%m-%d")


def chunk_lines(lines: list[str], budget: int) -> list[list[str]]:
    """Byte-safe split. A single over-long line is hard-split, never dropped."""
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


async def post_json(sess: aiohttp.ClientSession, url: str,
                    payload: dict, retries: int = 3) -> Any:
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


# ============================== NTFY ==============================
class Ntfy:
    def __init__(self) -> None:
        self.url = os.getenv("NTFY_URL", "").strip()
        self.token = os.getenv("NTFY_TOKEN", "").strip()
        self.sess: aiohttp.ClientSession | None = None
        self._lock: asyncio.Lock | None = None
        self._next = 0.0
        self.gap = float(os.getenv("NTFY_GAP_SEC", "2.5"))
        if not self.url:
            log.warning("[NTFY] NTFY_URL not set -> alerts logged only")

    async def start(self) -> None:
        self.sess = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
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
            log.info("[ALERT-LOG] %s | %s", title, body.replace("\n", " | ")[:700])
            return False
        hdr = {"Title": title.encode("ascii", "ignore").decode(), "Priority": prio}
        if tags:
            hdr["Tags"] = tags
        if self.token:
            hdr["Authorization"] = f"Bearer {self.token}"
        for attempt in (1, 2):
            await self._throttle()
            try:
                async with self.sess.post(self.url, data=body.encode("utf-8"),
                                          headers=hdr) as r:
                    if r.status == 429 and attempt == 1:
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
                if attempt == 1:
                    await asyncio.sleep(2.0)
        return False

    async def send_full(self, title: str, lines: list[str], prio: str = "high",
                        tags: str = "") -> bool:
        parts = chunk_lines([clean(x) for x in lines if x is not None],
                            ALERT_MAX_BYTES)
        n = len(parts)
        ok = True
        for i, part in enumerate(parts, 1):
            t = title if n == 1 else f"{title} [{i}/{n}]"
            sent = await self.send(t, "\n".join(part), prio, tags)
            ok = sent and ok
        return ok


# ============================== ROLLING WINDOW ==============================
class Window:
    __slots__ = ("window", "bucket", "b", "buy", "sell", "count", "obi_sum",
                 "obi_n", "pq", "q", "start", "wb", "ws", "mb", "ms", "rb", "rs")

    def __init__(self, seconds: float, bucket: float) -> None:
        self.window = float(seconds)
        self.bucket = float(bucket)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = self.sell = self.obi_sum = 0.0
        self.pq = self.q = 0.0
        self.count = self.obi_n = 0
        self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0
        self.start = 0.0

    def _cur(self, now: float) -> list[float]:
        bid = int(now // self.bucket)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([bid, 0.0, 0.0, 0, 0.0, 0.0, 0,
                           0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
        return self.b[-1]

    def add_trade(self, px: float, quote: float, is_buy: bool, now: float) -> None:
        if px <= 0 or quote <= 0:
            return
        if self.start == 0.0:
            self.start = now
        c = self._cur(now)
        tot = self.buy + self.sell
        if self.count > 0 and tot > 0:
            avg = tot / self.count
            if quote >= WHALE_MULT * avg:
                bi, si = 9, 10
            elif quote < RETAIL_MULT * avg:
                bi, si = 13, 14
            else:
                bi, si = 11, 12
        else:
            bi = si = 11
        if is_buy:
            c[1] += quote
            self.buy += quote
            c[bi] += quote
            if bi == 9:
                self.wb += quote
            elif bi == 11:
                self.mb += quote
            else:
                self.rb += quote
        else:
            c[2] += quote
            self.sell += quote
            c[si] += quote
            if si == 10:
                self.ws += quote
            elif si == 12:
                self.ms += quote
            else:
                self.rs += quote
        c[3] += 1
        self.count += 1
        if c[4] == 0.0:
            c[4] = px
        pq = px * quote
        c[7] += pq
        c[8] += quote
        self.pq += pq
        self.q += quote
        self.evict(now)

    def add_obi(self, obi: float, now: float) -> None:
        if self.start == 0.0:
            self.start = now
        c = self._cur(now)
        c[5] += obi
        c[6] += 1
        self.obi_sum += obi
        self.obi_n += 1

    def evict(self, now: float) -> None:
        lim = now - self.window
        while self.b and (self.b[0][0] + 1) * self.bucket <= lim:
            c = self.b.popleft()
            self.buy -= c[1]
            self.sell -= c[2]
            self.count -= int(c[3])
            self.obi_sum -= c[5]
            self.obi_n -= int(c[6])
            self.pq -= c[7]
            self.q -= c[8]
            self.wb -= c[9]
            self.ws -= c[10]
            self.mb -= c[11]
            self.ms -= c[12]
            self.rb -= c[13]
            self.rs -= c[14]
        if self.count <= 0:
            self.count = 0
            self.buy = self.sell = 0.0
            self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0
        if self.obi_n <= 0:
            self.obi_n, self.obi_sum = 0, 0.0
        if self.q <= 0:
            self.q = self.pq = 0.0
        if not self.b:
            self.start = 0.0

    def fill(self, now: float) -> float:
        if self.start == 0.0:
            return 0.0
        return min(1.0, max(0.0, (now - self.start) / self.window))

    @property
    def vol(self) -> float:
        return max(self.buy + self.sell, 0.0)

    @property
    def net(self) -> float:
        return self.buy - self.sell

    @property
    def cvd(self) -> float:
        t = self.buy + self.sell
        return (self.buy - self.sell) / t * 100.0 if t > 0 else 0.0

    @property
    def avg_trade(self) -> float:
        return self.vol / self.count if self.count > 0 else 0.0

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
    def avg_obi(self) -> float | None:
        return self.obi_sum / self.obi_n if self.obi_n > 0 else None

    @property
    def first_px(self) -> float:
        for c in self.b:
            if c[4] > 0:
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

    def side_vol(self, fast: "Window", is_buy: bool) -> float:
        return max(float(fast.buy if is_buy else fast.sell), 0.0)

    def side_rate(self, fast: "Window", is_buy: bool) -> float | None:
        recent = self.side_vol(fast, is_buy)
        total = max(self.buy if is_buy else self.sell, 0.0)
        base_vol = total - recent
        base_time = self.window - fast.window
        if base_time <= 0 or base_vol <= 0 or recent <= 0:
            return None
        return (recent / fast.window) / (base_vol / base_time)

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

    def to_dict(self) -> dict:
        return {"b": list(self.b), "buy": self.buy, "sell": self.sell,
                "count": self.count, "os": self.obi_sum, "on": self.obi_n,
                "pq": self.pq, "q": self.q, "st": self.start,
                "wb": self.wb, "ws": self.ws, "mb": self.mb, "ms": self.ms,
                "rb": self.rb, "rs": self.rs}

    def load_dict(self, d: dict) -> None:
        self.reset()
        self.b = deque([list(x) for x in d.get("b", [])])
        for attr, key in (("buy", "buy"), ("sell", "sell"), ("obi_sum", "os"),
                          ("pq", "pq"), ("q", "q"), ("start", "st"),
                          ("wb", "wb"), ("ws", "ws"), ("mb", "mb"),
                          ("ms", "ms"), ("rb", "rb"), ("rs", "rs")):
            setattr(self, attr, float(d.get(key, 0.0)))
        self.count = int(d.get("count", 0))
        self.obi_n = int(d.get("on", 0))


def bucket_for(sec: float) -> float:
    return LONG_BUCKET if sec >= 14400 else BUCKET


# ============================== VENUE STATE ==============================
class VenueState:
    """Same maths for spot and futures. quote is always USD notional."""

    def __init__(self, levels: int) -> None:
        self.levels = int(levels)
        self.win = {k: Window(v, bucket_for(v)) for k, v in WINDOWS.items()}
        self.short = Window(SHORT_SEC, BUCKET)
        self.fast = Window(FAST_SEC, BUCKET)
        self.reset()

    def reset(self) -> None:
        for w in self.win.values():
            w.reset()
        self.short.reset()
        self.fast.reset()
        self.bid_vol = self.ask_vol = 0.0
        self.best_bid = self.best_ask = 0.0
        self.has_book = False
        self.last_px = 0.0
        self.last_trade = 0.0
        self.last_book = 0.0
        self.trade_msgs = 0
        self.book_msgs = 0

    def add_trade(self, px: float, quote: float, is_buy: bool, now: float) -> None:
        for w in self.win.values():
            w.add_trade(px, quote, is_buy, now)
        self.short.add_trade(px, quote, is_buy, now)
        self.fast.add_trade(px, quote, is_buy, now)
        self.last_px = px
        self.last_trade = now
        self.trade_msgs += 1

    def set_book(self, bids: list[tuple[float, float]],
                 asks: list[tuple[float, float]], now: float) -> None:
        bids = bids[: self.levels]
        asks = asks[: self.levels]
        if not bids or not asks:
            return
        bb, ba = bids[0][0], asks[0][0]
        if bb <= 0 or ba < bb:
            return
        self.bid_vol = sum(p * q for p, q in bids)
        self.ask_vol = sum(p * q for p, q in asks)
        self.best_bid, self.best_ask = bb, ba
        self.has_book = True
        self.last_book = now
        self.book_msgs += 1
        obi = self.obi_now
        for w in self.win.values():
            w.add_obi(obi, now)
        self.short.add_obi(obi, now)
        self.fast.add_obi(obi, now)

    def evict(self, now: float) -> None:
        for w in self.win.values():
            w.evict(now)
        self.short.evict(now)
        self.fast.evict(now)

    @property
    def obi_now(self) -> float:
        t = self.bid_vol + self.ask_vol
        return (self.bid_vol - self.ask_vol) / t if t > 0 else 0.0

    def obi_src(self, src: str) -> float:
        if src == "now":
            return self.obi_now
        w = self.fast if src == "fast" else self.short if src == "short" else self.win.get(src)
        if w is not None and w.avg_obi is not None:
            return w.avg_obi
        return self.obi_now

    @property
    def spread_bps(self) -> float:
        if not self.has_book or self.best_bid <= 0:
            return float("inf")
        mid = (self.best_ask + self.best_bid) / 2.0
        return (self.best_ask - self.best_bid) / mid * 10000.0

    def to_dict(self) -> dict:
        return {"w": {k: w.to_dict() for k, w in self.win.items()},
                "s": self.short.to_dict(), "f": self.fast.to_dict(),
                "px": self.last_px}

    def load_dict(self, d: dict) -> None:
        for k, wd in d.get("w", {}).items():
            if k in self.win:
                self.win[k].load_dict(wd)
        if "s" in d:
            self.short.load_dict(d["s"])
        if "f" in d:
            self.fast.load_dict(d["f"])
        self.last_px = float(d.get("px", 0.0))


# ============================== EMA + STRUCTURE ==============================
def ema_series(closes: list[float], period: int) -> list[float]:
    if not closes:
        return []
    k = 2.0 / (period + 1.0)
    out = [closes[0]]
    for c in closes[1:]:
        out.append(c * k + out[-1] * (1.0 - k))
    return out


class SwingLayer:
    __slots__ = ("k", "dir", "ext", "ext_ts", "highs", "lows", "trend",
                 "events", "rejected")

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
        tol = EQUAL_TOL_K * atr
        new = None
        if self.dir == 1:
            if close > self.ext:
                self.ext, self.ext_ts = close, ts
            elif self.ext - close >= thr:
                prev = self.highs[-1]["price"] if self.highs else None
                sig = True if prev is None else (self.ext - prev > tol)
                sw = {"price": self.ext, "ts": self.ext_ts, "significant": sig,
                      "cvd": None, "atr": atr}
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
                sw = {"price": self.ext, "ts": self.ext_ts, "significant": sig,
                      "cvd": None, "atr": atr}
                self.lows.append(sw)
                new = dict(sw, kind="low")
                self.dir = 1
                self.ext, self.ext_ts = close, ts
        return new

    def check_break(self, close: float, prev: float, ts: float,
                    body: float, avg_body: float) -> dict | None:
        disp_ok = (not USE_DISP) or (avg_body > 0 and body >= DISP_K * avg_body)
        ratio = body / avg_body if avg_body > 0 else 0.0
        if self.highs:
            h = self.highs[-1]
            if close > h["price"] and prev <= h["price"]:
                if disp_ok and ((not REQ_SIG) or h["significant"]):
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
                if disp_ok and ((not REQ_SIG) or lo["significant"]):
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
    """candles rows = [ts_ms, o, h, l, c, vol, quote, taker_buy]  (CLOSED bars only)"""
    atr = avg_body = cum = 0.0
    prev_close: float | None = None
    internal = SwingLayer(INTERNAL_K)
    swing = SwingLayer(SWING_K)
    bar_cvd: dict[float, float] = {}
    closes: list[float] = []
    for r in candles:
        ts = float(r[0]) / 1000.0
        o, h, l, c = float(r[1]), float(r[2]), float(r[3]), float(r[4])
        qv = float(r[6]) if len(r) > 6 else 0.0
        tb = float(r[7]) if len(r) > 7 else qv / 2.0
        tr = h - l if prev_close is None else max(
            h - l, abs(h - prev_close), abs(l - prev_close))
        atr = tr if atr <= 0 else (1 - ATR_ALPHA) * atr + ATR_ALPHA * tr
        body = abs(c - o)
        avg_body = body if avg_body <= 0 else (1 - BODY_ALPHA) * avg_body + BODY_ALPHA * body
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

    def pair_tol(a: dict, b: dict) -> float:
        vals = [float(x.get("atr") or 0.0) for x in (a, b)]
        vals = [v for v in vals if v > 0]
        base = sum(vals) / len(vals) if vals else atr
        return EQUAL_TOL_K * base

    hh = swing.highs[-2:]
    ll = swing.lows[-2:]
    eq_h = len(hh) == 2 and abs(hh[0]["price"] - hh[1]["price"]) <= pair_tol(hh[0], hh[1])
    eq_l = len(ll) == 2 and abs(ll[0]["price"] - ll[1]["price"]) <= pair_tol(ll[0], ll[1])
    regime = "RANGE" if (eq_h and eq_l) else "RANGE_FORMING" if (eq_h or eq_l) else "TRENDING"

    def divergence(layer: SwingLayer) -> str | None:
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

    es = ema_series(closes, EMA_PERIOD)
    ema_val = es[-1] if es else None
    ema_prev = es[-4] if len(es) >= 4 else (es[0] if es else None)
    last_close = closes[-1] if closes else 0.0
    if ema_val is None or len(closes) < EMA_PERIOD:
        ema_trend, ema_dist, ema_slope = "warming", 0.0, 0.0
    else:
        ema_trend = "bullish" if last_close > ema_val else "bearish" if last_close < ema_val else "flat"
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
    }


# ============================== RAW OI CONTEXT ==============================
class OIBook:
    """RAW Hyperliquid exchange numbers. No inferred position tags."""

    def __init__(self) -> None:
        self.now: dict[str, dict[str, float]] = {}
        self.hist: dict[str, deque] = {}

    def push(self, base: str, oi: float, oracle: float, mark: float,
             funding: float, day_vol: float, premium: float, now: float) -> None:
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
        if best is None:
            return None
        return best if best > 0 else None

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
        oi_usd = oi * oracle if oracle > 0 else 0.0
        out = [f"OI (RAW): {oi:,.4f} {base} | {usd(oi_usd)} notional "
               f"(oracle {oracle:.8g})"]
        for secs, label in ((900, "15m"), (3600, "1h")):
            r = self.ref(base, secs)
            if r is None:
                out.append(f"OI change {label}: building history")
            else:
                out.append(f"OI change {label}: {oi - r:+,.4f} {base} "
                           f"({(oi - r)/r*100:+.2f}%) | {money((oi-r)*oracle)}")
        f = d["funding"]
        out.append(f"Funding (RAW hourly): {f*100:+.5f}% | annualised {f*24*365*100:+.2f}%")
        out.append(f"Mark {d['mark']:.8g} | Oracle {oracle:.8g} | "
                   f"Premium {d['premium']*100:+.4f}%")
        out.append(f"24h notional volume (exchange): {usd(d['day_vol'])} | "
                   f"snapshot age {time.time()-d['ts']:.0f}s")
        return out


# ============================== ENGINE ==============================
class Engine:
    def __init__(self) -> None:
        self.ntfy = Ntfy()
        self.oi = OIBook()
        self.stop = asyncio.Event()
        self.spot: dict[str, VenueState] = {}
        self.fut: dict[str, VenueState] = {}
        self.tier: dict[str, str] = {}
        self.base_of: dict[str, str] = {}
        self.hl_coins: set[str] = set()
        self.struct: dict[str, dict[str, dict]] = {}
        self._sem = asyncio.Semaphore(5)
        self._busy: dict[str, bool] = {}
        self._sess: aiohttp.ClientSession | None = None
        self._bg: set[asyncio.Task] = set()
        self.connected = False
        self.fut_connected = False
        self.stream_start = time.time()
        self.last_msg = 0.0
        self.blocks: dict[str, int] = {}
        self.armed: dict[str, bool] = {}
        self.day = utc_day()
        self.alerts_today = 0
        self.cap_count: dict[str, int] = {}
        self.last_alert: dict[str, float] = {}
        self.today_counts: dict[str, int] = {}
        self._restored = False
        self._wiped = False
        self._sess_key: tuple | None = None
        self.signals = 0
        self.msg_count = 0
        self.eval_cycles = 0
        self.eval_errors = 0

    # ---------- plumbing ----------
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

    # ---------- state ----------
    def save_state(self) -> None:
        try:
            d = {"saved_at": time.time(), "day": self.day,
                 "alerts_today": self.alerts_today,
                 "cap_count": self.cap_count, "last_alert": self.last_alert,
                 "today_counts": self.today_counts,
                 "spot": {s: v.to_dict() for s, v in self.spot.items()},
                 "fut": {s: v.to_dict() for s, v in self.fut.items()},
                 "oi_hist": {b: list(h) for b, h in self.oi.hist.items()}}
            tmp = STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, separators=(",", ":"))
            os.replace(tmp, STATE_FILE)
        except Exception as exc:
            log.warning("[STATE] save failed: %s", exc)

    def load_state(self) -> None:
        if not os.path.exists(STATE_FILE):
            log.info("[STATE] no saved state; fresh warmup")
            return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            age = time.time() - float(d.get("saved_at", 0))
            if age > 4 * 3600:
                log.info("[STATE] too old (%.1fh); fresh", age / 3600)
                return
            self.day = str(d.get("day", self.day))
            self.alerts_today = int(d.get("alerts_today", 0))
            self.cap_count = {k: int(v) for k, v in d.get("cap_count", {}).items()}
            self.last_alert = {k: float(v) for k, v in d.get("last_alert", {}).items()}
            self.today_counts = {k: int(v) for k, v in d.get("today_counts", {}).items()}
            now = time.time()
            n = 0
            for s, sd in d.get("spot", {}).items():
                if s in self.spot:
                    self.spot[s].load_dict(sd)
                    self.spot[s].evict(now)
                    n += 1
            m = 0
            for s, sd in d.get("fut", {}).items():
                if s in self.fut:
                    self.fut[s].load_dict(sd)
                    self.fut[s].evict(now)
                    m += 1
            for b, arr in d.get("oi_hist", {}).items():
                h = self.oi.hist.setdefault(b, deque(maxlen=260))
                for x in arr:
                    if isinstance(x, (list, tuple)) and len(x) >= 2:
                        h.append((float(x[0]), float(x[1])))
            self._restored = n > 0
            log.info("[STATE] restored spot=%d futures=%d (age %.1fmin) alerts_today=%d",
                     n, m, age / 60, self.alerts_today)
        except Exception as exc:
            log.warning("[STATE] load failed: %s", exc)

    # ---------- universe ----------
    @staticmethod
    def excluded(base: str, trading_bases: set[str]) -> bool:
        if not base or not base.isascii() or base[0].isdigit():
            return True
        if base in STABLES or base.startswith("USD"):
            return True
        if base.endswith("USD") and len(base) > 3:
            return True
        if base in EQUITY:
            return True
        if base in COMMODITY and base != "PAXG":
            return True
        if base.endswith("B") and base[:-1] in EQUITY:
            return True
        for suf in LEV_SUFFIX:
            if base.endswith(suf) and base[:-len(suf)] in trading_bases:
                return True
        return False

    async def select_symbols(self) -> list[str]:
        s = self.sess()
        tickers, info = await asyncio.gather(
            get_json(s, REST + "/api/v3/ticker/24hr"),
            get_json(s, REST + "/api/v3/exchangeInfo"))
        rows = [x for x in info.get("symbols", []) if x.get("status") == "TRADING"]
        trading = {str(x["symbol"]) for x in rows}
        bases = {str(x.get("baseAsset", "")) for x in rows}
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
        picked: list[str] = []
        for m in MAJORS:
            sym = m + "USDT"
            if sym in trading and sym not in picked:
                picked.append(sym)
        for sym, _ in cand:
            if len(picked) >= MAX_SYMBOLS:
                break
            if sym not in picked:
                picked.append(sym)
        picked = picked[:MAX_SYMBOLS]
        for sym in picked:
            base = sym[:-4]
            self.base_of[sym] = base
            self.tier[sym] = "major" if base in MAJOR_SET else "alt"
        nm = sum(1 for v in self.tier.values() if v == "major")
        log.info("[UNIVERSE] %d symbols (%d majors guaranteed, %d alts) from %d candidates",
                 len(picked), nm, len(picked) - nm, len(cand))
        log.info("[UNIVERSE] %s", ",".join(picked))
        return picked

    # ---------- Hyperliquid meta / RAW OI ----------
    async def hl_meta(self) -> None:
        try:
            data = await post_json(self.sess(), HL_REST, {"type": "metaAndAssetCtxs"}, 3)
        except Exception as exc:
            log.warning("[HL] metaAndAssetCtxs failed: %s", exc)
            return
        if not isinstance(data, list) or len(data) < 2:
            log.warning("[HL] unexpected meta payload")
            return
        uni = data[0].get("universe", [])
        ctxs = data[1]
        now = time.time()
        live: set[str] = set()
        for i, u in enumerate(uni):
            if i >= len(ctxs):
                break
            name = str(u.get("name", ""))
            if not name or u.get("isDelisted"):
                continue
            live.add(name)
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
        self.hl_coins = live
        log.info("[HL] universe %d perps | RAW OI snapshots stored %d",
                 len(live), len(self.oi.now))

    async def oi_loop(self) -> None:
        while not self.stop.is_set():
            await self.hl_meta()
            if await self.sleep_or_stop(OI_POLL_SEC):
                return

    # ---------- structure ----------
    def st(self, sym: str, frame: str) -> dict:
        return self.struct.setdefault(sym, {}).setdefault(
            frame, {"candles": [], "res": None, "due": 0.0})

    async def fetch_klines(self, sym: str, frame: str) -> bool:
        sec, bars = STRUCT_FRAMES[frame]
        s = self.st(sym, frame)
        candles = s["candles"]
        now_ms = int(time.time() * 1000)
        interval = {"1h": "1h", "4h": "4h", "1d": "1d"}[frame]
        if candles:
            start = int(candles[-1][0]) + sec * 1000
        else:
            start = now_ms - bars * sec * 1000
        rows: list[Any] = []
        for _ in range(4):
            url = (f"{REST}/api/v3/klines?symbol={sym}&interval={interval}"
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
                if int(r[6]) >= now_ms:      # skip still-forming bar
                    continue
                ts = int(r[0])
                if candles and ts <= int(candles[-1][0]):
                    continue
                candles.append([ts, float(r[1]), float(r[2]), float(r[3]),
                                float(r[4]), float(r[5]), float(r[7]), float(r[10])])
                added = True
            except (ValueError, IndexError, TypeError):
                continue
        cutoff = now_ms - bars * sec * 1000
        while candles and int(candles[0][0]) < cutoff:
            candles.pop(0)
        return added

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
                                        + 2 * STRUCT_FRAMES[frame][0] + 5)
                            continue
                        res = await asyncio.to_thread(compute_structure, s["candles"])
                        old = s["res"]
                        s["res"] = res
                        s["due"] = (int(s["candles"][-1][0]) / 1000.0
                                    + 2 * STRUCT_FRAMES[frame][0] + 5)
                        for key in ("internal_event", "swing_event"):
                            ev, pev = res.get(key), (old or {}).get(key)
                            if ev and (not pev or pev.get("ts") != ev.get("ts")):
                                log.info("[SMC] %s %s %s %s CHoCH level %.8g disp %.2fx "
                                         "regime %s | EMA20 %s",
                                         sym, frame, key.split("_")[0].upper(),
                                         ev["type"].upper(), ev["level"],
                                         ev.get("disp", 0.0), res["regime"],
                                         res["ema_trend"])
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        s["due"] = time.time() + 90
                        log.debug("[SMC] %s %s: %s", sym, frame, exc)
                    await asyncio.sleep(0.04)
        finally:
            self._busy[sym] = False

    # ---------- Binance spot WS ----------
    async def spot_ws(self, symbols: list[str]) -> None:
        streams = "/".join(
            f"{s.lower()}@aggTrade/{s.lower()}@depth{DEPTH_LEVELS}@{DEPTH_MS}ms"
            for s in symbols)
        url = WS + "?streams=" + streams
        fails = 0
        while not self.stop.is_set():
            await self.prepare_state()
            got = False
            try:
                log.info("[SPOT] connecting (%d symbols, %d streams)",
                         len(symbols), len(symbols) * 2)
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              max_size=None, close_timeout=5,
                                              open_timeout=25) as ws:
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
                if got:
                    delay = 1.0
                else:
                    fails += 1
                    delay = min(2.0 ** (fails - 1), 60.0)
                    if fails == 3:
                        self.spawn(self.ntfy.send("SMC flow: spot feed failing",
                                                  f"{fails} consecutive failures", "high", "warning"))
                if await self.sleep_or_stop(delay):
                    break

    def on_spot(self, raw: Any) -> None:
        m = json.loads(raw)
        stream = str(m.get("stream", ""))
        d = m.get("data", {})
        sym = stream.split("@", 1)[0].upper()
        st = self.spot.get(sym)
        if st is None:
            return
        now = time.time()
        self.last_msg = now
        self.msg_count += 1
        self._wiped = False
        if "@aggTrade" in stream:
            px = float(d["p"])
            q = float(d["q"])
            st.add_trade(px, px * q, not bool(d["m"]), now)
        elif "@depth" in stream:
            bids = [(float(p), float(q)) for p, q in d.get("bids", [])]
            asks = [(float(p), float(q)) for p, q in d.get("asks", [])]
            st.set_book(bids, asks, now)

    async def prepare_state(self) -> None:
        gap = time.time() - self.last_msg if self.last_msg else float("inf")
        if gap <= 120 or self._wiped:
            return
        if self._restored and not self.last_msg:
            self._restored = False
            self._wiped = True
            log.info("[ENGINE] keeping restored warm windows (no startup wipe)")
            return
        for v in self.spot.values():
            v.reset()
        self.armed.clear()
        self._wiped = True
        log.info("[ENGINE] spot windows wiped (gap %.0fs)", gap)

    # ---------- Hyperliquid futures WS ----------
    async def fut_ws(self) -> None:
        if not FUT_ENABLED:
            return
        fails = 0
        while not self.stop.is_set():
            while not self.spot and not self.stop.is_set():
                await asyncio.sleep(1.0)
            if not self.hl_coins:
                await self.hl_meta()
            pairs = [(s, self.base_of[s]) for s in self.spot
                     if self.base_of.get(s) in self.hl_coins]
            if not pairs:
                log.warning("[FUT] no coin listed on both venues; retry in 30s")
                if await self.sleep_or_stop(30):
                    return
                continue
            for sym, base in pairs:
                self.fut.setdefault(sym, VenueState(5))
            log.info("[FUT] %d/%d symbols available on perps", len(pairs), len(self.spot))
            try:
                async with websockets.connect(HL_WS, ping_interval=30, ping_timeout=30,
                                              max_size=None, close_timeout=5,
                                              open_timeout=25) as ws:
                    subs = []
                    for _, base in pairs:
                        subs.append({"type": "trades", "coin": base})
                        subs.append({"type": "l2Book", "coin": base})
                    for i in range(0, len(subs), 20):
                        for sub in subs[i:i + 20]:
                            await ws.send(json.dumps({"method": "subscribe",
                                                      "subscription": sub}))
                            await asyncio.sleep(0.35)
                    log.info("[FUT] subscribed %d feeds", len(subs))
                    fails = 0
                    self.fut_connected = True
                    while not self.stop.is_set():
                        raw = await asyncio.wait_for(ws.recv(), timeout=60)
                        try:
                            self.on_fut(raw, pairs)
                        except Exception as exc:
                            log.debug("[FUT] bad message: %s", exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fails += 1
                log.warning("[FUT] ws #%d: %s: %s", fails, type(exc).__name__, exc)
                self.fut_connected = False
                if self.stop.is_set():
                    break
                if await self.sleep_or_stop(min(2.0 ** (fails - 1), 60.0)):
                    break

    def on_fut(self, raw: Any, pairs: list[tuple[str, str]]) -> None:
        m = json.loads(raw)
        if not isinstance(m, dict):
            return
        ch = str(m.get("channel", ""))
        if ch not in ("trades", "l2Book"):
            return
        data = m.get("data")
        now = time.time()
        if ch == "trades":
            if not isinstance(data, list):
                return
            by_base = {b: s for s, b in pairs}
            for t in data:
                base = str(t.get("coin", ""))
                sym = by_base.get(base)
                v = self.fut.get(sym) if sym else None
                if v is None:
                    continue
                try:
                    px = float(t["px"])
                    sz = float(t["sz"])
                except (KeyError, TypeError, ValueError):
                    continue
                side = str(t.get("side", "")).upper()
                is_buy = side in ("B", "BUY", "BID")
                v.add_trade(px, px * sz, is_buy, now)
        else:
            if not isinstance(data, dict):
                return
            base = str(data.get("coin", ""))
            sym = next((s for s, b in pairs if b == base), None)
            v = self.fut.get(sym) if sym else None
            if v is None:
                return
            levels = data.get("levels") or []
            if len(levels) < 2:
                return
            try:
                bids = [(float(x["px"]), float(x["sz"])) for x in levels[0]]
                asks = [(float(x["px"]), float(x["sz"])) for x in levels[1]]
            except (KeyError, TypeError, ValueError):
                return
            v.set_book(bids, asks, now)

    # ---------- gates ----------
    def global_block(self, v: VenueState, now: float) -> str | None:
        if v.last_px <= 0 or v.last_trade <= 0 or now - v.last_trade > STALE_SEC:
            return "stale"
        if not v.has_book:
            return "no_book"
        if now - self.stream_start < WARMUP_SEC:
            return "warmup"
        if v.spread_bps >= SPREAD_MAX_BPS:
            return "spread"
        return None

    def structure_ok(self, sym: str, rule: dict, side: str,
                     tier: str) -> tuple[bool, str]:
        want = "bullish" if side == "BUY" else "bearish"
        tf = rule["trend_frame"]
        s = self.st(sym, tf)
        res = s.get("res")
        if not res:
            return False, f"no_{tf}_structure"
        swing_ok = res.get("swing_trend") == want
        ema_ok = res.get("ema_trend") == want
        tmf = rule["timing_frame"]
        tres = self.st(sym, tmf).get("res")
        internal_ok = bool(tres and tres.get("internal_trend") == want)
        if tier == "major":
            # majors: swing OR (EMA20 + internal) -> two independent paths
            if swing_ok or (ema_ok and internal_ok):
                return True, ""
            return False, (f"{tf}_swing_{res.get('swing_trend')}_ema_{res.get('ema_trend')}")
        if not swing_ok:
            return False, f"{tf}_swing_{res.get('swing_trend')}"
        if not internal_ok:
            return False, f"{tmf}_internal_{(tres or {}).get('internal_trend')}"
        return True, ""

    def futures_gate(self, sym: str, side: str, legs: list[str]) -> tuple[bool, str]:
        v = self.fut.get(sym)
        if v is None:
            return False, "not_listed"
        now = time.time()
        if v.last_trade <= 0 or now - v.last_trade > 60:
            return False, "stale_trades"
        if not v.has_book or now - v.last_book > 60:
            return False, "stale_book"
        sgn = 1.0 if side == "BUY" else -1.0
        for leg in legs:
            w = v.win.get(leg)
            if w is None:
                return False, f"no_{leg}"
            if w.fill(now) < FUT_MIN_FILL:
                return False, f"underfill_{leg}"
            if w.vol < FUT_MIN_VOL:
                return False, "low_volume"
            if w.count < FUT_MIN_TRADES:
                return False, "low_trades"
            if w.cvd * sgn <= 0:
                return False, f"opposed_{leg}"
        if FUT_REQUIRE_OI and not self.oi.now.get(self.base_of.get(sym, "")):
            return False, "no_raw_oi"
        return True, "aligned"

    def oi_interpretation(self, base: str, move: float) -> list[str]:
        d = self.oi.now.get(base)
        if not d:
            return ["OI meaning: waiting for OI data"]
        out = []
        chg = self.oi.change_pct(base, 3600)
        if chg is None:
            chg = self.oi.change_pct(base, 900)
        if chg is None:
            out.append("OI meaning: building history")
        else:
            if move > 0.1 and chg > 0:
                out.append("OI meaning: price up + OI up = new longs / stronger move")
            elif move > 0.1 and chg < 0:
                out.append("OI meaning: price up + OI down = possible short covering / weaker")
            elif move < -0.1 and chg > 0:
                out.append("OI meaning: price down + OI up = new shorts / stronger sell pressure")
            elif move < -0.1 and chg < 0:
                out.append("OI meaning: price down + OI down = longs exiting / liquidation phase")
            else:
                out.append("OI meaning: no clear directional confirmation")

        f = d["funding"]
        if f > 0.00005:
            out.append("Funding: positive -> longs pay shorts, long crowding")
        elif f < -0.00005:
            out.append("Funding: negative -> shorts pay longs, short crowding")
        else:
            out.append("Funding: neutral")

        prem = d.get("premium", 0.0)
        if prem > 0.0002:
            out.append("Premium: futures above spot -> bullish bias")
        elif prem < -0.0002:
            out.append("Premium: futures below spot -> bearish bias")
        else:
            out.append("Premium: near spot")
        return out

    # ---------- evaluation ----------
    async def eval_loop(self) -> None:
        while not await self.sleep_or_stop(EVAL_SEC):
            if not self.connected:
                continue
            now = time.time()
            self.eval_cycles += 1
            self.session_alert(now)
            for sym, v in list(self.spot.items()):
                try:
                    v.evict(now)
                    fv = self.fut.get(sym)
                    if fv is not None:
                        fv.evict(now)
                    if not self._busy.get(sym):
                        if any(time.time() >= self.st(sym, f)["due"]
                               for f in STRUCT_FRAMES):
                            self._busy[sym] = True
                            self.spawn(self.refresh_struct(sym))
                    self.evaluate(sym, v, now)
                except Exception as exc:
                    self.eval_errors += 1
                    log.exception("[%s] eval error: %s", sym, exc)

    def evaluate(self, sym: str, v: VenueState, now: float) -> None:
        gb = self.global_block(v, now)
        if gb:
            self.count("all:" + gb)
            return
        tier = self.tier.get(sym, "alt")
        for rname, rule in RULES.items():
            self.check_rule(sym, rname, rule, v, now, tier)

    def check_rule(self, sym: str, rname: str, rule: dict, v: VenueState,
                   now: float, tier: str) -> None:
        legs = rule["legs"]
        ws = [v.win.get(l) for l in legs]
        if any(w is None for w in ws):
            return
        for w in ws:
            if w.fill(now) < MIN_FILL:
                self.count(f"{rname}:underfill")
                return
            if w.vol < MIN_VOL_USD:
                self.count(f"{rname}:low_volume")
                return
            if w.count < MIN_TRADES:
                self.count(f"{rname}:low_trades")
                return
        if len(ws) > 1:
            vols = [w.vol for w in ws]
            if max(vols) - min(vols) < 1.0:
                self.count(f"{rname}:duplicate_legs")
                return
        thr = rule["cvd"][tier]
        s_thr = rule["short_cvd"][tier]
        o_thr = rule["obi"][tier]
        net_thr = rule["net_usd"][tier]
        floor = rule["net_floor_pct"][tier]
        cvd = {l: w.cvd for l, w in zip(legs, ws)}
        nets = {l: w.net for l, w in zip(legs, ws)}
        scvd = v.short.cvd
        obi = v.obi_src("short")
        side = None
        path = "PCT"
        for s, sgn in (("BUY", 1.0), ("SELL", -1.0)):
            pct_ok = (all(cvd[l] * sgn >= thr[l] for l in legs)
                      and scvd * sgn >= s_thr and obi * sgn >= o_thr)
            if pct_ok:
                side, path = s, "PCT"
                break
            if net_thr:
                usd_ok = (all(nets[l] * sgn >= net_thr[l] for l in legs)
                          and all(cvd[l] * sgn >= floor for l in legs)
                          and scvd * sgn >= s_thr * 0.5
                          and obi * sgn >= o_thr * 0.5)
                if usd_ok:
                    side, path = s, "USD-NET"
                    break
        if side is None:
            self.count(f"{rname}:flow_weak")
            return
        ok, why = self.structure_ok(sym, rule, side, tier)
        if not ok:
            self.count(f"{rname}:struct_{why}")
            return
        ar = f"{sym}|{rname}"
        lead = legs[0]
        if abs(cvd[lead]) < thr[lead] * rule["rearm"]:
            self.armed[ar] = True
        if rule["edge"] and not self.armed.get(ar, True):
            self.count(f"{rname}:already_fired")
            return
        moves = {l: w.move(v.last_px) for l, w in zip(legs, ws)}
        vwapd = {l: w.vwap_dist(v.last_px) for l, w in zip(legs, ws)}
        caps = rule["max_move"][tier]
        sgn = 1.0 if side == "BUY" else -1.0
        for l in legs:
            cap = float(caps.get(l, 1e9))
            if moves[l] * sgn > cap:
                self.count(f"{rname}:extended")
                return
        if vwapd[lead] * sgn > float(rule["max_vwap"]):
            self.count(f"{rname}:vwap_ext")
            return
        key = f"{sym}|{rname}|{side}"
        cd = float(rule["cooldown"][tier]) * 60
        if now - self.last_alert.get(key, 0.0) < cd:
            self.count(f"{rname}:cooldown")
            return
        skey = f"{sym}|ANY|{side}"
        if now - self.last_alert.get(skey, 0.0) < 20 * 60:
            self.count(f"{rname}:sym_dup")
            return
        if now - self.last_alert.get(f"{sym}|DUP", 0.0) < 90:
            self.count(f"{rname}:sym_dup_sec")
            return
        if self.alerts_today >= MAX_ALERTS_DAY:
            self.count(f"{rname}:day_cap")
            return
        cap = MAJOR_CAP_DAY if tier == "major" else ALT_CAP_DAY
        if self.cap_count.get(sym, 0) >= cap:
            self.count(f"{rname}:sym_cap")
            return
        lead_score = abs(cvd[lead]) / max(abs(moves[lead]), 0.05)
        signed = moves[lead] * sgn
        if signed < -0.30:
            stage = "COUNTER-MOVE (price against flow)"
        elif lead_score >= 6 and abs(moves[lead]) <= 0.8:
            stage = "EARLY (flow leads price)"
        elif lead_score >= 3:
            stage = "BUILDING"
        else:
            stage = "MOVING"
        accel = abs(scvd) / max(abs(cvd[lead]), 0.1)
        accel_tag = "ACCELERATING" if accel >= 1.5 else "STEADY" if accel >= 0.5 else "DECAYING"
        self.armed[ar] = False
        self.last_alert[key] = now
        self.last_alert[skey] = now
        self.last_alert[f"{sym}|DUP"] = now
        self.alerts_today += 1
        self.cap_count[sym] = self.cap_count.get(sym, 0) + 1
        lbl = f"{rname} {side}"
        self.today_counts[lbl] = self.today_counts.get(lbl, 0) + 1
        self.signals += 1
        self.count(f"{rname}:signal")
        self.spawn(self.emit(sym, rname, rule, side, tier, path, v, now,
                             cvd, nets, moves, vwapd, scvd, obi,
                             lead_score, stage, accel, accel_tag))

    # ---------- alert body ----------
    @staticmethod
    def flow_lines(tag: str, v: VenueState, legs: list[str], side: str,
                   now: float) -> list[str]:
        sgn = 1.0 if side == "BUY" else -1.0
        out = []
        fills = ", ".join(f"{k} {w.fill(now)*100:.0f}%" for k, w in v.win.items())
        out.append(f"{tag} data fill: {fills}")
        for l in legs:
            w = v.win.get(l)
            if w is None:
                continue
            out.append(f"{tag} CVD% ({l}): {w.cvd:+.2f}% | move {w.move(v.last_px):+.2f}% | "
                       f"VWAP dist {w.vwap_dist(v.last_px):+.2f}% | vol {usd(w.vol)} | "
                       f"trades {w.count}")
            out.append(f"{tag} Flow ({l}): IN {usd(max(w.buy,0))} | "
                       f"OUT {usd(max(w.sell,0))} | NET {money(w.net)}")
            out.append(f"{tag} Size ({l}): whale {money(w.whale_net*sgn)} | "
                       f"mid {money(w.mid_net*sgn)} | retail {money(w.retail_net*sgn)} | "
                       f"avg trade {usd(w.avg_trade)}")
            out.append(f"{tag} source ({l}): {w.source(side)}")
        out.append(f"{tag} CVD% (15m): {v.short.cvd:+.2f}% | NET {money(v.short.net)} | "
                   f"fill {v.short.fill(now)*100:.0f}%")
        out.append(f"{tag} OBI: 15m {v.obi_src('short'):+.4f} | now {v.obi_now:+.4f} | "
                   f"spread {v.spread_bps:.2f} bps")
        f = int(v.fast.window // 60)
        opp = side == "BUY"
        r = v.short.side_rate(v.fast, not opp)
        rate = f"{r:.2f}x" if r is not None else "n/a"
        sudden = "SUDDEN OPPOSITE PRESSURE" if (r is not None and r >= 2.0) else "normal"
        out.append(f"{tag} exit pressure ({f}m): {'SELL' if opp else 'BUY'} "
                   f"{usd(v.short.side_vol(v.fast, not opp))} | rate {rate} [{sudden}]")
        return out

    def struct_lines(self, sym: str, side: str, now: float) -> list[str]:
        out = []
        want = "bullish" if side == "BUY" else "bearish"
        hits = []
        for fr in STRUCT_FRAMES:
            res = self.st(sym, fr).get("res")
            if not res:
                out.append(f"Structure {fr}: loading history")
                continue
            out.append(f"Structure {fr}: swing {str(res['swing_trend']).capitalize()} | "
                       f"internal {str(res['internal_trend']).capitalize()} | "
                       f"{res['regime']} | fake breaks rejected {res['rejected']}")
            e = res.get("ema")
            if e is None:
                out.append(f"EMA{EMA_PERIOD} ({fr}): warming ({res['bars']} bars)")
            else:
                pos = "ABOVE" if res["ema_trend"] == "bullish" else "BELOW" if res["ema_trend"] == "bearish" else "AT"
                out.append(f"EMA{EMA_PERIOD} ({fr}): {e:.8g} | close {res['close']:.8g} | "
                           f"{pos} ({res['ema_trend']}) | dist {res['ema_dist']:+.2f}% | "
                           f"slope {res['ema_slope']:+.3f}%")
            if res.get("box_high") and res.get("box_low"):
                out.append(f"Range box {fr}: {res['box_low']:g} - {res['box_high']:g} | "
                           f"ATR {res['atr']:g}")
            if res.get("divergence"):
                out.append(f"CVD divergence {fr}: {res['divergence']}")
            for key in ("internal_event", "swing_event"):
                ev = res.get(key)
                if not ev:
                    continue
                age = (now - float(ev["ts"])) / 3600.0
                tag = "" if ev["type"] == want else "[opposite] "
                hits.append(f"{tag}{fr} {key.split('_')[0]} {ev['type'].capitalize()} "
                            f"CHoCH {age:.1f}h ago level {ev['level']:g} "
                            f"disp {ev.get('disp',0.0):.2f}x")
        out.append("CHoCH events: " + ("; ".join(hits) if hits else "none yet"))
        return out

    async def emit(self, sym: str, rname: str, rule: dict, side: str, tier: str,
                   path: str, v: VenueState, now: float, cvd: dict, nets: dict,
                   moves: dict, vwapd: dict, scvd: float, obi: float,
                   lead: float, stage: str, accel: float, accel_tag: str) -> None:
        base = self.base_of.get(sym, sym)
        legs = rule["legs"]
        sessions = self.sessions(now)
        fv = self.fut.get(sym)
        lead_leg = legs[0]
        sw0 = v.win.get(lead_leg)
        fw0 = fv.win.get(lead_leg) if fv is not None else None

        if fv is not None and sw0 is not None and fw0 is not None and sw0.vol > 0 and fw0.vol > 0:
            s_side = "BUY" if sw0.net > 0 else "SELL"
            f_side = "BUY" if fw0.net > 0 else "SELL"
            venue_tag = "SAME SIDE" if s_side == f_side else "SPLIT (important)"
            venue_line = f"VENUE: SPOT {s_side} / FUT {f_side} -> {venue_tag}"
            size_line = (f"Whales spot {money(sw0.whale_net)} fut {money(fw0.whale_net)} | "
                         f"Mids spot {money(sw0.mid_net)} fut {money(fw0.mid_net)} | "
                         f"Retail spot {money(sw0.retail_net)} fut {money(fw0.retail_net)}")
        else:
            venue_line = "VENUE: SPOT ONLY"
            size_line = ""

        lines = [
            f"Symbol: {sym}",
            f"Tier: {tier.upper()} | trigger path: {path}",
            f"Rule: {rname} | legs {' + '.join(legs)}",
            f"Direction: {side}",
            f"Stage: {stage}",
            f"Price: {v.last_px:.8g}",
            venue_line,
        ]
        if size_line:
            lines.append(size_line)
        lines.append(f"Structure gate: {rule['trend_frame']} swing / {rule['timing_frame']} internal")
        lines.append("--- SMC / ICT STRUCTURE + EMA ---")
        lines += self.struct_lines(sym, side, now)
        lines.append("--- SPOT ORDER FLOW ---")
        lines += self.flow_lines("Spot", v, legs, side, now)
        lines.append(f"Spot flow accel (15m/{legs[0]}): {accel:.2f}x [{accel_tag}]")
        lines.append("--- FUTURES ORDER FLOW + RAW OI ---")

        if fv is None:
            lines.append("Futures: coin not listed on perp venue (spot-only)")
            lines += self.oi.lines(base)
            move = v.win[legs[0]].move(v.last_px) if legs[0] in v.win else 0.0
            lines.append("--- OI MEANING ---")
            lines += self.oi_interpretation(base, move)
        else:
            lines += self.flow_lines("Futures", fv, legs, side, now)
            gok, gr = self.futures_gate(sym, side, legs)
            lines.append(f"Futures gate: {'ALIGNED' if gok else 'NOT ALIGNED'} ({gr})")
            last_txt = f"{now - fv.last_trade:.0f}s" if fv.last_trade > 0 else "n/a"
            lines.append(f"Futures feed: trades {fv.trade_msgs} msgs | "
                         f"book {fv.book_msgs} msgs | "
                         f"last trade {last_txt}")
            lines += self.oi.lines(base)
            move = v.win[legs[0]].move(v.last_px) if legs[0] in v.win else 0.0
            lines.append("--- OI MEANING ---")
            lines += self.oi_interpretation(base, move)

        lines.append("--- TIME ---")
        lines.append(f"Sessions: {', '.join(sessions) or 'off-session'}")
        lines.append(f"UTC: {stamp(now, 0.0)}")
        lines.append(f"{TZ_LBL}: {stamp(now, TZ_OFF)}")
        lines.append(f"Alerts today: {self.alerts_today} | {sym} today: "
                     f"{self.cap_count.get(sym,0)}")
        title = f"{sym} {'SPOT+FUT' if fv is not None else 'SPOT'} {side} [{rname}]"
        tags = "green_circle" if side == "BUY" else "red_circle"
        log.info("[%s] %s | path=%s tier=%s", sym, title, path, tier)
        await self.ntfy.send_full(title, lines, "high", tags)

    # ---------- sessions / diag / save ----------
    @staticmethod
    def sessions(now: float) -> list[str]:
        h = datetime.fromtimestamp(now, timezone.utc).hour
        out = []
        for name, (a, b) in (("Asia", (0, 8)), ("London", (7, 16)), ("New York", (12, 21))):
            if (a <= h < b) if a <= b else (h >= a or h < b):
                out.append(name)
        return out

    def session_alert(self, now: float) -> None:
        key = tuple(self.sessions(now))
        if key == self._sess_key:
            return
        self._sess_key = key
        if now - self.stream_start < 90:
            return
        top = sorted(self.spot.items(), key=lambda kv: abs(kv[1].short.cvd),
                     reverse=True)[:6]
        lines = [f"UTC: {stamp(now,0.0)}", f"{TZ_LBL}: {stamp(now,TZ_OFF)}",
                 f"Sessions: {', '.join(key) or 'off-session'}",
                 f"Symbols: {len(self.spot)} | majors "
                 f"{sum(1 for t in self.tier.values() if t=='major')}",
                 f"Futures live: {sum(1 for f in self.fut.values() if f.trade_msgs>0)}"
                 f"/{len(self.fut)}", "Top 15m spot CVD:"]
        for sym, v in top:
            fv = self.fut.get(sym)
            ftxt = f"{fv.short.cvd:+.2f}%" if fv else "n/a"
            lines.append(f"  {sym} [{self.tier.get(sym)}]: spot {v.short.cvd:+.2f}% | "
                         f"fut {ftxt} | OBI {v.obi_now:+.4f} | px {v.last_px:.8g}")
        self.spawn(self.ntfy.send_full(f"Session: {', '.join(key) or 'Off-session'}",
                                       lines, "default", "clock"))

    async def diag_loop(self) -> None:
        while not await self.sleep_or_stop(30 * 60):
            if not self.connected:
                continue
            log.info("[DIAG] up=%.1fh signals=%d alerts_today=%d eval=%d err=%d "
                     "spot=%d fut_live=%d oi=%d",
                     (time.time() - self.stream_start) / 3600, self.signals,
                     self.alerts_today, self.eval_cycles, self.eval_errors,
                     len(self.spot),
                     sum(1 for f in self.fut.values() if f.trade_msgs > 0),
                     len(self.oi.now))
            counts, self.blocks = self.blocks, {}
            groups: dict[str, dict[str, int]] = {}
            for k, n in counts.items():
                g, r = k.split(":", 1)
                groups.setdefault(g, {})[r] = n
            for g, dd in sorted(groups.items()):
                tot = sum(dd.values()) or 1
                parts = " ".join(f"{r}={n/tot*100:.0f}%"
                                 for r, n in sorted(dd.items(), key=lambda kv: -kv[1]))
                log.info("[DIAG] %s gates: %s", g, parts)

    async def save_loop(self) -> None:
        while not await self.sleep_or_stop(60):
            await asyncio.to_thread(self.save_state)

    async def daily_loop(self) -> None:
        while not self.stop.is_set():
            now = datetime.now(timezone.utc)
            nxt = (now + timedelta(days=1)).replace(hour=0, minute=0, second=2,
                                                    microsecond=0)
            if await self.sleep_or_stop((nxt - now).total_seconds()):
                return
            ranked = sorted(self.cap_count.items(), key=lambda kv: -kv[1])[:8]
            lines = [f"Signal summary {self.day}", f"Alerts sent: {self.alerts_today}"]
            lines += [f"{k}: {v}" for k, v in sorted(self.today_counts.items())]
            lines.append("Most active: " + (", ".join(f"{s} x{n}" for s, n in ranked) or "n/a"))
            await self.ntfy.send_full(f"Daily summary {self.day}", lines,
                                      "default", "chart_with_upwards_trend")
            self.day = utc_day()
            self.alerts_today = 0
            self.cap_count = {}
            self.today_counts = {}
            cut = time.time() - 86400
            self.last_alert = {k: v for k, v in self.last_alert.items() if v > cut}
            await asyncio.to_thread(self.save_state)

    # ---------- run ----------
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
        for s in symbols:
            self.spot[s] = VenueState(DEPTH_LEVELS)
        await self.hl_meta()
        for s in symbols:
            if self.base_of.get(s) in self.hl_coins:
                self.fut[s] = VenueState(5)
        await asyncio.to_thread(self.load_state)
        log.info("[BOOT] SMC+EMA%d | rules=%s | majors=%d | depth@%dms | "
                 "FUT_ENABLED=%s REQUIRE_OI=%s | alert_max_bytes=%d",
                 EMA_PERIOD, ",".join(RULES), sum(1 for t in self.tier.values() if t == "major"),
                 DEPTH_MS, FUT_ENABLED, FUT_REQUIRE_OI, ALERT_MAX_BYTES)
        tasks = [asyncio.create_task(c) for c in (
            self.spot_ws(symbols), self.fut_ws(), self.oi_loop(),
            self.eval_loop(), self.diag_loop(), self.save_loop(), self.daily_loop())]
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
