#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
flow_engine.py (v8.4)
1. Binance Spot-Only Whale / Mid / Retail + Absorption Engine (CHoCH & EMA25 removed):
   - Fixed per-tier USD trade-size cutoffs on Binance Spot only:
       * BTC / ETH: Retail < $10K | Mid $10K-$100K | Whale >= $100K
       * SOL / BNB / XRP / DOGE: Retail < $5K | Mid $5K-$50K | Whale >= $50K
       * Alts: Retail < $2K | Mid $2K-$25K | Whale >= $25K
   - Combined 15m + 30m + 1h alert (all three aligned + divergence/absorption)
   - Separate 4h alert (longer cooldown, zero minor buy/sell noise)
   - Clear Urdu local analysis explaining Whale, Mid (TWAP), and Retail behavior
2. MARKET FLOW (old logic: BUY / SELL / کوئی ٹریڈ نہیں + 15m+30m+1h alignment + lean); HTF SPOT removed.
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


ENGINE_VERSION = "v8.4"
MAX_SYMBOLS = ienv("FE_MAX_SYMBOLS", 35)
DEPTH_LEVELS = ienv("FE_DEPTH_LEVELS", 20)
DEPTH_MS = ienv("FE_DEPTH_MS", 100)
EVAL_SEC = fenv("FE_EVAL_SEC", 1.0)
BUCKET = fenv("FE_BUCKET", 5.0)
LONG_BUCKET = fenv("FE_LONG_BUCKET", 30.0)
STALE_SEC = fenv("FE_STALE_SEC", 45.0)
WARMUP_SEC = fenv("FE_WARMUP_SEC", 5.0)
SPREAD_MAX_BPS = fenv("FE_SPREAD_MAX_BPS", 60.0)
TAPE_MAX = ienv("FE_TAPE_MAX", 12000)
TAPE_BUCKET = fenv("FE_TAPE_BUCKET", 5.0)
TAPE_KEEP = fenv("FE_TAPE_KEEP", 1800.0)
PROF_BUCKET_SEC = fenv("FE_PROF_BUCKET_SEC", 30.0)
BOOT_MIN = ienv("FE_BOOT_MINUTES", 240)
ALERT_MAX_BYTES = max(400, min(ienv("FE_ALERT_MAX_BYTES", 1500), 4000))
MAX_ALERTS_DAY = ienv("FE_MAX_ALERTS_DAY", 30)
MAJOR_CAP_DAY = ienv("FE_MAJOR_CAP_DAY", 2)
ALT_CAP_DAY = ienv("FE_ALT_CAP_DAY", 1)
TZ_OFF = fenv("FE_TZ_OFFSET", 5.0)
TZ_LBL = senv("FE_TZ_LABEL", "PKT")
OI_POLL_SEC = fenv("FE_OI_POLL_SEC", 30.0)
FUT_ENABLED = benv("FE_FUT_ENABLED", True)
FUT_MULT = fenv("FE_FUT_MULT", 0.65)
WIN_REC_SEC = fenv("FE_WINDOW_RECONCILE_SEC", 60.0)
PROF_REC_SEC = fenv("FE_PROFILE_RECONCILE_SEC", 120.0)
AVG_REC_SEC = fenv("FE_AVG_RECONCILE_SEC", 120.0)
WMR_ENABLED = benv("FE_WMR_ENABLED", True)
WMR_3TF_GAP_MIN = fenv("FE_WMR_3TF_GAP_MIN", 60.0)
WMR_4H_GAP_MIN = fenv("FE_WMR_4H_GAP_MIN", 120.0)
WMR_GLOBAL_GAP_MIN = fenv("FE_WMR_GLOBAL_GAP_MIN", 10.0)
WMR_MEGA_MAJORS = {"BTC", "ETH"}
WMR_LARGE_MAJORS = {"SOL", "BNB", "XRP", "DOGE"}


def spot_wmr_cuts(base: str, avg_trade: float = 0.0) -> tuple[float, float]:
    """USD trade-size cutoffs (mid_cut, whale_cut) for Binance Spot, with optional dynamic floor."""
    b = str(base or "").upper()
    if b in WMR_MEGA_MAJORS:
        mc, wc = 10_000.0, 100_000.0
    elif b in WMR_LARGE_MAJORS:
        mc, wc = 5_000.0, 50_000.0
    else:
        mc, wc = 2_000.0, 25_000.0
    if avg_trade > 0.0:
        wc = max(wc, avg_trade * 8.0)
        mc = max(mc, avg_trade * 2.5)
    return mc, wc


def spot_wmr_mins(base: str) -> dict[str, float]:
    """Minimum net Whale USD activity per timeframe to suppress minor noise."""
    b = str(base or "").upper()
    if b in WMR_MEGA_MAJORS:
        return {"15m": 250_000.0, "30m": 400_000.0, "1h": 700_000.0, "4h": 1_500_000.0}
    if b in WMR_LARGE_MAJORS:
        return {"15m": 100_000.0, "30m": 180_000.0, "1h": 300_000.0, "4h": 600_000.0}
    return {"15m": 40_000.0, "30m": 75_000.0, "1h": 125_000.0, "4h": 250_000.0}


def spot_wmr_label(base: str) -> str:
    mc, wc = spot_wmr_cuts(base)
    return f"R<{usd(mc).replace('.00', '')} | M {usd(mc).replace('.00', '')}-{usd(wc).replace('.00', '')} | W>={usd(wc).replace('.00', '')}"

REST = senv("BINANCE_REST_BASE", "https://data-api.binance.vision").rstrip("/")
WS = senv("BINANCE_WS_BASE", "wss://data-stream.binance.vision/stream").rstrip("/")
HL_REST = senv("HL_REST", "https://api.hyperliquid.xyz/info").strip()
HL_WS = senv("HL_WS", "wss://api.hyperliquid.xyz/ws").strip()
STATE_FILE = senv("FE_STATE_FILE", "flow_engine_state.json")
LOG_FILE = senv("FE_LOG_FILE", "flow_engine.log")

MAJORS = [
    "BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK",
    "TRX", "DOT", "LTC", "SUI", "NEAR", "APT", "BCH", "UNI", "AAVE",
    "ETC", "FIL", "ATOM", "ARB", "OP", "INJ", "TON", "PAXG"
]
MAJOR_SET = set(MAJORS)

STABLES = {
    "USDC", "BUSD", "TUSD", "FDUSD", "DAI", "EUR", "GBP", "AEUR", "EURI",
    "USDP", "USDE", "USDS", "USDG", "USD1", "PYUSD", "RLUSD", "BFUSD",
    "XUSD", "TRY", "UST", "USTC", "USDD", "FRAX", "LUSD", "GUSD", "CRVUSD",
    "GHO", "USDJ", "USDB", "RWUSD", "U"
}
COMMODITY = {"PAXG", "XAUT", "XAU", "XAG", "SLV", "GLD", "IAU", "XPT", "XPD"}
EQUITY = {
    "NVDA", "TQQQ", "SQQQ", "QQQ", "MSTR", "GOOGL", "GOOG", "SOXL", "SOXS",
    "CRCL", "INTC", "AAPL", "MSFT", "TSLA", "AMZN", "META", "NFLX", "AMD",
    "COIN", "HOOD", "PLTR", "SPY", "IWM", "DIA", "VOO", "TLT", "HYG", "LQD",
    "ARKK", "IBIT", "FBTC", "GBTC", "ETHE", "BITX", "MU", "UNH", "JNJ",
    "WMT", "JPM", "BAC", "XOM", "CVX", "PFE", "KO", "DIS", "BA", "GE",
    "ORCL", "CRM", "ADBE", "PYPL", "SHOP", "UBER", "LYFT", "ABNB", "RBLX",
    "DKNG", "SOFI", "AFRM", "UPST", "BRK", "V", "MA"
}
LEV_SUFFIX = ("UP", "DOWN", "BULL", "BEAR")

# 5m completely removed; 15m, 30m, 1h, 4h active for order flow
WINDOWS = {
    "15m": 900.0,
    "30m": 1800.0,
    "1h": 3600.0,
    "2h": 7200.0,
    "4h": 14400.0,
}
SPOT_EXTRA_WINDOWS = {
    "8h": 28800.0,
}
PROFILE_WINDOWS = {
    "1h": 3600.0,
    "4h": 14400.0,
}
SESSIONS = [("Asia", 0, 8), ("London", 7, 16), ("New York", 12, 21)]

THRESHOLDS = {
    "major": {
        "fill": {"15m": 0.55, "30m": 0.60, "1h": 0.65, "4h": 0.70},
        "min_vol": {"15m": 400000.0, "30m": 750000.0, "1h": 1400000.0, "4h": 4000000.0},
        "cvd": {"15m": 1.10, "30m": 1.25, "1h": 1.40, "4h": 1.60},
        "net": {"15m": 350000.0, "30m": 600000.0, "1h": 1000000.0, "4h": 2500000.0},
        "obi_now": 0.018,
        "obi_15m": 0.010,
        "obi_30m": 0.008,
        "foot_ratio": 3.0,
        "foot_min_vol": 40000.0,
        "foot_stacked": 2,
        "absorb_share": 0.58,
        "absorb_move_max": 0.35,
        "absorb_obi": 0.010,
        "absorb_min_vol": 300000.0,
        "sweep_tol": 0.0005,
        "reclaim_tol": 0.0005,
        "sweep_look": 900.0,
        "vp_tol": 0.0025,
        "min_score": 8.5,
        "cooldown_min": 60.0,
    },
    "alt": {
        "fill": {"15m": 0.60, "30m": 0.65, "1h": 0.70, "4h": 0.75},
        "min_vol": {"15m": 100000.0, "30m": 180000.0, "1h": 350000.0, "4h": 1000000.0},
        "cvd": {"15m": 2.00, "30m": 2.20, "1h": 2.50, "4h": 2.80},
        "net": {"15m": 100000.0, "30m": 180000.0, "1h": 320000.0, "4h": 800000.0},
        "obi_now": 0.030,
        "obi_15m": 0.018,
        "obi_30m": 0.012,
        "foot_ratio": 3.5,
        "foot_min_vol": 12000.0,
        "foot_stacked": 2,
        "absorb_share": 0.62,
        "absorb_move_max": 0.45,
        "absorb_obi": 0.018,
        "absorb_min_vol": 80000.0,
        "sweep_tol": 0.0010,
        "reclaim_tol": 0.0010,
        "sweep_look": 900.0,
        "vp_tol": 0.0035,
        "min_score": 8.5,
        "cooldown_min": 60.0,
    },
}

MARKET_CFG = {
    "windows": [("15m", 1.0), ("30m", 1.5), ("1h", 2.0), ("4h", 3.5)],
    "min_gross": fenv("FE_MARKET_MIN_GROSS", 10_000_000.0),
    "min_net": fenv("FE_MARKET_MIN_NET", 500_000.0),
    "min_bias": fenv("FE_MARKET_MIN_BIAS", 5.0),
    "min_fill": fenv("FE_MARKET_MIN_FILL", 0.60),
    "min_coins": ienv("FE_MARKET_MIN_COINS", 6),
    "min_breadth": fenv("FE_MARKET_MIN_BREADTH", 0.62),
    "gap_min": fenv("FE_MARKET_GAP_MIN", 60.0),
    "global_gap_min": fenv("FE_MARKET_GLOBAL_GAP_MIN", 60.0),
    "flip_gap_min": fenv("FE_MARKET_FLIP_GAP_MIN", 5.0),
    "top_n": ienv("FE_MARKET_TOP_N", 6),
    "fut_mult": fenv("FE_MARKET_FUT_MULT", 0.35),
}

# Dynamic Local Analysis Scorecard weights & ratio thresholds (tunable via flow_engine.yml)
LOCAL_CFG = {
    "w_tf": fenv("FE_LA_W_TF", 45.0),
    "w_delta": fenv("FE_LA_W_DELTA", 20.0),
    "w_abs": fenv("FE_LA_W_ABS", 15.0),
    "w_wmr": fenv("FE_LA_W_WMR", 10.0),
    "w_micro": fenv("FE_LA_W_MICRO", 10.0),
    "strong_min": fenv("FE_LA_STRONG_MIN", 65.0),
    "trade_min": fenv("FE_LA_TRADE_MIN", 40.0),
    "early_min": fenv("FE_LA_EARLY_MIN", 25.0),
    "lean_min": fenv("FE_LA_LEAN_MIN", 12.0),
    "exhaust_pct": fenv("FE_LA_EXHAUST_PCT", 20.0),
    "accel_pct": fenv("FE_LA_ACCEL_PCT", 8.0),
    "abs_range_pct": fenv("FE_LA_ABS_RANGE_PCT", 0.35),
    "trap_fut_ratio": fenv("FE_LA_TRAP_FUT_RATIO", 3.0),
}

ROW_FIELDS = 17
SNAP_LOOKBACK_SEC = 300.0
SNAP_KEEP = 24
MUTE_LOG_SEC = 300.0
GEMINI_API_KEY = senv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = senv("GEMINI_MODEL", "gemini-2.5-flash-lite").strip()

AI_SYSTEM_PROMPT = (
    "تم ایک ماہر Crypto Order Flow اینالسٹ ہو۔ دیے گئے MARKET FLOW ڈیٹا کا تجزیہ کر کے "
    "صرف مختصر اردو میں (زیادہ سے زیادہ 4 چھوٹی سطروں اور 350 حروف کے اندر) جواب دو تاکہ میسج کٹے نہیں:\n"
    "قوانین:\n"
    "1) اگر 4h SPOT اور 4h FUT دونوں منفی ہوں تو 15m/30m BUY کو صرف Pullback سمجھو؛ اگر 4h دونوں مثبت ہوں تو 30m SELL کو Pullback سمجھو۔\n"
    "2) SELL میں اگر SPOT whales بڑے مثبت ہوں (+$5M+) یا 15m/30m پلٹ چکے ہوں تو TRAP/LAGGING بتاؤ۔ اگر 1h/4h FUT نمبر ایک جیسے ہوں تو WAIT (Glitch) اور اگر BTC spot منفی ہو مگر FUT پمپ کرے تو TRAP بتاؤ۔\n"
    "3) اگر 15m/30m میں SPOT اور FUT مخالف ہوں تو WAIT بتاؤ۔ BTC کا سمت میں ہونا لازمی دیکھو۔\n"
    "4) 7:20-7:45 PM PKT (NY open) پر احتیاط لکھو۔\n"
    "5) اگر ٹریڈ بنے تو R:R لازمی دو: عام موو پر 1:1 یا 1:2، اور اگر score 50+ ہو اور دونوں Whales + 4h ایک سمت میں ہوں (بڑا پمپ/ڈمپ) تو 1:3 کے حساب سے SL (حالیہ سوئنگ/15m VWAP) اور TP بتاؤ۔ کوئی فرضی قیمت نہ بناؤ۔\n"
    "فارمیٹ:\n"
    "فیصلہ: [STRONG BUY / STRONG SELL / WAIT / TRAP]\n"
    "وجہ: [1 مختصر سطر]\n"
    "ٹریڈ پلان: [R:R اور SL/TP اصول، یا کوئی ٹریڈ نہیں]"
)
log = logging.getLogger("fe")


# ========================= LOGGING =========================
def setup_logging() -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fmt.converter = time.gmtime
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fh = RotatingFileHandler(
        LOG_FILE, maxBytes=8 * 1024 * 1024, backupCount=2, encoding="utf-8")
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


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


def stamp(ts: float, off: float = 0.0) -> str:
    d = datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=float(off))
    return d.strftime("%Y-%m-%d %I:%M:%S %p")


def utc_day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(
        ts if ts is not None else time.time(), timezone.utc
    ).strftime("%Y-%m-%d")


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
                    if r.status >= 500 and attempt < 3:
                        w = min(2.0 ** attempt, 10.0)
                        log.warning("[NTFY] HTTP %s for %s -> retry in %.1fs", r.status, title, w)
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
                if attempt < 3:
                    await asyncio.sleep(min(2.0 ** attempt, 10.0))
        return False

    async def send_full(self, title: str, lines: list[str], prio: str = "high",
                        tags: str = "") -> bool:
        parts = chunk_lines([clean(x) for x in lines if x is not None],
                            ALERT_MAX_BYTES)
        n = len(parts)
        if n > 3:
            log.info("[NTFY] %s split into %d parts", title, n)
        ok = True
        for i, part in enumerate(parts, 1):
            t = title if n == 1 else f"{title} [{i}/{n}]"
            sent = await self.send(t, "\n".join(part), prio, tags)
            ok = sent and ok
        return ok


# ========================= ROLLING TRADE WINDOW =========================
class Window:
    __slots__ = ("sec", "bucket", "mid_cut", "whale_cut", "b", "buy", "sell", "count",
                 "start", "last", "wb", "ws", "mb", "ms", "rb", "rs", "pq", "q", "_rec",
                 "live_start_ts", "live_vol", "live_count",
                 "whale_count", "retail_count")

    def __init__(self, sec: float, bucket: float,
                 mid_cut: float = 0.0, whale_cut: float = 0.0) -> None:
        self.sec = float(sec)
        self.bucket = float(bucket)
        self.mid_cut = float(mid_cut)
        self.whale_cut = float(whale_cut)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = self.sell = 0.0
        self.count = 0
        self.start = self.last = 0.0
        self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0
        self.pq = self.q = 0.0
        self._rec = 0.0
        self.live_start_ts = 0.0
        self.live_vol = 0.0
        self.live_count = 0
        self.whale_count = self.retail_count = 0

    def _cur(self, ts: float) -> list[float]:
        bid = int(ts // self.bucket)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([float(bid), 0.0, 0.0, 0.0, 0.0,
                           0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                           0.0, 0.0, 0.0, 0.0])
        return self.b[-1]

    def add(self, buy: float, sell: float, ts: float, px: float,
            force_mid: bool = False, is_live: bool = True) -> None:
        quote = buy + sell
        if px <= 0 or quote <= 0:
            return
        if self.start == 0.0:
            self.start = ts
        c = self._cur(ts)
        # Bootstrap/non-live path: keep total/CVD/VWAP in bucket, NEVER pollute W/M/R or live counters
        if not is_live:
            if buy > 0:
                c[1] += buy
                self.buy += buy
            if sell > 0:
                c[2] += sell
                self.sell += sell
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
            return

        # Live path: track true live coverage & sample counts
        if self.live_start_ts == 0.0:
            self.live_start_ts = ts
        self.live_vol += quote
        self.live_count += 1
        c[15] += 1.0
        c[16] += quote

        tot = self.buy + self.sell
        if force_mid:
            cat = 1
        elif self.whale_cut > 0.0 and self.mid_cut > 0.0:
            live_avg = (self.live_vol / self.live_count) if self.live_count >= 20 else 0.0
            wc = max(self.whale_cut, live_avg * 8.0) if live_avg > 0.0 else self.whale_cut
            mc = max(self.mid_cut, live_avg * 2.5) if live_avg > 0.0 else self.mid_cut
            if quote >= wc:
                cat = 0
            elif quote >= mc:
                cat = 1
            else:
                cat = 2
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
        if cat == 0:
            self.whale_count += 1
            c[13] += 1.0
        elif cat == 2:
            self.retail_count += 1
            c[14] += 1.0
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
        count = whale_c = retail_c = live_c = 0
        live_v = 0.0
        for c in self.b:
            buy += c[1]
            sell += c[2]
            count += int(c[3])
            wb += c[5]
            ws += c[6]
            mb += c[7]
            ms += c[8]
            rb += c[9]
            rs += c[10]
            pq += c[11]
            q += c[12]
            if len(c) > 13:
                whale_c += int(c[13])
            if len(c) > 14:
                retail_c += int(c[14])
            if len(c) > 15:
                live_c += int(c[15])
            if len(c) > 16:
                live_v += c[16]
        self.buy, self.sell, self.count = buy, sell, count
        self.wb, self.ws = wb, ws
        self.mb, self.ms = mb, ms
        self.rb, self.rs = rb, rs
        self.pq, self.q = pq, q
        self.whale_count, self.retail_count = whale_c, retail_c
        self.live_count = live_c
        self.live_vol = live_v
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
            self.buy -= c[1]
            self.sell -= c[2]
            self.count -= int(c[3])
            self.wb -= c[5]
            self.ws -= c[6]
            self.mb -= c[7]
            self.ms -= c[8]
            self.rb -= c[9]
            self.rs -= c[10]
            self.pq -= c[11]
            self.q -= c[12]
            self.whale_count = max(0, self.whale_count - int(c[13]))
            self.retail_count = max(0, self.retail_count - int(c[14]))
            self.live_count = max(0, self.live_count - int(c[15]))
            self.live_vol = max(0.0, self.live_vol - c[16])
        if self.count <= 0:
            self.count = 0
            self.buy = self.sell = 0.0
            self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0
            self.pq = self.q = 0.0
        if self.q <= 0:
            self.q = self.pq = 0.0
        if not self.b:
            self.start = 0.0
            self.live_start_ts = 0.0
            self.live_vol = 0.0
            self.live_count = 0
            self.whale_count = self.retail_count = 0
        else:
            if self.live_vol > (self.buy + self.sell):
                self.live_vol = self.buy + self.sell
            if self.live_start_ts > 0.0 and self.live_start_ts < lim:
                self.live_start_ts = lim
        if now - self._rec >= WIN_REC_SEC:
            self._rec = now
            self.reconcile()

    def normalize(self, now: float) -> None:
        """Sort buckets by time and merge duplicates after out-of-order backfill."""
        merged: dict[float, list[float]] = {}
        for c in self.b:
            row = merged.get(c[0])
            if row is None:
                merged[c[0]] = list(c)
                continue
            for i in range(1, len(row)):
                if i == 4:  # first price: keep the value already stored
                    row[i] = row[i] or c[i]
                else:
                    row[i] += c[i]
        self.b = deque(merged[k] for k in sorted(merged))
        if self.b:
            first = self.b[0][0] * self.bucket
            self.start = min(self.start, first) if self.start > 0 else first
        self.reconcile()
        self.evict(now)

    @property
    def live_dur(self) -> float:
        return max(0.0, self.last - self.live_start_ts) if self.live_start_ts > 0.0 else 0.0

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

    def fill(self, now: float) -> float:
        if not self.dq:
            return 0.0
        return min(1.0, max(0.0, (now - self.dq[0][0]) / self.sec))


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

    def price_stats(self, sec: float, width: float,
                    now: float) -> dict[int, list[float]]:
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
                 "buy", "sell", "count", "_rec", "first_ts")

    def __init__(self, window: float, bucket: float) -> None:
        self.window = float(window)
        self.bucket = float(bucket)
        self.width = 0.0
        self.buckets: OrderedDict[int, dict[int, list[float]]] = OrderedDict()
        self.agg: dict[int, list[float]] = {}
        self.buy = self.sell = 0.0
        self.count = 0
        self._rec = 0.0
        self.first_ts = 0.0

    def set_width(self, width: float) -> None:
        if self.width <= 0 and width > 0:
            self.width = float(width)

    def live_age(self, now: float) -> float:
        if self.first_ts <= 0:
            return 0.0
        return max(0.0, now - self.first_ts)

    def add(self, ts: float, px: float, quote: float, is_buy: bool) -> None:
        if self.width <= 0 or px <= 0 or quote <= 0:
            return
        if self.first_ts <= 0:
            self.first_ts = ts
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
                a[0] += arr[0]
                a[1] += arr[1]
                a[2] += arr[2]
                buy += arr[0]
                sell += arr[1]
                count += int(arr[2])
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
                self.buy -= arr[0]
                self.sell -= arr[1]
                self.count -= int(arr[2])
                agg[0] -= arr[0]
                agg[1] -= arr[1]
                agg[2] -= arr[2]
                if agg[0] <= 1e-9 and agg[1] <= 1e-9 and agg[2] <= 0:
                    self.agg.pop(pid, None)
        if not self.buckets:
            self.first_ts = 0.0
        else:
            oldest_ts = next(iter(self.buckets)) * self.bucket
            if self.first_ts < oldest_ts:
                self.first_ts = oldest_ts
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
        if venue == "SPOT":
            mc, wc = spot_wmr_cuts(base)
        else:
            mc, wc = 0.0, 0.0
        self.win: dict[str, Window] = {
            k: Window(v, BUCKET if v < 3600 else LONG_BUCKET, mc, wc)
            for k, v in WINDOWS.items()
        }
        if venue == "SPOT":
            for k, v in SPOT_EXTRA_WINDOWS.items():
                self.win[k] = Window(v, LONG_BUCKET, mc, wc)
        self.obi: dict[str, AvgWindow] = {
            "15m": AvgWindow(900.0),
            "30m": AvgWindow(1800.0),
            "1h": AvgWindow(3600.0),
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
        oi_usd = oi * oracle if oracle > 0 else 0.0
        out = [f"OI (RAW): {oi:,.4f} {base} | {usd(oi_usd)} notional "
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


# ========================= STRUCTURE =========================
# ========================= ENGINE =========================
class Engine:
    def __init__(self) -> None:
        self.ntfy = Ntfy()
        self.oi = OIBook()
        self.stop = asyncio.Event()
        self.spot: dict[str, VenueState] = {}
        self.fut: dict[str, VenueState] = {}
        self.tier: dict[str, str] = {}
        self.base_of: dict[str, str] = {}
        self.tick_of: dict[str, float] = {}
        self.hl_coins: set[str] = set()
        self.hl_alias: dict[str, str] = {}
        self._bases_set: set[str] = set()
        self.fut_map: dict[str, str] = {}
        self.hl_to_sym: dict[str, str] = {}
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
        self.last_alert: dict[str, tuple[float, float, float]] = {}
        self.day = utc_day()
        self.alerts_today = 0
        self.cap_count: dict[str, int] = {}
        self.today_counts: dict[str, int] = {}
        self.signals = 0
        self.msg_count = 0
        self.eval_cycles = 0
        self.eval_errors = 0
        self._last_market = 0.0
        self._last_market_win: dict[str, float] = {}
        self._market_side = ""
        self._market_score = 0.0
        self._last_long_trap_ts = 0.0
        self._snap_hist: dict[str, deque[tuple[float, float, float]]] = {}
        self._btc_px_hist: deque[tuple[float, float]] = deque(maxlen=240)
        self._last_diag = 0.0
        self._last_wmr: dict[str, float] = {}
        self._last_wmr_global: float = 0.0
        self._last_muted_wait_log: dict[str, float] = {}
        self.boot_done_at = 0.0
        self._disc_at = 0.0
        self._filled_klines: dict[str, set[int]] = {}
        self._last_hist_sample = 0.0
        self._last_snap_sample = 0.0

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

    def oi_key(self, base: str) -> str:
        return self.hl_alias.get(base, base)

    # -------- state --------
    def save_state(self) -> None:
        try:
            d = {
                "saved_at": time.time(),
                "day": self.day,
                "alerts_today": self.alerts_today,
                "cap_count": self.cap_count,
                "today_counts": self.today_counts,
                "last_alert": {k: [float(v[0]), float(v[1]), float(v[2])]
                               for k, v in self.last_alert.items()},
                "armed": self.armed,
                "market_last": self._last_market,
                "market_side": self._market_side,
                "market_score": self._market_score,
                "last_market_win": {k: float(v) for k, v in self._last_market_win.items()},
                "last_long_trap_ts": float(getattr(self, "_last_long_trap_ts", 0.0)),
                "last_4h_snap": {k: [float(v[0]), float(v[1]), float(v[2])] for k, v in getattr(self, "_last_4h_snap", {}).items()},
                "last_wmr": {k: float(v) for k, v in self._last_wmr.items()},
                "last_wmr_global": float(self._last_wmr_global),
                "snap_hist": {k: [list(x) for x in v] for k, v in list(self._snap_hist.items())},
                "btc_px_hist": [[float(ts), float(px)] for ts, px in list(self._btc_px_hist)[-120:]],
                "spot_wins": {
                    sym: {
                        wn: {
                            "start": float(w.start),
                            "last": float(w.last),
                            "live_start_ts": float(w.live_start_ts),
                            "live_vol": float(w.live_vol),
                            "live_count": int(w.live_count),
                            "whale_count": int(w.whale_count),
                            "retail_count": int(w.retail_count),
                            "b": [[round(float(x), 8) if i != 0 else float(x)
                                   for i, x in enumerate(c)] for c in list(w.b)],
                        }
                        for wn, w in v.win.items()
                        if wn in ("15m", "30m", "1h", "2h", "4h", "8h") and w.b
                    }
                    for sym, v in self.spot.items()
                },
                "fut_wins": {
                    sym: {
                        wn: {
                            "start": float(w.start),
                            "last": float(w.last),
                            "live_start_ts": float(w.live_start_ts),
                            "live_vol": float(w.live_vol),
                            "live_count": int(w.live_count),
                            "whale_count": int(w.whale_count),
                            "retail_count": int(w.retail_count),
                            "b": [[round(float(x), 8) if i != 0 else float(x)
                                   for i, x in enumerate(c)] for c in list(w.b)],
                        }
                        for wn, w in v.win.items()
                        if w.b
                    }
                    for sym, v in self.fut.items()
                },
            }
            tmp = STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, separators=(",", ":"))
            os.replace(tmp, STATE_FILE)
        except Exception as exc:
            log.warning("[STATE] save failed: %s", exc)

    def load_state(self) -> None:
        if not os.path.exists(STATE_FILE):
            log.info("[STATE] no saved state")
            return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            age = time.time() - float(d.get("saved_at", 0))
            if age > 4 * 3600:
                log.info("[STATE] too old (%.1fh); fresh", age / 3600)
                return
            today = utc_day()
            saved_day = str(d.get("day", today))
            if saved_day != today:
                self.day = today
                self.alerts_today = 0
                self.cap_count = {}
                self.today_counts = {}
            else:
                self.day = saved_day
                self.alerts_today = int(d.get("alerts_today", 0))
                self.cap_count = {k: int(v) for k, v in d.get("cap_count", {}).items()}
                self.today_counts = {k: int(v) for k, v in d.get("today_counts", {}).items()}
            cut = time.time() - 86400
            for k, v in d.get("last_alert", {}).items():
                if isinstance(v, list) and len(v) >= 3:
                    ts = float(v[0])
                    if ts > cut:
                        self.last_alert[str(k)] = (ts, float(v[1]), float(v[2]))
            self.armed = {str(k): bool(v) for k, v in d.get("armed", {}).items()}
            self._last_market = float(d.get("market_last", 0.0))
            self._market_side = str(d.get("market_side", ""))
            self._market_score = float(d.get("market_score", 0.0))
            cut_wmr = time.time() - 86400
            self._last_wmr = {
                str(k): float(v)
                for k, v in d.get("last_wmr", {}).items()
                if float(v) > cut_wmr
            }
            self._last_wmr_global = float(d.get("last_wmr_global", 0.0))
            cut_snap = time.time() - 4 * 3600
            for _sk, _rows in d.get("snap_hist", {}).items():
                self._snap_hist[str(_sk)] = deque(
                    ((float(x[0]), float(x[1]), float(x[2])) for x in _rows
                     if float(x[0]) > cut_snap), maxlen=SNAP_KEEP)
            _lmw = d.get("last_market_win", {})
            if isinstance(_lmw, dict):
                self._last_market_win = {str(k): float(v) for k, v in _lmw.items()}
            if "last_long_trap_ts" in d:
                self._last_long_trap_ts = float(d.get("last_long_trap_ts", 0.0) or 0.0)
            _l4s = d.get("last_4h_snap", {})
            if isinstance(_l4s, dict):
                self._last_4h_snap = {
                    str(k): (float(v[0]), float(v[1]), float(v[2]))
                    for k, v in _l4s.items() if isinstance(v, list) and len(v) >= 3
                }
            _px_raw = d.get("btc_px_hist", [])
            if isinstance(_px_raw, list):
                for _item in _px_raw:
                    if isinstance(_item, list) and len(_item) >= 2 and float(_item[0]) > cut_snap:
                        self._btc_px_hist.append((float(_item[0]), float(_item[1])))
            now_ts = time.time()
            restored_spot = 0
            for sym, wmap in d.get("spot_wins", {}).items():
                v = self.spot.get(str(sym))
                if v is None or not isinstance(wmap, dict):
                    continue
                for wn, wd in wmap.items():
                    w = v.win.get(str(wn))
                    if w is None or not isinstance(wd, dict):
                        continue
                    rows = wd.get("b", [])
                    if not rows:
                        continue
                    w.reset()
                    for c in rows:
                        if isinstance(c, list) and len(c) >= 13:
                            row = [float(x) for x in c[:ROW_FIELDS]]
                            if len(row) < ROW_FIELDS:
                                row.extend([0.0] * (ROW_FIELDS - len(row)))
                            w.b.append(row)
                    w.start = float(wd.get("start", 0.0))
                    w.last = float(wd.get("last", 0.0))
                    w.live_start_ts = float(wd.get("live_start_ts", 0.0))
                    w.live_vol = float(wd.get("live_vol", 0.0))
                    w.live_count = int(wd.get("live_count", 0))
                    w.whale_count = int(wd.get("whale_count", 0))
                    w.retail_count = int(wd.get("retail_count", 0))
                    w.reconcile()
                    w.evict(now_ts)
                restored_spot += 1
            if restored_spot:
                log.info("[STATE] restored SPOT WMR windows for %d symbols", restored_spot)
            restored_fut = 0
            for sym, wmap in d.get("fut_wins", {}).items():
                v = self.fut.get(str(sym))
                if v is None or not isinstance(wmap, dict):
                    continue
                for wn, wd in wmap.items():
                    w = v.win.get(str(wn))
                    if w is None or not isinstance(wd, dict):
                        continue
                    rows = wd.get("b", [])
                    if not rows:
                        continue
                    w.reset()
                    for c in rows:
                        if isinstance(c, list) and len(c) >= 13:
                            row = [float(x) for x in c[:ROW_FIELDS]]
                            if len(row) < ROW_FIELDS:
                                row.extend([0.0] * (ROW_FIELDS - len(row)))
                            w.b.append(row)
                    w.start = float(wd.get("start", 0.0))
                    w.last = float(wd.get("last", 0.0))
                    w.live_start_ts = float(wd.get("live_start_ts", 0.0))
                    w.live_vol = float(wd.get("live_vol", 0.0))
                    w.live_count = int(wd.get("live_count", 0))
                    w.whale_count = int(wd.get("whale_count", 0))
                    w.retail_count = int(wd.get("retail_count", 0))
                    w.reconcile()
                    w.evict(now_ts)
                restored_fut += 1
            log.info("[STATE] restored FUT windows for %d symbols", restored_fut)
            log.info("[STATE] restored state (age %.1fmin, wmr_cd=%d)",
                     age / 60, len(self._last_wmr))
        except Exception as exc:
            log.warning("[STATE] load failed: %s", exc)

    # -------- universe --------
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
        cand_set = {sym for sym, _ in cand}
        picked: list[str] = []
        skipped_majors: list[str] = []
        for m in MAJORS:
            sym = m + "USDT"
            if sym in cand_set:
                if sym not in picked:
                    picked.append(sym)
            elif sym in trading:
                skipped_majors.append(m)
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
        self._bases_set = set(self.base_of.values())
        self._struct_syms = set(picked[:15])
        nm = sum(1 for v in self.tier.values() if v == "major")
        log.info("[UNIVERSE] %d symbols (%d majors, %d alts) from %d candidates",
                 len(picked), nm, len(picked) - nm, len(cand))
        if skipped_majors:
            log.info("[UNIVERSE] majors skipped: %s", ",".join(skipped_majors))
        return picked

    # -------- Hyperliquid meta / RAW OI --------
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
        live: set[str] = set()
        for i, u in enumerate(uni):
            if i >= len(ctxs):
                break
            name = str(u.get("name", ""))
            if not name or u.get("isDelisted"):
                continue
            norm = name
            if len(name) > 1 and name[0] in ("k", "m") and name[1:] in self._bases_set:
                norm = name[1:]
                self.hl_alias[norm] = name
            live.add(norm)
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

    async def oi_loop(self) -> None:
        while not self.stop.is_set():
            await self.hl_meta()
            if await self.sleep_or_stop(OI_POLL_SEC):
                return

    # -------- bootstrap / backfill --------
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
                rows_sorted = sorted(rows, key=lambda rr: int(rr[0]))
                seen_k = self._filled_klines.setdefault(v.sym, set())
                restored_last = {
                    wn: w.last
                    for wn, w in v.win.items()
                    if wn in ("15m", "30m", "1h", "2h", "4h", "8h") and (w.wb + w.ws + w.rb + w.rs) > 0 and w.last > 0.0
                }
                for r in rows_sorted:
                    try:
                        open_ms = int(r[0])
                        ts = (open_ms + 60000) / 1000.0
                        if ts > now or open_ms in seen_k:
                            continue
                        q = float(r[7])
                        tb = float(r[10])
                        px = float(r[4])
                        added_any = False
                        for wn, w in v.win.items():
                            if wn == "8h" or ts < now - w.sec:
                                continue
                            # For restored live windows, fill ONLY the downtime gap after saved w.last
                            if wn in restored_last:
                                if ts <= restored_last[wn]:
                                    continue
                                bid = int(ts // w.bucket)
                                if any(c[0] == bid and len(c) > 15 and c[15] > 0 for c in w.b):
                                    continue
                            w.add(tb, max(q - tb, 0.0), ts, px, force_mid=False, is_live=False)
                            added_any = True
                        if added_any:
                            seen_k.add(open_ms)
                    except (ValueError, IndexError, TypeError):
                        continue
                if "8h" in v.win:
                    try:
                        rows8 = await get_json(
                            self.sess(),
                            f"{REST}/api/v3/klines?symbol={v.sym}&interval=5m&limit=100",
                            2)
                        w8 = v.win["8h"]
                        for r8 in rows8 or []:
                            ts8 = (int(r8[0]) + 300000) / 1000.0
                            if ts8 > now or ts8 < now - w8.sec:
                                continue
                            if "8h" in restored_last:
                                if ts8 <= restored_last["8h"]:
                                    continue
                                bid8 = int(ts8 // w8.bucket)
                                if any(c[0] == bid8 and len(c) > 15 and c[15] > 0 for c in w8.b):
                                    continue
                            q8 = float(r8[7])
                            tb8 = float(r8[10])
                            px8 = float(r8[4])
                            w8.add(tb8, max(q8 - tb8, 0.0), ts8, px8, force_mid=False, is_live=False)
                    except Exception as exc:
                        log.debug("[BOOT-8h] %s: %s", v.sym, exc)
                try:
                    v.last_px = float(rows[-1][4])
                except (ValueError, IndexError, TypeError):
                    pass
                ok += 1

        await asyncio.gather(*(one(v) for v in self.spot.values()))
        for v in self.spot.values():
            for w in v.win.values():
                w.evict(now)
        self.boot_done_at = time.time()
        fill15 = (sum(v.win["15m"].fill(now) for v in self.spot.values())
                  / max(len(self.spot), 1)) * 100
        log.info("[BOOT] spot bootstrap %d/%d symbols | 15m avg fill %.0f%%",
                 ok, len(self.spot), fill15)

    async def backfill_gap(self, since: float, until: float | None = None) -> None:
        now = time.time()
        end_ts = min(float(until), now) if until is not None else now
        if end_ts <= since:
            return
        sem = asyncio.Semaphore(5)

        async def one(v: VenueState) -> None:
            async with sem:
                try:
                    rows = await get_json(
                        self.sess(),
                        f"{REST}/api/v3/klines?symbol={v.sym}&interval=1m"
                        f"&startTime={int(since * 1000) - 60000}&limit=240", 2)
                except Exception:
                    return
                if not rows:
                    return
                rows_sorted = sorted(rows, key=lambda rr: int(rr[0]))
                seen_k = self._filled_klines.setdefault(v.sym, set())
                for r in rows_sorted:
                    try:
                        open_ms = int(r[0])
                        ts = (open_ms + 60000) / 1000.0
                        # Bound strictly to disconnect window [since, end_ts], ignore v.last_trade
                        if ts < since or ts > end_ts or open_ms in seen_k:
                            continue
                        q = float(r[7])
                        tb = float(r[10])
                        px = float(r[4])
                        added_any = False
                        for w in v.win.values():
                            if ts < now - w.sec:
                                continue
                            bid = int(ts // w.bucket)
                            # Prevent double-counting buckets that already received live WS trades
                            if any(c[0] == bid and len(c) > 15 and c[15] > 0 for c in w.b):
                                continue
                            w.add(tb, max(q - tb, 0.0), ts, px, force_mid=False, is_live=False)
                            added_any = True
                        if added_any:
                            seen_k.add(open_ms)
                    except (ValueError, IndexError, TypeError):
                        continue
                for w in v.win.values():
                    w.normalize(time.time())

        await asyncio.gather(*(one(v) for v in self.spot.values()))
        log.info("[BACKFILL] gap refilled %s -> %s", hhmm(since), hhmm(end_ts))

    # -------- Binance spot WS --------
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
                            if self._disc_at and time.time() - self._disc_at > 20:
                                _reconn_ts = time.time()
                                self.spawn(self.backfill_gap(self._disc_at, _reconn_ts))
                            self._disc_at = 0.0
                        try:
                            self.on_spot(raw)
                        except Exception as exc:
                            log.debug("[SPOT] bad message: %s", exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("[SPOT] ws: %s: %s", type(exc).__name__, exc)
            if self.connected:
                self._disc_at = time.time()
            self.connected = False
            if self.stop.is_set():
                break
            delay = 1.0 if got else min(2.0 ** (fails), 60.0)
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
        self.last_msg = now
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

    # -------- Hyperliquid futures WS --------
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
                if await self.sleep_or_stop(30):
                    return
                continue
            self.fut_map = {b: s for s, b in pairs}
            self.hl_to_sym = {self.oi_key(b): s for b, s in self.fut_map.items()}
            for sym, base in pairs:
                tick = self.tick_of.get(sym, 0.0)
                self.fut.setdefault(sym, VenueState(sym, base, "FUT", tick))
            try:
                async with websockets.connect(
                        HL_WS, **ws_opts(ping_interval=30, ping_timeout=30,
                                         max_size=None, close_timeout=5,
                                         open_timeout=25)) as ws:
                    subs = []
                    for _, base in pairs:
                        subs.append({"type": "trades", "coin": self.oi_key(base)})
                        subs.append({"type": "l2Book", "coin": self.oi_key(base)})
                    for i in range(0, len(subs), 20):
                        for sub in subs[i:i + 20]:
                            await ws.send(json.dumps(
                                {"method": "subscribe", "subscription": sub}))
                        await asyncio.sleep(0.35)
                    log.info("[FUT] subscribed %d feeds", len(subs))
                    fails = 0
                    self.fut_connected = True
                    while not self.stop.is_set():
                        raw = await asyncio.wait_for(ws.recv(), timeout=60)
                        try:
                            self.on_fut(raw)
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

    def on_fut(self, raw: Any) -> None:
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
            for t in data:
                base = str(t.get("coin", ""))
                sym = self.hl_to_sym.get(base)
                v = self.fut.get(sym) if sym else None
                if v is None:
                    continue
                try:
                    px = float(t["px"])
                    sz = float(t["sz"])
                except (KeyError, TypeError, ValueError):
                    continue
                if px <= 0 or sz <= 0:
                    continue
                side = str(t.get("side", "")).upper()
                is_buy = side in ("B", "BUY", "BID")
                ts = parse_exchange_ts(float(t.get("time") or 0), now)
                v.add_trade(px, px * sz, is_buy, ts)
        else:
            if not isinstance(data, dict):
                return
            base = str(data.get("coin", ""))
            sym = self.hl_to_sym.get(base)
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

    # -------- thresholds --------
    def thresholds(self, tier: str, venue: str) -> dict[str, Any]:
        base = THRESHOLDS.get(tier, THRESHOLDS["alt"])
        if venue != "FUT":
            return base
        th = {k: (v.copy() if isinstance(v, dict) else v)
              for k, v in base.items()}
        for key in ("min_vol", "net"):
            if isinstance(th.get(key), dict):
                th[key] = {kk: float(vv) * FUT_MULT for kk, vv in th[key].items()}
        th["foot_min_vol"] = float(base["foot_min_vol"]) * FUT_MULT
        th["absorb_min_vol"] = float(base["absorb_min_vol"]) * FUT_MULT
        return th

    # -------- cheap flow status (15m primary) --------
    def quick_flow(self, v: VenueState | None, tier: str,
                   now: float) -> dict[str, dict]:
        out: dict[str, dict] = {}
        if v is None:
            return out
        if v.venue == "SPOT" and not self.connected:
            return out
        if v.venue == "FUT" and not self.fut_connected:
            return out
        th = self.thresholds(tier, v.venue)
        w15 = v.win.get("15m")
        w30 = v.win.get("30m")
        w1h = v.win.get("1h")
        w4h = v.win.get("4h")
        if w15 is None:
            return out
        if w15.fill(now) < th["fill"]["15m"] or w15.vol < th["min_vol"]["15m"]:
            return out
        obi15 = v.obi["15m"].avg if v.obi.get("15m") else None
        obi15 = float(obi15) if obi15 is not None else 0.0
        w30_ready = (w30 is not None and w30.vol > 0 and w30.fill(now) >= min(0.5, th["fill"]["30m"]))
        w1h_ready = (w1h is not None and w1h.vol > 0 and w1h.fill(now) >= min(0.5, th["fill"]["1h"]))
        w4h_ready = (w4h is not None and w4h.vol > 0 and w4h.fill(now) >= min(0.4, th["fill"]["4h"]))
        for side, sgn in (("BUY", 1.0), ("SELL", -1.0)):
            cvd15 = w15.cvd * sgn
            net15 = w15.net * sgn
            cvd30 = (w30.cvd * sgn) if w30_ready else 0.0
            net30 = (w30.net * sgn) if w30_ready else 0.0
            cvd1h = (w1h.cvd * sgn) if w1h_ready else 0.0
            net1h = (w1h.net * sgn) if w1h_ready else 0.0
            cvd4h = (w4h.cvd * sgn) if w4h_ready else 0.0
            net4h = (w4h.net * sgn) if w4h_ready else 0.0
            obi_now = v.dom.obi_now * sgn
            obi15_s = obi15 * sgn
            # Detect strong opposite flow on 1h or 4h (prevents false ALIGNED on traps like 19:33)
            opp_1h = w1h_ready and (cvd1h <= -3.0 or (cvd1h < -1.5 and net1h < -max(th["net"]["1h"] * 0.5, 500_000.0)))
            opp_4h = w4h_ready and (cvd4h <= -4.0 and net4h < -max(th["net"]["4h"] * 0.5, 2_000_000.0))
            opp_30 = w30_ready and (cvd30 <= -3.0 and net30 < -max(th["net"]["30m"] * 0.5, 300_000.0))
            opposed_1h4h = bool(opp_1h or opp_4h)
            aligned_30 = (not w30_ready) or (cvd30 > -1.0 and net30 >= 0.0)
            aligned_1h = (not w1h_ready) or (cvd1h > -1.0 and net1h >= 0.0)
            flow15_ok = (cvd15 >= th["cvd"]["15m"] and net15 >= th["net"]["15m"]
                         and (obi_now >= th["obi_now"] or obi15_s >= th["obi_15m"]))
            flow_ok = flow15_ok and aligned_30 and aligned_1h and (not opposed_1h4h) and (not opp_30)
            out[side] = {
                "flow_ok": flow_ok, "opposed_1h4h": opposed_1h4h,
                "opp_30": opp_30, "opp_1h": opp_1h, "opp_4h": opp_4h,
                "cvd15": cvd15, "net15": net15,
                "cvd30": cvd30, "net30": net30,
                "cvd1h": cvd1h, "net1h": net1h,
                "obi_now": obi_now, "obi_15m": obi15,
            }
        return out

    # -------- footprint --------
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

    def footprint_ok(self, v: VenueState, side: str, ref_vol: float,
                     th: dict, now: float) -> tuple[bool, dict]:
        if v.bucket_width <= 0:
            return False, {}
        stats = v.tape.price_stats(300.0, v.bucket_width, now)
        if not stats:
            return False, {}
        min_vol = max(float(th["foot_min_vol"]), float(ref_vol) * 0.004)
        min_against = max(500.0, min_vol * 0.02)
        ratio = float(th["foot_ratio"])
        imb_pids: list[int] = []
        top: list[dict] = []
        strongest = 0.0
        if side == "BUY":
            for pid, arr in stats.items():
                buy = arr[0]
                prev_arr = stats.get(pid - 1)
                prev_sell = prev_arr[1] if prev_arr else 0.0
                if buy >= min_vol and prev_sell >= min_against and buy >= ratio * prev_sell:
                    r = buy / prev_sell
                    imb_pids.append(pid)
                    strongest = max(strongest, r)
                    top.append({"px": pid * v.bucket_width, "buy": buy,
                                "against": prev_sell, "ratio": r})
        else:
            for pid, arr in stats.items():
                sell = arr[1]
                next_arr = stats.get(pid + 1)
                next_buy = next_arr[0] if next_arr else 0.0
                if sell >= min_vol and next_buy >= min_against and sell >= ratio * next_buy:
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

    # -------- absorption --------
    def absorption_ok(self, v: VenueState, side: str, w: Window,
                      th: dict) -> tuple[bool, dict]:
        if w.vol < float(th["absorb_min_vol"]):
            return False, {}
        sgn = 1.0 if side == "BUY" else -1.0
        move = w.move(v.last_px) * sgn
        obi = v.dom.obi_now * sgn
        if side == "BUY":
            share = w.sell / w.vol if w.vol > 0 else 0.0
            ok = (share >= float(th["absorb_share"])
                  and move >= -float(th["absorb_move_max"])
                  and obi >= float(th["absorb_obi"]))
            info = {"type": "bullish absorption", "sell_share": share * 100.0,
                    "move_pct": move, "obi": obi}
        else:
            share = w.buy / w.vol if w.vol > 0 else 0.0
            ok = (share >= float(th["absorb_share"])
                  and move >= -float(th["absorb_move_max"])
                  and obi >= float(th["absorb_obi"]))
            info = {"type": "bearish absorption", "buy_share": share * 100.0,
                    "move_pct": move, "obi": obi}
        return ok, info

    # -------- liquidity sweep --------
    def sweep_ok(self, sym: str, v: VenueState, side: str, th: dict,
                 now: float, ext: dict | None = None,
                 levels_arr: list[dict] | None = None,
                 max_age: float = 86400.0) -> tuple[bool, dict]:
        if levels_arr is None:
            return False, {}
        arr = levels_arr
        if not arr:
            return False, {}
        look = float(th["sweep_look"])
        if ext is None:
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
                if price <= 0 or now - lts > max_age:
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
                if price <= 0 or now - lts > max_age:
                    continue
                if max_px > price * (1.0 + tol) and v.last_px < price * (1.0 - rec):
                    return True, {"type": "bearish liquidity sweep",
                                  "level": price, "level_ts": lts,
                                  "extreme": max_px, "extreme_ts": max_ts,
                                  "reclaim": v.last_px}
        return False, {}

    # -------- volume profile location --------
    def volume_profile_ok(self, v: VenueState, side: str,
                          th: dict) -> tuple[bool, dict]:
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
        info = {"location": loc, "poc": poc, "vah": vah, "val": val,
                "total_vol": float(p.get("total", 0.0)),
                "levels": int(p.get("levels", 0))}
        return ok, info

    # -------- main venue check (Part 2: 15m / 30m / 1h / 4h, no 5m, trend-aligned) --------
    def check_venue(self, sym: str, v: VenueState | None, tier: str,
                    now: float, other_v: VenueState | None) -> dict | None:
        if v is None:
            return None
        if v.venue == "SPOT" and not self.connected:
            self.count("SPOT:feed_down")
            return None
        if v.venue == "FUT" and not self.fut_connected:
            self.count("FUT:feed_down")
            return None
        if v.last_px <= 0 or v.last_trade <= 0 or now - v.last_trade > STALE_SEC:
            self.count(f"{v.venue}:stale")
            return None
        if not v.dom.has_book or now - v.dom.last_book > STALE_SEC:
            self.count(f"{v.venue}:no_book")
            return None
        if now - self.stream_start < WARMUP_SEC:
            self.count(f"{v.venue}:warmup")
            return None
        if v.dom.spread_bps >= SPREAD_MAX_BPS:
            self.count(f"{v.venue}:spread")
            return None
        th = self.thresholds(tier, v.venue)
        w15 = v.win.get("15m")
        w30 = v.win.get("30m")
        w1h = v.win.get("1h")
        w4h = v.win.get("4h")
        if w15 is None or w30 is None or w1h is None or w4h is None:
            return None
        if w15.fill(now) < th["fill"]["15m"] or w30.fill(now) < th["fill"]["30m"]:
            self.count(f"{v.venue}:underfill")
            return None
        if w15.vol < th["min_vol"]["15m"] or w30.vol < th["min_vol"]["30m"]:
            self.count(f"{v.venue}:low_volume")
            return None
        other_status = self.quick_flow(other_v, tier, now) if other_v else {}
        obi15 = v.obi["15m"].avg
        obi30 = v.obi["30m"].avg
        obi1h = v.obi["1h"].avg
        obi15 = float(obi15) if obi15 is not None else 0.0
        obi30 = float(obi30) if obi30 is not None else 0.0
        obi1h = float(obi1h) if obi1h is not None else 0.0
        ext = None

        for side, sgn in (("BUY", 1.0), ("SELL", -1.0)):
            struct_ok, struct_txt, has_trend = False, "removed", False

            cvd15 = w15.cvd * sgn
            if cvd15 < float(th["cvd"]["15m"]) * 0.45:
                self.armed[f"{sym}|{side}"] = True
            cvd30 = w30.cvd * sgn
            cvd1h = w1h.cvd * sgn
            cvd4h = w4h.cvd * sgn
            net15 = w15.net * sgn
            net30 = w30.net * sgn
            net1h = w1h.net * sgn
            net4h = w4h.net * sgn
            obi_now = v.dom.obi_now * sgn
            obi15_s = obi15 * sgn

            flow_ok = (cvd15 >= th["cvd"]["15m"] and net15 >= th["net"]["15m"]
                       and (obi_now >= th["obi_now"] or obi15_s >= th["obi_15m"]))
            strong30 = cvd30 >= th["cvd"]["30m"] and net30 >= th["net"]["30m"]
            strong1h = (w1h.fill(now) >= th["fill"]["1h"]
                        and w1h.vol >= th["min_vol"]["1h"]
                        and cvd1h >= th["cvd"]["1h"]
                        and net1h >= th["net"]["1h"])
            strong4h = (w4h.fill(now) >= th["fill"]["4h"]
                        and w4h.vol >= th["min_vol"]["4h"]
                        and cvd4h >= th["cvd"]["4h"]
                        and net4h >= th["net"]["4h"])
            not_opposed = (cvd15 >= -th["cvd"]["15m"] * 0.35
                           and cvd30 >= -th["cvd"]["30m"] * 0.35
                           and (w1h.fill(now) < min(0.5, th["fill"]["1h"])
                                or cvd1h >= -max(th["cvd"]["1h"] * 0.5, 2.5)))

            absorb_ok, absorb_info = self.absorption_ok(v, side, w15, th)
            sweep_ok, sweep_info = self.sweep_ok(sym, v, side, th, now, ext)
            vp_ok, vp_info = self.volume_profile_ok(v, side, th)
            foot_ok = False
            foot_info: dict = {}
            if flow_ok or absorb_ok or sweep_ok:
                foot_ok, foot_info = self.footprint_ok(
                    v, side, w15.vol / 3.0, th, now)
            other_ok = bool(other_status.get(side, {}).get("flow_ok"))
            other_opposed = bool(other_status.get(side, {}).get("opposed_1h4h"))

            passed = False
            reasons: list[str] = []
            if flow_ok and (foot_ok or absorb_ok or sweep_ok or vp_ok
                            or strong30 or strong1h or strong4h):
                passed = True
                reasons.append("FLOW")
            if sweep_ok and not_opposed and (obi_now >= th["obi_now"] * 0.60
                                             or obi15_s >= th["obi_15m"] * 0.60):
                passed = True
                reasons.append("SWEEP")
            if absorb_ok and not_opposed and obi_now >= th["obi_now"] * 0.70:
                passed = True
                reasons.append("ABSORPTION")
            if not passed:
                continue

            score = 1.0
            if flow_ok:
                score += 1.5
            if strong30:
                score += 1.0
            if strong1h:
                score += 1.25
            if strong4h:
                score += 1.25
            if foot_ok:
                score += 1.5 + 0.5 * min(int(foot_info.get("stacked", 0)), 3)
            if absorb_ok:
                score += 2.0
            if sweep_ok:
                score += 3.0
            if vp_ok:
                score += 1.0
            if struct_ok:
                score += 1.0
            if other_ok:
                score += 1.0
            whale_dir = w15.whale_net * sgn
            retail_dir = w15.retail_net * sgn
            if retail_dir > max(whale_dir, 0.0):
                score -= 1.0
            base = self.base_of.get(sym, sym)
            oi_chg_15m = self.oi.change_pct(self.oi_key(base), 900.0)
            mv15_sgn = w15.move(v.last_px) * sgn
            if oi_chg_15m is not None and oi_chg_15m >= 0.25 and mv15_sgn > 0.05:
                score += 1.0
            elif oi_chg_15m is not None and oi_chg_15m >= 0.25 and mv15_sgn < -0.05:
                score -= 1.0
            if score < float(th["min_score"]):
                self.count(f"{v.venue}:score_low")
                continue

            return {
                "sym": sym, "side": side, "tier": tier, "venue": v.venue,
                "src_venue": v.venue, "score": score, "price": v.last_px,
                "reasons": reasons,
                "w15": {"cvd": w15.cvd, "net": w15.net, "vol": w15.vol,
                        "count": w15.count, "move": w15.move(v.last_px),
                        "fill": w15.fill(now)},
                "obi_now": v.dom.obi_now, "obi_15m": obi15,
                "obi_30m": obi30, "obi_1h": obi1h,
                "spread_bps": v.dom.spread_bps,
                "foot_ok": foot_ok, "foot_info": foot_info,
                "absorb_ok": absorb_ok, "absorb_info": absorb_info,
                "sweep_ok": sweep_ok, "sweep_info": sweep_info,
                "vp_ok": vp_ok, "vp_info": vp_info,
                "struct_ok": struct_ok, "struct_txt": struct_txt,
                "other_ok": other_ok, "other_opposed": other_opposed,
                "other_status": other_status.get(side, {}),
                "dom": v.dom, "whale_net": w15.whale_net,
                "mid_net": w15.mid_net, "retail_net": w15.retail_net,
                "source": w15.source(side),
                "oi_chg_15m": oi_chg_15m,
            }
        self.count(f"{v.venue}:flow_weak")
        return None

    # -------- emit control --------
    def can_emit(self, sig: dict, now: float) -> bool:
        sym = sig["sym"]
        side = sig["side"]
        tier = sig["tier"]
        venue = sig.get("venue", "SPOT")
        src = sig.get("src_venue", venue)
        th = self.thresholds(tier, src if src in ("SPOT", "FUT") else "SPOT")
        key = f"{sym}|{side}"
        sgn = 1.0 if side == "BUY" else -1.0
        cvd_signed = float(sig["w15"]["cvd"]) * sgn
        rearm_ok = bool(sig.get("sweep_ok"))
        if not rearm_ok:
            rearm_ok = cvd_signed < float(th["cvd"]["15m"]) * 0.45
        if rearm_ok:
            self.armed[key] = True
        if not self.armed.get(key, True):
            self.count("rearm_block")
            return False
        last = self.last_alert.get(key)
        if last:
            last_ts, last_score, last_sweep_ts = last
            cd = float(th["cooldown_min"]) * 60.0
            if sig.get("sweep_ok"):
                cd *= 0.65
            if now - last_ts < cd:
                escalation = (float(sig["score"]) >= last_score * 1.35
                              or (sig.get("sweep_ok")
                                  and float(sig["sweep_info"].get("extreme_ts", 0.0))
                                  > last_sweep_ts))
                if not escalation:
                    self.count("cooldown")
                    return False
        if now - self.last_alert.get(f"{sym}|DUP", (0.0, 0.0, 0.0))[0] < 900.0:
            self.count("dup_sec")
            return False
        if self.alerts_today >= MAX_ALERTS_DAY:
            self.count("day_cap")
            return False
        cap = MAJOR_CAP_DAY if tier == "major" else ALT_CAP_DAY
        if self.cap_count.get(sym, 0) >= cap:
            self.count("sym_cap")
            return False
        return True

    def mark_emitted(self, sig: dict, now: float) -> None:
        sym = sig["sym"]
        side = sig["side"]
        key = f"{sym}|{side}"
        sweep_ts = float(sig.get("sweep_info", {}).get("extreme_ts", 0.0))
        self.last_alert[key] = (now, float(sig["score"]), sweep_ts)
        self.last_alert[f"{sym}|DUP"] = (now, 0.0, 0.0)
        self.armed[key] = False
        self.alerts_today += 1
        self.cap_count[sym] = self.cap_count.get(sym, 0) + 1
        lbl = f"{side} {sig.get('venue', 'SPOT')}"
        self.today_counts[lbl] = self.today_counts.get(lbl, 0) + 1
        self.signals += 1

    # -------- alert formatting --------
    @staticmethod
    def dom_lines(dom: DOM) -> list[str]:
        out = ["DOM ladder (RAW top 5):"]
        for p, q in dom.bids[:5]:
            out.append(f"BID {p:.8g} x {q:.8g} | notional {usd(p*q)}")
        for p, q in dom.asks[:5]:
            out.append(f"ASK {p:.8g} x {q:.8g} | notional {usd(p*q)}")
        if dom.bids and dom.asks:
            bw_p, bw_q = max(dom.bids, key=lambda x: x[0] * x[1])
            aw_p, aw_q = max(dom.asks, key=lambda x: x[0] * x[1])
            out.append(f"Walls: Bid {bw_p:.8g} ({usd(bw_p*bw_q)}) | Ask {aw_p:.8g} ({usd(aw_p*aw_q)})")
        out.append(f"OBI now: {dom.obi_now:+.4f} | spread {dom.spread_bps:.2f} bps | "
                   f"bid notional {usd(dom.bid_vol)} | ask notional {usd(dom.ask_vol)}")
        return out

    def format_window(self, tag: str, w: Window, px: float, now: float,
                      tag_boot: bool = False) -> list[str]:
        note = " (partly bootstrap; whale/retail split approximate)" if tag_boot else ""
        return [
            f"{tag} fill {w.fill(now)*100:.0f}% | vol {usd(w.vol)} | trades {w.count}{note}",
            f"{tag} CVD {w.cvd:+.2f}% | NET {money(w.net)} | move {w.move(px):+.2f}% | "
            f"VWAP dist {w.vwap_dist(px):+.2f}%",
            f"{tag} size: whale {money(w.whale_net)} | mid {money(w.mid_net)} | "
            f"retail {money(w.retail_net)} | avg trade {usd(w.avg_trade)}",
        ]

    # -------- INDEPENDENT STRUCTURE WATCHES & ALERTS --------
    @staticmethod
    def _flow_aligned(w: Window | None, side: str, now: float,
                      min_fill: float = 0.25) -> bool:
        if w is None or w.vol <= 0 or w.fill(now) < min_fill:
            return False
        sgn = 1.0 if side == "BUY" else -1.0
        return (w.cvd * sgn >= 1.5) and (w.net * sgn > 0.0) and (w.whale_net * sgn >= 0.0)

    # -------- Binance Spot Whale / Mid / Retail + Absorption --------
    @staticmethod
    def _wmr_urdu_desc(side: str, w_net: float, m_net: float, r_net: float,
                       div_ok: bool, abs_ok: bool) -> tuple[str, str]:
        def _act(val: float) -> str:
            if val > 0:
                return "خرید رہے ہیں"
            if val < 0:
                return "بیچ رہے ہیں"
            return "خاموش ہیں"

        w_txt = f"Whale {_act(w_net)}"
        m_txt = f"Mid/TWAP {_act(m_net)}"
        r_txt = f"Retail {_act(r_net)}"
        sgn = 1.0 if side == "BUY" else -1.0
        w_ok = (w_net * sgn) > 0.0
        m_ok = (m_net * sgn) > 0.0
        r_ok = (r_net * sgn) > 0.0
        tot_ok = ((w_net + m_net + r_net) * sgn) > 0.0
        rm_ok = r_ok and m_ok
        lbl_sell = "SELL SHORT" if side == "SELL" else "BUY"

        if w_ok and m_ok and r_ok:
            verdict = f"لوکل فیصلہ: STRONG {lbl_sell} (Whale + Mid + Retail ایک سمت میں)"
        elif (w_ok and m_ok and tot_ok) or (rm_ok and tot_ok):
            verdict = f"لوکل فیصلہ: MEDIUM {lbl_sell} (اکثریتی فلو اور مجموعی سرگرمی ایک سمت میں)"
        elif w_ok and tot_ok and (div_ok or abs_ok):
            verdict = f"لوکل فیصلہ: EARLY {lbl_sell} (Whale + مجموعی فلو موافق، مگر جزوی اختلاف)"
        elif (not w_ok) and (not rm_ok) and (not tot_ok):
            verdict = "لوکل فیصلہ: WAIT (انتظار کریں — Whale/Mid/Retail سمت میں واضح اتفاق نہیں)"
        elif w_ok and (not m_ok) and (not tot_ok):
            if (not r_ok) and div_ok:
                _opp_act = "خرید" if side == "SELL" else "بیچ"
                _tag = "Whale ڈسٹری بیوشن" if side == "SELL" else "Whale جمع کاری"
                verdict = f"لوکل فیصلہ: EARLY {lbl_sell} WATCH ({_tag}، Mid/Retail {_opp_act} رہے ہیں)"
            else:
                verdict = "لوکل فیصلہ: WAIT (انتظار کریں — Mid/TWAP مخالف اور مجموعی سرگرمی کمزور)"
        elif w_ok and div_ok and abs_ok:
            verdict = f"لوکل فیصلہ: EARLY {lbl_sell} (Absorption + Whale، مگر Mid اختلاف کی وجہ سے طاقت کم)"
        else:
            verdict = "لوکل فیصلہ: کوئی ٹریڈ نہیں (انتظار کریں — Mid/TWAP یا تصدیق کمزور)"
        analysis = f"لوکل تجزیہ: {w_txt} | {m_txt} | {r_txt}"
        return verdict, analysis

    def _eval_wmr_window(self, w: Window, px: float, base: str, wn: str,
                         now: float, move_max: float,
                         min_mult: float = 1.0) -> dict | None:
        mins = spot_wmr_mins(base)
        min_fill = 0.75 if wn == "4h" else (0.60 if wn == "1h" else 0.65)
        if w.fill(now) < min_fill or w.vol <= 0:
            return None
        if w.live_dur < w.sec * 0.35:
            return None
        if wn in ("1h", "4h") and w.live_vol < w.vol * 0.25:
            return None
        if w.live_count < 40:
            return None
        if w.whale_count < 3:
            return None
        w_live = (w.wb + w.ws) + (w.rb + w.rs)
        if w_live <= 0:
            return None
        w_net = w.whale_net
        m_net = w.mid_net
        r_net = w.retail_net
        req = mins[wn] * min_mult
        if abs(w_net) < req:
            return None
        side = "BUY" if w_net > 0 else "SELL"
        sgn = 1.0 if side == "BUY" else -1.0
        mv = w.move(px)
        # Retail opposite to Whale = clean divergence
        div_ok = (r_net * sgn) < 0.0 and abs(r_net) >= mins[wn] * 0.12
        # True Absorption ONLY: price stalled within tight move_max AND opposing flow fights Whale
        abs_ok = (abs(mv) <= move_max) and (((m_net + r_net) * sgn) < 0.0)
        return {
            "wn": wn, "side": side, "sgn": sgn,
            "w": w_net, "m": m_net, "r": r_net,
            "mv": mv, "cvd": w.cvd, "vol": w.vol,
            "fill": w.fill(now), "div": div_ok, "abs": abs_ok,
        }

    def recent_whale_net(self, w: Window, now: float, seconds: float = 300.0) -> float:
        cut = now - seconds
        return sum((c[5] - c[6]) for c in list(w.b) if (c[0] + 1.0) * w.bucket >= cut)

    def wmr_cross_venue(self, sym: str, side: str, now: float) -> dict:
        sp = self.spot.get(sym)
        fu = self.fut.get(sym)
        if sp is None or fu is None:
            return {"level": "n/a", "spot": 0.0, "fut": 0.0}
        w_s = sp.win.get("15m")
        w_f = fu.win.get("15m")
        if w_s is None or w_f is None or w_s.vol <= 0 or w_f.vol <= 0:
            return {"level": "n/a", "spot": 0.0, "fut": 0.0}
        sgn = 1.0 if side == "BUY" else -1.0
        raw_s, raw_f = w_s.whale_net, w_f.whale_net
        a, b = raw_s * sgn, raw_f * sgn
        if a > 0 and b > 0:
            return {"level": "STRONG", "spot": raw_s, "fut": raw_f}
        if (a > 0) != (b > 0):
            return {"level": "DIVERGENT", "spot": raw_s, "fut": raw_f}
        return {"level": "WEAK", "spot": raw_s, "fut": raw_f}

    def _wmr_conf_line(self, w: Window) -> str:
        cov = min(1.0, w.live_dur / max(w.sec, 1.0))
        smp = min(1.0, w.live_count / 150.0)
        wh_share = min(1.0, abs(w.whale_net) / max(abs(w.net), 1.0))
        conf = cov * 40.0 + smp * 30.0 + wh_share * 30.0
        return (
            f"Confidence: {conf:.0f}/100 "
            f"(live {cov*100:.0f}% | trades {w.live_count} | whale share {wh_share*100:.0f}%)"
        )

    async def wmr_spot_check(self, now: float) -> None:
        if not WMR_ENABLED or not self.connected:
            return
        if self.alerts_today >= MAX_ALERTS_DAY:
            self.count("wmr_day_cap")
            return
        if now - self._last_wmr_global < WMR_GLOBAL_GAP_MIN * 60.0:
            return
        # Prioritize BTC/ETH and major coins first
        ordered = sorted(
            self.spot.keys(),
            key=lambda s: (
                0 if self.base_of.get(s) in WMR_MEGA_MAJORS
                else (1 if self.base_of.get(s) in WMR_LARGE_MAJORS else 2),
                s,
            ),
        )
        pkt_hm = datetime.fromtimestamp(now + TZ_OFF * 3600.0, timezone.utc).strftime("%H:%M")

        for sym in ordered:
            v = self.spot.get(sym)
            if v is None or v.last_px <= 0 or v.last_trade <= 0:
                continue
            if now - v.last_trade > STALE_SEC:
                continue
            base = self.base_of.get(sym, sym)
            tier = self.tier.get(sym, "alt")
            px = v.last_px
            move_max_s = 0.25 if tier == "major" else 0.35
            move_max_4 = 1.00 if tier == "major" else 1.50
            cuts_txt = spot_wmr_label(base)

            # 1) Combined 15m + 30m + 1h alert (fresh 15m trigger + 30m/1h directional alignment)
            k3 = f"{sym}|3TF"
            if now - self._last_wmr.get(k3, 0.0) >= WMR_3TF_GAP_MIN * 60.0:
                e15 = self._eval_wmr_window(v.win["15m"], px, base, "15m", now, move_max_s, 1.0)
                e30 = self._eval_wmr_window(v.win["30m"], px, base, "30m", now, move_max_s * 1.6, 0.6)
                e1h = self._eval_wmr_window(v.win["1h"], px, base, "1h", now, move_max_s * 2.2, 0.5)
                if e15 and e30 and e1h and (e15["side"] == e30["side"] == e1h["side"]):
                    # Skip late 3TF alert ONLY (do NOT skip 4H check for this symbol)
                    if abs(e15["mv"]) <= move_max_s:
                        div_any = e15["div"] and (e30["div"] or e1h["div"])
                        abs_any = e15["abs"] and (e30["abs"] or e15["div"])
                    else:
                        div_any = False
                        abs_any = False
                    if div_any or abs_any:
                        side = e15["side"]
                        # Use non-overlapping 1h cumulative W/M/R (avoid double/triple counting 15m/30m)
                        verdict, analysis = self._wmr_urdu_desc(
                            side, e1h["w"], e1h["m"], e1h["r"],
                            div_any, abs_any,
                        )
                        rw5 = self.recent_whale_net(v.win["1h"], now, 300.0)
                        ex_tag = " (EXHAUSTING)" if (rw5 != 0.0 and e1h["w"] != 0.0 and rw5 * e1h["w"] < 0.0) else ""
                        xv = self.wmr_cross_venue(sym, side, now)
                        xv_txt = (
                            f"Confluence: {xv['level']} (SPOT {money(xv['spot'])} | FUT {money(xv['fut'])})"
                            if xv["level"] != "n/a" else "Confluence: n/a"
                        )
                        lines = [
                            f"{sym} | [LARGE-PRINT PROXY] SPOT WMR 15m+30m+1h {side} | Px {px:.8g}",
                            verdict,
                            analysis,
                            self._wmr_conf_line(v.win["1h"]),
                            f"last 5m whale: {money(rw5)}{ex_tag} | {xv_txt}",
                            f"15m: W {money(e15['w'])} | M {money(e15['m'])} | R {money(e15['r'])} | {e15['mv']:+.2f}%",
                            f"30m: W {money(e30['w'])} | M {money(e30['m'])} | R {money(e30['r'])} | {e30['mv']:+.2f}%",
                            f"1h:  W {money(e1h['w'])} | M {money(e1h['m'])} | R {money(e1h['r'])} | {e1h['mv']:+.2f}%",
                            f"Tiers: {cuts_txt} | {TZ_LBL} {pkt_hm} | Today {self.alerts_today + 1}",
                        ]
                        self._last_wmr[k3] = now
                        self._last_wmr_global = now
                        self.alerts_today += 1
                        self.today_counts["WMR_3TF"] = self.today_counts.get("WMR_3TF", 0) + 1
                        title = f"[LARGE-PRINT PROXY] {sym} SPOT WMR 15m+30m+1h {side}"
                        tags = "green_circle" if side == "BUY" else "red_circle"
                        log.info("[WMR-3TF] %s | div=%s abs=%s", title, div_any, abs_any)
                        self.spawn(self.ntfy.send_full(title, lines, "high", tags))
                        return

            # 2) Separate 4h alert
            k4 = f"{sym}|4H"
            if now - self._last_wmr.get(k4, 0.0) >= WMR_4H_GAP_MIN * 60.0:
                e4 = self._eval_wmr_window(v.win["4h"], px, base, "4h", now, move_max_4)
                if e4 and (e4["div"] or e4["abs"]):
                    side = e4["side"]
                    verdict, analysis = self._wmr_urdu_desc(
                        side, e4["w"], e4["m"], e4["r"], e4["div"], e4["abs"],
                    )
                    rw5 = self.recent_whale_net(v.win["4h"], now, 300.0)
                    ex_tag = " (EXHAUSTING)" if (rw5 != 0.0 and e4["w"] != 0.0 and rw5 * e4["w"] < 0.0) else ""
                    xv = self.wmr_cross_venue(sym, side, now)
                    xv_txt = (
                        f"Confluence: {xv['level']} (SPOT {money(xv['spot'])} | FUT {money(xv['fut'])})"
                        if xv["level"] != "n/a" else "Confluence: n/a"
                    )
                    lines = [
                        f"{sym} | [LARGE-PRINT PROXY] SPOT WMR 4h {side} | Px {px:.8g}",
                        verdict,
                        analysis,
                        self._wmr_conf_line(v.win["4h"]),
                        f"last 5m whale: {money(rw5)}{ex_tag} | {xv_txt}",
                        f"4h: W {money(e4['w'])} | M {money(e4['m'])} | R {money(e4['r'])} | {e4['mv']:+.2f}%",
                        f"Tiers: {cuts_txt} | {TZ_LBL} {pkt_hm} | Today {self.alerts_today + 1}",
                    ]
                    self._last_wmr[k4] = now
                    self._last_wmr_global = now
                    self.alerts_today += 1
                    self.today_counts["WMR_4H"] = self.today_counts.get("WMR_4H", 0) + 1
                    title = f"[LARGE-PRINT PROXY] {sym} SPOT WMR 4h {side}"
                    tags = "green_circle" if side == "BUY" else "red_circle"
                    log.info("[WMR-4H] %s | div=%s abs=%s", title, e4["div"], e4["abs"])
                    self.spawn(self.ntfy.send_full(title, lines, "high", tags))
                    return

    # -------- fast-flow alert (Part 2: 15m / 30m / 1h / 4h, no 5m) --------
    def _prepare_signal(self, sig: dict, now: float) -> tuple[bool, str, str, list[str], str]:
        sym = sig["sym"]
        side = sig["side"]
        venue = sig.get("venue", "SPOT")
        base = self.base_of.get(sym, sym)
        src = sig.get("src_venue", venue)
        if src not in ("SPOT", "FUT"):
            src = "SPOT"
        v = self.spot.get(sym) if src == "SPOT" else self.fut.get(sym)
        o = self.fut.get(sym) if src == "SPOT" else self.spot.get(sym)
        px = float(sig["price"])
        w15 = v.win.get("15m") if v is not None else None
        stage = "n/a"
        lead_score = 0.0
        ext_status = "n/a"
        fl_msg = f"فیصلہ: {side} (محتاط) | وجہ: 15m ونڈو مکمل نہیں۔"

        if w15 is not None and w15.vol > 0:
            mv15 = abs(w15.move(px))
            vd15 = abs(w15.vwap_dist(px))
            lead_score = abs(w15.cvd) / max(mv15, 0.05)
            if lead_score >= 6.0 and mv15 <= 0.8:
                stage = "EARLY"
            elif lead_score >= 3.0:
                stage = "BUILDING"
            else:
                stage = "MOVING"
            ext_status = "EXTENDED" if (mv15 > 2.0 or vd15 > 1.5) else "FRESH"

            wh_ok = (w15.whale_net > 0) if side == "BUY" else (w15.whale_net < 0)
            w30_s = v.win.get("30m") if v is not None else None
            w1h_s = v.win.get("1h") if v is not None else None
            sgn_f = 1.0 if side == "BUY" else -1.0
            htf_wh_opp = (
                (w30_s is not None and w30_s.whale_net * sgn_f < -250_000.0)
                or (w1h_s is not None and w1h_s.whale_net * sgn_f < -500_000.0)
            )
            oi_chk = self.oi.change_pct(self.oi_key(base), 900)
            mv_chk = w15.move(px)
            oi_opp = (
                oi_chk is not None and (
                    (side == "SELL" and oi_chk > 0.15 and mv_chk > 0.05)
                    or (side == "BUY" and oi_chk > 0.15 and mv_chk < -0.05)
                )
            )
            oi_liq_trap = (
                oi_chk is not None and oi_chk < -0.15 and (
                    (side == "SELL" and mv_chk < -0.05)
                    or (side == "BUY" and mv_chk > 0.05)
                )
            )
            if sig.get("note_opposed_spot") or sig.get("note_opposed_fut"):
                fl_msg = "فیصلہ: WAIT | وجہ: دوسری وینیو مخالف سمت میں ہے، تصدیق کا انتظار کریں۔"
            elif htf_wh_opp or oi_opp:
                fl_msg = f"فیصلہ: WAIT / TRAP | وجہ: 30m/1h Whales یا OI مخالف سمت میں ہیں ({side} خطرناک)۔"
            elif ext_status == "EXTENDED" or stage == "MOVING":
                fl_msg = f"فیصلہ: WAIT (Retracement) | وجہ: قیمت چل چکی ہے ({stage}/{ext_status})، VWAP/FVG کا انتظار کریں۔"
            elif oi_liq_trap:
                fl_msg = f"فیصلہ: {side} (محتاط - OI کم) | وجہ: پرانی پوزیشنز بند ہو رہی ہیں، پل بیک کا خطرہ۔"
            elif stage == "EARLY" and ext_status == "FRESH" and sig.get("other_ok") and wh_ok and (
                w30_s is not None and w1h_s is not None
                and w30_s.net * sgn_f > 0.0 and w1h_s.net * sgn_f > 0.0
            ):
                fl_msg = f"فیصلہ: STRONG {side} | وجہ: 15m+30m+1h + EARLY + FRESH + Whales ایک سمت میں ہیں۔"
            elif sig.get("spot_fallback"):
                fl_msg = f"فیصلہ: {side} (SPOT موڈ) | وجہ: FUT ری کنیکٹ پر تھا، صرف SPOT ڈیٹا۔"
            else:
                fl_msg = f"فیصلہ: {side} (محتاط) | وجہ: فلو {stage} میں ہے، چارٹ لیول دیکھ کر انٹری لیں۔"

        if sig.get("spot_fallback"):
            align_txt = "SPOT ONLY (FUT reconnect)"
        elif sig.get("other_ok"):
            align_txt = "ALIGNED (15m+30m+1h)"
        elif sig.get("note_opposed_spot"):
            align_txt = "OPPOSED on SPOT (1h/4h)"
        elif sig.get("note_opposed_fut"):
            align_txt = "OPPOSED on FUT (1h/4h)"
        else:
            align_txt = "SINGLE/MIXED"

        def _fmt_tf(st: VenueState | None, wname: str) -> str:
            if st is None:
                return f"{wname} n/a"
            wx = st.win.get(wname)
            if wx is None or wx.vol <= 0:
                return f"{wname} n/a"
            return f"{wname} {money(wx.net)} ({wx.cvd:+.1f}%)"

        # Line 1: Header
        l1 = f"{sym} | {venue} {side} | Px {px:.8g} | Score {sig['score']:.1f} ({sig['tier'].upper()})"
        # Line 2: Decision
        l2 = fl_msg
        # Line 3: Alignment & Stage
        l3 = f"Flow: {align_txt} | {stage} (Lead {lead_score:.1f}, {ext_status})"
        # Line 4: Primary venue (15m / 1h / 4h)
        l4 = f"{src}: {_fmt_tf(v, '15m')} | {_fmt_tf(v, '1h')} | {_fmt_tf(v, '4h')}"
        # Line 5: Other venue (15m / 1h / 4h)
        if venue == "SPOT+FUT" and o is not None:
            l5 = f"{o.venue}: {_fmt_tf(o, '15m')} | {_fmt_tf(o, '1h')} | {_fmt_tf(o, '4h')}"
        else:
            l5 = "Other: n/a"
        # Line 6: Whale / Mid / Retail / Avg (15m primary)
        if w15 is not None and w15.vol > 0:
            l6 = (f"15m Size: Whale {money(w15.whale_net)} | Mid {money(w15.mid_net)} | "
                  f"Retail {money(w15.retail_net)} | Avg {usd(w15.avg_trade)}")
        else:
            l6 = "15m Size: n/a"
        # Line 7: OI Signal + Top Footprint Imbalance level
        oi_15 = self.oi.change_pct(self.oi_key(base), 900)
        oi_txt = "n/a"
        if oi_15 is not None and w15 is not None and w15.vol > 0:
            mv_s = w15.move(px)
            if mv_s > 0.05 and oi_15 > 0.05:
                oi_txt = f"New Longs ({oi_15:+.2f}%)"
            elif mv_s > 0.05 and oi_15 < -0.05:
                oi_txt = f"Short Cover ({oi_15:+.2f}%)"
            elif mv_s < -0.05 and oi_15 > 0.05:
                oi_txt = f"New Shorts ({oi_15:+.2f}%)"
            elif mv_s < -0.05 and oi_15 < -0.05:
                oi_txt = f"Long Liq ({oi_15:+.2f}%)"
            else:
                oi_txt = f"Normal ({oi_15:+.2f}%)"
        imb_part = ""
        if sig.get("foot_ok"):
            top_fi = (sig.get("foot_info", {}).get("top") or [])
            if top_fi:
                it = top_fi[0]
                imb_part = f" | Imb {side} {it.get('px', 0):.8g} ({it.get('ratio', 0):.1f}x)"
        l7 = f"OI: {oi_txt}{imb_part}"
        # Line 8: Walls + PKT Time + Daily Count
        walls_txt = "Walls: n/a"
        if v is not None and v.dom.has_book and v.dom.bids and v.dom.asks:
            bw_p, bw_q = max(v.dom.bids, key=lambda x: x[0] * x[1])
            aw_p, aw_q = max(v.dom.asks, key=lambda x: x[0] * x[1])
            walls_txt = f"Walls: Sup {bw_p:.8g} ({usd(bw_p*bw_q)}) | Res {aw_p:.8g} ({usd(aw_p*aw_q)})"
        pkt_hm = datetime.fromtimestamp(now + TZ_OFF * 3600.0, timezone.utc).strftime("%H:%M")
        l8 = f"{walls_txt} | {TZ_LBL} {pkt_hm} | Today {self.alerts_today + 1}"

        # Suppress noisy WAIT or weak unaligned ALT alerts BEFORE consuming quota/cooldown
        if fl_msg.startswith("فیصلہ: WAIT"):
            return True, f"[SIGNAL-MUTED-WAIT] {sym} {side} | {fl_msg}", "", [], ""
        if sig.get("tier") == "alt" and not sig.get("other_ok") and not fl_msg.startswith("فیصلہ: STRONG"):
            th_alt = self.thresholds("alt", src)
            strong_spot_fallback = bool(
                sig.get("spot_fallback") and float(sig.get("score", 0.0)) >= float(th_alt["min_score"]) + 1.0
            )
            if not strong_spot_fallback:
                return True, f"[SIGNAL-MUTED-ALT] {sym} {side} | {align_txt}", "", [], ""
        lines = [l1, l2, l3, l4, l5, l6, l7, l8]
        title = f"{sym} {venue} {side} [FLOW]"
        tags = "green_circle" if side == "BUY" else "red_circle"
        return False, "", title, lines, tags

    async def emit_signal(self, sig: dict, now: float,
                          prepared: tuple[str, list[str], str] | None = None) -> None:
        if prepared is None:
            muted, why, title, lines, tags = self._prepare_signal(sig, now)
            if muted:
                log.info("%s", why)
                return
        else:
            title, lines, tags = prepared
        log.info("[SIGNAL] %s | venue=%s score=%.2f", title, sig.get("venue", "SPOT"), sig["score"])
        await self.ntfy.send_full(title, lines, "high", tags)

    # -------- process symbol --------
    async def process_symbol(self, sym: str, now: float) -> None:
        sv = self.spot.get(sym)
        fv = self.fut.get(sym)
        tier = self.tier.get(sym, "alt")
        spot_sig = self.check_venue(sym, sv, tier, now, fv)
        fut_sig = self.check_venue(sym, fv, tier, now, sv)
        candidates: list[dict] = []
        if spot_sig:
            candidates.append(spot_sig)
        if fut_sig:
            if spot_sig and fut_sig["side"] != spot_sig["side"]:
                if fut_sig["score"] > spot_sig["score"]:
                    candidates = [fut_sig]
                    fut_sig["note_opposed_spot"] = True
                else:
                    candidates = [spot_sig]
                    spot_sig["note_opposed_fut"] = True
            else:
                candidates.append(fut_sig)
        if not candidates:
            return
        if len(candidates) == 2 and candidates[0]["side"] == candidates[1]["side"]:
            a, b = candidates
            primary = a if a["score"] >= b["score"] else b
            other = b if primary is a else a
            primary["src_venue"] = primary.get("venue", "SPOT")
            primary["venue"] = "SPOT+FUT"
            primary["score"] = max(a["score"], b["score"]) + 1.0
            primary["reasons"] = sorted(set(a.get("reasons", []) + b.get("reasons", [])))
            # Only claim ALIGNED if BOTH venues have no 1h/4h opposition (fixes 19:33 bug)
            opp_by_spot = bool((a["venue"] == "FUT" and a.get("other_opposed"))
                               or (b["venue"] == "FUT" and b.get("other_opposed")))
            opp_by_fut = bool((a["venue"] == "SPOT" and a.get("other_opposed"))
                              or (b["venue"] == "SPOT" and b.get("other_opposed")))
            if opp_by_spot:
                primary["other_ok"] = False
                primary["note_opposed_spot"] = True
            elif opp_by_fut:
                primary["other_ok"] = False
                primary["note_opposed_fut"] = True
            else:
                primary["other_ok"] = bool(primary.get("other_ok") and other.get("other_ok"))
            primary["peer_score"] = other["score"]
            sig = primary
        elif len(candidates) == 1 and candidates[0].get("venue") == "SPOT" and not self.fut_connected:
            # Reconnect glitch fallback: emit SPOT-only alert instead of dropping it
            sig = candidates[0]
            sig["src_venue"] = "SPOT"
            sig["venue"] = "SPOT"
            sig["spot_fallback"] = True
            sig["other_ok"] = False
            self.count("spot_fallback_fut_down")
        else:
            self.count("single_venue_skip")
            return
        muted, why, title, lines, tags = self._prepare_signal(sig, now)
        if muted:
            mute_key = f"{sym}|{sig['side']}|{why.split(' ', 1)[0]}"
            if now - self._last_muted_wait_log.get(mute_key, 0.0) >= MUTE_LOG_SEC:
                self._last_muted_wait_log[mute_key] = now
                log.info("%s", why)
            self.count("signal_muted_pre_emit")
            return
        if self.can_emit(sig, now):
            self.mark_emitted(sig, now)
            self.spawn(self.emit_signal(sig, now, (title, lines, tags)))

    # -------- Gemini AI analysis (fastest sessions only, non-blocking fallback) --------
    async def ai_analyze_market(self, alert_text: str, now: float) -> str:
        if not GEMINI_API_KEY:
            return ""
        sess = active_sessions(now)
        if not any(sn in ("London", "New York") for sn in sess):
            return ""
        url = (f"https://generativelanguage.googleapis.com/v1beta/models/"
               f"{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}")
        payload = {
            "system_instruction": {"parts": [{"text": AI_SYSTEM_PROMPT}]},
            "contents": [{"role": "user", "parts": [{"text": alert_text}]}],
            "generationConfig": {"temperature": 0.2, "maxOutputTokens": 220},
        }
        try:
            async with self.sess().post(
                url, json=payload, timeout=aiohttp.ClientTimeout(total=10)
            ) as r:
                if r.status != 200:
                    log.warning("[AI] HTTP %s (alert sent without AI)", r.status)
                    return ""
                data = await r.json(content_type=None)
            cands = data.get("candidates") or []
            if not cands:
                return ""
            parts = cands[0].get("content", {}).get("parts") or []
            txt = " ".join(str(x.get("text", "")).strip() for x in parts if x.get("text")).strip()
            return txt
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("[AI] skipped (%s)", exc)
            return ""

    def local_analyze_market(self, side: str, win: str, score: float,
                             all_stats: dict, s: dict, p: dict, now: float) -> str:
        s15, f15 = float(all_stats["15m"][0]["net"]), float(all_stats["15m"][1]["net"])
        s15_bias = float(all_stats["15m"][0].get("bias", 0.0))
        f15_bias = float(all_stats["15m"][1].get("bias", 0.0))
        s30, f30 = float(all_stats["30m"][0]["net"]), float(all_stats["30m"][1]["net"])
        s30_bias = float(all_stats["30m"][0].get("bias", 0.0))
        f30_bias = float(all_stats["30m"][1].get("bias", 0.0))
        s1h, f1h = float(all_stats["1h"][0]["net"]), float(all_stats["1h"][1]["net"])
        s1h_bias = float(all_stats["1h"][0].get("bias", 0.0))
        f1h_bias = float(all_stats["1h"][1].get("bias", 0.0))
        s2h = float(all_stats.get("2h", ({"net": 0.0}, {"net": 0.0}))[0].get("net", 0.0))
        f2h = float(all_stats.get("2h", ({"net": 0.0}, {"net": 0.0}))[1].get("net", 0.0))
        s2h_bias = float(all_stats.get("2h", ({"bias": 0.0}, {"bias": 0.0}))[0].get("bias", 0.0))
        f2h_bias = float(all_stats.get("2h", ({"bias": 0.0}, {"bias": 0.0}))[1].get("bias", 0.0))
        s4, f4 = float(all_stats["4h"][0]["net"]), float(all_stats["4h"][1]["net"])
        s4_bias = float(all_stats["4h"][0].get("bias", 0.0))
        f4_bias = float(all_stats["4h"][1].get("bias", 0.0))
        s8 = float(all_stats.get("8h", ({"net": 0.0}, {}))[0].get("net", 0.0))
        s8_bias = float(all_stats.get("8h", ({"bias": 0.0}, {}))[0].get("bias", 0.0))

        pkt_dt = datetime.fromtimestamp(now + TZ_OFF * 3600.0, timezone.utc)
        ny_caution = (pkt_dt.hour == 19 and 20 <= pkt_dt.minute <= 45)
        ny_note = " (احتیاط: NY اوپن 7:20-7:45 PM PKT کا وقت ہے)" if ny_caution else ""

        # Detect FUT reconnect/restart buffer glitch (strict <= 0.5% diff) -> fall back to SPOT as King
        def near_eq_strict(a: float, b: float) -> bool:
            if a * b <= 0.0:
                return False
            denom = max(abs(a), abs(b), 1.0)
            return abs(a - b) <= max(5_000.0, denom * 0.005)

        f1h_fill = float(all_stats["1h"][1].get("fill", 0.0))
        f2h_fill = float(all_stats.get("2h", ({}, {}))[1].get("fill", 0.0))
        f4h_fill = float(all_stats["4h"][1].get("fill", 0.0))
        fut_frozen = (
            (f1h_fill >= 0.75 and near_eq_strict(f15, f30) and near_eq_strict(f30, f1h))
            or (f2h_fill >= 0.75 and near_eq_strict(f1h, f2h))
            or (f4h_fill >= 0.75 and near_eq_strict(f2h, f4))
        )
        is_fut_glitch = (not self.fut_connected) or fut_frozen
        glitch_note = " [SPOT موڈ: FUT بفر/ری کنیکٹ نامکمل]" if is_fut_glitch else ""

        # 4h SPOT flow strength/fragility + momentum (accelerating vs weakening)
        if not hasattr(self, "_last_4h_snap"):
            self._last_4h_snap = {}
        # Live 5-10m delta from v8.3 _snap_hist (already persisted in state)
        def _snap_delta_old(key: str, cur_net: float) -> tuple[bool, float]:
            hist = getattr(self, "_snap_hist", {}).get(key, ())
            for ts_s, p_net, _ in reversed(hist):
                age = now - ts_s
                if age < SNAP_LOOKBACK_SEC:
                    continue
                if age > SNAP_LOOKBACK_SEC * 2:
                    break
                return True, cur_net - p_net
            return False, 0.0

        _has_d2, _d_s2 = _snap_delta_old("2h|SPOT", s2h)
        _has_d4, _d_s4 = _snap_delta_old("4h|SPOT", s4)
        prev_s4 = self._last_4h_snap.get("SPOT")
        mom_txt = ""
        if prev_s4 is not None and now - prev_s4[0] >= 60.0:
            prev_net, prev_bias = prev_s4[1], prev_s4[2]
            if (s4 >= 0 and prev_net >= 0) or (s4 < 0 and prev_net < 0):
                # Require 30m SPOT to agree with 4h before calling it accelerating (blocks 1-candle spike lies)
                s30_agrees = (s30 * s4 > 0.0)
                if (abs(s4) >= abs(prev_net) * 1.05 and s4_bias >= prev_bias) and s30_agrees:
                    mom_txt = "، رفتار: تیز ہو رہا"
                elif abs(s4) <= abs(prev_net) * 0.95 or s4_bias <= prev_bias - 0.3:
                    mom_txt = "، رفتار: کم ہو رہا"
                else:
                    mom_txt = "، رفتار: برقرار"
            else:
                mom_txt = "، سمت تبدیل ہو رہی ہے"
        elif s8 != 0.0 and (s4 * s8 > 0.0):
            # Initial comparison without prior snapshot: compare 4h/hr rate against 8h/hr rate
            if abs(s4) / 4.0 >= (abs(s8) / 8.0) * 1.10 and (s30 * s4 > 0.0):
                mom_txt = "، رفتار: تیز ہو رہا"
            elif abs(s4) / 4.0 <= (abs(s8) / 8.0) * 0.85:
                mom_txt = "، رفتار: کم ہو رہا"
            else:
                mom_txt = "، رفتار: برقرار"
        if prev_s4 is None or now - prev_s4[0] >= 60.0:
            self._last_4h_snap["SPOT"] = (now, s4, s4_bias)

        # Ratio of opposing short-term pressure to 4h SPOT buffer
        opp_15 = abs(s15) if (s4 != 0.0 and (s15 > 0) != (s4 > 0)) else 0.0
        fragile = (abs(s4) > 0.0 and opp_15 >= abs(s4) * 0.25) or (
            abs(s4) < 12_000_000.0 or s4_bias < 2.0
        )
        one_sided_4h = (s4_bias >= 6.0 and abs(s4) >= 25_000_000.0 and (
            is_fut_glitch or ((f4 > 0) == (s4 > 0) and f4_bias >= 5.0)
        ))
        s4_dir = "BUY" if s4 > 0 else "SELL" if s4 < 0 else "FLAT"
        if one_sided_4h and not fragile:
            s4_str = f"4h SPOT: {s4_dir} یکطرفہ/مضبوط ({money(s4)}, {s4_bias:.1f}%{mom_txt})"
        elif fragile:
            s4_str = f"4h SPOT: {s4_dir} کمزور/ٹوٹنے والا ({money(s4)}, {s4_bias:.1f}%{mom_txt})"
        elif abs(s4) >= 25_000_000.0 and s4_bias >= 3.0:
            s4_str = f"4h SPOT: {s4_dir} مضبوط ({money(s4)}, {s4_bias:.1f}%{mom_txt})"
        else:
            s4_str = f"4h SPOT: {s4_dir} درمیانی ({money(s4)}, {s4_bias:.1f}%{mom_txt})"

        # Check 15m / 30m / 1h / 2h one-sided alignment vs bigger timeframes (4h / 8h SPOT)
        stf_all_buy = (s15 > 0 and s30 > 0 and s1h > 0 and s2h >= 0 and (is_fut_glitch or (f15 > 0 and f30 > 0 and f1h > 0)))
        stf_all_sell = (s15 < 0 and s30 < 0 and s1h < 0 and s2h <= 0 and (is_fut_glitch or (f15 < 0 and f30 < 0 and f1h < 0)))
        htf_opp_line = ""
        if stf_all_buy and (s4 < 0 or s8 < 0):
            opp_lbl = "4h اور 8h SPOT" if (s4 < 0 and s8 < 0) else ("4h SPOT" if s4 < 0 else "8h SPOT")
            htf_opp_line = f"نوٹ: 15m/30m/1h/2h یکطرفہ BUY ہیں مگر بڑا فریم ({opp_lbl}) مخالفت میں ہے۔"
        elif stf_all_sell and (s4 > 0 or s8 > 0):
            opp_lbl = "4h اور 8h SPOT" if (s4 > 0 and s8 > 0) else ("4h SPOT" if s4 > 0 else "8h SPOT")
            htf_opp_line = f"نوٹ: 15m/30m/1h/2h یکطرفہ SELL ہیں مگر بڑا فریم ({opp_lbl}) مخالفت میں ہے۔"

        # Spot-vs-FUT Trap check
        spot_bear_trap = (
            side == "BUY" and s1h <= -10_000_000.0 and s1h_bias >= 3.0 and s4 < 0.0
            and float(s.get("whale", 0.0)) < 2_500_000.0
            and float(p.get("net", 0.0)) > max(float(s.get("net", 0.0)), 0.0) * 3.0
        )
        spot_bull_trap = (
            side == "SELL" and s1h >= 10_000_000.0 and s1h_bias >= 3.0 and s4 > 0.0
            and float(s.get("whale", 0.0)) > -2_500_000.0
            and float(p.get("net", 0.0)) < min(float(s.get("net", 0.0)), 0.0) * 3.0
        )

        # Directional lean using real $M + bias% thresholds (SPOT is King)
        buy_pts = 0
        sell_pts = 0
        if s15 >= 3_000_000.0 and s15_bias >= 4.0:
            buy_pts += 2
        elif s15 <= -3_000_000.0 and s15_bias >= 4.0:
            sell_pts += 2
        if not fut_frozen:
            if f15 >= 10_000_000.0 and f15_bias >= 8.0:
                buy_pts += 1
            elif f15 <= -10_000_000.0 and f15_bias >= 8.0:
                sell_pts += 1

        if s30 >= 7_000_000.0 and s30_bias >= 4.0:
            buy_pts += 2
        elif s30 <= -7_000_000.0 and s30_bias >= 4.0:
            sell_pts += 2
        if not is_fut_glitch:
            if f30 >= 20_000_000.0 and f30_bias >= 8.0:
                buy_pts += 1
            elif f30 <= -20_000_000.0 and f30_bias >= 8.0:
                sell_pts += 1

        if s1h >= 10_000_000.0 and s1h_bias >= 2.5:
            buy_pts += 2
        elif s1h <= -10_000_000.0 and s1h_bias >= 2.5:
            sell_pts += 2
        if not is_fut_glitch:
            if f1h >= 30_000_000.0 and f1h_bias >= 4.0:
                buy_pts += 1
            elif f1h <= -30_000_000.0 and f1h_bias >= 4.0:
                sell_pts += 1

        if s2h >= 15_000_000.0 and s2h_bias >= 2.5:
            buy_pts += 2
        elif s2h <= -15_000_000.0 and s2h_bias >= 2.5:
            sell_pts += 2
        if not is_fut_glitch:
            if f2h >= 40_000_000.0 and f2h_bias >= 3.5:
                buy_pts += 1
            elif f2h <= -40_000_000.0 and f2h_bias >= 3.5:
                sell_pts += 1

        if s4 >= 25_000_000.0 and s4_bias >= 2.0:
            buy_pts += 3
        elif s4 <= -25_000_000.0 and s4_bias >= 2.0:
            sell_pts += 3
        if not is_fut_glitch:
            if f4 >= 50_000_000.0 and f4_bias >= 3.0:
                buy_pts += 1
            elif f4 <= -50_000_000.0 and f4_bias >= 3.0:
                sell_pts += 1

        if s8 >= 40_000_000.0 and s8_bias >= 2.0:
            buy_pts += 2
        elif s8 <= -40_000_000.0 and s8_bias >= 2.0:
            sell_pts += 2

        s4_neg_meaningful = (s4 <= -15_000_000.0 and s4_bias >= 2.0)
        s4_pos_meaningful = (s4 >= 15_000_000.0 and s4_bias >= 2.0)

        if spot_bear_trap:
            lean_line = "جھکاؤ: SELL SHORT کے زیادہ قریب (1h+4h Spot فروخت کر رہا ہے، صرف FUT لیوریج پمپ ہے)"
        elif spot_bull_trap:
            lean_line = "جھکاؤ: BUY کے زیادہ قریب (1h+4h Spot خرید رہا ہے، صرف FUT شارٹ دباؤ ہے)"
        elif s15 > 0 and s30 > 0 and s4_neg_meaningful and buy_pts > sell_pts:
            lean_line = "جھکاؤ: شارٹ ٹرم BUY (باؤنس) مگر 4h Spot ابھی SELL میں ہے"
        elif s15 < 0 and s30 < 0 and s4_pos_meaningful and sell_pts > buy_pts:
            lean_line = "جھکاؤ: شارٹ ٹرم SELL مگر 4h Spot ابھی BUY میں ہے"
        elif buy_pts >= sell_pts + 2:
            lean_line = "جھکاؤ: BUY کے زیادہ قریب"
        elif sell_pts >= buy_pts + 2:
            lean_line = "جھکاؤ: SELL SHORT کے زیادہ قریب"
        elif s15 > 0 and f15 > 0 and s4 < 0:
            lean_line = "جھکاؤ: شارٹ ٹرم BUY (باؤنس) مگر 4h ٹرینڈ ابھی SELL میں ہے"
        elif s15 < 0 and f15 < 0 and s4 > 0:
            lean_line = "جھکاؤ: شارٹ ٹرم SELL مگر 4h ٹرینڈ ابھی BUY میں ہے"
        else:
            lean_line = "جھکاؤ: ملا جلا (سمت واضح ہونے کا انتظار)"

        extra_meta = f"{s4_str}" + (f"\n{htf_opp_line}" if htf_opp_line else "")

        # Top 1-2 coins with strongest aligned SPOT + FUT flow
        coin_hits = []
        for sym in set(s.get("nets", {})) | set(p.get("nets", {})):
            sp = float(s["nets"].get(sym, 0.0))
            fu = float(p["nets"].get(sym, 0.0))
            if side == "BUY" and sp > 0 and fu > 0:
                coin_hits.append((sp + fu, sym, sp, fu))
            elif side == "SELL" and sp < 0 and fu < 0:
                coin_hits.append((abs(sp + fu), sym, sp, fu))
        coin_hits.sort(key=lambda x: -x[0])
        if coin_hits:
            lbl = "Pump Potential" if side == "BUY" else "Dump Risk"
            top_txt = ", ".join(
                f"{self.base_of.get(sym, sym)} ({money(sp + fu)})"
                for _, sym, sp, fu in coin_hits[:2]
            )
            coin_line = f"Focus Coins ({lbl}): {top_txt}"
        else:
            coin_line = "Focus Coins: No strong one-sided SPOT+FUT flow."

        def _taker_pct(st: dict) -> float:
            g = float(st.get("gross", 0.0) or 0.0)
            n = float(st.get("net", 0.0) or 0.0)
            if g <= 0.0:
                return 50.0
            return max(0.0, min(100.0, (g + n) / (2.0 * g) * 100.0))

        def _tk_str(wk: str, idx: int) -> str:
            pair = all_stats.get(wk, ({}, {}))
            st = pair[idx] if len(pair) > idx else {}
            return f"{_taker_pct(st):.0f}%"

        _s_tk_cur = _taker_pct(s)
        _f_tk_cur = _taker_pct(p)
        if s.get("net", 0.0) > 0 and p.get("net", 0.0) > 0:
            _sp_fut_lbl = "Both Buying"
        elif s.get("net", 0.0) < 0 and p.get("net", 0.0) < 0:
            _sp_fut_lbl = "Both Selling"
        elif s.get("net", 0.0) > 0 and p.get("net", 0.0) < 0:
            _sp_fut_lbl = "Spot Bid (SPOT↑ FUT↓)"
        elif s.get("net", 0.0) < 0 and p.get("net", 0.0) > 0:
            _sp_fut_lbl = "Perp-Driven (SPOT↓ FUT↑)"
        else:
            _sp_fut_lbl = "Mixed"

        raw_norm_line = (
            f"Raw Taker% ({win}): SPOT {_s_tk_cur:.1f}% | FUT {_f_tk_cur:.1f}% | {_sp_fut_lbl} | "
            f"SPOT 15m/30m/1h/2h/4h/8h: {_tk_str('15m',0)}/{_tk_str('30m',0)}/{_tk_str('1h',0)}/{_tk_str('2h',0)}/{_tk_str('4h',0)}/{_tk_str('8h',0)}"
        )

        def _regime_lbl(head: str) -> str:
            if "STRONG " in head:
                return "حالت: واضح بریک آؤٹ"
            if "EARLY " in head and "WATCH" in head:
                return "حالت: ریورسل بن رہا ہے"
            if "Pullback" in head or "4h مخالف" in head:
                return "حالت: پل بیک"
            if "سست 15m" in head or "سائیڈ ویز" in head or "کمزور اسکور" in head or (abs(_s_tk_cur - 50.0) < 2.0 and abs(_f_tk_cur - 50.0) < 2.0):
                return "حالت: رینج"
            if "TRAP" in head:
                return "حالت: ٹریپ خطرہ"
            return "حالت: ملا جلا"

        def fmt(head: str, reason: str, plan: str) -> str:
            reg_line = _regime_lbl(head)
            return f"{head}{glitch_note}\n{reg_line} | {lean_line}\n{raw_norm_line}\n{extra_meta}\n{reason}\n{plan}\n{coin_line}"

        # Rule 1: Spot-vs-FUT Trap
        if spot_bear_trap:
            return fmt(
                "فیصلہ: TRAP (Long Trap)",
                "وجہ: 1h اور 4h Spot فروخت کر رہا ہے اور Spot Whales کمزور ہیں، صرف Futures لیوریج پمپ ہے۔",
                "ٹریڈ پلان: BUY نہ کریں، 15m منفی پلٹنے پر شارٹ کا موقع بن سکتا ہے۔",
            )
        if spot_bull_trap:
            return fmt(
                "فیصلہ: TRAP (Short Trap)",
                "وجہ: 1h اور 4h Spot خریداری کر رہا ہے، صرف Futures پر شارٹ دباؤ ہے۔",
                "ٹریڈ پلان: SELL نہ کریں، 15m مثبت پلٹنے پر BUY دیکھیں۔",
            )

        # Rule 2: BTC Spot negative leverage trap / Whale absorption trap
        btc_spot = float(s.get("nets", {}).get("BTCUSDT", 0.0))
        btc_fut = float(p.get("nets", {}).get("BTCUSDT", 0.0))
        if side == "BUY" and btc_spot < -500_000.0 and btc_fut > 2_000_000.0:
            self._last_long_trap_ts = now
            return fmt(
                "فیصلہ: TRAP",
                "وجہ: BTC Spot منفی ہے اور صرف Futures لیوریج پمپ ہو رہا ہے (Long Trap خطرہ)۔",
                "ٹریڈ پلان: کوئی ٹریڈ نہیں، BTC Spot کے مثبت ہونے کا انتظار کریں۔",
            )
        if side == "SELL" and float(s.get("whale", 0.0)) > 5_000_000.0:
            return fmt(
                "فیصلہ: TRAP",
                "وجہ: SELL فلو کے باوجود Spot Whales بڑی خریداری (+$5M+) کر کے مال جذب کر رہی ہیں۔",
                "ٹریڈ پلان: کوئی ٹریڈ نہیں، شارٹ ٹریپ سے بچیں۔",
            )

        # Rule 3: 15m/30m SPOT vs FUT conflict
        if (s15 > 100_000.0 and f15 < -100_000.0) or (s15 < -100_000.0 and f15 > 100_000.0) or (
            abs(s30) > 200_000.0 and abs(f30) > 200_000.0 and ((s30 > 0) != (f30 > 0))
        ):
            conflict_hint = ""
            if side == "BUY" and f15 < -5_000_000.0 and s4 < 0.0:
                conflict_hint = " (15m FUT منفی پلٹ چکا، 15m SPOT منفی ہوتے ہی SELL بن سکتا ہے)"
            elif side == "SELL" and f15 > 5_000_000.0 and s4 > 0.0:
                conflict_hint = " (15m FUT مثبت پلٹ چکا، 15m SPOT مثبت ہوتے ہی BUY بن سکتا ہے)"
            return fmt(
                "فیصلہ: WAIT",
                f"وجہ: 15m/30m میں Spot اور Fut مخالف سمت میں ہیں{conflict_hint}{ny_note}۔",
                "ٹریڈ پلان: کوئی ٹریڈ نہیں، دونوں کے ایک سمت آنے کا انتظار کریں۔",
            )

        # Rule 4: 4h SPOT trend check
        strong_4h_pos = (s4 > 0.0 and s4_bias >= 2.0) and (is_fut_glitch or (f4 > 0.0 and f4_bias >= 2.0))
        strong_4h_neg = (s4 < 0.0 and s4_bias >= 2.0) and (is_fut_glitch or (f4 < 0.0 and f4_bias >= 2.0))

        whales_ok = (float(s.get("whale", 0.0)) > 0.0 and float(p.get("whale", 0.0)) > 0.0) if side == "BUY" else (
            float(s.get("whale", 0.0)) < 0.0 and float(p.get("whale", 0.0)) < 0.0
        )

        all_short_sell = (
            s15 < 0 and f15 < 0 and s30 < 0 and f30 < 0 and s1h < 0 and s1h_bias >= 3.0
            and (is_fut_glitch or (f1h < 0 and f1h_bias >= 4.0)) and score >= 30.0
        )
        all_short_buy = (
            s15 > 0 and f15 > 0 and s30 > 0 and f30 > 0 and s1h > 0 and s1h_bias >= 3.0
            and (is_fut_glitch or (f1h > 0 and f1h_bias >= 4.0)) and score >= 30.0
        )

        early_squeeze_buy = (
            side == "BUY" and score >= 45.0 and whales_ok
            and s15 > 0 and f15 > 0 and s15_bias >= 5.0 and f15_bias >= 5.0
            and s30 > 0 and f30 > 0 and s1h_bias < 2.5 and (is_fut_glitch or f1h_bias < 2.5)
        )
        early_reversal_sell = (
            side == "SELL" and score >= 45.0 and whales_ok
            and s15 < 0 and f15 < 0 and s15_bias >= 5.0 and f15_bias >= 5.0
            and s30 < 0 and f30 < 0 and s1h_bias < 2.5 and (is_fut_glitch or f1h_bias < 2.5)
        )

        _s2h_ok_b = (s2h > 0.0 and (is_fut_glitch or f2h > 0.0))
        _s2h_ok_s = (s2h < 0.0 and (is_fut_glitch or f2h < 0.0))
        _short3_b = (s15 > 0 and s30 > 0 and s1h > 0 and (is_fut_glitch or (f15 > 0 and f30 > 0 and f1h > 0)))
        _short3_s = (s15 < 0 and s30 < 0 and s1h < 0 and (is_fut_glitch or (f15 < 0 and f30 < 0 and f1h < 0)))
        _sgn_r4 = 1.0 if side == "BUY" else -1.0
        _early_rev_r4 = (
            (_short3_b if side == "BUY" else _short3_s)
            and ((s2h * _sgn_r4 >= 0.0) or (_has_d2 and _d_s2 * _sgn_r4 > 0.0))
            and ((_has_d4 and _d_s4 * _sgn_r4 > 0.0) or ("کم ہو رہا" in mom_txt) or ("سمت تبدیل ہو رہی ہے" in mom_txt) or fragile)
        )
        if side == "BUY" and not (all_short_buy or early_squeeze_buy or (_short3_b and _s2h_ok_b) or _early_rev_r4):
            if (s4 < 0.0 and s4_bias >= 2.0) or strong_4h_neg or (
                s4 < 0.0 and s4_bias >= 1.0 and not is_fut_glitch and float(p.get("whale", 0.0)) < 0.0
            ):
                return fmt(
                    "فیصلہ: WAIT (Pullback)",
                    f"وجہ: 4h Spot منفی ہے، یہ BUY پل بیک ہو سکتا ہے{ny_note}۔",
                    "ٹریڈ پلان: کوئی ٹریڈ نہیں، 4h/1h Spot کے مثبت ہونے کا انتظار کریں۔",
                )
        if side == "SELL" and not (all_short_sell or early_reversal_sell or (_short3_s and _s2h_ok_s) or _early_rev_r4):
            if (s4 > 0.0 and s4_bias >= 2.0) or strong_4h_pos or (
                s4 > 0.0 and s4_bias >= 1.0 and not is_fut_glitch and float(p.get("whale", 0.0)) > 0.0
            ):
                if self._last_long_trap_ts > 0.0 and (now - self._last_long_trap_ts) <= 2700.0 and btc_spot < 0.0:
                    return fmt(
                        "فیصلہ: SELL WATCH (Trap Reversal)",
                        f"وجہ: حالیہ Long Trap کے بعد BTC Spot منفی اور {win} SELL میں پلٹ آیا ہے (4h ابھی مثبت){ny_note}۔",
                        "ٹریڈ پلان: 15m سپورٹ/رینج بریک پر چھوٹے رسک سے شارٹ دیکھیں، SL حالیہ ہائی پر۔",
                    )
                return fmt(
                    "فیصلہ: WAIT (Pullback)",
                    f"وجہ: 4h Spot مثبت ہے، یہ SELL پل بیک ہو سکتا ہے{ny_note}۔",
                    "ٹریڈ پلان: کوئی ٹریڈ نہیں، 4h/1h Spot کے منفی ہونے یا پل بیک ختم ہونے کا انتظار کریں۔",
                )

        if (side == "BUY" and (s15 < 0.0 or f15 < 0.0)) or (side == "SELL" and (s15 > 0.0 or f15 > 0.0)):
            return fmt(
                "فیصلہ: WAIT (Pullback)",
                f"وجہ: بڑا فلو درست ہے مگر 15m ابھی مخالف ہے، پل بیک مکمل ہونے دیں{ny_note}۔",
                "ٹریڈ پلان: 15m فلو اور چارٹ کینڈل سمت میں آنے پر ہی انٹری لیں۔",
            )
        if s15_bias < 3.0 or f15_bias < 3.0:
            return fmt(
                "فیصلہ: WAIT (سست 15m / سائیڈ ویز)",
                f"وجہ: 15m میں Spot ({s15_bias:.1f}%) یا Fut ({f15_bias:.1f}%) کی رفتار 3% سے کم ہے{ny_note}۔",
                "ٹریڈ پلان: سائیڈ ویز رینج کا خطرہ ہے، 15m میں تیز رفتار آنے تک انتظار کریں۔",
            )

        spot_1h_aligned = (s1h > 0.0 and s1h_bias >= 2.0) if side == "BUY" else (s1h < 0.0 and s1h_bias >= 2.0)
        if win == "30m" and not spot_1h_aligned and not early_squeeze_buy and not early_reversal_sell and (
            (f30_bias > 0.0 and f15_bias < f30_bias * 0.60)
            or (s30_bias > 0.0 and s15_bias < s30_bias * 0.50)
        ):
            return fmt(
                "فیصلہ: WAIT (Late / Exhaustion)",
                f"وجہ: 30m موو کا بڑا حصہ گزر چکا ہے (15m رفتار کمزور اور 1h Spot ساتھ نہیں){ny_note}۔",
                "ٹریڈ پلان: ٹاپ/باٹم پر پھنسنے سے بچیں، نئے بریک یا پل بیک کا انتظار کریں۔",
            )

        if score < 25.0:
            return fmt(
                "فیصلہ: WAIT (کمزور اسکور)",
                f"وجہ: مارکیٹ اسکور ({score:.1f}) کمزور ہے (25 سے کم)، مضبوط موو کی تصدیق نہیں{ny_note}۔",
                "ٹریڈ پلان: سائیڈ ویز/کمزور فلو میں انٹری نہ لیں، 25+ اسکور کا انتظار کریں۔",
            )

        # Rule 5: Exact 15m+30m+1h vs 2h vs 4h alignment tiers
        sgn_m = 1.0 if side == "BUY" else -1.0
        m15_ok = (s15 * sgn_m > 0.0) and (is_fut_glitch or f15 * sgn_m > 0.0)
        m30_ok = (s30 * sgn_m > 0.0) and (is_fut_glitch or f30 * sgn_m > 0.0)
        h1_ok = (s1h * sgn_m > 0.0) and (is_fut_glitch or f1h * sgn_m > 0.0)
        h2_ok = (s2h * sgn_m > 0.0) and (is_fut_glitch or f2h * sgn_m > 0.0)
        h4_ok = (s4 * sgn_m > 0.0) and (is_fut_glitch or f4 * sgn_m > 0.0)
        short3_ok = m15_ok and m30_ok and h1_ok
        h2_opp = (s2h * sgn_m < 0.0)
        h4_opp = (s4 * sgn_m < 0.0)

        rr = "1:3" if (score >= 50.0 and whales_ok and short3_ok and h2_ok and h4_ok) else "1:2"
        if ny_caution:
            return fmt(
                "فیصلہ: WAIT (NY Open)",
                "وجہ: فلو الائنڈ ہے مگر عین NY اوپن (7:20-7:45 PM PKT) پر تیز وِکس کا خطرہ ہے۔",
                f"ٹریڈ پلان: 7:45 PM کے بعد چارٹ کنفرمیشن پر {rr} R:R دیکھیں۔",
            )
        # Plain-Urdu Early Reversal Watch: 15m+30m+1h aligned, 2h turning/shrinking, 4h weakening
        _h2_turning = (s2h * sgn_m >= 0.0) or (_has_d2 and _d_s2 * sgn_m > 0.0)
        _h4_weakening = (
            (_has_d4 and _d_s4 * sgn_m > 0.0)
            or ("کم ہو رہا" in mom_txt)
            or ("سمت تبدیل ہو رہی ہے" in mom_txt)
            or fragile
            or (s4 * sgn_m >= 0.0)
        )
        if short3_ok and not (h2_ok and h4_ok) and (h2_opp or h4_opp) and _h2_turning and _h4_weakening:
            return fmt(
                f"فیصلہ: EARLY {side} WATCH (ریورسل بن رہا ہے)",
                f"وجہ: 15m، 30m اور 1h ایک سمت ({side}) میں ہیں، 2h بھی ان کی طرف مڑ رہا ہے اور 4h کا مخالف فلو کم ہو رہا ہے (اسکور {score:.1f})۔",
                "ٹریڈ پلان: چھوٹے رسک سے نظر رکھیں، 2h مکمل ہم سمت ہوتے ہی کنفرم انٹری بنے گی۔",
            )
        # Tier 1: 15m+30m+1h same side, BUT 2h and 4h BOTH opposite -> Pullback
        if short3_ok and h2_opp and h4_opp:
            return fmt(
                "فیصلہ: WAIT (Pullback)",
                f"وجہ: 15m، 30m اور 1h ایک طرف ({side}) ہیں مگر 2h اور 4h مخالف سمت میں ہیں، یہ پل بیک ہو سکتا ہے{ny_note}۔",
                "ٹریڈ پلان: کوئی ٹریڈ نہیں، 2h/4h کے ساتھ ملنے یا پل بیک ختم ہونے کا انتظار کریں۔",
            )
        # Tier 2: 15m+30m+1h+2h all aligned, BUT 4h not aligned yet -> BUY/SELL with warning
        if short3_ok and h2_ok and not h4_ok:
            return fmt(
                f"فیصلہ: {side} (وارننگ: 4h مخالف/غیر تصدیق شدہ)",
                f"وجہ: 15m، 30m، 1h اور 2h چاروں ایک سمت ({side}) میں ہیں مگر 4h ابھی مخالف یا غیر واضح ہے (اسکور {score:.1f})۔",
                f"ٹریڈ پلان: چھوٹے رسک سے ٹریڈ دیکھیں، R:R {rr}، SL حالیہ 15m سوئنگ/VWAP پر۔",
            )
        # Tier 3: ALL FOUR (15m+30m+1h+2h+4h) aligned -> STRONG BUY / STRONG SELL
        _lean_ok = (buy_pts > sell_pts) if side == "BUY" else (sell_pts > buy_pts)
        _fresh_15m = abs(s15) >= abs(s30) * 0.25
        _lev_ok = is_fut_glitch or (abs(f15) < abs(s15) * 6.0)
        if short3_ok and h2_ok and h4_ok and _lean_ok and (not fragile) and _fresh_15m and _lev_ok:
            return fmt(
                f"فیصلہ: STRONG {side}",
                f"وجہ: 15m، 30m، 1h، 2h اور 4h تمام فریم ایک ہی سمت ({side}) میں ہیں (اسکور {score:.1f})۔",
                f"ٹریڈ پلان: R:R {rr}، SL حالیہ 15m سوئنگ/VWAP پر اور TP اگلے اہم لیول پر۔",
            )
        if win == "15m":
            sp_wh_15 = float(s.get("whale", 0.0))
            pb_spot_ok = (abs(s15) >= 2_000_000.0) and (s15 * sgn_m > 0.0)
            pb_wh_ok = (sp_wh_15 * sgn_m >= 50_000.0)
            pb_htf_spot_ok = not (s30 * sgn_m < -500_000.0 or s1h * sgn_m < -1_000_000.0)
            pb_htf_fut_ok = is_fut_glitch or not (f30 * sgn_m < -2_000_000.0 or f1h * sgn_m < -5_000_000.0)
            if not (pb_spot_ok and pb_wh_ok and pb_htf_spot_ok and pb_htf_fut_ok):
                return fmt(
                    "فیصلہ: WAIT (کمزور 15m ٹرگر)",
                    f"وجہ: 15m سگنل میں مضبوط Spot/Whales تصدیق نہیں یا 30m/1h مخالفت میں ہے (SPOT {money(s15)}, Whales {money(sp_wh_15)})۔",
                    "ٹریڈ پلان: کوئی ٹریڈ نہیں، Spot Whales اور 30m/1h ہم سمت ہونے کا انتظار کریں۔",
                )
            return fmt(
                f"فیصلہ: {side} (15m Pullback Trigger)",
                f"وجہ: 4h ٹرینڈ کے ساتھ 15m پل بیک مکمل ہو کر دوبارہ {side} سمت میں آ گیا ہے (اسکور {score:.1f})۔",
                f"ٹریڈ پلان: R:R {rr}، SL حالیہ 15m سوئنگ/VWAP پر اور TP اگلے اہم لیول پر۔",
            )
        if early_squeeze_buy or early_reversal_sell:
            tag = "Short-Squeeze / Early Reversal" if side == "BUY" else "Early Reversal"
            return fmt(
                f"فیصلہ: {side} ({tag})",
                f"وجہ: 15m/30m اور Whales مضبوط ایک سمت میں ہیں جبکہ 1h نیوٹرل/پلٹ رہا ہے (اسکور {score:.1f})۔",
                f"ٹریڈ پلان: R:R {rr} (محتاط سائز)، SL حالیہ 15m سوئنگ/VWAP پر۔",
            )
        return fmt(
            f"فیصلہ: {side} (محتاط)",
            f"وجہ: کچھ ٹائم فریم ابھی مکمل ایک سمت میں نہیں ہیں (اسکور {score:.1f})۔",
            f"ٹریڈ پلان: R:R {rr}، چارٹ کنفرمیشن پر ہی چھوٹی انٹری لیں۔",
        )
    # -------- market aggregate (15m / 30m / 1h / 4h, no 5m) --------
    def venue_stats(self, venue: str, win: str, now: float) -> dict:
        states = self.spot if venue == "SPOT" else self.fut
        nets: dict[str, float] = {}
        gross = 0.0
        ready = live = 0
        fills: list[float] = []
        whale = mid = retail = 0.0
        pos_coins = neg_coins = 0
        for sym, v in states.items():
            w = v.win.get(win)
            if w is None or w.vol <= 0:
                continue
            live += 1
            nets[sym] = w.net
            gross += w.vol
            whale += w.whale_net
            mid += w.mid_net
            retail += w.retail_net
            if w.net > 0:
                pos_coins += 1
            elif w.net < 0:
                neg_coins += 1
            f = w.fill(now)
            fills.append(f)
            if f >= MARKET_CFG["min_fill"]:
                ready += 1
        net = sum(nets.values())
        return {"nets": nets, "net": net, "gross": gross,
                "bias": abs(net) / gross * 100.0 if gross > 0 else 0.0,
                "live": live, "ready": ready,
                "pos_coins": pos_coins, "neg_coins": neg_coins,
                "fill": sum(fills) / len(fills) if fills else 0.0,
                "whale": whale, "mid": mid, "retail": retail}

    def _sample_market_history(self, now: float) -> None:
        # 4) Sample BTC price every 30s regardless of market alerts
        btc_v = self.spot.get("BTCUSDT")
        btc_px = float(btc_v.last_px) if (btc_v is not None and btc_v.last_px > 0) else 0.0
        if btc_px > 0 and (now - self._last_hist_sample >= 30.0):
            self._last_hist_sample = now
            if not self._btc_px_hist or (now - self._btc_px_hist[-1][0] >= 30.0):
                self._btc_px_hist.append((now, btc_px))
        # 5) Keep a rolling 1h/2h/4h history, one sample every 30s
        if now - self._last_snap_sample >= 30.0:
            self._last_snap_sample = now
            for _wn, _venue in (("1h", "SPOT"), ("2h", "SPOT"), ("4h", "SPOT"),
                                ("2h", "FUT"), ("4h", "FUT")):
                _st = self.venue_stats(_venue, _wn, now)
                if float(_st["gross"]) > 0.0:
                    self._snap_hist.setdefault(
                        f"{_wn}|{_venue}", deque(maxlen=SNAP_KEEP)
                    ).append((now, float(_st["net"]), float(_st["bias"])))

    async def market_check(self, now: float) -> None:
        if self.alerts_today >= MAX_ALERTS_DAY:
            self.count("market_day_cap")
            return
        win_list = MARKET_CFG["windows"]
        ctx_wins = ("15m", "30m", "1h", "2h", "4h")
        all_stats = {
            w: (self.venue_stats("SPOT", w, now), self.venue_stats("FUT", w, now))
            for w in ctx_wins
        }
        empty_fut = {"nets": {}, "net": 0.0, "gross": 0.0, "bias": 0.0,
                     "live": 0, "ready": 0, "pos_coins": 0, "neg_coins": 0,
                     "fill": 0.0, "whale": 0.0, "mid": 0.0, "retail": 0.0}
        all_stats["8h"] = (self.venue_stats("SPOT", "8h", now), empty_fut)
        # 5-min safety gap after ANY market alert (prevents back-to-back flip whipsaw)
        if self._last_market > 0 and now - self._last_market < MARKET_CFG["flip_gap_min"] * 60:
            self.count("market_flip_safety_cooldown")
            return
        for win, wmult in win_list:
            s, p = all_stats[win]
            candidates = []

            win_wmult = 2.8 if win == "4h" else wmult
            win_min_bias = max(4.0, min(MARKET_CFG["min_bias"], 4.5)) if win == "4h" else MARKET_CFG["min_bias"]

            def make_candidate(stats: dict, venue: str, mult: float = 1.0) -> dict | None:
                gross = float(stats["gross"])
                net = float(stats["net"])
                bias = abs(net) / gross * 100.0 if gross > 0 else 0.0
                ready = int(stats["ready"])
                if ready < MARKET_CFG["min_coins"]:
                    return None
                if gross < MARKET_CFG["min_gross"] * win_wmult * mult:
                    return None
                if abs(net) < MARKET_CFG["min_net"] * win_wmult * mult:
                    return None
                if bias < win_min_bias:
                    return None
                side = "BUY" if net > 0 else "SELL"
                aligned_coins = stats["pos_coins"] if side == "BUY" else stats["neg_coins"]
                if stats["live"] > 0 and aligned_coins / stats["live"] < MARKET_CFG["min_breadth"]:
                    return None
                score = bias + (abs(net) * mult) / 1_000_000.0
                return {"venue": venue, "side": side, "score": score,
                        "gross": gross, "net": net, "bias": bias,
                        "ready": ready, "stats": stats}

            sc = make_candidate(s, "SPOT", 1.0)
            pc = make_candidate(p, "FUT", MARKET_CFG["fut_mult"])
            if sc:
                candidates.append(sc)
            if pc:
                if sc and pc["side"] != sc["side"]:
                    candidates = [pc] if pc["score"] > sc["score"] else [sc]
                else:
                    candidates.append(pc)
            if not candidates:
                self.count(f"market_weak_{win}")
                continue
            def _m_near_eq_strict(a: float, b: float) -> bool:
                if a * b <= 0.0:
                    return False
                denom = max(abs(a), abs(b), 1.0)
                return abs(a - b) <= max(5_000.0, denom * 0.005)

            _f15n = float(all_stats["15m"][1]["net"])
            _f30n = float(all_stats["30m"][1]["net"])
            _f1hn = float(all_stats["1h"][1]["net"])
            _f2hn = float(all_stats.get("2h", ({}, {"net": 0.0}))[1].get("net", 0.0))
            _f4n = float(all_stats["4h"][1]["net"])
            _f1hf = float(all_stats["1h"][1].get("fill", 0.0))
            _f2hf = float(all_stats.get("2h", ({}, {}))[1].get("fill", 0.0))
            _f4hf = float(all_stats["4h"][1].get("fill", 0.0))
            _fut_glitch = (
                (not self.fut_connected)
                or (_f1hf >= 0.75 and _m_near_eq_strict(_f15n, _f30n) and _m_near_eq_strict(_f30n, _f1hn))
                or (_f2hf >= 0.75 and _m_near_eq_strict(_f1hn, _f2hn))
                or (_f4hf >= 0.75 and _m_near_eq_strict(_f2hn, _f4n))
            )

            if len(candidates) == 2 and candidates[0]["side"] == candidates[1]["side"] and not _fut_glitch:
                venue = "SPOT+FUT"
                side = candidates[0]["side"]
                score = max(c["score"] for c in candidates) + 1.0
                gross = sum(c["gross"] for c in candidates)
                net = sum(c["net"] for c in candidates)
                bias = abs(net) / gross * 100.0 if gross > 0 else 0.0
                ready = max(c["ready"] for c in candidates)
            elif sc is not None and _fut_glitch:
                # Reconnect glitch fallback: alert strictly on SPOT data
                venue = "SPOT"
                side = sc["side"]
                score = sc["score"]
                gross = sc["gross"]
                net = sc["net"]
                bias = sc["bias"]
                ready = sc["ready"]
                self.count(f"market_spot_fallback_{win}")
            else:
                self.count(f"market_single_venue_{win}")
                continue

            if win == "15m":
                s4_net = float(all_stats["4h"][0]["net"])
                f4_net = float(all_stats["4h"][1]["net"])
                s4_b = float(all_stats["4h"][0]["bias"])
                f4_b = float(all_stats["4h"][1]["bias"])
                s1_net = float(all_stats["1h"][0]["net"])
                f1_net = float(all_stats["1h"][1]["net"])
                htf_4h_ok = (
                    (s4_net > 0 and f4_net > 0 and max(s4_b, f4_b) >= 2.0)
                    if side == "BUY"
                    else (s4_net < 0 and f4_net < 0 and max(s4_b, f4_b) >= 2.0)
                )
                htf_1h4h_ok = (
                    (s1_net > 0 and f1_net > 0 and s4_net > 0 and f4_net > 0)
                    if side == "BUY"
                    else (s1_net < 0 and f1_net < 0 and s4_net < 0 and f4_net < 0)
                )
                wh_15_ok = (
                    (float(s["whale"]) > 0 and float(p["whale"]) > 0)
                    if side == "BUY"
                    else (float(s["whale"]) < 0 and float(p["whale"]) < 0)
                )
                if not ((htf_4h_ok or htf_1h4h_ok) and bias >= 3.0 and wh_15_ok):
                    self.count("market_15m_no_htf")
                    continue

            is_flip = bool(self._market_side and self._market_side != side)
            if not is_flip and self._last_market > 0 and now - self._last_market < MARKET_CFG["global_gap_min"] * 60:
                self.count("market_global_cooldown_same_side")
                continue
            key = f"MARKET|{win}|{side}"
            last = self.last_alert.get(key)
            if last and now - last[0] < MARKET_CFG["gap_min"] * 60:
                if score < last[1] * 1.25:
                    self.count(f"market_cooldown_{win}")
                    continue

            # Skip restart warmup noise where FUT gross or SPOT whales are completely zero
            if float(p.get("gross", 0.0)) <= 0.0 and abs(float(s.get("whale", 0.0))) <= 0.0:
                self.count(f"market_warmup_skip_{win}")
                continue

            local_txt = self.local_analyze_market(side, win, score, all_stats, s, p, now)
            local_lines = [ln.strip() for ln in local_txt.splitlines() if ln.strip()]
            head_line = local_lines[0] if local_lines else f"فیصلہ: {side}"
            lean_line = local_lines[1] if len(local_lines) > 1 else ""
            raw_line = next((ln for ln in local_lines if ln.startswith("Raw Taker%")), "")
            focus_line = next((ln for ln in local_lines if ln.startswith("Focus Coins")), "")
            s15m, f15m = all_stats["15m"]
            s30m, f30m = all_stats["30m"]
            s1hm, f1hm = all_stats["1h"]
            s2hm, f2hm = all_stats["2h"]
            s4hm, f4hm = all_stats["4h"]
            pkt_hm = datetime.fromtimestamp(now + TZ_OFF * 3600.0, timezone.utc).strftime("%H:%M")

            # Clear 15m + 30m + 1h + 2h alignment tag for local analysis
            a15 = 1 if (s15m["net"] > 0 and f15m["net"] > 0) else (-1 if (s15m["net"] < 0 and f15m["net"] < 0) else 0)
            a30 = 1 if (s30m["net"] > 0 and f30m["net"] > 0) else (-1 if (s30m["net"] < 0 and f30m["net"] < 0) else 0)
            a1h = 1 if (s1hm["net"] > 0 and f1hm["net"] > 0) else (-1 if (s1hm["net"] < 0 and f1hm["net"] < 0) else 0)
            a2h = 1 if (s2hm["net"] > 0 and f2hm["net"] > 0) else (-1 if (s2hm["net"] < 0 and f2hm["net"] < 0) else 0)
            if a15 == a30 == a1h == a2h == 1:
                align4_txt = "15m+30m+1h+2h: سب BUY ایک طرف"
            elif a15 == a30 == a1h == a2h == -1:
                align4_txt = "15m+30m+1h+2h: سب SELL ایک طرف"
            elif a15 == a30 == a1h == 1:
                align4_txt = "15m+30m+1h: BUY (2h مختلف)"
            elif a15 == a30 == a1h == -1:
                align4_txt = "15m+30m+1h: SELL (2h مختلف)"
            else:
                align4_txt = "15m+30m+1h+2h: ملا جلا"

            if head_line.startswith("فیصلہ: WAIT"):
                head_line = head_line.replace("فیصلہ: WAIT", "فیصلہ: کوئی ٹریڈ نہیں (WAIT)", 1)

            spot_wmr = (
                f"SPOT WMR: W {money(float(s.get('whale', 0.0)))} | "
                f"M {money(float(s.get('mid', 0.0)))} | "
                f"R {money(float(s.get('retail', 0.0)))}"
            )
            fut_wmr = (
                f"FUT WMR: W {money(float(p.get('whale', 0.0)))} | "
                f"M {money(float(p.get('mid', 0.0)))} | "
                f"R {money(float(p.get('retail', 0.0)))}"
            )
            s8hm, f8hm = all_stats.get("8h", ({"net": 0.0}, {"net": 0.0}))
            lines = [
                f"{venue} {side} {win} | Score {score:.1f} | Bias {bias:.1f}% | {TZ_LBL} {pkt_hm}",
                f"{head_line} | {lean_line}",
            ]
            if raw_line:
                lines.append(raw_line)
            lines += [
                f"{align4_txt} | Live S/F: 15m {money(s15m['net'])}/{money(f15m['net'])} | 30m {money(s30m['net'])}/{money(f30m['net'])} | 1h {money(s1hm['net'])}/{money(f1hm['net'])} | 2h {money(s2hm['net'])}/{money(f2hm['net'])} | 4h {money(s4hm['net'])}/{money(f4hm['net'])} | 8h {money(s8hm['net'])}/{money(f8hm['net'])}",
                f"{spot_wmr} | {fut_wmr} | {focus_line}",
            ]
            for psym in ("BTCUSDT", "ETHUSDT"):
                pb = self.base_of.get(psym, psym.replace("USDT", ""))
                pv = self.spot.get(psym)
                w_part = f"{pb} Walls n/a"
                if pv is not None and pv.dom.has_book and pv.dom.bids and pv.dom.asks:
                    bw_p, bw_q = max(pv.dom.bids, key=lambda x: x[0] * x[1])
                    aw_p, aw_q = max(pv.dom.asks, key=lambda x: x[0] * x[1])
                    w_part = f"{pb} Sup {bw_p:.8g} ({usd(bw_p*bw_q)}) | Res {aw_p:.8g} ({usd(aw_p*aw_q)})"
                oi_part = "OI n/a"
                oi_15 = self.oi.change_pct(pb, 900)
                pw15 = pv.win.get("15m") if pv is not None else None
                if oi_15 is not None and pw15 is not None and pw15.vol > 0 and pv.last_px > 0:
                    mv_s = pw15.move(pv.last_px)
                    if mv_s > 0.05 and oi_15 > 0.05:
                        oi_part = f"15m OI: New Longs ({oi_15:+.2f}%)"
                    elif mv_s > 0.05 and oi_15 < -0.05:
                        oi_part = f"15m OI: Short Cover ({oi_15:+.2f}%)"
                    elif mv_s < -0.05 and oi_15 > 0.05:
                        oi_part = f"15m OI: New Shorts ({oi_15:+.2f}%)"
                    elif mv_s < -0.05 and oi_15 < -0.05:
                        oi_part = f"15m OI: Long Liq ({oi_15:+.2f}%)"
                    else:
                        oi_part = f"15m OI: Normal ({oi_15:+.2f}%)"
                lines.append(f"{w_part} | {oi_part}")

            def _log_market_csv(status: str) -> None:
                try:
                    import csv
                    csv_path = os.getenv("FE_SIGNALS_CSV", "signals_log.csv")
                    exists = os.path.exists(csv_path) and os.path.getsize(csv_path) > 0
                    s_g = float(s.get("gross", 0.0) or 0.0)
                    s_n = float(s.get("net", 0.0) or 0.0)
                    f_g = float(p.get("gross", 0.0) or 0.0)
                    f_n = float(p.get("net", 0.0) or 0.0)
                    s_tk = ((s_g + s_n) / (2.0 * s_g) * 100.0) if s_g > 0 else 50.0
                    f_tk = ((f_g + f_n) / (2.0 * f_g) * 100.0) if f_g > 0 else 50.0
                    ts_utc = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    with open(csv_path, "a", newline="", encoding="utf-8") as cf:
                        w_csv = csv.writer(cf)
                        if not exists:
                            w_csv.writerow([
                                "ts_utc", "pkt", "status", "venue", "side", "win",
                                "score", "bias_pct", "spot_net", "fut_net",
                                "spot_taker_pct", "fut_taker_pct", "decision", "lean"
                            ])
                        w_csv.writerow([
                            ts_utc, pkt_hm, status, venue, side, win,
                            round(score, 2), round(bias, 2), round(s_n, 2), round(f_n, 2),
                            round(s_tk, 2), round(f_tk, 2), head_line, lean_line
                        ])
                except Exception:
                    pass

            # Do NOT alert when 15m+30m+1h oppose 4h (WAIT Pullback) — still record raw row in CSV
            sgn_blk = 1.0 if side == "BUY" else -1.0
            _s4_opp_blk = (float(s4hm.get("net", 0.0)) * sgn_blk < 0.0)
            _short_aligned_blk = (
                float(s15m.get("net", 0.0)) * sgn_blk > 0.0
                and float(s30m.get("net", 0.0)) * sgn_blk > 0.0
                and float(s1hm.get("net", 0.0)) * sgn_blk > 0.0
            )
            if _short_aligned_blk and _s4_opp_blk and head_line.startswith("فیصلہ: کوئی ٹریڈ نہیں (WAIT) (Pullback)"):
                self.count(f"market_muted_4h_opp_{win}")
                _log_market_csv("MUTED_4H_OPPOSED")
                continue

            is_real_flip = bool(is_flip and not head_line.startswith("فیصلہ: کوئی ٹریڈ نہیں"))
            title = f"MARKET FLOW FLIP {side} {win}" if is_real_flip else f"MARKET FLOW {side} {win}"
            tags = "green_circle" if side == "BUY" else "red_circle"
            self._last_market = now
            self._last_market_win[win] = now
            self._market_side = side
            self._market_score = score
            self.last_alert[key] = (now, score, 0.0)
            self.alerts_today += 1
            self.today_counts["MARKET"] = self.today_counts.get("MARKET", 0) + 1
            self.count(f"market_sent_{win}")
            _log_market_csv("SENT")
            self.spawn(self.ntfy.send_full(title, lines, "high", tags))
            return

    # -------- eval loop --------
    async def eval_loop(self) -> None:
        while not await self.sleep_or_stop(EVAL_SEC):
            now = time.time()
            for v in self.spot.values():
                v.evict(now)
            for v in self.fut.values():
                v.evict(now)
            if not (self.connected or self.fut_connected):
                self.count("no_feed")
                continue
            self.eval_cycles += 1
            try:
                self._sample_market_history(now)
            except Exception as exc:
                log.debug("[HIST] sample error: %s", exc)
            for sym in list(self.spot.keys()):
                try:
                    await self.process_symbol(sym, now)
                except Exception as exc:
                    self.eval_errors += 1
                    log.exception("[EVAL] %s error: %s", sym, exc)
            try:
                await self.wmr_spot_check(now)
            except Exception as exc:
                log.exception("[WMR] error: %s", exc)
            try:
                await self.market_check(now)
            except Exception as exc:
                log.exception("[MARKET] error: %s", exc)
            if now - self._last_diag >= 30 * 60:
                self._last_diag = now
                log.info("[DIAG] up=%.1fh signals=%d alerts_today=%d eval=%d err=%d "
                         "spot=%d fut=%d oi=%d msgs=%d wmr_cd=%d spot_live=%s fut_live=%s",
                         (now - self.stream_start) / 3600, self.signals,
                         self.alerts_today, self.eval_cycles, self.eval_errors,
                         len(self.spot), len(self.fut), len(self.oi.now),
                         self.msg_count, len(self._last_wmr),
                         self.connected, self.fut_connected)
                counts, self.blocks = self.blocks, {}
                if counts:
                    tot = sum(counts.values()) or 1
                    log.info("[DIAG] gates: %s", " ".join(
                        f"{k}={v/tot*100:.0f}%"
                        for k, v in sorted(counts.items(), key=lambda kv: -kv[1])))

    # -------- daily --------
    async def daily_loop(self) -> None:
        while not self.stop.is_set():
            now_dt = datetime.now(timezone.utc)
            nxt = (now_dt + timedelta(days=1)).replace(hour=0, minute=0,
                                                       second=2, microsecond=0)
            if await self.sleep_or_stop((nxt - now_dt).total_seconds()):
                return
            ranked = sorted(self.cap_count.items(), key=lambda kv: -kv[1])[:8]
            lines = [f"Signal summary {self.day}",
                     f"Alerts sent: {self.alerts_today}"]
            lines += [f"{k}: {v}" for k, v in sorted(self.today_counts.items())]
            lines.append("Most active: " +
                         (", ".join(f"{s} x{n}" for s, n in ranked) or "n/a"))
            await self.ntfy.send_full(f"Daily summary {self.day}", lines,
                                      "default", "chart_with_upwards_trend")
            self.day = utc_day()
            self.alerts_today = 0
            self.cap_count = {}
            self.today_counts = {}
            cut = time.time() - 86400
            self.last_alert = {k: v for k, v in self.last_alert.items() if v[0] > cut}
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
        for sym in symbols:
            base = self.base_of[sym]
            if base in self.hl_coins:
                tick = self.tick_of.get(sym, 0.0)
                self.fut[sym] = VenueState(sym, base, "FUT", tick)
        await asyncio.to_thread(self.load_state)
        await self.bootstrap_spot()
        log.info("[BOOT] engine start %s | spot=%d fut=%d | windows=15m,30m,1h,2h,4h | "
                 "CHoCH/EMA25=REMOVED | HTF-SPOT=REMOVED | WMR=SPOT-only (15m+30m+1h + 4h)",
                 ENGINE_VERSION, len(self.spot), len(self.fut))
        tasks = [asyncio.create_task(c) for c in (
            self.spot_ws(symbols), self.fut_ws(), self.oi_loop(),
            self.eval_loop(), self.daily_loop(), self.save_loop())]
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
