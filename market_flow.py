# market_flow.py

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
market_flow.py - GOLD + 15 MAJORS market flow alerts.
Spot: Binance
Futures: Hyperliquid
Includes whales/mids/retail, venue agreement, OI interpretation.
State-format tolerant: old 4-field buckets are auto-normalized on load.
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

MAX_COINS = int(os.getenv("MF_MAX_COINS", "16"))
WINDOWS = {"30m": 1800.0, "1h": 3600.0, "4h": 14400.0}
DECIDE = os.getenv("MF_DECIDE", "30m")
if DECIDE not in WINDOWS:
    DECIDE = "30m"

BUCKET = float(os.getenv("MF_BUCKET", "10"))
TICK_SEC = float(os.getenv("MF_TICK_SEC", "15"))
GAP_MIN = float(os.getenv("MF_ALERT_GAP_MIN", "90"))

MIN_GROSS = float(os.getenv("MF_MIN_GROSS", "10000000"))
MIN_NET = float(os.getenv("MF_MIN_NET", "1000000"))
MIN_BIAS = float(os.getenv("MF_MIN_BIAS", "3.0"))
MIN_FILL = float(os.getenv("MF_MIN_FILL", "0.70"))
MIN_COINS_READY = int(os.getenv("MF_MIN_COINS", "8"))
MAX_FEED_AGE = float(os.getenv("MF_MAX_FEED_AGE", "90"))
REQUIRE_PERP = os.getenv("MF_REQUIRE_PERP", "0") == "1"
TOP_N = int(os.getenv("MF_TOP_N", "6"))

COIN_ALERTS = os.getenv("MF_COIN_ALERTS", "1") == "1"
COIN_GAP_MIN = float(os.getenv("MF_COIN_GAP_MIN", "120"))
COIN_MIN_VOL = float(os.getenv("MF_COIN_MIN_VOL", "50000"))
COIN_MIN_NET = float(os.getenv("MF_COIN_MIN_NET", "25000"))
COIN_MIN_BIAS = float(os.getenv("MF_COIN_MIN_BIAS", "5.0"))
MAJOR_MIN_BIAS = float(os.getenv("MF_MAJOR_MIN_BIAS", "2.0"))
MAJOR_MIN_NET = float(os.getenv("MF_MAJOR_MIN_NET", "500000"))
COIN_MAX_PER_TICK = int(os.getenv("MF_COIN_MAX_PER_TICK", "3"))
COIN_CAP_DAY = int(os.getenv("MF_COIN_CAP_DAY", "8"))

OI_POLL_SEC = float(os.getenv("MF_OI_POLL_SEC", "30"))
DIAG_MIN = float(os.getenv("MF_DIAG_MIN", "30"))
BOOT_MIN = int(os.getenv("MF_BOOT_MINUTES", "300"))
ALERT_MAX_BYTES = int(os.getenv("MF_ALERT_MAX_BYTES", "700"))
TZ_OFF = float(os.getenv("MF_TZ_OFFSET", "5"))
TZ_LBL = os.getenv("MF_TZ_LABEL", "PKT")

WHALE_MULT = float(os.getenv("MF_WHALE_MULT", "20"))
RETAIL_MULT = float(os.getenv("MF_RETAIL_MULT", "2"))

REST = os.getenv("BINANCE_REST", "https://data-api.binance.vision").rstrip("/")
WS = os.getenv("BINANCE_WS", "wss://data-stream.binance.vision/stream").rstrip("/")
HL_REST = os.getenv("HL_REST", "https://api.hyperliquid.xyz/info").strip()
HL_WS = os.getenv("HL_WS", "wss://api.hyperliquid.xyz/ws").strip()
STATE = os.getenv("MF_STATE_FILE", "market_flow_state.json")
LOG_FILE = os.getenv("MF_LOG_FILE", "market_flow.log")

MAJORS = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK",
          "TRX", "DOT", "LTC", "SUI", "NEAR", "APT"]
GOLD_BASE = "PAXG"
UNIVERSE_BASES = MAJORS + [GOLD_BASE]
MAJOR_SET = set(MAJORS) | {GOLD_BASE}

STABLES = {"USDC", "BUSD", "TUSD", "FDUSD", "DAI", "EUR", "GBP", "AEUR", "EURI",
           "USDP", "USDE", "USDS", "USDG", "USD1", "PYUSD", "RLUSD", "BFUSD",
           "XUSD", "TRY", "UST", "USTC", "USDD", "FRAX", "LUSD", "GUSD", "CRVUSD",
           "GHO", "USDJ", "USDB", "RWUSD", "U"}

ROW_FIELDS = 11

log = logging.getLogger("mf")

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

_EXCH = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.I)
_INST = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")

def clean(t: str) -> str:
    t = _INST.sub(lambda m: m.group(1) + m.group(2), t)
    t = _EXCH.sub("", t)
    t = re.sub(r"\(\s*\)", "", t)
    t = re.sub(r"[ \t]{2,}", " ", t)
    return "\n".join(x.strip() for x in t.split("\n")).strip()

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

class Ntfy:
    def __init__(self) -> None:
        self.url = os.getenv("MF_NTFY_URL", os.getenv("NTFY_URL", "")).strip()
        self.topic = os.getenv("MF_NTFY_TOPIC", "").strip()
        if self.topic:
            self.url = self.url.rstrip("/") + "/" + self.topic
        self.token = os.getenv("MF_NTFY_TOKEN", os.getenv("NTFY_TOKEN", "")).strip()
        self.sess: aiohttp.ClientSession | None = None
        self._lock: asyncio.Lock | None = None
        self._next = 0.0
        self.gap = float(os.getenv("MF_NTFY_GAP", "2.0"))
        if not self.url:
            log.warning("[NTFY] no URL/topic -> alerts logged only")

    async def start(self) -> None:
        self.sess = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25))
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        if self.sess and not self.sess.closed:
            await self.sess.close()

    async def send(self, title: str, body: str, prio: str = "default",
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
        for attempt in (1, 2, 3):
            if self._lock is not None:
                async with self._lock:
                    w = self._next - time.monotonic()
                    if w > 0:
                        await asyncio.sleep(w)
                    self._next = time.monotonic() + self.gap
            try:
                async with self.sess.post(self.url, data=body.encode("utf-8"),
                                          headers=hdr) as r:
                    if r.status == 429 and attempt < 3:
                        await asyncio.sleep(5.0)
                        continue
                    if r.status >= 300:
                        log.warning("[NTFY] HTTP %s %s", r.status, title)
                        return False
                    return True
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("[NTFY] %s attempt %d: %s", title, attempt, exc)
                await asyncio.sleep(2.0 * attempt)
        return False

    async def send_full(self, title: str, lines: list[str], prio: str = "default",
                        tags: str = "") -> bool:
        parts = chunk_lines([clean(x) for x in lines if x], ALERT_MAX_BYTES)
        n = len(parts)
        ok = True
        for i, p in enumerate(parts, 1):
            t = title if n == 1 else f"{title} [{i}/{n}]"
            ok = await self.send(t, "\n".join(p), prio, tags) and ok
        return ok

class Flow:
    __slots__ = ("sec", "b", "buy", "sell", "count", "start", "last",
                 "wb", "ws", "mb", "ms", "rb", "rs")

    def __init__(self, sec: float) -> None:
        self.sec = float(sec)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = self.sell = 0.0
        self.count = 0
        self.start = self.last = 0.0
        self.wb = self.ws = self.mb = self.ms = self.rb = self.rs = 0.0

    def add(self, buy: float, sell: float, ts: float, px: float,
            force_mid: bool = False) -> None:
        quote = buy + sell
        if px <= 0 or quote <= 0:
            return
        bid = int(ts // BUCKET)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([bid, 0.0, 0.0, px, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
        c = self.b[-1]

        tot = self.buy + self.sell
        if force_mid:
            cat = 1
        elif self.count > 0 and tot > 0:
            avg = tot / self.count
            if quote >= WHALE_MULT * avg:
                cat = 0
            elif quote < RETAIL_MULT * avg:
                cat = 2
            else:
                cat = 1
        else:
            cat = 1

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
        else:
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

        if c[3] == 0.0 and px > 0:
            c[3] = px
        c[4] += 1
        self.count += 1

        bts = bid * BUCKET
        if self.start == 0.0 or bts < self.start:
            self.start = bts
        if ts > self.last:
            self.last = ts
        self.evict(ts)

    def evict(self, now: float) -> None:
        lim = now - self.sec
        popped = False
        while self.b and (self.b[0][0] + 1) * BUCKET <= lim:
            c = self.b.popleft()
            if len(c) < ROW_FIELDS:
                c = list(c) + [0.0] * (ROW_FIELDS - len(c))
            self.buy -= c[1]
            self.sell -= c[2]
            self.count -= int(c[4])
            self.wb -= c[5]
            self.ws -= c[6]
            self.mb -= c[7]
            self.ms -= c[8]
            self.rb -= c[9]
            self.rs -= c[10]
            popped = True
        if not self.b:
            self.reset()
            return
        if popped:
            self.start = self.b[0][0] * BUCKET
        if self.buy < 0:
            self.buy = 0.0
        if self.sell < 0:
            self.sell = 0.0
        if self.count < 0:
            self.count = 0
        for attr in ("wb", "ws", "mb", "ms", "rb", "rs"):
            if getattr(self, attr) < 0:
                setattr(self, attr, 0.0)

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
        v = self.vol
        return self.net / v * 100.0 if v > 0 else 0.0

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
            if len(c) > 3 and c[3] > 0:
                return c[3]
        return 0.0

    def move(self, last: float) -> float:
        f = self.first_px
        return (last - f) / f * 100.0 if f > 0 and last > 0 else 0.0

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
        return {"b": list(self.b), "s": self.start, "l": self.last}

    def load(self, d: dict) -> None:
        self.reset()
        for x in d.get("b", []):
            try:
                row = [float(v) for v in x]
            except (TypeError, ValueError):
                continue
            if len(row) < ROW_FIELDS:
                row = row + [0.0] * (ROW_FIELDS - len(row))
            elif len(row) > ROW_FIELDS:
                row = row[:ROW_FIELDS]
            self.b.append(row)
        for c in self.b:
            self.buy += c[1]
            self.sell += c[2]
            self.count += int(c[4])
            self.wb += c[5]
            self.ws += c[6]
            self.mb += c[7]
            self.ms += c[8]
            self.rb += c[9]
            self.rs += c[10]
        self.start = float(d.get("s", 0.0))
        self.last = float(d.get("l", 0.0))
        if self.b and self.start <= 0:
            self.start = self.b[0][0] * BUCKET

class Coin:
    def __init__(self, base: str) -> None:
        self.base = base
        self.sym = base + "USDT"
        self.major = base in MAJOR_SET
        self.spot = {k: Flow(v) for k, v in WINDOWS.items()}
        self.perp = {k: Flow(v) for k, v in WINDOWS.items()}
        self.px = 0.0
        self.ppx = 0.0
        self.s_ts = 0.0
        self.p_ts = 0.0
        self.s_n = 0
        self.p_n = 0
        self.oi: float | None = None
        self.oracle = 0.0
        self.mark = 0.0
        self.funding: float | None = None
        self.premium = 0.0
        self.day_vol = 0.0
        self.oi_ts = 0.0
        self.oi_hist: deque = deque(maxlen=260)
        self.last_alert = 0.0
        self.last_side = ""
        self.day_count = 0

    def oi_ref(self, secs: float) -> float | None:
        if len(self.oi_hist) < 2:
            return None
        target = self.oi_hist[-1][0] - secs
        best = None
        for ts, oi in self.oi_hist:
            if ts <= target:
                best = oi
            else:
                break
        return best if best and best > 0 else None

    def oi_change_pct(self, secs: float) -> float | None:
        r = self.oi_ref(secs)
        if r is None or self.oi is None:
            return None
        return (self.oi - r) / r * 100.0

    def oi_lines(self) -> list[str]:
        if self.oi is None or self.oracle <= 0:
            return ["OI (RAW): waiting for exchange poll"]
        oi_usd = self.oi * self.oracle
        out = [f"OI (RAW): {self.oi:,.2f} {self.base} | {usd(oi_usd)}"]
        for secs, lbl in ((900, "15m"), (3600, "1h")):
            pct = self.oi_change_pct(secs)
            if pct is None:
                out.append(f"OI change {lbl}: building history")
            else:
                chg = self.oi - self.oi_ref(secs)
                out.append(f"OI change {lbl}: {pct:+.2f}% | {money(chg * self.oracle)}")
        if self.funding is not None:
            out.append(f"Funding: {self.funding*100:+.5f}% | ann {self.funding*24*365*100:+.2f}%")
        out.append(f"Mark {self.mark:.8g} | Oracle {self.oracle:.8g} | Premium {self.premium*100:+.4f}%")
        out.append(f"24h vol {usd(self.day_vol)} | OI age {time.time()-self.oi_ts:.0f}s")
        return out

    def oi_interpretation(self, move: float) -> list[str]:
        out = []
        if self.oi is None or self.oracle <= 0:
            return ["OI meaning: waiting for OI data"]
        chg = self.oi_change_pct(3600)
        if chg is None:
            chg = self.oi_change_pct(900)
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
        if self.funding is not None:
            if self.funding > 0.00005:
                out.append("Funding: positive -> longs pay shorts, long crowding")
            elif self.funding < -0.00005:
                out.append("Funding: negative -> shorts pay longs, short crowding")
            else:
                out.append("Funding: neutral")
        if self.premium > 0.0002:
            out.append("Premium: futures above spot -> bullish bias")
        elif self.premium < -0.0002:
            out.append("Premium: futures below spot -> bearish bias")
        else:
            out.append("Premium: near spot")
        return out

class MarketFlow:
    def __init__(self) -> None:
        self.coins: dict[str, Coin] = {}
        self.stop = asyncio.Event()
        self.ntfy = Ntfy()
        self._bg: set[asyncio.Task] = set()
        self._sess: aiohttp.ClientSession | None = None
        self.s_last = 0.0
        self.p_last = 0.0
        self.s_msgs = 0
        self.p_msgs = 0
        self.s_conn = False
        self.p_conn = False
        self.hl_listed: set[str] = set()
        self._last_market = 0.0
        self._market_side = ""
        self._market_net = 0.0
        self._market_bias = 0.0
        self._last_market_key = ""
        self._last_diag = 0.0
        self._last_warn = 0.0
        self.blocks: dict[str, int] = {}
        self.start = time.time()
        self.day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        self.sent_market = 0
        self.sent_coin = 0

    def spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)

    def request_stop(self, why: str) -> None:
        if not self.stop.is_set():
            log.info("[MF] stop (%s)", why)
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
            self._sess = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40))
        return self._sess

    async def build_universe(self) -> None:
        s = self.sess()
        info = await get_json(s, REST + "/api/v3/exchangeInfo")
        rows = [x for x in info.get("symbols", []) if x.get("status") == "TRADING"]
        trading = {str(x["symbol"]) for x in rows}
        picked: list[str] = []
        for b in UNIVERSE_BASES:
            sym = b + "USDT"
            if sym in trading and b not in picked:
                picked.append(b)
        self.coins = {b: Coin(b) for b in picked[:MAX_COINS]}
        log.info("[MF] universe %d coins: %s", len(self.coins), ",".join(self.coins.keys()))

    async def hl_meta(self) -> None:
        try:
            data = await post_json(self.sess(), HL_REST, {"type": "metaAndAssetCtxs"}, 3)
        except Exception as exc:
            log.warning("[MF] HL meta failed: %s", exc)
            return
        if not isinstance(data, list) or len(data) < 2:
            return
        uni, ctxs = data[0].get("universe", []), data[1]
        now = time.time()
        live: set[str] = set()
        for i, u in enumerate(uni):
            if i >= len(ctxs):
                break
            name = str(u.get("name", ""))
            if not name or u.get("isDelisted"):
                continue
            live.add(name)
            c = self.coins.get(name)
            if c is None or not isinstance(ctxs[i], dict):
                continue
            d = ctxs[i]
            try:
                oi = float(d.get("openInterest", "0") or 0)
                oracle = float(d.get("oraclePx", "0") or 0)
                if oracle <= 0:
                    continue
                c.oi = oi
                c.oracle = oracle
                c.mark = float(d.get("markPx", "0") or 0)
                c.funding = float(d.get("funding", "0") or 0)
                c.premium = float(d.get("premium") or 0)
                c.day_vol = float(d.get("dayNtlVlm", "0") or 0)
                c.oi_ts = now
                c.oi_hist.append((now, oi))
            except (TypeError, ValueError):
                continue
        self.hl_listed = live
        got = sum(1 for c in self.coins.values() if c.oi is not None)
        log.info("[MF] HL universe %d | RAW OI stored for %d/%d coins",
                 len(live), got, len(self.coins))

    async def oi_loop(self) -> None:
        while not self.stop.is_set():
            await self.hl_meta()
            if await self.sleep_or_stop(OI_POLL_SEC):
                return

    async def bootstrap_spot(self) -> None:
        limit = max(1, min(BOOT_MIN, 1000))
        now = time.time()
        ok = 0
        sem = asyncio.Semaphore(5)

        async def one(c: Coin) -> None:
            nonlocal ok
            async with sem:
                try:
                    rows = await get_json(
                        self.sess(),
                        f"{REST}/api/v3/klines?symbol={c.sym}&interval=1m&limit={limit}", 2)
                except Exception as exc:
                    log.debug("[MF] bootstrap %s: %s", c.base, exc)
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
                        for w in c.spot.values():
                            if ts >= now - w.sec:
                                w.add(tb, max(q - tb, 0.0), ts, px, True)
                    except (ValueError, IndexError, TypeError):
                        continue
                try:
                    c.px = float(rows[-1][4])
                except (ValueError, IndexError, TypeError):
                    pass
                ok += 1

        await asyncio.gather(*(one(c) for c in self.coins.values()))
        for c in self.coins.values():
            c.spot[DECIDE].evict(now)
        log.info("[MF] spot bootstrap %d/%d coins | %s fill %.0f%%",
                 ok, len(self.coins), DECIDE,
                 (sum(c.spot[DECIDE].fill(now) for c in self.coins.values())
                  / max(len(self.coins), 1)) * 100)

    async def spot_ws(self) -> None:
        url = WS + "?streams=" + "/".join(f"{c.sym.lower()}@aggTrade"
                                          for c in self.coins.values())
        fails = 0
        while not self.stop.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              max_size=None, close_timeout=5,
                                              open_timeout=25) as ws:
                    self.s_conn = True
                    fails = 0
                    log.info("[MF] spot WS live (%d coins)", len(self.coins))
                    while not self.stop.is_set():
                        raw = await asyncio.wait_for(ws.recv(), timeout=45)
                        m = json.loads(raw)
                        d = m.get("data", {})
                        base = str(m.get("stream", "")).split("@")[0][:-4].upper()
                        c = self.coins.get(base)
                        if c is None:
                            continue
                        now = time.time()
                        self.s_last = now
                        self.s_msgs += 1
                        try:
                            px = float(d["p"])
                            q = px * float(d["q"])
                        except (KeyError, TypeError, ValueError):
                            continue
                        if px <= 0 or q <= 0:
                            continue
                        ex = float(d.get("T") or 0)
                        ts = ex / 1000.0 if 1.5e12 < ex < (now + 120) * 1000 else now
                        buy = not bool(d.get("m", False))
                        for w in c.spot.values():
                            w.add(q if buy else 0.0, 0.0 if buy else q, ts, px)
                        c.px = px
                        c.s_ts = ts
                        c.s_n += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("[MF] spot ws: %s: %s", type(exc).__name__, exc)
                self.s_conn = False
                if self.stop.is_set():
                    break
                fails += 1
                if await self.sleep_or_stop(min(2.0 ** (fails - 1), 30.0)):
                    break

    async def fut_ws(self) -> None:
        fails = 0
        while not self.stop.is_set():
            if not self.hl_listed:
                await self.hl_meta()
            bases = [b for b in self.coins if b in self.hl_listed]
            if not bases:
                log.warning("[MF] no perp coins available; retry 30s")
                if await self.sleep_or_stop(30):
                    return
                continue
            try:
                async with websockets.connect(HL_WS, ping_interval=30, ping_timeout=30,
                                              max_size=None, close_timeout=5,
                                              open_timeout=25) as ws:
                    for i in range(0, len(bases), 20):
                        for b in bases[i:i + 20]:
                            await ws.send(json.dumps({
                                "method": "subscribe",
                                "subscription": {"type": "trades", "coin": b}}))
                            await asyncio.sleep(0.35)
                    log.info("[MF] perp WS live (%d coins)", len(bases))
                    self.p_conn = True
                    fails = 0
                    while not self.stop.is_set():
                        raw = await asyncio.wait_for(ws.recv(), timeout=60)
                        m = json.loads(raw)
                        if not isinstance(m, dict) or m.get("channel") != "trades":
                            continue
                        data = m.get("data")
                        if not isinstance(data, list):
                            continue
                        now = time.time()
                        self.p_last = now
                        self.p_msgs += 1
                        for t in data:
                            c = self.coins.get(str(t.get("coin", "")))
                            if c is None:
                                continue
                            try:
                                px = float(t["px"])
                                sz = float(t["sz"])
                            except (KeyError, TypeError, ValueError):
                                continue
                            if px <= 0 or sz <= 0:
                                continue
                            q = px * sz
                            is_buy = str(t.get("side", "")).upper() in ("B", "BUY", "BID")
                            tm = float(t.get("time") or 0)
                            ts = tm / 1000.0 if 1.5e12 < tm < (now + 120) * 1000 else now
                            for w in c.perp.values():
                                w.add(q if is_buy else 0.0, 0.0 if is_buy else q, ts, px)
                            c.ppx = px
                            c.p_ts = ts
                            c.p_n += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fails += 1
                log.warning("[MF] perp ws #%d: %s: %s", fails, type(exc).__name__, exc)
                self.p_conn = False
                if self.stop.is_set():
                    break
                if await self.sleep_or_stop(min(2.0 ** (fails - 1), 30.0)):
                    break

    def venue_stats(self, venue: str, win: str, now: float) -> dict:
        nets: dict[str, float] = {}
        gross = 0.0
        ready = live = 0
        fills: list[float] = []
        whale = mid = retail = 0.0
        for b, c in self.coins.items():
            w = (c.spot if venue == "spot" else c.perp)[win]
            v = w.vol
            if v <= 0:
                continue
            live += 1
            nets[b] = w.net
            gross += v
            whale += w.whale_net
            mid += w.mid_net
            retail += w.retail_net
            f = w.fill(now)
            fills.append(f)
            if f >= MIN_FILL:
                ready += 1
        net = sum(nets.values())
        return {"nets": nets, "net": net, "gross": gross,
                "bias": abs(net) / gross * 100.0 if gross > 0 else 0.0,
                "live": live, "ready": ready,
                "fill": sum(fills) / len(fills) if fills else 0.0,
                "whale": whale, "mid": mid, "retail": retail}

    def evict_all(self, now: float) -> None:
        for c in self.coins.values():
            for w in c.spot.values():
                w.evict(now)
            for w in c.perp.values():
                w.evict(now)

    async def market_check(self, now: float) -> None:
        if self._last_market > 0 and now - self._last_market < GAP_MIN * 60:
            self.count("market_cooldown")
            return
        if self.s_last <= 0 or now - self.s_last > MAX_FEED_AGE:
            self.count("stale_spot")
            return
        if REQUIRE_PERP and (self.p_last <= 0 or now - self.p_last > MAX_FEED_AGE):
            self.count("stale_perp")
            return

        s = self.venue_stats("spot", DECIDE, now)
        p = self.venue_stats("perp", DECIDE, now)
        if s["ready"] < MIN_COINS_READY:
            self.count("spot_incomplete")
            return
        if REQUIRE_PERP and p["ready"] < MIN_COINS_READY:
            self.count("perp_incomplete")
            return

        gross = s["gross"] + p["gross"]
        net = s["net"] + p["net"]
        if gross < MIN_GROSS:
            self.count("low_volume")
            return
        if abs(net) < MIN_NET:
            self.count("weak_net")
            return

        bias = abs(net) / gross * 100.0
        if bias < MIN_BIAS:
            self.count("weak_bias")
            return

        side = "BUY" if net > 0 else "SELL"
        key = f"{side}|{round(bias,1)}|{round(net/1e6,2)}"
        if key == self._last_market_key:
            self.count("repeat_exact")
            return

        if (self._market_side == side and self._market_net > 0
                and abs(net) < self._market_net * 2.0
                and bias < self._market_bias + 3.0):
            self.count("repeat_suppressed")
            return

        if s["net"] == 0 and p["net"] == 0:
            venue_tag = "FLAT"
        elif s["net"] == 0 or p["net"] == 0:
            venue_tag = "ONE-SIDE"
        elif (s["net"] > 0) == (p["net"] > 0):
            venue_tag = "SAME SIDE"
        else:
            venue_tag = "SPLIT (important)"

        if bias >= 10.0 and abs(net) >= 5_000_000:
            strength = "STRONG"
        elif bias >= 5.0 and abs(net) >= 1_000_000:
            strength = "MODERATE"
        else:
            strength = "WEAK"

        s1 = self.venue_stats("spot", "1h", now)
        p1 = self.venue_stats("perp", "1h", now)
        s4 = self.venue_stats("spot", "4h", now)
        p4 = self.venue_stats("perp", "4h", now)

        lines = [
            f"MF {DECIDE} -> {side} | bias {bias:.1f}% | {strength}",
            f"NET {money(net)} / GROSS {usd(gross)}",
            f"VENUE: SPOT {money(s['net'])} | FUT {money(p['net'])} | {venue_tag}",
            f"SPOT SIZE: whales {money(s['whale'])} | mids {money(s['mid'])} | retail {money(s['retail'])}",
            f"FUT SIZE: whales {money(p['whale'])} | mids {money(p['mid'])} | retail {money(p['retail'])}",
            f"1h NET {money(s1['net'] + p1['net'])} | 4h NET {money(s4['net'] + p4['net'])}"
        ]

        combined = {b: s["nets"].get(b, 0.0) + p["nets"].get(b, 0.0)
                    for b in set(s["nets"]) | set(p["nets"])}
        top = sorted(combined.items(), key=lambda kv: -abs(kv[1]))[:TOP_N]
        if top:
            lines.append("Top combined net flow:")
            for b, v in top:
                c = self.coins[b]
                lines.append(f"{b}: total {money(v)} | spot {money(s['nets'].get(b,0.0))} | "
                             f"fut {money(p['nets'].get(b,0.0))} | px {c.spot[DECIDE].move(c.px):+.2f}%")

        lines.append("RAW OI top movers:")
        for b, _ in top[:4]:
            c = self.coins[b]
            if c.oi is None:
                lines.append(f"{b}: OI pending")
                continue
            d15 = c.oi_change_pct(900)
            d15_txt = f"{d15:+.2f}%" if d15 is not None else "n/a"
            fr = f"{c.funding*100:+.5f}%" if c.funding is not None else "n/a"
            lines.append(f"{b}: {usd(c.oi*c.oracle)} | 15m {d15_txt} | fund {fr}")

        if self.p_last > 0:
            lines.append(f"Feed age: spot {now-self.s_last:.0f}s | futures {now-self.p_last:.0f}s")
        else:
            lines.append(f"Feed age: spot {now-self.s_last:.0f}s | futures n/a")
        lines.append(f"UTC {stamp(now,0.0)} | {TZ_LBL} {stamp(now,TZ_OFF)}")
        lines.append(f"Next market alert not before {hhmm(now + GAP_MIN*60)} UTC")

        tags = "green_circle" if side == "BUY" else "red_circle"
        if await self.ntfy.send_full(f"MARKET FLOW {side} {DECIDE}", lines, "high", tags):
            self._last_market = now
            self._market_side = side
            self._market_net = abs(net)
            self._market_bias = bias
            self._last_market_key = key
            self.sent_market += 1
            self.count("market_sent")
            self.spawn(asyncio.to_thread(self.save_state))
        else:
            self.count("market_send_failed")

    async def coin_check(self, now: float) -> None:
        if not COIN_ALERTS:
            return
        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if day != self.day:
            self.day = day
            for c in self.coins.values():
                c.day_count = 0
        cands: list[tuple[float, Coin, str, dict]] = []
        for c in self.coins.values():
            if c.day_count >= COIN_CAP_DAY:
                continue
            if now - c.last_alert < COIN_GAP_MIN * 60:
                continue
            sw = c.spot[DECIDE]
            pw = c.perp[DECIDE]
            if sw.fill(now) < MIN_FILL or sw.vol < COIN_MIN_VOL:
                continue
            if c.s_ts <= 0 or now - c.s_ts > MAX_FEED_AGE:
                continue
            has_fut = (pw.vol > 0 and c.p_ts > 0 and now - c.p_ts <= MAX_FEED_AGE
                       and pw.fill(now) >= MIN_FILL)
            s_net = sw.net
            p_net = pw.net if has_fut else 0.0
            tot_net = s_net + p_net
            tot_vol = sw.vol + (pw.vol if has_fut else 0.0)
            bias = abs(tot_net) / tot_vol * 100.0 if tot_vol > 0 else 0.0
            need_bias = MAJOR_MIN_BIAS if c.major else COIN_MIN_BIAS
            need_net = MAJOR_MIN_NET if c.major else COIN_MIN_NET
            if bias < need_bias or abs(tot_net) < need_net:
                continue
            side = "BUY" if tot_net > 0 else "SELL"
            if c.last_side == side and now - c.last_alert < COIN_GAP_MIN * 120:
                continue
            info = {"has_fut": has_fut, "bias": bias, "net": tot_net,
                    "vol": tot_vol, "s_net": s_net, "p_net": p_net}
            cands.append((bias, c, side, info))
        cands.sort(key=lambda x: -x[0])
        for bias, c, side, info in cands[:COIN_MAX_PER_TICK]:
            await self.emit_coin(c, side, info, now)

    async def emit_coin(self, c: Coin, side: str, info: dict, now: float) -> None:
        sw = c.spot[DECIDE]
        pw = c.perp[DECIDE]
        if info["has_fut"]:
            if (sw.net > 0) == (pw.net > 0):
                venue = "SAME SIDE"
            else:
                venue = "SPLIT (important)"
        else:
            venue = "SPOT ONLY"

        if info["bias"] >= 15.0:
            strength = "STRONG"
        elif info["bias"] >= 8.0:
            strength = "MODERATE"
        else:
            strength = "WEAK"

        lines = [
            f"{c.base} {side} | {DECIDE} | bias {info['bias']:.1f}% | {strength}",
            f"NET {money(info['net'])} / VOL {usd(info['vol'])}",
            f"VENUE: {venue}",
            f"Spot price {c.px:.8g} | move {sw.move(c.px):+.2f}%",
            f"SPOT: CVD {sw.cvd:+.1f}% | NET {money(sw.net)} | whales {money(sw.whale_net)} | mids {money(sw.mid_net)} | retail {money(sw.retail_net)}",
            f"SPOT source: {sw.source(side)}"
        ]

        if info["has_fut"]:
            lines.append(f"FUT: CVD {pw.cvd:+.1f}% | NET {money(pw.net)} | whales {money(pw.whale_net)} | mids {money(pw.mid_net)} | retail {money(pw.retail_net)}")
            lines.append(f"FUT source: {pw.source(side)}")
            basis = ((c.ppx - c.px) / c.px * 100.0 if c.px > 0 and c.ppx > 0 else 0.0)
            lines.append(f"Perp vs spot basis: {basis:+.4f}%")
        else:
            lines.append("Futures: no fresh perp flow (spot-only alert)")

        for k in ("1h", "4h"):
            w = c.spot[k]
            lines.append(f"Spot {k}: CVD {w.cvd:+.1f}% | NET {money(w.net)} | vol {usd(w.vol)}")
        if info["has_fut"]:
            for k in ("1h", "4h"):
                w = c.perp[k]
                lines.append(f"Futures {k}: CVD {w.cvd:+.1f}% | NET {money(w.net)} | vol {usd(w.vol)}")

        lines.append("--- RAW OI ---")
        lines += c.oi_lines()
        lines.append("--- OI MEANING ---")
        lines += c.oi_interpretation(sw.move(c.px))
        lines.append("--- TIME ---")
        lines.append(f"UTC {stamp(now,0.0)} | {TZ_LBL} {stamp(now,TZ_OFF)}")
        lines.append(f"{c.base} alerts today: {c.day_count+1}/{COIN_CAP_DAY}")

        tags = "green_circle" if side == "BUY" else "red_circle"
        title = f"{c.base} FLOW {side} {DECIDE} [SPOT+FUT]"
        if await self.ntfy.send_full(title, lines, "high", tags):
            c.last_alert = now
            c.last_side = side
            c.day_count += 1
            self.sent_coin += 1
            self.count("coin_sent")
        else:
            self.count("coin_send_failed")

    async def warn_check(self, now: float) -> None:
        if now - self._last_warn < 3600:
            return
        s_bad = ((self.s_last <= 0 and now - self.start > 180)
                 or (self.s_last > 0 and now - self.s_last > 300))
        p_bad = ((self.p_last <= 0 and now - self.start > 300)
                 or (self.p_last > 0 and now - self.p_last > 300))
        if not (s_bad or p_bad):
            return
        self._last_warn = now
        lines = [f"UTC {hhmm(now)} | up {(now-self.start)/3600:.1f}h"]
        if s_bad:
            lines.append("spot feed DOWN" if self.s_last <= 0
                         else f"spot silent {now-self.s_last:.0f}s")
        if p_bad:
            lines.append("futures feed DOWN" if self.p_last <= 0
                         else f"futures silent {now-self.p_last:.0f}s")
        lines.append("alerts paused until data returns")
        self.spawn(self.ntfy.send_full("MF feed warning", lines, "high", "warning"))

    async def main_loop(self) -> None:
        while not await self.sleep_or_stop(TICK_SEC):
            now = time.time()
            self.evict_all(now)
            try:
                await self.market_check(now)
                await self.coin_check(now)
                await self.warn_check(now)
            except Exception as exc:
                log.exception("[MF] loop error: %s", exc)
            if now - self._last_diag >= DIAG_MIN * 60:
                self._last_diag = now
                s = self.venue_stats("spot", DECIDE, now)
                p = self.venue_stats("perp", DECIDE, now)
                log.info("[MF] DIAG up=%.1fh spot net=%s gross=%s ready=%d fill=%.0f%% | "
                         "perp net=%s gross=%s ready=%d fill=%.0f%% | msgs S=%d P=%d | "
                         "sent market=%d coin=%d",
                         (now - self.start) / 3600, money(s["net"]), usd(s["gross"]),
                         s["ready"], s["fill"] * 100, money(p["net"]), usd(p["gross"]),
                         p["ready"], p["fill"] * 100, self.s_msgs, self.p_msgs,
                         self.sent_market, self.sent_coin)
                blocks, self.blocks = self.blocks, {}
                if blocks:
                    tot = sum(blocks.values()) or 1
                    log.info("[MF] DIAG gates: %s",
                             " ".join(f"{k}={v/tot*100:.0f}%" for k, v in
                                      sorted(blocks.items(), key=lambda kv: -kv[1])))

    def save_state(self) -> None:
        try:
            d = {"saved_at": time.time(), "last_market": self._last_market,
                 "market_side": self._market_side, "market_net": self._market_net,
                 "market_bias": self._market_bias, "market_key": self._last_market_key,
                 "day": self.day,
                 "coins": {b: {"spot": {k: w.to_dict() for k, w in c.spot.items()},
                               "perp": {k: w.to_dict() for k, w in c.perp.items()},
                               "px": c.px, "ppx": c.ppx, "s_ts": c.s_ts,
                               "p_ts": c.p_ts, "la": c.last_alert,
                               "ls": c.last_side, "dc": c.day_count,
                               "oih": list(c.oi_hist)}
                           for b, c in self.coins.items()}}
            tmp = STATE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, separators=(",", ":"))
            os.replace(tmp, STATE)
        except Exception as exc:
            log.warning("[MF] save: %s", exc)

    def load_state(self) -> None:
        if not os.path.exists(STATE):
            log.info("[MF] no saved state")
            return
        try:
            with open(STATE, "r", encoding="utf-8") as f:
                d = json.load(f)
            age = time.time() - float(d.get("saved_at", 0))
            if age > 4 * 3600:
                log.info("[MF] state too old (%.1fh); fresh", age / 3600)
                return
            now = time.time()
            self._last_market = float(d.get("last_market", 0.0))
            self._market_side = str(d.get("market_side", ""))
            self._market_net = float(d.get("market_net", 0.0))
            self._market_bias = float(d.get("market_bias", 0.0))
            self._last_market_key = str(d.get("market_key", ""))
            self.day = str(d.get("day", self.day))
            n = 0
            for b, cd in d.get("coins", {}).items():
                c = self.coins.get(b)
                if c is None:
                    continue
                try:
                    for k, wd in cd.get("spot", {}).items():
                        if k in c.spot:
                            c.spot[k].load(wd)
                            c.spot[k].evict(now)
                    for k, wd in cd.get("perp", {}).items():
                        if k in c.perp:
                            c.perp[k].load(wd)
                            c.perp[k].evict(now)
                    c.px = float(cd.get("px", 0.0))
                    c.ppx = float(cd.get("ppx", 0.0))
                    c.s_ts = float(cd.get("s_ts", 0.0))
                    c.p_ts = float(cd.get("p_ts", 0.0))
                    c.last_alert = float(cd.get("la", 0.0))
                    c.last_side = str(cd.get("ls", ""))
                    c.day_count = int(cd.get("dc", 0))
                    for x in cd.get("oih", []):
                        if isinstance(x, (list, tuple)) and len(x) >= 2:
                            c.oi_hist.append((float(x[0]), float(x[1])))
                except Exception as exc:
                    log.warning("[MF] coin %s state reset: %s", b, exc)
                    for w in c.spot.values():
                        w.reset()
                    for w in c.perp.values():
                        w.reset()
                    c.px = c.ppx = 0.0
                n += 1
            log.info("[MF] restored %d coins (age %.1fmin)", n, age / 60)
        except Exception as exc:
            log.warning("[MF] load: %s", exc)

    async def save_loop(self) -> None:
        while not await self.sleep_or_stop(60):
            await asyncio.to_thread(self.save_state)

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
            await self.build_universe()
        except Exception as exc:
            log.error("[MF] universe failed: %s", exc)
            await self.ntfy.close()
            return 1
        if not self.coins:
            log.error("[MF] empty universe")
            await self.ntfy.close()
            return 1
        await asyncio.to_thread(self.load_state)
        await self.hl_meta()
        await self.bootstrap_spot()
        log.info("[MF] START coins=%d decide=%s windows=%s | market gates "
                 "gross>=%s net>=%s bias>=%.1f%% fill>=%.0f%% ready>=%d | "
                 "coin alerts=%s major_bias>=%.1f%% require_perp=%s",
                 len(self.coins), DECIDE, ",".join(WINDOWS), usd(MIN_GROSS),
                 usd(MIN_NET), MIN_BIAS, MIN_FILL * 100, MIN_COINS_READY,
                 COIN_ALERTS, MAJOR_MIN_BIAS, REQUIRE_PERP)
        tasks = [asyncio.create_task(c) for c in (
            self.spot_ws(), self.fut_ws(), self.oi_loop(),
            self.main_loop(), self.save_loop())]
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
        log.info("[MF] shutdown complete")
        return 0

def main() -> None:
    setup_logging()
    code = 0
    try:
        code = asyncio.run(MarketFlow().run())
    except KeyboardInterrupt:
        log.info("[MF] interrupted")
    except Exception as exc:
        log.exception("[MF] fatal: %s", exc)
        code = 1
    sys.exit(code)

if __name__ == "__main__":
    main()
