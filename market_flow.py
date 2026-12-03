# market_flow.py

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
market_flow.py - MARKET-WIDE + PER-COIN flow alerts, SPOT and FUTURES both.
RAW open interest always included. SELF-CONTAINED (no local imports).
Spot    : Binance    data-api.binance.vision / data-stream.binance.vision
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

MAX_COINS = int(os.getenv("MF_MAX_COINS", "50"))
WINDOWS = {"30m": 1800.0, "1h": 3600.0, "4h": 14400.0}
DECIDE = os.getenv("MF_DECIDE", "30m")
if DECIDE not in WINDOWS:
    DECIDE = "30m"

BUCKET = float(os.getenv("MF_BUCKET", "10"))
TICK_SEC = float(os.getenv("MF_TICK_SEC", "15"))
GAP_MIN = float(os.getenv("MF_ALERT_GAP_MIN", "90"))
MIN_GROSS = float(os.getenv("MF_MIN_GROSS", "30000000"))
MIN_NET = float(os.getenv("MF_MIN_NET", "4000000"))
MIN_BIAS = float(os.getenv("MF_MIN_BIAS", "5.0"))
MIN_FILL = float(os.getenv("MF_MIN_FILL", "0.85"))
MIN_COINS_READY = int(os.getenv("MF_MIN_COINS", "12"))
MAX_FEED_AGE = float(os.getenv("MF_MAX_FEED_AGE", "90"))
REQUIRE_PERP = os.getenv("MF_REQUIRE_PERP", "0") == "1"
TOP_N = int(os.getenv("MF_TOP_N", "4"))
COIN_ALERTS = os.getenv("MF_COIN_ALERTS", "1") == "1"
COIN_GAP_MIN = float(os.getenv("MF_COIN_GAP_MIN", "180"))
COIN_MIN_VOL = float(os.getenv("MF_COIN_MIN_VOL", "300000"))
COIN_MIN_NET = float(os.getenv("MF_COIN_MIN_NET", "150000"))
COIN_MIN_BIAS = float(os.getenv("MF_COIN_MIN_BIAS", "6.0"))
MAJOR_MIN_BIAS = float(os.getenv("MF_MAJOR_MIN_BIAS", "2.5"))
MAJOR_MIN_NET = float(os.getenv("MF_MAJOR_MIN_NET", "1500000"))
COIN_MAX_PER_TICK = int(os.getenv("MF_COIN_MAX_PER_TICK", "2"))
COIN_CAP_DAY = int(os.getenv("MF_COIN_CAP_DAY", "4"))
OI_POLL_SEC = float(os.getenv("MF_OI_POLL_SEC", "30"))
DIAG_MIN = float(os.getenv("MF_DIAG_MIN", "30"))
BOOT_MIN = int(os.getenv("MF_BOOT_MINUTES", "300"))
ALERT_MAX_BYTES = int(os.getenv("MF_ALERT_MAX_BYTES", "700"))
TZ_OFF = float(os.getenv("MF_TZ_OFFSET", "5"))
TZ_LBL = os.getenv("MF_TZ_LABEL", "PKT")

REST = os.getenv("BINANCE_REST", "https://data-api.binance.vision").rstrip("/")
WS = os.getenv("BINANCE_WS", "wss://data-stream.binance.vision/stream").rstrip("/")
HL_REST = os.getenv("HL_REST", "https://api.hyperliquid.xyz/info").strip()
HL_WS = os.getenv("HL_WS", "wss://api.hyperliquid.xyz/ws").strip()
STATE = os.getenv("MF_STATE_FILE", "market_flow_state.json")
LOG_FILE = os.getenv("MF_LOG_FILE", "market_flow.log")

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

LEV = ("UP", "DOWN", "BULL", "BEAR")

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
        self.gap = float(os.getenv("MF_NTFY_GAP", "1.2"))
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
            log.info("[ALERT-LOG] %s | %s", title, body.replace("\n", " | ")[:600])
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
    __slots__ = ("sec", "b", "buy", "sell", "start", "last")

    def __init__(self, sec: float) -> None:
        self.sec = float(sec)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = self.sell = 0.0
        self.start = self.last = 0.0

    def add(self, buy: float, sell: float, ts: float, px: float) -> None:
        bid = int(ts // BUCKET)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([bid, 0.0, 0.0, px])
        c = self.b[-1]
        c[1] += buy
        c[2] += sell
        if c[3] == 0.0 and px > 0:
            c[3] = px
        self.buy += buy
        self.sell += sell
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
            self.buy -= c[1]
            self.sell -= c[2]
            popped = True
        if not self.b:
            self.buy = self.sell = self.start = self.last = 0.0
            return
        if popped:
            self.start = self.b[0][0] * BUCKET
        if self.buy < 0:
            self.buy = 0.0
        if self.sell < 0:
            self.sell = 0.0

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
    def first_px(self) -> float:
        for c in self.b:
            if c[3] > 0:
                return c[3]
        return 0.0

    def move(self, last: float) -> float:
        f = self.first_px
        return (last - f) / f * 100.0 if f > 0 and last > 0 else 0.0

    def to_dict(self) -> dict:
        return {"b": list(self.b), "s": self.start, "l": self.last}

    def load(self, d: dict) -> None:
        self.reset()
        self.b = deque([list(x) for x in d.get("b", [])])
        for c in self.b:
            self.buy += c[1]
            self.sell += c[2]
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

    def oi_lines(self) -> list[str]:
        if self.oi is None or self.oracle <= 0:
            return ["OI (RAW): waiting for exchange poll"]
        oi_usd = self.oi * self.oracle
        out = [f"OI (RAW): {self.oi:,.4f} {self.base} | {usd(oi_usd)} notional "
               f"(oracle {self.oracle:.8g})"]
        for secs, lbl in ((900, "15m"), (3600, "1h")):
            r = self.oi_ref(secs)
            if r is None:
                out.append(f"OI change {lbl}: building history")
            else:
                out.append(f"OI change {lbl}: {self.oi-r:+,.4f} {self.base} "
                           f"({(self.oi-r)/r*100:+.2f}%) | {money((self.oi-r)*self.oracle)}")
        if self.funding is not None:
            out.append(f"Funding (RAW hourly): {self.funding*100:+.5f}% | "
                       f"annualised {self.funding*24*365*100:+.2f}%")
        out.append(f"Mark {self.mark:.8g} | Oracle {self.oracle:.8g} | "
                   f"Premium {self.premium*100:+.4f}%")
        out.append(f"24h notional volume (exchange): {usd(self.day_vol)} | "
                   f"OI snapshot age {time.time()-self.oi_ts:.0f}s")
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
            b = sym[:-4]
            if (not b or not b.isascii() or b[0].isdigit() or b in STABLES
                    or b.startswith("USD") or (b.endswith("USD") and len(b) > 3)):
                continue
            if b in EQUITY:
                continue
            if b in COMMODITY and b != "PAXG":
                continue
            if b.endswith("B") and b[:-1] in EQUITY:
                continue
            if any(b.endswith(x) and b[:-len(x)] in bases for x in LEV):
                continue
            try:
                qv = float(t["quoteVolume"])
            except (KeyError, ValueError, TypeError):
                continue
            if qv < 3_000_000:
                continue
            cand.append((b, qv))
        cand.sort(key=lambda x: x[1], reverse=True)
        picked: list[str] = []
        for m in MAJORS:
            if m + "USDT" in trading and m not in picked:
                picked.append(m)
        for b, _ in cand:
            if len(picked) >= MAX_COINS:
                break
            if b not in picked:
                picked.append(b)
        self.coins = {b: Coin(b) for b in picked[:MAX_COINS]}
        log.info("[MF] universe %d coins (%d majors guaranteed)",
                 len(self.coins), sum(1 for c in self.coins.values() if c.major))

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
                                w.add(tb, max(q - tb, 0.0), ts, px)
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
        for b, c in self.coins.items():
            w = (c.spot if venue == "spot" else c.perp)[win]
            v = w.vol
            if v <= 0:
                continue
            live += 1
            nets[b] = w.net
            gross += v
            f = w.fill(now)
            fills.append(f)
            if f >= MIN_FILL:
                ready += 1
        net = sum(nets.values())
        return {"nets": nets, "net": net, "gross": gross,
                "bias": abs(net) / gross * 100.0 if gross > 0 else 0.0,
                "live": live, "ready": ready,
                "fill": sum(fills) / len(fills) if fills else 0.0}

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
        key = f"{side}|{round(bias, 1)}|{round(net / 1e6, 2)}"
        if key == self._last_market_key:
            self.count("repeat_exact")
            return

        if (self._market_side == side and self._market_net > 0
                and abs(net) < self._market_net * 2.0
                and bias < self._market_bias + 3.0):
            self.count("repeat_suppressed")
            return

        s1 = self.venue_stats("spot", "1h", now)
        p1 = self.venue_stats("perp", "1h", now)
        s4 = self.venue_stats("spot", "4h", now)
        p4 = self.venue_stats("perp", "4h", now)
        n = len(self.coins)

        if s["net"] == 0 or p["net"] == 0:
            venue_tag = "ONE-SIDE"
        elif (s["net"] > 0) == (p["net"] > 0):
            venue_tag = "SAME"
        else:
            venue_tag = "DIVERGENT"

        lines = [
            f"MF {DECIDE} -> {side} | bias {bias:.1f}%",
            f"net {money(net)} / gross {usd(gross)}",
            f"S {money(s['net'])} {s['ready']}/{n} | P {money(p['net'])} {p['ready']}/{n} | {venue_tag}",
            f"1h {money(s1['net'] + p1['net'])} (S{s1['fill']*100:.0f}% P{p1['fill']*100:.0f}%) | "
            f"4h {money(s4['net'] + p4['net'])} (S{s4['fill']*100:.0f}% P{p4['fill']*100:.0f}%)"
        ]

        combined = {b: s["nets"].get(b, 0.0) + p["nets"].get(b, 0.0)
                    for b in set(s["nets"]) | set(p["nets"])}
        top = sorted(combined.items(), key=lambda kv: -abs(kv[1]))[:TOP_N]
        if top:
            for b, _ in top:
                c = self.coins[b]
                sn = s["nets"].get(b, 0.0)
                pn = p["nets"].get(b, 0.0)
                mv = c.spot[DECIDE].move(c.px)
                lines.append(f"{b} {money(sn)}/{money(pn)} px{mv:+.2f}%")

        for b, _ in top[:2]:
            c = self.coins[b]
            if c.oi is None or c.oracle <= 0:
                continue
            r = c.oi_ref(3600)
            lbl = "1h"
            if r is None:
                r = c.oi_ref(900)
                lbl = "15m"
            if r is None:
                chgtxt = "n/a"
            else:
                chg = c.oi - r
                pct = chg / r * 100.0
                chgtxt = f"{lbl} {chg:+,.0f}ctr ({pct:+.2f}%)"
            fundtxt = f"{c.funding*100:+.5f}%" if c.funding is not None else "n/a"
            lines.append(f"OI {b} {c.oi:,.0f}ctr {usd(c.oi*c.oracle)} {chgtxt} fund {fundtxt}")

        age_p = f"{now-self.p_last:.0f}s" if self.p_last > 0 else "n/a"
        lines.append(f"fill S{s['fill']*100:.0f}% P{p['fill']*100:.0f}% | "
                     f"age S{now-self.s_last:.0f}s P{age_p}")
        lines.append(f"next>={hhmm(now + GAP_MIN*60)} now {hhmm(now)} UTC")
        lines.append(f"{TZ_LBL} {stamp(now, TZ_OFF)}")

        title = f"MF {side} {DECIDE}"
        tags = "green_circle" if side == "BUY" else "red_circle"
        if await self.ntfy.send_full(title, lines, "high", tags):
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
        lines = [
            f"Coin: {c.base} ({'MAJOR' if c.major else 'ALT'})",
            f"Direction: {side} | window {DECIDE} | combined bias {info['bias']:.2f}%",
            f"Combined NET {money(info['net'])} / volume {usd(info['vol'])}",
            f"Spot price {c.px:.8g} | move {sw.move(c.px):+.2f}%",
            "--- SPOT ---",
            f"Spot {DECIDE}: CVD {sw.cvd:+.2f}% | IN {usd(max(sw.buy,0))} | "
            f"OUT {usd(max(sw.sell,0))} | NET {money(sw.net)}",
            f"Spot volume {usd(sw.vol)} | fill {sw.fill(now)*100:.0f}% | trades {c.s_n}",
        ]
        for k in ("1h", "4h"):
            w = c.spot[k]
            lines.append(f"Spot {k}: CVD {w.cvd:+.2f}% | NET {money(w.net)} | "
                         f"vol {usd(w.vol)} | fill {w.fill(now)*100:.0f}%")
        lines.append("--- FUTURES ---")
        if info["has_fut"]:
            lines.append(f"Futures {DECIDE}: CVD {pw.cvd:+.2f}% | "
                         f"IN {usd(max(pw.buy,0))} | OUT {usd(max(pw.sell,0))} | "
                         f"NET {money(pw.net)}")
            lines.append(f"Futures volume {usd(pw.vol)} | fill {pw.fill(now)*100:.0f}% | "
                         f"trades {c.p_n} | perp px {c.ppx:.8g}")
            for k in ("1h", "4h"):
                w = c.perp[k]
                lines.append(f"Futures {k}: CVD {w.cvd:+.2f}% | NET {money(w.net)} | "
                             f"vol {usd(w.vol)} | fill {w.fill(now)*100:.0f}%")
            basis = ((c.ppx - c.px) / c.px * 100.0
                     if c.px > 0 and c.ppx > 0 else 0.0)
            lines.append(f"Perp vs spot basis: {basis:+.4f}%")
            agree = (sw.net > 0) == (pw.net > 0)
            lines.append(f"Venue agreement: {'BOTH SAME SIDE' if agree else 'SPLIT (caution)'}")
        else:
            lines.append("Futures: no fresh perp flow for this coin (spot-only alert)")
        lines.append("--- RAW OPEN INTEREST ---")
        lines += c.oi_lines()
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
