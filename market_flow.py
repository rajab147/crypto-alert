#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
MARKET FLOW SCANNER - SPOT + FUTURES
Binance spot taker flow + OKX perp taker flow.
Alerts include clear futures flow.
Designed to avoid repeated alerts.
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
from datetime import datetime, timezone
from typing import Any, Optional

import aiohttp
import websockets
from dotenv import load_dotenv

load_dotenv()

LOG_LEVEL = os.getenv("MF_LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("market_flow")


# -----------------------------
# Config
# -----------------------------

MAJORS = [
    "BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX",
    "LINK", "BCH", "TRX", "DOT", "LTC", "SUI", "NEAR", "APT",
]

WINDOWS = {
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
}

DECIDE = os.getenv("MF_DECIDE", "30m")
if DECIDE not in WINDOWS:
    DECIDE = "30m"

BUCKET = 10.0

ALERT_GAP_MIN = float(os.getenv("MF_ALERT_GAP_MIN", "90"))
MIN_GROSS_USD = float(os.getenv("MF_MIN_GROSS", "40000000"))
MIN_NET_USD = float(os.getenv("MF_MIN_NET", "5000000"))
MIN_BIAS_PCT = float(os.getenv("MF_MIN_BIAS", "6.0"))
MIN_FILL = float(os.getenv("MF_MIN_FILL", "0.90"))
MIN_COINS = int(os.getenv("MF_MIN_COINS", "10"))
REQUIRE_PERP = os.getenv("MF_REQUIRE_PERP", "1") == "1"
MAX_FEED_AGE = float(os.getenv("MF_MAX_FEED_AGE", "60"))

TOP_N = int(os.getenv("MF_TOP_N", "4"))
TICK_SEC = float(os.getenv("MF_TICK_SEC", "20"))
DIAG_MIN = float(os.getenv("MF_DIAG_MIN", "30"))
OI_POLL = float(os.getenv("MF_OI_POLL", "90"))
BOOT_MINUTES = int(os.getenv("MF_BOOT_MINUTES", "300"))

WARN_ENABLED = os.getenv("MF_WARN", "1") == "1"
WARN_SILENT_SEC = float(os.getenv("MF_WARN_SILENT", "300"))
WARN_COOLDOWN = float(os.getenv("MF_WARN_COOLDOWN", "3600"))

ONLINE_ALERT = os.getenv("MF_ONLINE_ALERT", "0") == "1"

STATE = os.getenv("MF_STATE_FILE", "market_flow_state.json")
STATE_MAX_AGE = float(os.getenv("MF_STATE_MAX_AGE", str(6 * 3600)))

BINANCE_REST = os.getenv("BINANCE_REST", "https://api.binance.com").rstrip("/")
BINANCE_WS = os.getenv("BINANCE_WS", "wss://stream.binance.com:9443/stream").rstrip("/")

FUT_WS = os.getenv("OKX_WS", "wss://ws.okx.com:8443/ws/v5/public").strip()
FUT_REST = os.getenv("OKX_REST", "https://www.okx.com/api/v5").rstrip("/")

# Repeat alert suppression
# MF_ALLOW_REPEAT=1 purane behavior ke liye.
# Default 0: same side alert baar baar nahi aayega jab tak flow bahut zyada strong na ho.
ALLOW_REPEAT = os.getenv("MF_ALLOW_REPEAT", "0") == "1"
REPEAT_NET_MULT = float(os.getenv("MF_REPEAT_NET_MULT", "2.0"))
REPEAT_BIAS_ADD = float(os.getenv("MF_REPEAT_BIAS_ADD", "3.0"))

# Backfill / catchup limits
PERP_BOOT_TRADES = int(os.getenv("MF_PERP_BOOT_TRADES", "300"))
SPOT_BACKFILL_LIMIT = int(os.getenv("MF_SPOT_BACKFILL_LIMIT", "2000"))

# Ntfy
NTFY_URL = os.getenv("MF_NTFY_URL", os.getenv("NTFY_URL", "https://ntfy.sh")).rstrip("/")
NTFY_TOPIC = os.getenv("MF_NTFY_TOPIC", os.getenv("NTFY_TOPIC", "")).strip()

MESSAGE_MAX_BYTES = 3900

_EXCH_RE = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.IGNORECASE)
_INST_RE = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


# -----------------------------
# Helpers
# -----------------------------

def clean(text: str) -> str:
    text = _INST_RE.sub(lambda m: m.group(1) + m.group(2), text)
    text = _EXCH_RE.sub("", text)
    text = re.sub(r"\(\s*\)", "", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return text.strip()


def money(v: float) -> str:
    s = "-" if v < 0 else "+"
    a = abs(float(v))
    if a >= 1e9:
        return f"{s}${a / 1e9:.2f}B"
    if a >= 1e6:
        return f"{s}${a / 1e6:.2f}M"
    if a >= 1e3:
        return f"{s}${a / 1e3:.1f}K"
    return f"{s}${a:.0f}"


def dur(sec: float) -> str:
    sec = float(sec)
    if sec >= 3600:
        return f"{sec / 3600:.1f}h"
    return f"{max(sec, 0.0) / 60:.0f}m"


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


def truncate_utf8(text: str, limit: int = MESSAGE_MAX_BYTES) -> str:
    b = text.encode("utf-8")
    if len(b) <= limit:
        return text
    return b[:limit].decode("utf-8", "ignore") + "\n…"


async def get_json(session: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            async with session.get(url) as resp:
                if resp.status in (418, 429):
                    last = RuntimeError(f"HTTP {resp.status}")
                    await asyncio.sleep(2.0 * attempt)
                    continue
                resp.raise_for_status()
                return await resp.json(content_type=None)
        except Exception as exc:  # noqa: BLE001
            last = exc
            await asyncio.sleep(1.0 * attempt)
    raise RuntimeError(f"REST failed: {url}: {last}")


# -----------------------------
# Ntfy alerter
# -----------------------------

class NtfyAlerter:
    def __init__(self) -> None:
        self.url = NTFY_URL
        self.topic = NTFY_TOPIC
        self.enabled = bool(self.topic)
        self.session: Optional[aiohttp.ClientSession] = None

    async def start(self) -> None:
        self.session = aiohttp.ClientSession()

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()

    async def send(self, title: str, message: str, priority: str = "default", tags: str = "") -> bool:
        if not self.enabled:
            log.warning("NTFY topic not set. Alert logged only: %s | %s", title, message.replace("\n", " | "))
            return False

        assert self.session is not None

        headers = {
            "Title": title,
            "Priority": priority,
        }
        if tags:
            headers["Tags"] = tags

        for attempt in range(1, 4):
            try:
                async with self.session.post(
                    f"{self.url}/{self.topic}",
                    data=message.encode("utf-8"),
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=20),
                ) as resp:
                    if resp.status == 200:
                        return True
                    body = await resp.text()
                    log.warning("ntfy send failed HTTP %s: %s", resp.status, body[:200])
            except Exception as exc:  # noqa: BLE001
                log.warning("ntfy send error attempt %d: %s", attempt, exc)

            await asyncio.sleep(2.0 * attempt)

        return False


# -----------------------------
# Flow window
# -----------------------------

class MFW:
    __slots__ = ("sec", "b", "buy", "sell", "start_ts", "last_ts")

    def __init__(self, sec: float) -> None:
        self.sec = float(sec)
        self.reset()

    def reset(self) -> None:
        self.b = deque()
        self.buy = 0.0
        self.sell = 0.0
        self.start_ts = 0.0
        self.last_ts = 0.0

    def _bucket(self, bid: int, px: float):
        if not self.b:
            self.b.append([bid, 0.0, 0.0, px])
            return self.b[0]

        last = self.b[-1]
        if bid == last[0]:
            return last

        if bid > last[0]:
            self.b.append([bid, 0.0, 0.0, px])
            return self.b[-1]

        for i in range(len(self.b) - 1, -1, -1):
            cur = self.b[i]
            if cur[0] == bid:
                return cur
            if cur[0] < bid:
                self.b.insert(i + 1, [bid, 0.0, 0.0, px])
                return self.b[i + 1]

        self.b.appendleft([bid, 0.0, 0.0, px])
        return self.b[0]

    def add(self, buy: float, sell: float, ts: float, px: float = 0.0) -> None:
        bid = int(ts // BUCKET)
        c = self._bucket(bid, px)

        buy = float(buy)
        sell = float(sell)

        c[1] += buy
        c[2] += sell
        if c[3] == 0.0 and px > 0:
            c[3] = px

        self.buy += buy
        self.sell += sell

        bts = bid * BUCKET
        if self.start_ts == 0.0 or bts < self.start_ts:
            self.start_ts = bts

        if ts > self.last_ts:
            self.last_ts = ts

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
            self.buy = 0.0
            self.sell = 0.0
            self.start_ts = 0.0
            self.last_ts = 0.0
            return

        if popped:
            self.start_ts = self.b[0][0] * BUCKET

    def fill(self, now: float) -> float:
        if self.start_ts <= 0:
            return 0.0
        return min(1.0, max(0.0, (now - self.start_ts) / self.sec))

    @property
    def first_px(self) -> float:
        for c in self.b:
            if c[3] > 0:
                return c[3]
        return 0.0

    @property
    def net(self) -> float:
        return self.buy - self.sell

    @property
    def vol(self) -> float:
        return max(self.buy + self.sell, 0.0)

    @property
    def cvd(self) -> float:
        v = self.vol
        return self.net / v * 100.0 if v > 0 else 0.0

    def move(self, last: float) -> float:
        fp = self.first_px
        return (last - fp) / fp * 100.0 if fp > 0 and last > 0 else 0.0

    def to_dict(self) -> dict:
        return {
            "b": list(self.b),
            "s": self.start_ts,
            "lt": self.last_ts,
        }

    def load(self, d: dict) -> None:
        self.reset()
        self.b = deque([list(x) for x in d.get("b", [])])
        for c in self.b:
            self.buy += c[1]
            self.sell += c[2]
        self.start_ts = float(d.get("s", 0.0))
        self.last_ts = float(d.get("lt", 0.0))
        if self.b and self.start_ts <= 0:
            self.start_ts = self.b[0][0] * BUCKET


# -----------------------------
# Coin
# -----------------------------

class Coin:
    def __init__(self, base: str) -> None:
        self.base = base
        self.sym = base + "USDT"
        self.inst = base + "-USDT-SWAP"

        self.spot = {k: MFW(v) for k, v in WINDOWS.items()}
        self.perp = {k: MFW(v) for k, v in WINDOWS.items()}

        self.ct = 0.0
        self.ct_ccy = ""
        self.px = 0.0
        self.ppx = 0.0

        self.s_ts = 0.0
        self.p_ts = 0.0
        self.s_n = 0
        self.p_n = 0

        self.last_a: Optional[int] = None
        self.a_ids = deque(maxlen=20000)
        self.a_set = set()

        self.p_ids = deque(maxlen=20000)
        self.p_set = set()

        self.spot_backfilling = False

        self.oi: Optional[float] = None
        self.oi_usd = 0.0
        self.oi_d: Optional[float] = None
        self.oi_pct: Optional[float] = None
        self.oi_age = 0.0
        self.fund: Optional[float] = None

    def seen_agg(self, aid: int) -> bool:
        if aid <= 0:
            return False
        if aid in self.a_set:
            return True

        if len(self.a_ids) == self.a_ids.maxlen:
            old = self.a_ids[0]
            self.a_ids.popleft()
            self.a_set.discard(old)

        self.a_ids.append(aid)
        self.a_set.add(aid)
        return False

    def seen_perp(self, tid: str) -> bool:
        if not tid:
            return False
        if tid in self.p_set:
            return True

        if len(self.p_ids) == self.p_ids.maxlen:
            old = self.p_ids[0]
            self.p_ids.popleft()
            self.p_set.discard(old)

        self.p_ids.append(tid)
        self.p_set.add(tid)
        return False


# -----------------------------
# Engine
# -----------------------------

class MarketFlowEngine:
    def __init__(self) -> None:
        self.coins = {b: Coin(b) for b in MAJORS}
        self.stop = asyncio.Event()
        self.alerter = NtfyAlerter()

        self._bg = set()
        self._http: Optional[aiohttp.ClientSession] = None

        self.s_conn = False
        self.p_conn = False
        self.s_msgs = 0
        self.p_msgs = 0
        self.s_last = 0.0
        self.p_last = 0.0

        self._last_alert = 0.0
        self._last_diag = 0.0
        self._last_warn = 0.0

        self._next_alert_attempt = 0.0
        self.last_alert_side = ""
        self.last_alert_net = 0.0
        self.last_alert_bias = 0.0

        self._resub = False
        self._hist = {}
        self._blocks = {}
        self._cd_ticks = 0

        self._state_loaded = False
        self._perp_booting = False

        self.start = time.time()

    # -------------------------
    # Basic utilities
    # -------------------------

    def _spawn(self, coro):
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)

    def request_stop(self, why: str) -> None:
        if not self.stop.is_set():
            log.info("[MF] stop (%s)", why)
            self.stop.set()

    async def _sleep(self, s: float) -> bool:
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=max(s, 0.0))
            return True
        except asyncio.TimeoutError:
            return False

    def _sess(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        return self._http

    def _count(self, k: str) -> None:
        self._blocks[k] = self._blocks.get(k, 0) + 1

    async def _emit_async(self, title: str, lines, tags: str = "bell", prio: str = "default") -> bool:
        body = truncate_utf8("\n".join(clean(x) for x in lines if x))
        flat = body.replace("\n", " | ")
        for i in range(0, len(flat), 700):
            log.info("[MF] %s %s", title, flat[i:i + 700])
        return await self.alerter.send(title, body, prio, tags)

    async def _send_alert(self, title: str, lines, tags: str, prio: str) -> bool:
        return await self._emit_async(title, lines, tags, prio)

    # -------------------------
    # Spot bootstrap / backfill
    # -------------------------

    async def _bootstrap_spot(self) -> None:
        s = self._sess()
        now = time.time()
        ok = 0
        limit = max(1, min(int(BOOT_MINUTES), 1000))

        for b, c in self.coins.items():
            try:
                url = f"{BINANCE_REST}/api/v3/klines?symbol={c.sym}&interval=1m&limit={limit}"
                rows = await get_json(s, url, 3)
            except Exception as exc:  # noqa: BLE001
                log.warning("[MF] bootstrap %s failed: %s", b, exc)
                continue

            if not isinstance(rows, list) or not rows:
                continue

            for r in rows:
                try:
                    ts = (int(r[0]) + 60_000) / 1000.0
                    if ts > now:
                        continue

                    q = float(r[7])
                    tb = float(r[10])
                    sell = max(q - tb, 0.0)
                    px = float(r[4])

                    for w in c.spot.values():
                        if ts >= now - w.sec:
                            w.add(tb, sell, ts, px)
                except Exception:  # noqa: BLE001
                    continue

            try:
                c.px = float(rows[-1][4])
            except Exception:  # noqa: BLE001
                pass

            # Latest aggTrade id for future gap backfill.
            try:
                tr = await get_json(s, f"{BINANCE_REST}/api/v3/aggTrades?symbol={c.sym}&limit=1", 2)
                if isinstance(tr, list) and tr:
                    aid = int(tr[-1].get("a", 0) or 0)
                    if aid > 0:
                        c.last_a = aid
            except Exception:  # noqa: BLE001
                pass

            ok += 1
            log.info(
                "[MF] bootstrap %s spot 30m vol $%.0f net %s | 4h fill %.0f%%",
                b,
                c.spot[DECIDE].vol,
                money(c.spot[DECIDE].net),
                c.spot["4h"].fill(now) * 100,
            )
            await asyncio.sleep(0.05)

        log.info("[MF] spot bootstrap done for %d/%d majors", ok, len(self.coins))

    async def _spot_catchup(self) -> None:
        await asyncio.sleep(1.0)

        for b, c in self.coins.items():
            if self.stop.is_set():
                return

            try:
                rows = await get_json(self._sess(), f"{BINANCE_REST}/api/v3/aggTrades?symbol={c.sym}&limit=1", 2)
                if isinstance(rows, list) and rows:
                    latest = int(rows[-1].get("a", 0) or 0)
                    if latest > 0:
                        if c.last_a is None:
                            c.last_a = latest
                        elif latest > c.last_a and not c.spot_backfilling:
                            self._spawn(self._spot_backfill(c, c.last_a + 1, latest))
            except Exception:  # noqa: BLE001
                pass

            await asyncio.sleep(0.05)

    async def _spot_backfill(self, c: Coin, start_id: int, end_id: int) -> None:
        if c.spot_backfilling or end_id < start_id:
            return

        c.spot_backfilling = True
        fetched = 0
        cur = start_id

        try:
            while cur <= end_id and fetched < SPOT_BACKFILL_LIMIT:
                url = f"{BINANCE_REST}/api/v3/aggTrades?symbol={c.sym}&fromId={cur}&limit=1000"
                rows = await get_json(self._sess(), url, 2)

                if not isinstance(rows, list) or not rows:
                    break

                for r in rows:
                    try:
                        aid = int(r.get("a", 0) or 0)
                        if aid <= 0 or aid > end_id:
                            continue

                        if c.seen_agg(aid):
                            continue

                        ex = float(r.get("T") or 0)
                        now = time.time()
                        ts = ex / 1000.0 if 1.5e12 < ex < (now + 120) * 1000 else now

                        p = float(r.get("p") or 0)
                        q = p * float(r.get("q") or 0)
                        if p <= 0 or q <= 0:
                            continue

                        buy = not bool(r.get("m", False))

                        for w in c.spot.values():
                            w.add(q if buy else 0.0, 0.0 if buy else q, ts, p)

                        c.px = p
                        if ts > c.s_ts:
                            c.s_ts = ts
                        c.s_n += 1
                        fetched += 1
                    except Exception:  # noqa: BLE001
                        continue

                last_id = int(rows[-1].get("a", 0) or 0)
                if last_id >= end_id or len(rows) < 1000:
                    break

                cur = last_id + 1
                await asyncio.sleep(0.05)

            if fetched:
                log.info("[MF] spot backfill %s added %d trades", c.base, fetched)

        except Exception as exc:  # noqa: BLE001
            log.warning("[MF] spot backfill %s: %s", c.base, exc)
        finally:
            c.spot_backfilling = False

    # -------------------------
    # Spot WebSocket
    # -------------------------

    async def _spot_loop(self) -> None:
        url = BINANCE_WS + "?streams=" + "/".join(f"{c.sym.lower()}@aggTrade" for c in self.coins.values())
        fails = 0

        while not self.stop.is_set():
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=20,
                    max_size=None,
                    close_timeout=5,
                    open_timeout=20,
                ) as ws:
                    self.s_conn = True
                    fails = 0
                    log.info("[MF] spot WS connected (%d majors)", len(self.coins))
                    self._spawn(self._spot_catchup())

                    while True:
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

                        aid = int(d.get("a") or 0)
                        if aid and c.seen_agg(aid):
                            continue

                        ex = float(d.get("T") or 0)
                        ts = ex / 1000.0 if 1.5e12 < ex < (now + 120) * 1000 else now

                        p = float(d.get("p") or 0)
                        q = p * float(d.get("q") or 0)
                        if p <= 0 or q <= 0:
                            continue

                        buy = not bool(d.get("m", False))

                        if aid:
                            if c.last_a is not None and aid > c.last_a + 1 and not c.spot_backfilling:
                                self._spawn(self._spot_backfill(c, c.last_a + 1, aid - 1))
                            c.last_a = aid

                        for w in c.spot.values():
                            w.add(q if buy else 0.0, 0.0 if buy else q, ts, p)

                        c.px = p
                        if ts > c.s_ts:
                            c.s_ts = ts
                        c.s_n += 1

            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning("[MF] spot WS: %s: %s", type(exc).__name__, exc)
                self.s_conn = False

                if self.stop.is_set():
                    break

                fails += 1
                if await self._sleep(min(2.0 ** (fails - 1), 30.0)):
                    break

    # -------------------------
    # Perp meta
    # -------------------------

    async def _meta(self) -> None:
        missing = [b for b, c in self.coins.items() if c.ct <= 0]
        if not missing:
            return

        try:
            d = await get_json(self._sess(), f"{FUT_REST}/public/instruments?instType=SWAP", 3)
        except Exception as exc:  # noqa: BLE001
            log.warning("[MF] instruments: %s", exc)
            return

        if str(d.get("code", "0")) != "0":
            log.warning("[MF] instruments API: %s", d.get("msg"))
            return

        before = sum(1 for c in self.coins.values() if c.ct > 0)

        for x in d.get("data", []):
            i = str(x.get("instId", ""))
            if not i.endswith("-USDT-SWAP"):
                continue

            b = i.split("-")[0]
            c = self.coins.get(b)
            if c is None or c.ct > 0:
                continue

            sc = str(x.get("settleCcy", "") or "")
            if sc and sc != "USDT":
                continue

            try:
                ct = float(x.get("ctVal", "0") or 0)
            except Exception:  # noqa: BLE001
                ct = 0.0

            if ct > 0:
                c.ct = ct
                c.ct_ccy = str(x.get("ctValCcy", "") or "") or b

        after = sum(1 for c in self.coins.values() if c.ct > 0)
        if after > before:
            self._resub = True

        log.info("[MF] perp meta usable %d/%d (was %d)", after, len(self.coins), before)

    async def _meta_loop(self) -> None:
        while not self.stop.is_set():
            if await self._sleep(60):
                return
            await self._meta()

    # -------------------------
    # Perp trades/bootstrap
    # -------------------------

    def _add_perp_trade(self, c: Coin, d: dict, only_newer: bool = False) -> bool:
        try:
            ts_ms = float(d.get("ts") or 0)
            now = time.time()
            ts = ts_ms / 1000.0 if 1.5e12 < ts_ms < (now + 120) * 1000 else now

            if only_newer and c.p_ts > 0 and ts <= c.p_ts:
                return False

            tid = str(d.get("tradeId") or "")
            if not tid or c.seen_perp(tid):
                return False

            px = float(d.get("px") or 0)
            sz = float(d.get("sz") or 0)

            if px <= 0 or sz <= 0 or c.ct <= 0:
                return False

            if c.ct_ccy == "USDT":
                q = sz * c.ct
            else:
                q = px * sz * c.ct

            buy = str(d.get("side", "buy")).lower() == "buy"

            for w in c.perp.values():
                w.add(q if buy else 0.0, 0.0 if buy else q, ts, px)

            c.ppx = px
            if ts > c.p_ts:
                c.p_ts = ts
            c.p_n += 1
            return True

        except Exception:  # noqa: BLE001
            return False

    async def _bootstrap_perp_coin(self, c: Coin, limit: int, only_newer: bool = False) -> int:
        if c.ct <= 0 or limit <= 0:
            return 0

        added = 0

        # Latest trades.
        try:
            d = await get_json(self._sess(), f"{FUT_REST}/market/trades?instId={c.inst}&limit=100", 2)
            if str(d.get("code", "0")) == "0":
                for t in d.get("data", []):
                    if self._add_perp_trade(c, t, only_newer):
                        added += 1
        except Exception as exc:  # noqa: BLE001
            log.debug("[MF] perp latest trades %s: %s", c.base, exc)

        if added >= limit:
            return added

        # Best-effort recent history.
        after = None
        pages = 0
        max_pages = max(1, min(10, limit // 100))

        while added < limit and pages < max_pages:
            url = f"{FUT_REST}/market/history-trades?instId={c.inst}&limit=100"
            if after:
                url += f"&after={after}"

            try:
                d = await get_json(self._sess(), url, 2)
            except Exception:  # noqa: BLE001
                break

            if str(d.get("code", "0")) != "0":
                break

            data = d.get("data", [])
            if not data:
                break

            oldest_ts = None

            for t in data:
                try:
                    ts = float(t.get("ts") or 0) / 1000.0
                except Exception:  # noqa: BLE001
                    ts = 0.0

                if oldest_ts is None or (ts > 0 and ts < oldest_ts):
                    oldest_ts = ts

                if only_newer and c.p_ts > 0 and ts <= c.p_ts:
                    continue

                if self._add_perp_trade(c, t, only_newer):
                    added += 1

            pages += 1

            if len(data) < 100:
                break

            if only_newer and oldest_ts is not None and oldest_ts <= c.p_ts:
                break

            if oldest_ts is None:
                break

            after = str(int(oldest_ts * 1000))
            await asyncio.sleep(0.06)

        return added

    async def _bootstrap_perp(self, only_newer: bool = False) -> None:
        if PERP_BOOT_TRADES <= 0:
            return

        total = 0

        for b, c in self.coins.items():
            if self.stop.is_set():
                return
            if c.ct <= 0:
                continue

            added = await self._bootstrap_perp_coin(c, PERP_BOOT_TRADES, only_newer)
            if added:
                total += added
                log.info("[MF] perp bootstrap %s added %d trades (only_newer=%s)", b, added, only_newer)

            await asyncio.sleep(0.05)

        log.info("[MF] perp bootstrap done, total added=%d", total)

    async def _boot_perp_once(self) -> None:
        if self._perp_booting:
            return

        self._perp_booting = True
        try:
            await self._bootstrap_perp(only_newer=True)
        finally:
            self._perp_booting = False

    # -------------------------
    # Perp WebSocket
    # -------------------------

    async def _ping(self, ws) -> None:
        while True:
            await asyncio.sleep(20)
            try:
                await ws.send("ping")
            except Exception:  # noqa: BLE001
                return

    def _ph(self, raw: str) -> None:
        try:
            m = json.loads(raw)
        except Exception:  # noqa: BLE001
            return

        if not isinstance(m, dict):
            return

        now = time.time()
        self.p_last = now
        self.p_msgs += 1

        if m.get("event"):
            if m.get("event") == "error":
                log.warning("[MF] perp sub error %s %s", m.get("code"), m.get("msg"))
            return

        arg = m.get("arg", {})
        if str(arg.get("channel", "")) != "trades":
            return

        b = str(arg.get("instId", "")).split("-")[0]
        c = self.coins.get(b)
        if c is None:
            return

        for d in m.get("data", []):
            self._add_perp_trade(c, d, only_newer=False)

    async def _perp_loop(self) -> None:
        fails = 0

        while not self.stop.is_set():
            try:
                await self._meta()

                insts = [c.inst for c in self.coins.values() if c.ct > 0]
                if not insts:
                    if await self._sleep(30):
                        break
                    continue

                self._resub = False

                async with websockets.connect(
                    FUT_WS,
                    ping_interval=None,
                    max_size=None,
                    close_timeout=5,
                    open_timeout=20,
                ) as ws:
                    self.p_conn = True
                    fails = 0
                    ping = asyncio.create_task(self._ping(ws))

                    try:
                        await ws.send(json.dumps({
                            "op": "subscribe",
                            "args": [
                                {"channel": "trades", "instId": i}
                                for i in insts
                            ],
                        }))
                        log.info("[MF] perp subscribe %d instruments", len(insts))

                        self._spawn(self._boot_perp_once())

                        while not self.stop.is_set():
                            if self._resub:
                                log.info("[MF] perp coverage improved -> resubscribe")
                                break

                            try:
                                raw = await asyncio.wait_for(ws.recv(), timeout=45)
                            except asyncio.TimeoutError:
                                continue

                            if raw == "pong":
                                self.p_last = time.time()
                                continue

                            self._ph(raw)

                    finally:
                        ping.cancel()
                        try:
                            await ping
                        except asyncio.CancelledError:
                            pass

            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                fails += 1
                log.warning("[MF] perp WS #%d: %s: %s", fails, type(exc).__name__, exc)
                self.p_conn = False

                if self.stop.is_set():
                    break

                if await self._sleep(min(2.0 ** (fails - 1), 30.0)):
                    break

    # -------------------------
    # OI / Funding
    # -------------------------

    def _oi_ref(self, b: str, secs: float, now: float):
        h = self._hist.get(b, [])
        if len(h) < 2:
            return None

        target = now - secs
        ref = None

        for ts, oi in h:
            if ts <= target:
                ref = (float(ts), float(oi))
            else:
                break

        if ref is None or ref[1] <= 0:
            return None

        if now - ref[0] < secs * 0.90:
            return None

        return ref

    async def _oi_loop(self) -> None:
        while not self.stop.is_set():
            for b, c in self.coins.items():
                if self.stop.is_set():
                    return

                try:
                    d = await get_json(self._sess(), f"{FUT_REST}/public/open-interest?instId={c.inst}", 2)
                    if str(d.get("code", "0")) == "0":
                        oi = float(d["data"][0]["oi"])
                        now = time.time()

                        h = self._hist.setdefault(b, [])
                        h.append((now, oi))
                        del h[:-120]

                        c.oi = oi

                        last_px = c.ppx if c.ppx > 0 else c.px
                        if c.ct > 0 and last_px > 0:
                            if c.ct_ccy == "USDT":
                                c.oi_usd = oi * c.ct
                            else:
                                c.oi_usd = oi * c.ct * last_px
                        else:
                            c.oi_usd = 0.0

                        ref = self._oi_ref(b, 3600, now)
                        if ref:
                            c.oi_d = oi - ref[1]
                            c.oi_pct = (oi - ref[1]) / ref[1] * 100.0
                            c.oi_age = now - ref[0]
                        else:
                            c.oi_d = None
                            c.oi_pct = None
                            c.oi_age = 0.0

                except Exception as exc:  # noqa: BLE001
                    log.debug("[MF] OI %s: %s", b, exc)

                try:
                    fr = await get_json(self._sess(), f"{FUT_REST}/public/funding-rate?instId={c.inst}", 2)
                    if str(fr.get("code", "0")) == "0":
                        c.fund = float(fr["data"][0]["fundingRate"]) * 100.0
                except Exception:  # noqa: BLE001
                    pass

                await asyncio.sleep(0.06)

            if await self._sleep(OI_POLL):
                return

    # -------------------------
    # Stats / alerts
    # -------------------------

    def _venue_stats(self, venue: str, win: str, now: float) -> dict:
        nets = {}
        gross = 0.0
        live = 0
        ready = 0
        fills = []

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
        bias = abs(net) / gross * 100.0 if gross > 0 else 0.0
        avg_fill = sum(fills) / len(fills) if fills else 0.0

        return {
            "nets": nets,
            "net": net,
            "gross": gross,
            "bias": bias,
            "live": live,
            "ready": ready,
            "fill": avg_fill,
        }

    def _evict_all(self, now: float) -> None:
        for c in self.coins.values():
            for w in c.spot.values():
                w.evict(now)
            for w in c.perp.values():
                w.evict(now)

    def _should_alert(self, side: str, net: float, bias: float) -> bool:
        if not self.last_alert_side:
            return True

        if side != self.last_alert_side:
            return True

        if ALLOW_REPEAT:
            return True

        # Same side: only alert if flow becomes much stronger.
        if self.last_alert_net <= 0:
            return True

        return (
            abs(net) >= self.last_alert_net * REPEAT_NET_MULT
            or bias >= self.last_alert_bias + REPEAT_BIAS_ADD
        )

    async def _alert_check(self, now: float) -> None:
        gap = ALERT_GAP_MIN * 60.0

        if self._last_alert > 0 and now - self._last_alert < gap:
            self._cd_ticks += 1
            return

        if now < self._next_alert_attempt:
            self._count("alert_retry_wait")
            return

        if self.s_last <= 0 or now - self.s_last > MAX_FEED_AGE:
            self._count("stale_spot_feed")
            return

        if REQUIRE_PERP and (self.p_last <= 0 or now - self.p_last > MAX_FEED_AGE):
            self._count("stale_perp_feed")
            return

        s = self._venue_stats("spot", DECIDE, now)
        p = self._venue_stats("perp", DECIDE, now)

        if s["ready"] < MIN_COINS:
            self._count("spot_incomplete")
            return

        if REQUIRE_PERP and p["ready"] < MIN_COINS:
            self._count("perp_incomplete")
            return

        gross = s["gross"] + p["gross"]
        net = s["net"] + p["net"]

        if gross < MIN_GROSS_USD:
            self._count("low_volume")
            return

        if abs(net) < MIN_NET_USD:
            self._count("weak_net")
            return

        bias = abs(net) / gross * 100.0
        if bias < MIN_BIAS_PCT:
            self._count("weak_bias")
            return

        side = "BUY" if net > 0 else "SELL"

        if not self._should_alert(side, net, bias):
            self._count("repeat_suppressed")
            return

        s1 = self._venue_stats("spot", "1h", now)
        p1 = self._venue_stats("perp", "1h", now)
        s4 = self._venue_stats("spot", "4h", now)
        p4 = self._venue_stats("perp", "4h", now)

        combined = {
            b: s["nets"].get(b, 0.0) + p["nets"].get(b, 0.0)
            for b in set(s["nets"]) | set(p["nets"])
        }
        top = sorted(combined.items(), key=lambda kv: -abs(kv[1]))[:TOP_N]

        lines = [
            f"MF {DECIDE} -> {side} | total bias {bias:.1f}%",
            f"Total net {money(net)} / gross {money(gross)[1:]}",
            f"Spot {DECIDE}: net {money(s['net'])} | vol {money(s['gross'])[1:]} | bias {s['bias']:.1f}% | ready {s['ready']}/{len(MAJORS)} | fill {s['fill'] * 100:.0f}%",
            f"Futures {DECIDE}: net {money(p['net'])} | vol {money(p['gross'])[1:]} | bias {p['bias']:.1f}% | ready {p['ready']}/{len(MAJORS)} | fill {p['fill'] * 100:.0f}%",
            f"Futures 1h: net {money(p1['net'])} | vol {money(p1['gross'])[1:]} | fill {p1['fill'] * 100:.0f}%",
            f"Futures 4h: net {money(p4['net'])} | vol {money(p4['gross'])[1:]} | fill {p4['fill'] * 100:.0f}%",
        ]

        if top:
            lines.append("Top combined flow:")
            for b, v in top:
                c = self.coins[b]
                lines.append(
                    f"{b}: total {money(v)} | S {money(s['nets'].get(b, 0.0))} | "
                    f"F {money(p['nets'].get(b, 0.0))} | px {c.spot[DECIDE].move(c.px):+.2f}%"
                )

        top_fut = sorted(p["nets"].items(), key=lambda kv: -abs(kv[1]))[:TOP_N]
        if top_fut:
            oi_bits = []
            for b, _ in top_fut[:3]:
                c = self.coins.get(b)
                if not c or c.oi is None:
                    continue

                t = f"{b} OI {c.oi:,.0f}ctr"
                if c.oi_usd > 0:
                    t += f" ${c.oi_usd / 1e6:.1f}M"

                if c.oi_d is not None and c.oi_pct is not None and c.oi_age > 0:
                    t += f" {dur(c.oi_age)} {c.oi_pct:+.2f}%"

                if c.fund is not None:
                    t += f" fund {c.fund:+.4f}%"

                oi_bits.append(t)

            if oi_bits:
                lines.append("OI/Funding: " + " | ".join(oi_bits))

        s_age = now - self.s_last
        p_age_txt = f"{now - self.p_last:.0f}s" if self.p_last > 0 else "n/a"

        lines.append(
            f"feed age S{s_age:.0f}s P{p_age_txt} | next>={hhmm(now + gap)} now {hhmm(now)} UTC"
        )

        tags = "green_circle" if side == "BUY" else "red_circle"
        sent = await self._send_alert(f"MARKET FLOW {side} {DECIDE}", lines, tags, "high")

        if sent:
            self._last_alert = now
            self.last_alert_side = side
            self.last_alert_net = abs(net)
            self.last_alert_bias = bias
            self._next_alert_attempt = 0.0
            self._count("alert_sent")
            self._spawn(asyncio.to_thread(self._save))
        else:
            self._count("alert_send_failed")
            self._next_alert_attempt = now + 300.0

        log.info(
            "[MF] DETAIL spot net=%s gross=%s bias=%.2f%% live=%d ready=%d | perp net=%s gross=%s bias=%.2f%% live=%d ready=%d",
            money(s["net"]), money(s["gross"]), s["bias"], s["live"], s["ready"],
            money(p["net"]), money(p["gross"]), p["bias"], p["live"], p["ready"],
        )

    def _warn_check(self, now: float) -> None:
        if not WARN_ENABLED:
            return

        if now - self._last_warn < WARN_COOLDOWN:
            return

        s_bad = (
            (self.s_last <= 0 and now - self.start > 180)
            or (self.s_last > 0 and now - self.s_last > WARN_SILENT_SEC)
        )

        p_bad = REQUIRE_PERP and (
            (self.p_last <= 0 and now - self.start > 300)
            or (self.p_last > 0 and now - self.p_last > WARN_SILENT_SEC)
        )

        if not (s_bad or p_bad):
            return

        self._last_warn = now

        lines = [f"UTC {hhmm(now)} | up {(now - self.start) / 3600:.1f}h"]

        if s_bad:
            lines.append(
                "spot feed DOWN/never connected"
                if self.s_last <= 0
                else f"spot silent {now - self.s_last:.0f}s"
            )

        if p_bad:
            lines.append(
                "futures feed DOWN/never connected"
                if self.p_last <= 0
                else f"futures silent {now - self.p_last:.0f}s"
            )

        lines.append("flow alerts paused until data returns")

        self._spawn(self._emit_async("MF feed warning", lines, "warning", "high"))

    async def _loop(self) -> None:
        while not await self._sleep(TICK_SEC):
            now = time.time()

            self._evict_all(now)
            await self._alert_check(now)
            self._warn_check(now)

            if now - self._last_diag >= DIAG_MIN * 60:
                self._last_diag = now

                s = self._venue_stats("spot", DECIDE, now)
                p = self._venue_stats("perp", DECIDE, now)

                log.info(
                    "[MF] DIAG up=%.1fh spot %s gross=%s live=%d ready=%d fill=%.0f%% | "
                    "perp %s gross=%s live=%d ready=%d fill=%.0f%% | msgs S=%d P=%d | "
                    "cooldown ticks=%d | next alert in %.0fmin",
                    (now - self.start) / 3600,
                    money(s["net"]), money(s["gross"]), s["live"], s["ready"], s["fill"] * 100,
                    money(p["net"]), money(p["gross"]), p["live"], p["ready"], p["fill"] * 100,
                    self.s_msgs, self.p_msgs, self._cd_ticks,
                    max(0.0, (ALERT_GAP_MIN * 60 - (now - self._last_alert)) / 60),
                )

                self._cd_ticks = 0
                blocks, self._blocks = self._blocks, {}

                if blocks:
                    tot = sum(blocks.values()) or 1
                    parts = " ".join(
                        f"{k}={v / tot * 100:.0f}%"
                        for k, v in sorted(blocks.items(), key=lambda kv: -kv[1])
                    )
                    log.info("[MF] DIAG alert gates: %s", parts)

    # -------------------------
    # State
    # -------------------------

    def _save(self) -> None:
        try:
            d = {
                "saved_at": time.time(),
                "last_alert": self._last_alert,
                "last_alert_side": self.last_alert_side,
                "last_alert_net": self.last_alert_net,
                "last_alert_bias": self.last_alert_bias,
                "perp": {
                    b: {k: w.to_dict() for k, w in c.perp.items()}
                    for b, c in self.coins.items()
                },
                "px": {b: c.ppx for b, c in self.coins.items()},
                "ct": {b: c.ct for b, c in self.coins.items()},
                "ct_ccy": {b: c.ct_ccy for b, c in self.coins.items()},
                "p_ts": {b: c.p_ts for b, c in self.coins.items()},
                "hist": {
                    b: h[-120:]
                    for b, h in self._hist.items()
                },
            }

            tmp = STATE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f)
            os.replace(tmp, STATE)

        except Exception as exc:  # noqa: BLE001
            log.warning("[MF] save: %s", exc)

    def _load(self) -> None:
        if not os.path.exists(STATE):
            log.info("[MF] no saved state; perp windows will build live")
            return

        try:
            with open(STATE, "r", encoding="utf-8") as f:
                d = json.load(f)

            age = time.time() - float(d.get("saved_at", 0))
            if age > STATE_MAX_AGE:
                log.info("[MF] state too old (%.1fh); perp starts fresh", age / 3600)
                return

            now = time.time()

            self._last_alert = float(d.get("last_alert", 0.0))
            self.last_alert_side = str(d.get("last_alert_side", ""))
            self.last_alert_net = float(d.get("last_alert_net", 0.0))
            self.last_alert_bias = float(d.get("last_alert_bias", 0.0))

            n = 0

            for b, pd in d.get("perp", {}).items():
                c = self.coins.get(b)
                if not c:
                    continue

                for k, wd in pd.items():
                    if k in c.perp:
                        c.perp[k].load(wd)
                        c.perp[k].evict(now)

                c.ppx = float(d.get("px", {}).get(b, 0.0))
                c.ct = float(d.get("ct", {}).get(b, 0.0))
                c.ct_ccy = str(d.get("ct_ccy", {}).get(b, ""))
                c.p_ts = float(d.get("p_ts", {}).get(b, 0.0))

                if c.perp[DECIDE].fill(now) >= MIN_FILL and c.perp[DECIDE].vol > 0:
                    n += 1

            h = d.get("hist", {})
            for b, arr in h.items():
                if isinstance(arr, list):
                    self._hist[b] = [
                        (float(x[0]), float(x[1]))
                        for x in arr
                        if isinstance(x, (list, tuple)) and len(x) >= 2
                    ][-120:]

            self._state_loaded = True

            log.info(
                "[MF] restored perp windows (age %.1fmin) | %d/%d ready %s | next alert in %.0fmin",
                age / 60,
                n,
                len(MAJORS),
                DECIDE,
                max(0.0, (ALERT_GAP_MIN * 60 - (now - self._last_alert)) / 60),
            )

        except Exception as exc:  # noqa: BLE001
            log.warning("[MF] load: %s", exc)

    async def _save_loop(self) -> None:
        while not await self._sleep(60):
            await asyncio.to_thread(self._save)

    # -------------------------
    # Run
    # -------------------------

    async def _watch(self, name: str, coro) -> None:
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.exception("[MF] task %s crashed: %s", name, exc)
            try:
                await self._emit_async("MF task failed", [f"{name}: {exc}"], "warning", "high")
            except Exception:  # noqa: BLE001
                pass
            self.request_stop("task_failed")
        else:
            if not self.stop.is_set():
                log.warning("[MF] task %s exited unexpectedly", name)
                self.request_stop("task_exit")

    async def run(self) -> int:
        loop = asyncio.get_running_loop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_stop, sig.name)
            except NotImplementedError:
                signal.signal(sig, lambda s, f: loop.call_soon_threadsafe(self.request_stop, "signal"))

        await self.alerter.start()

        await asyncio.to_thread(self._load)
        await self._bootstrap_spot()
        await self._meta()
        await self._bootstrap_perp(only_newer=self._state_loaded)

        log.info(
            "[MF] START majors=%d windows=%s decide=%s alert_gap=%.0fmin | gates: gross>=%s net>=%s bias>=%.1f%% fill>=%.0f%% coins>=%d require_perp=%s max_feed_age=%.0fs",
            len(MAJORS),
            ",".join(WINDOWS),
            DECIDE,
            ALERT_GAP_MIN,
            money(MIN_GROSS_USD),
            money(MIN_NET_USD),
            MIN_BIAS_PCT,
            MIN_FILL * 100,
            MIN_COINS,
            REQUIRE_PERP,
            MAX_FEED_AGE,
        )

        if ONLINE_ALERT:
            await self._emit_async(
                "MF online",
                [
                    f"majors {len(MAJORS)} | windows {','.join(WINDOWS)}",
                    f"alert: dominant flow side, max 1 per {ALERT_GAP_MIN:.0f}min",
                    "futures flow included",
                    f"UTC {hhmm(time.time())}",
                ],
                "white_check_mark",
                "default",
            )
        else:
            log.info("[MF] online (startup alert disabled; MF_ONLINE_ALERT=1 to enable)")

        tasks = [
            asyncio.create_task(self._watch(name, coro), name=name)
            for name, coro in (
                ("spot", self._spot_loop()),
                ("perp", self._perp_loop()),
                ("meta", self._meta_loop()),
                ("oi", self._oi_loop()),
                ("main", self._loop()),
                ("save", self._save_loop()),
            )
        ]

        await self.stop.wait()

        for t in tasks:
            t.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.to_thread(self._save)

        if self._bg:
            await asyncio.wait(self._bg, timeout=10)

        await self.alerter.close()

        if self._http and not self._http.closed:
            await self._http.close()

        log.info("[MF] shutdown complete")
        return 0


def main() -> None:
    code = 0
    try:
        code = asyncio.run(MarketFlowEngine().run())
    except KeyboardInterrupt:
        log.info("[MF] interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
