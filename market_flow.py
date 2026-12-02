#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MARKET FLOW scanner — 16 majors ONLY. REAL taker flow. No estimates, no structure.

Windows : 30m / 1h / 4h   (15m removed)
Alert   : ONE compact message, direction = dominant money-flow side,
          at most one per 90 minutes, and ONLY when ALL gates pass:
            - feeds are FRESH (last trade within MF_MAX_FEED_AGE)
            - data is COMPLETE (30m fill >= MF_MIN_FILL on >= MF_MIN_COINS coins)
            - gross volume >= MF_MIN_GROSS          (no volume -> no alert)
            - |net flow|   >= MF_MIN_NET
            - bias % (|net|/gross) >= MF_MIN_BIAS
OI      : RAW exchange numbers (contracts, USD notional, absolute + % change with
          the REAL age of the change). No inferred position tags.
Alerts  : packed <= MF_PART_LIMIT chars with end marker, never truncated.
State   : market_flow_state.json (perp windows + last_alert) so restarts stay warm
          and the 90-min cooldown survives restarts.
"""
from __future__ import annotations

import asyncio
import json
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

import orderflow_paper as of

load_dotenv()

# ============================ CONFIG ============================
MAJORS = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX",
          "LINK", "BCH", "TRX", "DOT", "LTC", "SUI", "NEAR", "APT"]

WINDOWS = {"30m": 1800, "1h": 3600, "4h": 14400}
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

FUT_WS = os.getenv("OKX_WS", "wss://ws.okx.com:8443/ws/v5/public").strip()
FUT_REST = os.getenv("OKX_REST", "https://www.okx.com/api/v5").rstrip("/")
PART_LIMIT = int(os.getenv("MF_PART_LIMIT", "538"))


# ============================ SELF-CONTAINED HELPERS ============================
_EXCH_RE = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.IGNORECASE)
_INST_RE = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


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
    return f"{sec / 3600:.1f}h" if sec >= 3600 else f"{max(sec, 0.0) / 60:.0f}m"


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


async def get_json(session: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Optional[Exception] = None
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


# ============================ REAL TAKER-FLOW WINDOW ============================
class MFW:
    """
    Real taker buy/sell USD in 10s buckets.
    Fixes: out-of-order buckets inserted in place; accurate fill via start_ts;
    correct window-start price anchor via first_px; no clamping (exact sums).
    bucket = [bucket_id, buy_usd, sell_usd, first_price]
    """
    __slots__ = ("sec", "b", "buy", "sell", "start_ts")

    def __init__(self, sec: float) -> None:
        self.sec = float(sec)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = 0.0
        self.sell = 0.0
        self.start_ts = 0.0

    def _bucket(self, bid: int, px: float) -> list[float]:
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
        c[1] += buy
        c[2] += sell
        if c[3] == 0.0 and px > 0:
            c[3] = px
        self.buy += buy
        self.sell += sell
        bts = bid * BUCKET
        if self.start_ts == 0.0 or bts < self.start_ts:
            self.start_ts = bts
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
            self.buy = self.sell = 0.0
            self.start_ts = 0.0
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

    def to_dict(self) -> dict[str, Any]:
        return {"b": list(self.b), "s": self.start_ts}

    def load(self, d: dict[str, Any]) -> None:
        self.reset()
        self.b = deque([list(x) for x in d.get("b", [])])
        for c in self.b:
            self.buy += c[1]
            self.sell += c[2]
        self.start_ts = float(d.get("s", 0.0))
        if self.b and self.start_ts <= 0:
            self.start_ts = self.b[0][0] * BUCKET


class Coin:
    def __init__(self, base: str) -> None:
        self.base = base
        self.sym = base + "USDT"
        self.inst = base + "-USDT-SWAP"
        self.spot = {k: MFW(v) for k, v in WINDOWS.items()}
        self.perp = {k: MFW(v) for k, v in WINDOWS.items()}
        self.ct = 0.0
        self.px = 0.0
        self.ppx = 0.0
        self.s_ts = 0.0
        self.p_ts = 0.0
        self.s_n = 0
        self.p_n = 0
        self.oi: Optional[float] = None
        self.oi_usd = 0.0
        self.oi_d: Optional[float] = None
        self.oi_pct: Optional[float] = None
        self.oi_age = 0.0
        self.fund: Optional[float] = None


class MarketFlowEngine:
    def __init__(self) -> None:
        self.coins = {b: Coin(b) for b in MAJORS}
        self.stop = asyncio.Event()
        self.alerter = of.NtfyAlerter(of.CONFIG)
        self._bg: set[asyncio.Task] = set()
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
        self._resub = False
        self._hist: dict[str, list[tuple[float, float]]] = {}
        self._blocks: dict[str, int] = {}
        self._cd_ticks = 0
        self.start = time.time()

    # ---------- plumbing ----------
    def _spawn(self, coro: Any) -> None:
        t = asyncio.create_task(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)

    def request_stop(self, why: str) -> None:
        if not self.stop.is_set():
            of.log.info("[MF] stop (%s)", why)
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

    def _count(self, key: str) -> None:
        self._blocks[key] = self._blocks.get(key, 0) + 1

    def _pack(self, lines: list[str], limit: int = PART_LIMIT) -> list[str]:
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

    def _emit(self, title: str, lines: list[str], tags: str = "bell",
              prio: str = "default") -> None:
        parts = self._pack([clean(x) for x in lines])
        n = len(parts)
        for i, p in enumerate(parts, 1):
            t = title if n == 1 else f"{title} {i}/{n}"
            body = p + "\n·"
            flat = body.replace("\n", " | ")
            for j in range(0, len(flat), 700):
                of.log.info("[MF] %s %s", t, flat[j:j + 700])
            self._spawn(self.alerter.send(t, body, prio, tags))

    # ---------- instant spot bootstrap ----------
    async def _bootstrap(self) -> None:
        s = self._sess()
        now = time.time()
        ok = 0
        for b, c in self.coins.items():
            try:
                url = (f"{of.REST_BASE}/api/v3/klines?symbol={c.sym}"
                       f"&interval=1m&limit={BOOT_MINUTES}")
                rows = await get_json(s, url, 3)
            except Exception as exc:  # noqa: BLE001
                of.log.warning("[MF] bootstrap %s failed: %s", b, exc)
                continue
            if not isinstance(rows, list) or not rows:
                continue
            for r in rows:
                ts = (int(r[0]) + 60_000) / 1000.0
                if ts > now:
                    continue
                q = float(r[7])
                tb = float(r[10])
                sell = max(q - tb, 0.0)
                px = float(r[1])
                for w in c.spot.values():
                    if ts >= now - w.sec:
                        w.add(tb, sell, ts, px)
            c.px = float(rows[-1][4])
            ok += 1
            of.log.info("[MF] bootstrap %s spot 30m vol $%.0f net %s | 4h fill %.0f%%",
                        b, c.spot[DECIDE].vol, money(c.spot[DECIDE].net),
                        c.spot["4h"].fill(now) * 100)
        of.log.info("[MF] spot bootstrap done for %d/%d majors", ok, len(self.coins))

    # ---------- spot feed ----------
    async def _spot_loop(self) -> None:
        url = of.WS_BASE + "?streams=" + "/".join(
            f"{c.sym.lower()}@aggTrade" for c in self.coins.values())
        fails = 0
        while not self.stop.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              max_size=None, close_timeout=5,
                                              open_timeout=20) as ws:
                    self.s_conn = True
                    fails = 0
                    of.log.info("[MF] spot WS connected (%d majors)", len(self.coins))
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
                        ex = float(d.get("T") or 0)
                        ts = ex / 1000.0 if 1.5e12 < ex < (now + 120) * 1000 else now
                        p = float(d["p"])
                        q = p * float(d["q"])
                        buy = not bool(d["m"])
                        for w in c.spot.values():
                            w.add(q if buy else 0.0, 0.0 if buy else q, ts, p)
                        c.px = p
                        c.s_ts = ts
                        c.s_n += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                of.log.warning("[MF] spot WS: %s: %s", type(exc).__name__, exc)
                self.s_conn = False
                if self.stop.is_set():
                    break
                fails += 1
                if await self._sleep(min(2.0 ** (fails - 1), 30.0)):
                    break

    # ---------- perp meta (retry ONLY missing coins) ----------
    async def _meta(self) -> None:
        missing = [b for b, c in self.coins.items() if c.ct <= 0]
        if not missing:
            return
        try:
            d = await get_json(self._sess(), f"{FUT_REST}/public/instruments?instType=SWAP", 3)
        except Exception as exc:  # noqa: BLE001
            of.log.warning("[MF] instruments: %s", exc)
            return
        if str(d.get("code", "0")) != "0":
            of.log.warning("[MF] instruments API: %s", d.get("msg"))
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
            except Exception:
                ct = 0.0
            if ct > 0:
                c.ct = ct
        after = sum(1 for c in self.coins.values() if c.ct > 0)
        if after > before:
            self._resub = True
        of.log.info("[MF] perp meta usable %d/%d (was %d)", after, len(self.coins), before)

    async def _meta_loop(self) -> None:
        while not self.stop.is_set():
            if await self._sleep(60):
                return
            await self._meta()

    async def _ping(self, ws) -> None:
        while True:
            await asyncio.sleep(20)
            try:
                await ws.send("ping")
            except Exception:
                return

    def _ph(self, raw: str | bytes) -> None:
        try:
            m = json.loads(raw)
        except Exception:
            return
        if not isinstance(m, dict):
            return
        if m.get("event"):
            if m.get("event") == "error":
                of.log.warning("[MF] perp sub error %s %s", m.get("code"), m.get("msg"))
            return
        now = time.time()
        self.p_last = now
        self.p_msgs += 1                      # one per WS message (consistent with spot)
        arg = m.get("arg", {})
        if str(arg.get("channel", "")) != "trades":
            return
        b = str(arg.get("instId", "")).split("-")[0]
        c = self.coins.get(b)
        if c is None or c.ct <= 0:
            return
        for d in m.get("data", []):
            try:
                ex = float(d.get("ts") or 0)
                ts = ex / 1000.0 if 1.5e12 < ex < (now + 120) * 1000 else now
                p = float(d["px"])
                q = p * float(d["sz"]) * c.ct
                buy = str(d.get("side", "buy")).lower() == "buy"
                for w in c.perp.values():
                    w.add(q if buy else 0.0, 0.0 if buy else q, ts, p)
                c.ppx = p
                c.p_ts = ts
                c.p_n += 1
            except Exception:
                continue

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
                async with websockets.connect(FUT_WS, ping_interval=None, max_size=None,
                                              close_timeout=5, open_timeout=20) as ws:
                    self.p_conn = True
                    fails = 0
                    ping = asyncio.create_task(self._ping(ws))
                    try:
                        await ws.send(json.dumps({"op": "subscribe", "args": [
                            {"channel": "trades", "instId": i} for i in insts]}))
                        of.log.info("[MF] perp subscribe %d instruments", len(insts))
                        while not self.stop.is_set():
                            if self._resub:
                                of.log.info("[MF] perp coverage improved -> resubscribe")
                                break
                            try:
                                raw = await asyncio.wait_for(ws.recv(), timeout=45)
                            except asyncio.TimeoutError:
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
                of.log.warning("[MF] perp WS #%d: %s: %s", fails, type(exc).__name__, exc)
                self.p_conn = False
                if self.stop.is_set():
                    break
                if await self._sleep(min(2.0 ** (fails - 1), 30.0)):
                    break

    # ---------- RAW OI + funding ----------
    def _oi_ref(self, b: str, secs: float) -> Optional[tuple[float, float]]:
        h = self._hist.get(b, [])
        if len(h) < 2:
            return None
        target = h[-1][0] - secs
        ref = h[0]
        for ts, oi in reversed(h):
            if ts <= target:
                ref = (ts, oi)
                break
        return ref if ref[1] > 0 else None

    async def _oi_loop(self) -> None:
        while not self.stop.is_set():
            for b, c in self.coins.items():
                if self.stop.is_set():
                    return
                try:
                    d = await get_json(self._sess(),
                                       f"{FUT_REST}/public/open-interest?instId={c.inst}", 2)
                    if str(d.get("code", "0")) == "0":
                        oi = float(d["data"][0]["oi"])
                        now = time.time()
                        h = self._hist.setdefault(b, [])
                        h.append((now, oi))
                        del h[:-120]
                        c.oi = oi
                        c.oi_usd = oi * c.ct * c.ppx if (c.ct > 0 and c.ppx > 0) else 0.0
                        ref = self._oi_ref(b, 3600)
                        if ref:
                            c.oi_d = oi - ref[1]
                            c.oi_pct = (oi - ref[1]) / ref[1] * 100.0
                            c.oi_age = now - ref[0]
                        else:
                            c.oi_d = c.oi_pct = None
                            c.oi_age = 0.0
                except Exception as exc:  # noqa: BLE001
                    of.log.debug("[MF] OI %s: %s", b, exc)
                try:
                    fr = await get_json(self._sess(),
                                        f"{FUT_REST}/public/funding-rate?instId={c.inst}", 2)
                    if str(fr.get("code", "0")) == "0":
                        c.fund = float(fr["data"][0]["fundingRate"]) * 100.0
                except Exception:  # noqa: BLE001
                    pass
                await asyncio.sleep(0.06)
            if await self._sleep(OI_POLL):
                return

    # ---------- aggregation ----------
    def _venue_stats(self, venue: str, win: str, now: float) -> dict[str, Any]:
        nets: dict[str, float] = {}
        gross = 0.0
        live = 0
        ready = 0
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
        bias = abs(net) / gross * 100.0 if gross > 0 else 0.0
        avg_fill = sum(fills) / len(fills) if fills else 0.0
        return {"nets": nets, "net": net, "gross": gross, "bias": bias,
                "live": live, "ready": ready, "fill": avg_fill}

    def _evict_all(self, now: float) -> None:
        for c in self.coins.values():
            for w in c.spot.values():
                w.evict(now)
            for w in c.perp.values():
                w.evict(now)

    # ---------- ALERT: dominant flow direction, fully gated ----------
    def _alert_check(self, now: float) -> None:
        gap = ALERT_GAP_MIN * 60.0
        if now - self._last_alert < gap:
            self._cd_ticks += 1            # counted separately, not in gate shares
            return

        # FIX: feeds must be FRESH, otherwise data is stale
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
        agree = "ALIGNED" if (s["net"] > 0) == (p["net"] > 0) else "DIVERGENT"

        s1 = self._venue_stats("spot", "1h", now)
        p1 = self._venue_stats("perp", "1h", now)
        s4 = self._venue_stats("spot", "4h", now)
        p4 = self._venue_stats("perp", "4h", now)

        combined = {b: s["nets"].get(b, 0.0) + p["nets"].get(b, 0.0)
                    for b in set(s["nets"]) | set(p["nets"])}
        top = sorted(combined.items(), key=lambda kv: -abs(kv[1]))[:TOP_N]

        lines = [
            f"MF {DECIDE} -> {side} | bias {bias:.1f}%",
            f"net {money(net)} / gross {money(gross)[1:]}",
            f"S {money(s['net'])} {s['ready']}/{len(MAJORS)} | "
            f"P {money(p['net'])} {p['ready']}/{len(MAJORS)} | {agree}",
            f"1h {money(s1['net'] + p1['net'])} (S{s1['fill'] * 100:.0f}% P{p1['fill'] * 100:.0f}%) | "
            f"4h {money(s4['net'] + p4['net'])} (P4 {p4['fill'] * 100:.0f}%)",
        ]
        for b, v in top:
            c = self.coins[b]
            sv = s["nets"].get(b, 0.0)
            pv = p["nets"].get(b, 0.0)
            lines.append(f"{b} {money(sv)}/{money(pv)} px{c.spot[DECIDE].move(c.px):+.2f}%")

        btc = self.coins.get("BTC")
        if btc and btc.oi is not None:
            t = f"OI BTC {btc.oi:,.0f}ctr"
            if btc.oi_usd > 0:
                t += f" ${btc.oi_usd / 1e6:.1f}M"
            if btc.oi_d is not None and btc.oi_pct is not None:
                t += f" {dur(btc.oi_age)} {btc.oi_d:+,.0f}ctr ({btc.oi_pct:+.2f}%)"
            if btc.fund is not None:
                t += f" fund {btc.fund:+.4f}%"
            lines.append(t)

        s_age = now - self.s_last
        p_age = now - self.p_last if self.p_last else -1
        lines.append(f"fill S{s['fill'] * 100:.0f}% P{p['fill'] * 100:.0f}% | "
                     f"age S{s_age:.1f}s P{p_age:.1f}s")
        lines.append(f"next>={hhmm(now + gap)} now {hhmm(now)} UTC")

        self._last_alert = now
        self._count("alert_sent")
        tags = "green_circle" if side == "BUY" else "red_circle"
        self._emit(f"MARKET FLOW {side} {DECIDE}", lines, tags, "high")
        self._spawn(asyncio.to_thread(self._save))

        of.log.info("[MF] DETAIL spot net=%s gross=%s bias=%.2f%% live=%d ready=%d | "
                    "perp net=%s gross=%s bias=%.2f%% live=%d ready=%d",
                    money(s["net"]), money(s["gross"]), s["bias"], s["live"], s["ready"],
                    money(p["net"]), money(p["gross"]), p["bias"], p["live"], p["ready"])
        for b, c in self.coins.items():
            sw, pw = c.spot[DECIDE], c.perp[DECIDE]
            of.log.info("[MF] %s spot net=%s vol=$%.0f cvd=%+.1f%% fill=%.0f%% | "
                        "perp net=%s vol=$%.0f cvd=%+.1f%% fill=%.0f%%",
                        b, money(sw.net), sw.vol, sw.cvd, sw.fill(now) * 100,
                        money(pw.net), pw.vol, pw.cvd, pw.fill(now) * 100)

    # ---------- feed warning (rare; also catches never-connected) ----------
    def _warn_check(self, now: float) -> None:
        if not WARN_ENABLED:
            return
        if now - self._last_warn < WARN_COOLDOWN:
            return
        s_bad = ((self.s_last <= 0 and now - self.start > 180)
                 or (self.s_last > 0 and now - self.s_last > WARN_SILENT_SEC))
        p_bad = ((self.p_last <= 0 and now - self.start > 300)
                 or (self.p_last > 0 and now - self.p_last > WARN_SILENT_SEC))
        if not (s_bad or p_bad):
            return
        self._last_warn = now
        lines = [f"UTC {hhmm(now)} | up {(now - self.start) / 3600:.1f}h"]
        if s_bad:
            lines.append("spot feed DOWN/never connected"
                         if self.s_last <= 0 else f"spot silent {now - self.s_last:.0f}s")
        if p_bad:
            lines.append("perp feed DOWN/never connected"
                         if self.p_last <= 0 else f"perp silent {now - self.p_last:.0f}s")
        lines.append("flow alerts paused until data returns")
        self._emit("MF feed warning", lines, "warning", "high")

    # ---------- main tick ----------
    async def _loop(self) -> None:
        while not await self._sleep(TICK_SEC):
            now = time.time()
            self._evict_all(now)
            self._alert_check(now)
            self._warn_check(now)
            if now - self._last_diag >= DIAG_MIN * 60:
                self._last_diag = now
                s = self._venue_stats("spot", DECIDE, now)
                p = self._venue_stats("perp", DECIDE, now)
                of.log.info("[MF] DIAG up=%.1fh spot %s gross=%s live=%d ready=%d fill=%.0f%% | "
                            "perp %s gross=%s live=%d ready=%d fill=%.0f%% | "
                            "msgs S=%d P=%d | cooldown ticks=%d | next alert in %.0fmin",
                            (now - self.start) / 3600,
                            money(s["net"]), money(s["gross"]), s["live"], s["ready"],
                            s["fill"] * 100,
                            money(p["net"]), money(p["gross"]), p["live"], p["ready"],
                            p["fill"] * 100,
                            self.s_msgs, self.p_msgs, self._cd_ticks,
                            max(0.0, (ALERT_GAP_MIN * 60 - (now - self._last_alert)) / 60))
                self._cd_ticks = 0
                blocks, self._blocks = self._blocks, {}
                if blocks:
                    tot = sum(blocks.values()) or 1
                    parts = " ".join(f"{k}={v / tot * 100:.0f}%"
                                     for k, v in sorted(blocks.items(), key=lambda kv: -kv[1]))
                    of.log.info("[MF] DIAG alert gates: %s", parts)

    # ---------- persistence ----------
    def _save(self) -> None:
        try:
            d = {
                "saved_at": time.time(),
                "last_alert": self._last_alert,
                "perp": {b: {k: w.to_dict() for k, w in c.perp.items()}
                         for b, c in self.coins.items()},
                "px": {b: c.ppx for b, c in self.coins.items()},
                "ct": {b: c.ct for b, c in self.coins.items()},
            }
            tmp = STATE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f)
            os.replace(tmp, STATE)
        except Exception as exc:  # noqa: BLE001
            of.log.warning("[MF] save: %s", exc)

    def _load(self) -> None:
        if not os.path.exists(STATE):
            of.log.info("[MF] no saved state; perp windows will build live")
            return
        try:
            with open(STATE, "r", encoding="utf-8") as f:
                d = json.load(f)
            age = time.time() - float(d.get("saved_at", 0))
            if age > STATE_MAX_AGE:
                of.log.info("[MF] state too old (%.1fh); perp starts fresh", age / 3600)
                return
            now = time.time()
            self._last_alert = float(d.get("last_alert", 0.0))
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
                if c.perp[DECIDE].fill(now) >= MIN_FILL and c.perp[DECIDE].vol > 0:
                    n += 1
            of.log.info("[MF] restored perp windows (age %.1fmin) | %d/%d ready %s | "
                        "next alert in %.0fmin",
                        age / 60, n, len(MAJORS), DECIDE,
                        max(0.0, (ALERT_GAP_MIN * 60 - (now - self._last_alert)) / 60))
        except Exception as exc:  # noqa: BLE001
            of.log.warning("[MF] load: %s", exc)

    async def _save_loop(self) -> None:
        while not await self._sleep(60):
            await asyncio.to_thread(self._save)

    # ---------- lifecycle ----------
    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_stop, sig.name)
            except NotImplementedError:
                signal.signal(sig, lambda s, f: loop.call_soon_threadsafe(
                    self.request_stop, "signal"))
        await self.alerter.start()
        await asyncio.to_thread(self._load)
        await self._bootstrap()
        await self._meta()
        of.log.info("[MF] START majors=%d windows=%s alert_gap=%.0fmin | gates: "
                    "gross>=%s net>=%s bias>=%.1f%% fill>=%.0f%% coins>=%d "
                    "require_perp=%s max_feed_age=%.0fs",
                    len(MAJORS), ",".join(WINDOWS), ALERT_GAP_MIN,
                    money(MIN_GROSS_USD), money(MIN_NET_USD), MIN_BIAS_PCT,
                    MIN_FILL * 100, MIN_COINS, REQUIRE_PERP, MAX_FEED_AGE)
        if ONLINE_ALERT:
            self._emit("MF online", [
                f"majors {len(MAJORS)} | windows {','.join(WINDOWS)}",
                f"alert: dominant flow side, max 1 per {ALERT_GAP_MIN:.0f}min",
                f"gates gross>={money(MIN_GROSS_USD)[1:]} net>={money(MIN_NET_USD)[1:]} "
                f"bias>={MIN_BIAS_PCT:.0f}%",
                f"UTC {hhmm(time.time())}",
            ], "white_check_mark", "default")
        else:
            of.log.info("[MF] online (startup alert disabled; MF_ONLINE_ALERT=1 to enable)")
        tasks = [asyncio.create_task(c) for c in (
            self._spot_loop(), self._perp_loop(), self._meta_loop(),
            self._oi_loop(), self._loop(), self._save_loop())]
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
        of.log.info("[MF] shutdown complete")
        return 0


def main() -> None:
    of.setup_logging()
    code = 0
    try:
        code = asyncio.run(MarketFlowEngine().run())
    except KeyboardInterrupt:
        of.log.info("[MF] interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
