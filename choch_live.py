#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""LuxAlgo Fractal CHoCH on CLOSED candles only. Deterministic, not an estimate."""
from __future__ import annotations
import asyncio, os, random, sys, time
from typing import Any
import aiohttp
from dotenv import load_dotenv
import orderflow_paper as of

load_dotenv()

LUX_LENGTH = max(3, int(os.getenv("LUX_LENGTH", "5")))
CONCURRENCY = int(os.getenv("CHOCH_CONCURRENCY", "6"))
INITIAL_CANDLES = int(os.getenv("CHOCH_CANDLES", "600"))
CHOCH_FRAMES: dict[str, dict[str, Any]] = {
    "1h": {"seconds": 3600, "interval": "1h"},
    "4h": {"seconds": 14400, "interval": "4h"},
    "1d": {"seconds": 86400, "interval": "1d"},
    "1w": {"seconds": 604800, "interval": "1w"},
}
CONTEXT_FRAMES = ["1h", "4h", "1d"]

_b = of.CONFIG["orderflow_signals"]["rules"]
_r1 = dict(_b["30m+1h"]); _r1.update({"legs": ["30m", "1h"], "trend_frame": "1h"})
_r4 = dict(_b["30m+1h"]); _r4.update({"legs": ["30m", "1h"], "trend_frame": "4h"})
_rd = dict(_b["4h"]); _rd.update({"legs": ["1h", "4h"], "trend_frame": "1d",
                                  "cvd_pct": {"1h": float(_b["1h_daily"]["cvd_pct"]["1h"]),
                                              "4h": float(_b["4h"]["cvd_pct"]["4h"])}})
of.CONFIG["orderflow_signals"]["rules"] = {"1h_choch": _r1, "4h_choch": _r4, "1d_choch": _rd}


def _sgn(x: float) -> int:
    return (x > 0) - (x < 0)


def detect_lux(candles: list[list[float]], length: int = LUX_LENGTH):
    n = len(candles)
    p = int(length / 2)
    hi = [c[2] for c in candles]
    lo = [c[3] for c in candles]
    cl = [c[4] for c in candles]

    def dsum(arr: list[float], i: int) -> int:
        return sum(_sgn(arr[i - k] - arr[i - k - 1]) for k in range(p))

    up_val = lo_val = None
    up_crossed = lo_crossed = False
    os_ = 0
    events: list[dict[str, Any]] = []
    for i in range(max(length - 1, 2 * p), n):
        prev_up, prev_lo = up_val, lo_val
        bullf = (dsum(hi, i) == -p and dsum(hi, i - p) == p
                 and hi[i - p] == max(hi[i - length + 1:i + 1]))
        bearf = (dsum(lo, i) == p and dsum(lo, i - p) == -p
                 and lo[i - p] == min(lo[i - length + 1:i + 1]))
        if bullf:
            up_val, up_crossed = hi[i - p], False
        if bearf:
            lo_val, lo_crossed = lo[i - p], False
        c, c1 = cl[i], cl[i - 1]
        if up_val is not None and prev_up is not None and c > up_val and c1 <= prev_up and not up_crossed:
            if os_ == -1:
                events.append({"ts": candles[i][0], "type": "bullish", "level": up_val, "close": c})
            up_crossed, os_ = True, 1
        if lo_val is not None and prev_lo is not None and c < lo_val and c1 >= prev_lo and not lo_crossed:
            if os_ == 1:
                events.append({"ts": candles[i][0], "type": "bearish", "level": lo_val, "close": c})
            lo_crossed, os_ = True, -1
    trend = "bullish" if os_ == 1 else "bearish" if os_ == -1 else None
    return events, trend


class ChochOrderflowEngine(of.Engine):
    def __init__(self) -> None:
        super().__init__()
        self.choch: dict[str, dict[str, dict[str, Any]]] = {}
        self._sem = asyncio.Semaphore(CONCURRENCY)
        self._tasks: set[asyncio.Task] = set()

    def cs(self, sym: str, fr: str) -> dict[str, Any]:
        return self.choch.setdefault(sym, {}).setdefault(fr, {
            "candles": [], "events": [], "trend": None, "active": None,
            "next_ts": 0.0, "updated": 0.0, "last_open": 0})

    async def _start_extra(self) -> None:
        for sym in self.states:
            t = asyncio.create_task(self._refresh(sym))
            self._tasks.add(t)
            t.add_done_callback(self._tasks.discard)

    async def _stop_extra(self) -> None:
        for t in list(self._tasks):
            t.cancel()

    async def _fetch(self, sym: str, fr: str, st: dict[str, Any]) -> None:
        sec = CHOCH_FRAMES[fr]["seconds"]
        sec_ms = sec * 1000
        now_ms = int(time.time() * 1000)
        candles = st["candles"]
        start = candles[-1][0] + sec_ms if candles else now_ms - INITIAL_CANDLES * sec_ms
        rows: list[Any] = []
        for _ in range(4):
            url = (f"{of.REST_BASE}/api/v3/klines?symbol={sym}"
                   f"&interval={CHOCH_FRAMES[fr]['interval']}&startTime={start}&limit=1000")
            data = await of.get_json(self._http_session(), url, 3)
            if not isinstance(data, list) or not data:
                break
            rows.extend(data)
            if len(data) < 1000:
                break
            start = int(data[-1][0]) + sec_ms
        for r in rows:
            if int(r[6]) >= now_ms:
                continue
            ts = int(r[0])
            if candles and ts <= candles[-1][0]:
                continue
            candles.append([ts, float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])])
        if len(candles) > 1200:
            del candles[:-1200]

    async def _update(self, sym: str, fr: str) -> None:
        st = self.cs(sym, fr)
        now = time.time()
        if now < st["next_ts"]:
            return
        try:
            await self._fetch(sym, fr, st)
        except Exception as exc:
            of.log.warning("[CHOCH] %s %s fetch failed: %s", sym, fr, exc)
            st["next_ts"] = now + 120
            return
        candles = st["candles"]
        if len(candles) < max(30, LUX_LENGTH * 4):
            st["next_ts"] = now + 60
            return
        events, trend = await asyncio.to_thread(detect_lux, candles, LUX_LENGTH)
        prev = st["active"]
        st["events"], st["trend"] = events, trend
        st["active"] = events[-1] if events else None
        st["updated"] = now
        st["last_open"] = candles[-1][0]
        st["next_ts"] = candles[-1][0] / 1000.0 + 2 * CHOCH_FRAMES[fr]["seconds"] + 5 + random.uniform(0, 25)
        ev = st["active"]
        if ev and (prev is None or ev["ts"] != prev["ts"] or ev["type"] != prev["type"]):
            of.log.info("[CHOCH] %s %s %s level %.8f close %.8f",
                        sym, fr, ev["type"].upper(), ev["level"], ev["close"])

    async def _refresh(self, sym: str) -> None:
        await asyncio.sleep(random.uniform(0, 8))
        while not self.stop.is_set():
            async with self._sem:
                for fr in CHOCH_FRAMES:
                    if self.stop.is_set():
                        return
                    await self._update(sym, fr)
                    await asyncio.sleep(0.05)
            nxt = min(self.cs(sym, fr)["next_ts"] for fr in CHOCH_FRAMES)
            if await self._sleep_or_stop(max(5.0, min(nxt - time.time(), 300.0))):
                return

    def _trend_allows(self, sym: str, rname: str, side: str, rule: dict[str, Any]):
        fr = rule.get("trend_frame")
        if not fr:
            return True, ""
        st = self.cs(sym, fr)
        if st["trend"] is None:
            return False, f"no_{fr}"
        age = time.time() - st["last_open"] / 1000.0
        if age > 3 * CHOCH_FRAMES[fr]["seconds"]:
            return False, f"stale_{fr}"
        want = "bullish" if side == "BUY" else "bearish"
        if st["trend"] != want:
            return False, f"{side.lower()}_vs_{fr}_{st['trend']}"
        return True, ""

    def _context_lines(self, sym: str, rname: str, side: str, now: float) -> list[str]:
        out = []
        tr = " ".join(f"{fr.upper()}:{(self.cs(sym, fr)['trend'] or '?')[:4]}"
                      for fr in CONTEXT_FRAMES)
        out.append("Trend " + tr)
        hits = []
        for fr in CONTEXT_FRAMES:
            ev = self.cs(sym, fr)["active"]
            if ev:
                age = (now - ev["ts"] / 1000.0) / 3600.0
                hits.append(f"{fr} {ev['type'][:4]}@{ev['level']:.8g} {age:.1f}h")
        out.append("CHoCH " + ("; ".join(hits) if hits else "none"))
        w = self.cs(sym, "1w")["trend"]
        if w:
            out.append(f"1w trend: {w}")
        return out


def main() -> None:
    of.setup_logging()
    of.log.info("[BOOT] CHoCH engine | lux=%d | frames=%s", LUX_LENGTH, ",".join(CHOCH_FRAMES))
    code = 0
    try:
        code = asyncio.run(ChochOrderflowEngine().run())
    except KeyboardInterrupt:
        of.log.info("[ENGINE] interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
