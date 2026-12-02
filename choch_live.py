#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SMC / ICT market-structure engine. NO indicator logic, NO candle counting.
Swings confirmed by PRICE DISTANCE (k x ATR); ATR exponentially weighted.

OI: RAW exchange numbers only. No inferred NEW LONGS / SHORT COVERING tags.

Two layers per timeframe: internal (small k) = timing, swing (large k) = trend.
Range boxes from equal highs/lows; significance filter rejects range-noise breaks.
Trend changes ONLY on an accepted break.

MTF mapping (order-flow thresholds copied UNCHANGED from base):
  1h structure -> 30m + 1h flow
  4h structure -> 30m + 1h flow  (timing from 1h internal)
  1d structure -> 1h + 4h flow   (timing from 4h internal)
"""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from dotenv import load_dotenv

import orderflow_paper as of

load_dotenv()


def _ensure_mp_start_method() -> None:
    try:
        if multiprocessing.get_start_method(allow_none=True) is None:
            multiprocessing.set_start_method("spawn", force=True)
    except RuntimeError:
        pass


def _worker_init() -> None:
    import signal as _s
    _s.signal(_s.SIGINT, _s.SIG_IGN)


STRUCT_WORKERS = int(os.getenv("STRUCT_WORKERS", "2"))
ATR_ALPHA = float(os.getenv("STRUCT_ATR_ALPHA", "0.10"))
BODY_ALPHA = float(os.getenv("STRUCT_BODY_ALPHA", "0.10"))
INTERNAL_K = float(os.getenv("STRUCT_INTERNAL_K", "1.0"))
SWING_K = float(os.getenv("STRUCT_SWING_K", "2.5"))
EQUAL_TOL_K = float(os.getenv("STRUCT_EQUAL_TOL_K", "0.35"))
DISPLACEMENT_K = float(os.getenv("STRUCT_DISPLACEMENT_K", "0.8"))
USE_DISPLACEMENT = os.getenv("STRUCT_DISPLACEMENT", "1") == "1"
REQUIRE_SIGNIFICANCE = os.getenv("STRUCT_SIGNIFICANCE", "1") == "1"
BLOCK_IN_RANGE = os.getenv("STRUCT_BLOCK_IN_RANGE", "0") == "1"
TIMING_MAX_AGE_H = float(os.getenv("STRUCT_TIMING_MAX_AGE_H", "0"))

STRUCT_HISTORY_DAYS: Dict[str, float] = {
    "1h": float(os.getenv("STRUCT_HIST_1H_DAYS", "40")),
    "4h": float(os.getenv("STRUCT_HIST_4H_DAYS", "160")),
    "1d": float(os.getenv("STRUCT_HIST_1D_DAYS", "400")),
    "1w": float(os.getenv("STRUCT_HIST_1W_DAYS", "400")),
}
MAX_INITIAL_BARS = 1000

STRUCT_FRAMES: Dict[str, Dict[str, Any]] = {
    "1h": {"seconds": 3600, "interval": "1h"},
    "4h": {"seconds": 14400, "interval": "4h"},
    "1d": {"seconds": 86400, "interval": "1d"},
    "1w": {"seconds": 604800, "interval": "1w"},
}
CONTEXT_FRAMES = ["1h", "4h", "1d"]

_b = of.CONFIG["orderflow_signals"]["rules"]

_r1 = dict(_b["30m+1h"])
_r1.update({"enabled": True, "legs": ["30m", "1h"], "trend_frame": "1h", "timing_frame": "1h"})

_r4 = dict(_b["30m+1h"])
_r4.update({"enabled": True, "legs": ["30m", "1h"], "trend_frame": "4h", "timing_frame": "1h"})

_rd = dict(_b["4h"])
_rd.update({"enabled": True, "legs": ["1h", "4h"], "trend_frame": "1d", "timing_frame": "4h",
            "cvd_pct": {"1h": float(_b["1h_daily"]["cvd_pct"]["1h"]),
                        "4h": float(_b["4h"]["cvd_pct"]["4h"])}})

of.CONFIG["orderflow_signals"]["rules"] = {"1h_smc": _r1, "4h_smc": _r4, "1d_smc": _rd}


async def _get_json(session: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            async with session.get(url) as resp:
                if resp.status in (418, 429):
                    await asyncio.sleep(2.0 * attempt); continue
                resp.raise_for_status()
                return await resp.json(content_type=None)
        except Exception as exc:  # noqa: BLE001
            last = exc
            await asyncio.sleep(1.0 * attempt)
    raise RuntimeError(f"REST failed: {url}: {last}")


def format_oi(oi: Dict[str, Any]) -> str:
    """RAW OI readout: contracts, USD notional, absolute + percent change, funding."""
    usd = f" (${oi['oi_usd'] / 1e6:.2f}M)" if oi.get("oi_usd") else ""
    fval = oi.get("funding")
    ftxt = f" | funding {fval:+.4f}%" if fval is not None else ""

    def seg(dk: str, pk: str, label: str) -> str:
        d, p = oi.get(dk), oi.get(pk)
        if d is None or p is None:
            return f"{label} n/a"
        return f"{label} {d:+,.0f} ctr ({p:+.2f}%)"

    return (f"OI (Futures): {oi['oi']:,.0f} ctr{usd} | {seg('d15', 'oi15', '15m')} | "
            f"{seg('d60', 'oi60', '1h')}{ftxt}")


class SwingLayer:
    __slots__ = ("k", "dir", "ext", "ext_ts", "highs", "lows", "trend", "events", "rejected")

    def __init__(self, k: float) -> None:
        self.k = float(k)
        self.dir = 0
        self.ext = 0.0
        self.ext_ts = 0.0
        self.highs: List[Dict[str, Any]] = []
        self.lows: List[Dict[str, Any]] = []
        self.trend: Optional[str] = None
        self.events: List[Dict[str, Any]] = []
        self.rejected = 0

    def update(self, close: float, ts: float, atr: float) -> Optional[Dict[str, Any]]:
        thr = self.k * atr
        if thr <= 0:
            return None
        if self.dir == 0:
            self.dir = 1
            self.ext, self.ext_ts = close, ts
            return None
        tol = EQUAL_TOL_K * atr
        new_swing: Optional[Dict[str, Any]] = None
        if self.dir == 1:
            if close > self.ext:
                self.ext, self.ext_ts = close, ts
            elif self.ext - close >= thr:
                prev = self.highs[-1]["price"] if self.highs else None
                sig = True if prev is None else (self.ext - prev > tol)
                sw = {"price": self.ext, "ts": self.ext_ts, "significant": sig,
                      "prev": prev, "cvd": None, "atr": atr}
                self.highs.append(sw)
                new_swing = dict(sw, kind="high")
                self.dir = -1
                self.ext, self.ext_ts = close, ts
        else:
            if close < self.ext:
                self.ext, self.ext_ts = close, ts
            elif close - self.ext >= thr:
                prev = self.lows[-1]["price"] if self.lows else None
                sig = True if prev is None else (prev - self.ext > tol)
                sw = {"price": self.ext, "ts": self.ext_ts, "significant": sig,
                      "prev": prev, "cvd": None, "atr": atr}
                self.lows.append(sw)
                new_swing = dict(sw, kind="low")
                self.dir = 1
                self.ext, self.ext_ts = close, ts
        return new_swing

    def check_break(self, close: float, prev_close: float, ts: float,
                    body: float, avg_body: float) -> Optional[Dict[str, Any]]:
        disp_ok = (not USE_DISPLACEMENT) or (avg_body > 0 and body >= DISPLACEMENT_K * avg_body)
        disp_ratio = body / avg_body if avg_body > 0 else 0.0

        if self.highs:
            h = self.highs[-1]
            if close > h["price"] and prev_close <= h["price"]:
                ok_sig = (not REQUIRE_SIGNIFICANCE) or h["significant"]
                if disp_ok and ok_sig:
                    if self.trend != "bullish":
                        ev = {"type": "bullish", "level": h["price"], "close": close, "ts": ts,
                              "displacement": disp_ratio}
                        self.events.append(ev)
                        self.trend = "bullish"
                        return ev
                else:
                    self.rejected += 1

        if self.lows:
            l = self.lows[-1]
            if close < l["price"] and prev_close >= l["price"]:
                ok_sig = (not REQUIRE_SIGNIFICANCE) or l["significant"]
                if disp_ok and ok_sig:
                    if self.trend != "bearish":
                        ev = {"type": "bearish", "level": l["price"], "close": close, "ts": ts,
                              "displacement": disp_ratio}
                        self.events.append(ev)
                        self.trend = "bearish"
                        return ev
                else:
                    self.rejected += 1
        return None


def compute_structure(candles: List[List[float]], params: Dict[str, float]) -> Dict[str, Any]:
    atr = 0.0
    avg_body = 0.0
    prev_close: Optional[float] = None
    internal = SwingLayer(params["internal_k"])
    swing = SwingLayer(params["swing_k"])
    cum = 0.0
    bar_cvd: Dict[float, float] = {}

    for r in candles:
        ts = float(r[0]) / 1000.0
        o, h, l, c = float(r[1]), float(r[2]), float(r[3]), float(r[4])
        qv = float(r[6]) if len(r) > 6 else 0.0
        tb = float(r[7]) if len(r) > 7 else qv / 2.0
        tr = h - l if prev_close is None else max(h - l, abs(h - prev_close), abs(l - prev_close))
        atr = tr if atr <= 0 else (1.0 - params["atr_alpha"]) * atr + params["atr_alpha"] * tr
        body = abs(c - o)
        avg_body = body if avg_body <= 0 else (1.0 - params["body_alpha"]) * avg_body + params["body_alpha"] * body
        pc = c if prev_close is None else prev_close
        cum += 2.0 * tb - qv
        bar_cvd[ts] = cum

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

    def pair_tol(a: Dict[str, Any], b: Dict[str, Any]) -> float:
        vals = [float(x.get("atr") or 0.0) for x in (a, b)]
        vals = [v for v in vals if v > 0]
        base = sum(vals) / len(vals) if vals else atr
        return params["equal_tol_k"] * base

    hh = swing.highs[-2:]
    ll = swing.lows[-2:]
    eq_h = len(hh) == 2 and abs(hh[0]["price"] - hh[1]["price"]) <= pair_tol(hh[0], hh[1])
    eq_l = len(ll) == 2 and abs(ll[0]["price"] - ll[1]["price"]) <= pair_tol(ll[0], ll[1])
    if eq_h and eq_l:
        regime = "RANGE"
    elif eq_h or eq_l:
        regime = "RANGE_FORMING"
    else:
        regime = "TRENDING"
    box_high = max(x["price"] for x in hh) if hh else 0.0
    box_low = min(x["price"] for x in ll) if ll else 0.0

    def divergence(layer: SwingLayer) -> Optional[str]:
        for arr, pivot in ((layer.lows, "low"), (layer.highs, "high")):
            if len(arr) < 2:
                continue
            a, b = arr[-2], arr[-1]
            if a.get("cvd") is None or b.get("cvd") is None:
                continue
            p1, p2, v1, v2 = a["price"], b["price"], a["cvd"], b["cvd"]
            if pivot == "low":
                if p2 < p1 and v2 > v1: return "BULLISH regular (price LL, CVD HL)"
                if p2 > p1 and v2 < v1: return "BULLISH hidden (price HL, CVD LL)"
            else:
                if p2 > p1 and v2 < v1: return "BEARISH regular (price HH, CVD LH)"
                if p2 < p1 and v2 > v1: return "BEARISH hidden (price LH, CVD HH)"
        return None

    return {
        "atr": atr,
        "avg_body": avg_body,
        "internal_trend": internal.trend,
        "swing_trend": swing.trend,
        "internal_event": internal.events[-1] if internal.events else None,
        "swing_event": swing.events[-1] if swing.events else None,
        "regime": regime,
        "box_high": box_high,
        "box_low": box_low,
        "divergence": divergence(swing),
        "rejected_internal": internal.rejected,
        "rejected_swing": swing.rejected,
        "bars": len(candles),
    }


_STRUCT_PARAMS = {
    "atr_alpha": ATR_ALPHA, "body_alpha": BODY_ALPHA,
    "internal_k": INTERNAL_K, "swing_k": SWING_K,
    "equal_tol_k": EQUAL_TOL_K,
}


def _sync_structure(candles: List[List[float]]) -> Dict[str, Any]:
    return compute_structure(candles, _STRUCT_PARAMS)


class OIPoller:
    """RAW open interest only. No inference."""
    def __init__(self) -> None:
        self.engine: Optional[Any] = None
        self.last: Dict[str, Dict[str, Any]] = {}
        self._hist: Dict[str, List[Tuple[float, float]]] = {}
        self._task: Optional[asyncio.Task] = None
        self._session: Optional[aiohttp.ClientSession] = None

    async def start(self):
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
        self._task = asyncio.create_task(self._loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            try: await self._task
            except asyncio.CancelledError: pass
        if self._session and not self._session.closed: await self._session.close()

    async def _loop(self):
        while True:
            try: await self._poll()
            except asyncio.CancelledError: raise
            except Exception as exc: of.log.debug("[OI] poll error: %s", exc)
            await asyncio.sleep(60.0)

    async def _poll(self):
        if self.engine is None or not self.engine.states or self._session is None: return
        now = time.time()
        for sym in list(self.engine.states.keys()):
            if not sym.endswith("USDT"): continue
            base = sym[:-4]; oi = None
            try:
                d = await _get_json(self._session,
                    f"https://www.okx.com/api/v5/public/open-interest?instId={base}-USDT-SWAP", 2)
                oi = float(d["data"][0]["oi"])
            except Exception:
                try:
                    d = await _get_json(self._session,
                        f"https://api.bybit.com/v5/market/tickers?category=linear&symbol={base}USDT", 2)
                    oi = float(d["result"]["list"][0]["openInterest"])
                except Exception: continue
            hist = self._hist.setdefault(sym, [])
            hist.append((now, oi)); del hist[:-130]
            ref15 = self._ref(sym, 900)
            ref60 = self._ref(sym, 3600)
            self.last[sym] = {
                "oi": oi,
                "oi_usd": 0.0,
                "d15": (oi - ref15) if ref15 is not None else None,
                "d60": (oi - ref60) if ref60 is not None else None,
                "oi15": self._pct(oi, ref15),
                "oi60": self._pct(oi, ref60),
                "funding": None,
            }
            await asyncio.sleep(0.05)

    def _ref(self, sym: str, secs: float) -> Optional[float]:
        hist = self._hist.get(sym, [])
        if len(hist) < 2: return None
        target = hist[-1][0] - secs
        ref = hist[0]
        for ts, oi in reversed(hist):
            if ts <= target:
                ref = (ts, oi); break
        return ref[1] if ref[1] > 0 else None

    @staticmethod
    def _pct(now_oi: float, ref: Optional[float]) -> Optional[float]:
        if ref is None or ref <= 0: return None
        return (now_oi - ref) / ref * 100.0


class ChochOrderflowEngine(of.Engine):
    def __init__(self) -> None:
        super().__init__()
        self.struct: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._executor = ProcessPoolExecutor(max_workers=STRUCT_WORKERS, initializer=_worker_init)
        self._busy: Dict[str, bool] = {}
        self._session: Optional[aiohttp.ClientSession] = None
        self._sem = asyncio.Semaphore(4)
        self.oi = OIPoller(); self.oi.engine = self

    async def run(self) -> int:
        await self.oi.start()
        try:
            return await super().run()
        finally:
            await self.oi.stop()
            self._executor.shutdown(wait=False, cancel_futures=True)
            if self._session is not None and not self._session.closed:
                await self._session.close()

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.cfg["http_timeout_sec"]))
        return self._session

    def _st(self, sym: str, frame: str) -> Dict[str, Any]:
        return self.struct.setdefault(sym, {}).setdefault(frame, {
            "candles": [], "res": None, "next_due_ms": 0})

    async def _fetch(self, session, sym, frame, st) -> bool:
        tfc = STRUCT_FRAMES[frame]
        sec = int(tfc["seconds"]); sec_ms = sec * 1000
        now_ms = int(time.time() * 1000)
        candles = st["candles"]
        hist_sec = float(STRUCT_HISTORY_DAYS.get(frame, 60.0)) * 86400.0
        if candles:
            start = int(candles[-1][0]) + sec_ms
        else:
            bars = max(2, min(MAX_INITIAL_BARS, int(hist_sec // sec)))
            start = now_ms - bars * sec_ms
        rows: List[Any] = []
        while True:
            url = (f"{of.REST_BASE}/api/v3/klines?symbol={sym}&interval={tfc['interval']}"
                   f"&startTime={start}&limit=1000")
            data = await _get_json(session, url)
            rows.extend(data)
            if len(data) < 1000: break
            start = int(data[-1][0]) + sec_ms
        added = False
        for r in rows:
            if int(r[6]) >= now_ms: continue
            ts = int(r[0])
            if candles and ts <= int(candles[-1][0]): continue
            candles.append([ts, float(r[1]), float(r[2]), float(r[3]), float(r[4]),
                            float(r[5]), float(r[7]), float(r[10])])
            added = True
        cutoff = (now_ms / 1000.0) - hist_sec
        while candles and float(candles[0][0]) / 1000.0 < cutoff:
            candles.pop(0)
        return added

    async def _update(self, session, sym, frame) -> None:
        st = self._st(sym, frame)
        tfc = STRUCT_FRAMES[frame]
        now_ms = int(time.time() * 1000)
        if now_ms < st["next_due_ms"]: return
        prev_last = st["candles"][-1][0] if st["candles"] else None
        added = await self._fetch(session, sym, frame, st)
        candles = st["candles"]
        if not candles:
            st["next_due_ms"] = now_ms + 30_000; return
        if prev_last is not None and not added and candles[-1][0] == prev_last:
            st["next_due_ms"] = int(candles[-1][0]) + 2 * tfc["seconds"] * 1000 + 5_000
            return
        loop = asyncio.get_running_loop()
        res = await loop.run_in_executor(self._executor, _sync_structure, candles)
        old = st["res"]
        st["res"] = res
        st["next_due_ms"] = int(candles[-1][0]) + 2 * tfc["seconds"] * 1000 + 5_000
        for layer in ("internal_event", "swing_event"):
            ev, pev = res.get(layer), (old or {}).get(layer)
            if ev and (not pev or pev.get("ts") != ev.get("ts")):
                of.log.info("[SMC] %s %s %s %s CHoCH | level %.8f close %.8f disp %.2fx "
                            "regime %s rejected %d/%d",
                            sym, frame, layer.split("_")[0].upper(), ev["type"].upper(),
                            ev["level"], ev["close"], ev.get("displacement", 0.0), res["regime"],
                            res["rejected_internal"], res["rejected_swing"])

    async def _refresh(self, sym) -> None:
        try:
            async with self._sem:
                session = self._get_session()
                for frame in STRUCT_FRAMES:
                    try:
                        await self._update(session, sym, frame)
                    except Exception as exc:
                        self._st(sym, frame)["next_due_ms"] = int(time.time() * 1000) + 60_000
                        of.log.debug("[SMC] %s %s fetch failed: %s", sym, frame, exc)
                    await asyncio.sleep(0.05)
        finally:
            self._busy[sym] = False

    def _evaluate(self, sym, st, now) -> None:
        now_ms = int(now * 1000)
        if not self._busy.get(sym, False):
            if any(now_ms >= self._st(sym, fr)["next_due_ms"] for fr in STRUCT_FRAMES):
                self._busy[sym] = True
                self._spawn(self._refresh(sym))
        super()._evaluate(sym, st, now)

    def _trend_allows(self, sym, rname, side, rule) -> Tuple[bool, str]:
        frame = rule.get("trend_frame")
        if not frame: return True, ""
        now_ms = int(time.time() * 1000)
        s = self._st(sym, frame)
        if now_ms >= s["next_due_ms"]: return False, f"{frame}_refresh_pending"
        res = s.get("res")
        if not res: return False, f"no_{frame}_structure"
        want = "bullish" if side == "BUY" else "bearish"
        if res.get("swing_trend") != want:
            return False, f"{side.lower()}_against_{frame}_swing_{res.get('swing_trend')}"
        if BLOCK_IN_RANGE and res.get("regime") == "RANGE":
            return False, f"{frame}_range"
        tf = rule.get("timing_frame") or frame
        ts_ = self._st(sym, tf)
        if now_ms >= ts_["next_due_ms"]: return False, f"{tf}_timing_pending"
        tres = ts_.get("res")
        if not tres: return False, f"no_{tf}_timing"
        if tres.get("internal_trend") != want:
            return False, f"{side.lower()}_timing_{tf}_{tres.get('internal_trend')}"
        ev = tres.get("internal_event")
        if TIMING_MAX_AGE_H > 0 and ev:
            if (time.time() - float(ev["ts"])) > TIMING_MAX_AGE_H * 3600:
                return False, f"{tf}_timing_stale"
        return True, ""

    def _fmt_ev(self, ev, frame, layer, now) -> str:
        age = (now - float(ev["ts"])) / 3600.0
        return (f"{frame} {layer} {ev['type'].capitalize()} CHoCH ({age:.1f}h ago, "
                f"level {ev['level']:g}, disp {ev.get('displacement', 0.0):.2f}x)")

    def _structure_lines(self, sym, side, now) -> List[str]:
        lines: List[str] = []
        for fr in CONTEXT_FRAMES:
            res = self._st(sym, fr).get("res")
            if not res: continue
            rej = int(res.get("rejected_internal", 0)) + int(res.get("rejected_swing", 0))
            lines.append(f"Structure ({fr.upper()}): swing {str(res.get('swing_trend')).capitalize()} | "
                         f"internal {str(res.get('internal_trend')).capitalize()} | "
                         f"Regime {res.get('regime')} | fake breaks rejected {rej}")
            if res.get("box_high") and res.get("box_low"):
                lines.append(f"Range box ({fr.upper()}): {res['box_low']:g} - {res['box_high']:g} "
                             f"| ATR {res.get('atr', 0.0):g}")
        hits = []
        want = "bullish" if side == "BUY" else "bearish"
        for fr in CONTEXT_FRAMES:
            res = self._st(sym, fr).get("res")
            if not res: continue
            for layer in ("internal_event", "swing_event"):
                ev = res.get(layer)
                if not ev: continue
                tag = "" if ev["type"] == want else "[opposite] "
                hits.append(tag + self._fmt_ev(ev, fr, layer.split("_")[0], now))
        lines.append("CHoCH context: " + ("; ".join(hits) if hits else "none"))
        for fr in CONTEXT_FRAMES:
            res = self._st(sym, fr).get("res")
            if res and res.get("divergence"):
                lines.append(f"CVD divergence ({fr.upper()}): {res['divergence']}")
        res = self._st(sym, "1w").get("res")
        if res and res.get("swing_trend"):
            lines.append(f"HTF context: 1w swing {res['swing_trend'].capitalize()}")
        return lines

    def _early_lines(self, sym, rname, side, now) -> List[str]:
        rule = of.CONFIG["orderflow_signals"]["rules"].get(rname, {})
        fr = rule.get("trend_frame", "1h")
        res = self._st(sym, fr).get("res") or {}
        tf = rule.get("timing_frame", fr)
        tres = self._st(sym, tf).get("res") or {}
        return [f"SMC: {fr} swing {res.get('swing_trend')} | {tf} internal "
                f"{tres.get('internal_trend')} | Regime {res.get('regime', 'n/a')}"]

    def _signal_context_lines(self, sym, rname, side, now) -> List[str]:
        lines: List[str] = []
        oi = self.oi.last.get(sym)
        if oi:
            lines.append(format_oi(oi))
        lines.extend(self._structure_lines(sym, side, now))
        return lines


def main() -> None:
    load_dotenv(); _ensure_mp_start_method(); of.setup_logging()
    of.log.info("[BOOT] SMC/ICT | internal_k=%.2f swing_k=%.2f eq_tol=%.2f disp=%s sig=%s "
                "block_range=%s | history(days)=%s | OI=raw | NO bar counting",
                INTERNAL_K, SWING_K, EQUAL_TOL_K, USE_DISPLACEMENT, REQUIRE_SIGNIFICANCE,
                BLOCK_IN_RANGE, STRUCT_HISTORY_DAYS)
    for rn, r in of.CONFIG["orderflow_signals"]["rules"].items():
        of.log.info("[RULE] %s legs=%s gate=%s timing=%s cooldown=%s fill=%s cvd=%s",
                    rn, r.get("legs"), r.get("trend_frame"), r.get("timing_frame"),
                    r.get("cooldown_min"), r.get("min_window_fill"), r.get("cvd_pct"))
    code = 0
    try: code = asyncio.run(ChochOrderflowEngine().run())
    except KeyboardInterrupt: of.log.info("[ENGINE] Interrupted (graceful stop)")
    sys.exit(code)


if __name__ == "__main__":
    main()
