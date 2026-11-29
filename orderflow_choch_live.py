#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Spot + CHoCH + REAL futures order-flow. Compact alerts, 24/7, no estimates."""
from __future__ import annotations
import asyncio, json, os, sys, time
from typing import Any
import aiohttp, websockets
from dotenv import load_dotenv
import orderflow_paper as of
import choch_live as cl

load_dotenv()

FUT_WS = os.getenv("OKX_WS", "wss://ws.okx.com:8443/ws/v5/public").strip()
FUT_REST = os.getenv("OKX_REST", "https://www.okx.com/api/v5").rstrip("/")
FUT_ENABLED = os.getenv("FUT_ENABLED", "1") == "1"
FUT_PAIR_ONLY = os.getenv("FUT_PAIR_ONLY", "1") == "1"
FUT_DEPTH_LEVELS = int(os.getenv("FUT_DEPTH_LEVELS", "5"))
FUT_BATCH = int(os.getenv("FUT_BATCH", "20"))
FUT_STATE_FILE = os.getenv("FUT_STATE_FILE", "futures_state.json")
FUT_STALE_SEC = float(os.getenv("FUT_STALE_SEC", "45"))
OI_POLL_SEC = float(os.getenv("OI_POLL_SEC", "90"))


class FuturesContextPoller:
    """Real OI + funding. Change % always carries the TRUE measured span."""

    def __init__(self, engine: Any) -> None:
        self.e = engine
        self.last: dict[str, dict[str, Any]] = {}
        self._hist: dict[str, list[tuple[float, float]]] = {}
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()

    async def _loop(self) -> None:
        while not self.e.stop.is_set():
            try:
                await self._poll()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                of.log.warning("[OI] poll error: %s", exc)
            if await self.e._sleep_or_stop(OI_POLL_SEC):
                return

    async def _poll(self) -> None:
        s = self.e._http_session()
        for sym in list(self.e.states):
            if self.e.stop.is_set():
                return
            inst = f"{sym[:-4]}-USDT-SWAP"
            try:
                d = await of.get_json(s, f"{FUT_REST}/public/open-interest?instId={inst}", 2)
                if str(d.get("code", "0")) != "0":
                    continue
                oi = float(d["data"][0]["oi"])
            except Exception as exc:
                of.log.warning("[OI] %s failed: %s", sym, exc)
                continue
            funding = None
            try:
                fr = await of.get_json(s, f"{FUT_REST}/public/funding-rate?instId={inst}", 2)
                if str(fr.get("code", "0")) == "0":
                    funding = float(fr["data"][0]["fundingRate"]) * 100.0
            except Exception:
                funding = None
            now = time.time()
            h = self._hist.setdefault(sym, [])
            h.append((now, oi))
            del h[:-200]
            self.last[sym] = {"oi": oi, "chg": self._chg(sym, 3600), "funding": funding}
            await asyncio.sleep(0.06)

    def _chg(self, sym: str, secs: float) -> tuple[float, float] | None:
        h = self._hist.get(sym, [])
        if len(h) < 2:
            return None
        now_ts, now_oi = h[-1]
        target = now_ts - secs
        ref = h[0]
        for ts, oi in reversed(h):
            if ts <= target:
                ref = (ts, oi)
                break
        if ref[1] <= 0:
            return None
        return (now_oi - ref[1]) / ref[1] * 100.0, now_ts - ref[0]


class CombinedEngine(cl.ChochOrderflowEngine):
    def __init__(self) -> None:
        super().__init__()
        self.fut: dict[str, of.FlowState] = {}
        self._meta: dict[str, float] = {}
        self._i2s: dict[str, str] = {}
        self._books: dict[str, dict[str, dict[float, float]]] = {}
        self._fut_task: asyncio.Task | None = None
        self.fut_connected = False
        self.fut_last_msg = 0.0
        self.oi = FuturesContextPoller(self)
        self._sub_ok = 0
        self._sub_err = 0

    # ---------- universe ----------
    async def _load_meta(self, s: aiohttp.ClientSession) -> None:
        if self._meta:
            return
        try:
            data = await of.get_json(s, f"{FUT_REST}/public/instruments?instType=SWAP", 3)
        except Exception as exc:
            of.log.warning("[FUT] instruments fetch failed: %s", exc)
            return
        if str(data.get("code", "0")) != "0":
            of.log.warning("[FUT] instruments API error: %s", data.get("msg"))
            return
        kept = 0
        for x in data.get("data", []):
            inst = str(x.get("instId", ""))
            if not inst.endswith("-USDT-SWAP"):
                continue
            sc = str(x.get("settleCcy", "") or "")
            if sc and sc != "USDT":
                continue
            state = str(x.get("state", "") or "").lower()
            if state and state != "live":
                continue
            try:
                ct = float(x.get("ctVal", "0") or 0)
            except Exception:
                ct = 0.0
            if ct <= 0:
                continue
            self._meta[inst] = ct
            kept += 1
        of.log.info("[FUT] instruments usable=%d", kept)

    async def _allowed_bases(self, s: aiohttp.ClientSession) -> set[str] | None:
        if not (FUT_ENABLED and FUT_PAIR_ONLY):
            return None
        await self._load_meta(s)
        if not self._meta:
            of.log.warning("[FUT] universe unavailable; keeping all spot symbols")
            return None
        bases = {i.split("-")[0].upper() for i in self._meta}
        of.log.info("[FUT] pair-universe: %d coins on both venues", len(bases))
        return bases

    def _build_fut(self) -> None:
        if self.fut:
            return
        tfs = self.cfg["orderflow_signals"]["timeframes"]
        for sym in self.states:
            inst = f"{sym[:-4]}-USDT-SWAP"
            ct = self._meta.get(inst)
            if ct is None:
                continue
            self.fut[sym] = of.FlowState(sym, tfs, self.cfg, FUT_DEPTH_LEVELS, 0.0, ct)
            self._i2s[inst] = sym
            self._books[inst] = {"bids": {}, "asks": {}}
        of.log.info("[FUT] states ready %d/%d", len(self.fut), len(self.states))
        self._load_fut()

    def _save_fut(self) -> None:
        try:
            data = {"saved_at": time.time(), "states": {s: f.to_dict() for s, f in self.fut.items()}}
            tmp = FUT_STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f)
            os.replace(tmp, FUT_STATE_FILE)
        except Exception as exc:
            of.log.warning("[FUT] save failed: %s", exc)

    def _load_fut(self) -> None:
        if not os.path.exists(FUT_STATE_FILE):
            return
        try:
            with open(FUT_STATE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            age = time.time() - float(d.get("saved_at", 0))
            if age > 6 * 3600:
                of.log.info("[FUT] saved windows too old; fresh")
                return
            n = 0
            for s, sd in d.get("states", {}).items():
                if s in self.fut:
                    self.fut[s].load_dict(sd)
                    self.fut[s].evict(time.time())
                    n += 1
            of.log.info("[FUT] restored %d warm futures windows (age %.1fmin)", n, age / 60)
        except Exception as exc:
            of.log.warning("[FUT] load failed: %s", exc)

    def _save_windows(self) -> None:
        super()._save_windows()
        self._save_fut()

    async def _start_extra(self) -> None:
        await super()._start_extra()
        if FUT_ENABLED:
            await self.oi.start()
            self._fut_task = asyncio.create_task(self._fut_loop())

    async def _stop_extra(self) -> None:
        await self.oi.stop()
        if self._fut_task:
            self._fut_task.cancel()
        await super()._stop_extra()

    # ---------- futures feed ----------
    async def _fut_loop(self) -> None:
        fails = 0
        while not self.stop.is_set():
            try:
                while not self.states and not self.stop.is_set():
                    await asyncio.sleep(1.0)
                await self._load_meta(self._http_session())
                self._build_fut()
                insts = list(self._i2s)
                if not insts:
                    of.log.warning("[FUT] no instruments mapped")
                    if await self._sleep_or_stop(30):
                        return
                    continue
                of.log.info("[FUT] connecting %d instruments", len(insts))
                async with websockets.connect(FUT_WS, ping_interval=None, max_size=None,
                                              close_timeout=5, open_timeout=20) as ws:
                    self.fut_connected = True
                    fails = 0
                    ping = asyncio.create_task(self._ping(ws))
                    resub = asyncio.create_task(self._resubscribe(ws))
                    try:
                        args = [{"channel": "trades", "instId": i} for i in insts]
                        args += [{"channel": "books5", "instId": i} for i in insts]
                        for k in range(0, len(args), FUT_BATCH):
                            await ws.send(json.dumps({"op": "subscribe", "args": args[k:k + FUT_BATCH]}))
                            await asyncio.sleep(1.0)
                        of.log.info("[FUT] subscribe sent for %d instruments (%d channels)",
                                    len(insts), len(args))
                        async for raw in ws:
                            if self.stop.is_set():
                                break
                            try:
                                self._fut_handle(raw)
                            except Exception as exc:
                                of.log.warning("[FUT] handle error: %s", exc)
                    finally:
                        for t in (ping, resub):
                            t.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fails += 1
                of.log.warning("[FUT] feed error #%d: %s: %s", fails, type(exc).__name__, exc)
            self.fut_connected = False
            if await self._sleep_or_stop(min(2.0 ** (fails - 1), 30.0)):
                return

    async def _ping(self, ws) -> None:
        while True:
            await asyncio.sleep(20)
            try:
                await ws.send("ping")
            except Exception:
                return

    async def _resubscribe(self, ws) -> None:
        await asyncio.sleep(90)
        while not self.stop.is_set():
            dead = [i for i, s in self._i2s.items() if self.fut[s].trade_msgs == 0]
            if dead:
                of.log.warning("[FUT] %d instruments silent, re-subscribing", len(dead))
                args = [{"channel": "trades", "instId": i} for i in dead]
                args += [{"channel": "books5", "instId": i} for i in dead]
                for k in range(0, len(args), FUT_BATCH):
                    try:
                        await ws.send(json.dumps({"op": "subscribe", "args": args[k:k + FUT_BATCH]}))
                    except Exception:
                        return
                    await asyncio.sleep(1.0)
            live = sum(1 for f in self.fut.values() if f.trade_msgs > 0)
            of.log.info("[FUT] REAL trades on %d/%d symbols | sub_ok=%d sub_err=%d",
                        live, len(self.fut), self._sub_ok, self._sub_err)
            if await self._sleep_or_stop(120):
                return

    def _fut_handle(self, raw: str | bytes) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if not isinstance(msg, dict):
            return
        ev = msg.get("event")
        if ev:
            if ev == "error":
                self._sub_err += 1
                of.log.warning("[FUT] subscribe ERROR code=%s msg=%s arg=%s",
                               msg.get("code"), msg.get("msg"), msg.get("arg"))
            elif ev == "subscribe":
                self._sub_ok += 1
            return
        self.fut_last_msg = time.time()
        arg = msg.get("arg", {})
        ch = str(arg.get("channel", ""))
        inst = str(arg.get("instId", ""))
        sym = self._i2s.get(inst)
        fs = self.fut.get(sym) if sym else None
        if fs is None:
            return
        now = time.time()
        if ch == "trades":
            for d in msg.get("data", []):
                try:
                    ex = float(d.get("ts") or 0)
                    ts = ex / 1000.0 if 1_500_000_000_000 < ex < (now + 120) * 1000 else now
                    fs.add_quote_trade(float(d["px"]), float(d["sz"]),
                                       str(d.get("side", "buy")).lower() == "buy", ts, ex)
                except Exception:
                    continue
        elif ch.startswith("books"):
            book = self._books.get(inst)
            data = msg.get("data")
            if book is None or not data:
                return
            d = data[0]
            if str(msg.get("action", "snapshot")).lower() == "snapshot":
                book["bids"], book["asks"] = {}, {}
            for key in ("bids", "asks"):
                for row in d.get(key, []) or []:
                    if len(row) < 2:
                        continue
                    try:
                        p, s = float(row[0]), float(row[1])
                    except Exception:
                        continue
                    if s == 0:
                        book[key].pop(p, None)
                    else:
                        book[key][p] = s
            tb = sorted(book["bids"].items(), key=lambda kv: -kv[0])[:FUT_DEPTH_LEVELS]
            ta = sorted(book["asks"].items(), key=lambda kv: kv[0])[:FUT_DEPTH_LEVELS]
            if tb and ta:
                fs.update_depth([[p, s] for p, s in tb], [[p, s] for p, s in ta], now)

    # ---------- alert content ----------
    def _context_lines(self, sym: str, rname: str, side: str, now: float) -> list[str]:
        out = super()._context_lines(sym, rname, side, now)
        oi = self.oi.last.get(sym)
        if oi:
            chg = oi.get("chg")
            ctxt = f"{chg[0]:+.2f}%/{of.dur(chg[1])}" if chg else "n/a"
            f = oi.get("funding")
            ftxt = f"{f:+.4f}%" if f is not None else "n/a"
            out.append(f"OI {oi['oi']:,.0f}ct d{ctxt} | fund {ftxt}")
        return out

    def _extra_alerts(self, sym: str, rname: str, side: str, now: float):
        if not FUT_ENABLED:
            return []
        fs = self.fut.get(sym)
        if fs is None:
            return [("FUT", [f"{sym} {side} {rname}", "No futures instrument mapped"])]
        legs = list(self.cfg["orderflow_signals"]["rules"][rname]["legs"])
        ws = [fs.windows[l] for l in legs if l in fs.windows]
        legs = [l for l in legs if l in fs.windows]
        lines = [f"{sym} {side} {rname} PERP px {fs.last_price:.8g}"]
        lines += self._flow_lines(fs, legs, ws, now)
        lines.append(f"15m CVD{fs.short.cvd:+.1f}% net{of.money(fs.short.delta)}")
        lines.append(f"OBI {fs.obi_now:+.3f} | spr {fs.spread_bps:.1f}bp | "
                     f"depth {FUT_DEPTH_LEVELS}lv")
        if ws:
            w0 = ws[0]
            lines.append(f"Bands {legs[0]} <1k{of.money(w0.bn[0])} 1-10k{of.money(w0.bn[1])} "
                         f"10-100k{of.money(w0.bn[2])} 100k+{of.money(w0.bn[3])}")
            lines.append(f"Max trade {legs[0]}: buy${w0.mx[0]:,.0f} sell${w0.mx[1]:,.0f}")
        ta = now - fs.last_trade_ts if fs.last_trade_ts else -1
        ba = now - fs.last_book_ts if fs.last_book_ts else -1
        lines.append(f"Feed tr{fs.trade_msgs}({ta:.1f}s) bk{fs.book_msgs}({ba:.1f}s) "
                     f"lag{fs.lat_ms:.0f}ms")
        return [("FUT", lines)]

    def _session_extra(self, now: float) -> list[str]:
        if not FUT_ENABLED or not self.fut:
            return []
        live = sum(1 for f in self.fut.values() if f.trade_msgs > 0)
        top = sorted(self.fut.items(), key=lambda kv: abs(kv[1].short.cvd), reverse=True)[:2]
        out = [f"FUT live {live}/{len(self.fut)} | conn {'UP' if self.fut_connected else 'DOWN'}"]
        for s, f in top:
            out.append(f"F {s} 15m{f.short.cvd:+.1f}% OBI{f.obi_now:+.3f}")
        return out

    def _heartbeat(self, now: float) -> None:
        before = self._last_hb
        super()._heartbeat(now)
        if self._last_hb != before and FUT_ENABLED:
            live = sum(1 for f in self.fut.values() if f.trade_msgs > 0)
            of.log.info("[FUT] heartbeat live=%d/%d connected=%s", live, len(self.fut), self.fut_connected)


def main() -> None:
    of.setup_logging()
    of.log.info("[BOOT] combined v3-real | rules=%s | FUT=%s PAIR_ONLY=%s | rest=off wipes=off",
                ",".join(of.CONFIG["orderflow_signals"]["rules"]), FUT_ENABLED, FUT_PAIR_ONLY)
    of.log.info("[SRC] futures REST=%s WS=%s (trades + books%d)", FUT_REST, FUT_WS, FUT_DEPTH_LEVELS)
    for rn, r in of.CONFIG["orderflow_signals"]["rules"].items():
        of.log.info("[RULE] %s legs=%s gate=%s cov=%s cvd=%s", rn, r["legs"],
                    r["trend_frame"], r["min_coverage"], r["cvd_pct"])
    code = 0
    try:
        code = asyncio.run(CombinedEngine().run())
    except KeyboardInterrupt:
        of.log.info("[ENGINE] interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
