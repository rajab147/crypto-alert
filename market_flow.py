#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MARKET FLOW scanner: 16 majors ONLY. REAL taker flow, NO market structure.
Spot bootstrapped from exchange 1m klines (taker buy quote volume) => instant full data.
Perp = live OKX trades (coverage shown honestly). Alerts <=540 chars, end marker '·'."""
from __future__ import annotations
import asyncio, json, os, signal, sys, time
from collections import deque
from typing import Any
import aiohttp, websockets
from dotenv import load_dotenv
import orderflow_paper as of

load_dotenv()

MAJORS = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX",
          "LINK", "TON", "TRX", "DOT", "LTC", "SUI", "NEAR", "APT"]
MAP_MIN = float(os.getenv("MF_MAP_MIN", "30"))
HB_MIN = float(os.getenv("MF_HB_MIN", "60"))
FLIP_MIN_USD = float(os.getenv("MF_FLIP_MIN", "3000000"))
FLIP_COOLDOWN = float(os.getenv("MF_FLIP_COOLDOWN", "600"))
OI_POLL = float(os.getenv("MF_OI_POLL", "90"))
STATE = os.getenv("MF_STATE_FILE", "market_flow_state.json")
FUT_WS = os.getenv("OKX_WS", "wss://ws.okx.com:8443/ws/v5/public").strip()
FUT_REST = os.getenv("OKX_REST", "https://www.okx.com/api/v5").rstrip("/")
WINDOWS = {"15m": 900, "1h": 3600, "4h": 14400}
BUCKET = 10.0


class MFW:
    """Real taker buy/sell USD in time buckets. No estimates."""
    __slots__ = ("sec", "b", "buy", "sell", "first")

    def __init__(self, sec: float) -> None:
        self.sec = float(sec)
        self.reset()

    def reset(self) -> None:
        self.b: deque[list[float]] = deque()
        self.buy = self.sell = 0.0
        self.first = 0.0

    def add(self, buy: float, sell: float, ts: float, px: float = 0.0) -> None:
        bid = int(ts // BUCKET)
        if not self.b or self.b[-1][0] != bid:
            self.b.append([bid, 0.0, 0.0, 0.0])
        c = self.b[-1]
        c[1] += buy
        c[2] += sell
        if c[3] == 0.0 and px > 0:
            c[3] = px
        self.buy += buy
        self.sell += sell
        if self.first == 0.0 and px > 0:
            self.first = px
        self.evict(ts)

    def evict(self, now: float) -> None:
        lim = now - self.sec
        while self.b and (self.b[0][0] + 1) * BUCKET <= lim:
            c = self.b.popleft()
            self.buy -= c[1]
            self.sell -= c[2]
        if not self.b:
            self.first = 0.0

    @property
    def net(self) -> float:
        return self.buy - self.sell

    @property
    def vol(self) -> float:
        return self.buy + self.sell

    @property
    def cvd(self) -> float:
        return self.net / self.vol * 100.0 if self.vol > 0 else 0.0

    def move(self, last: float) -> float:
        return (last - self.first) / self.first * 100.0 if self.first > 0 and last > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"b": list(self.b), "f": self.first}

    def load(self, d: dict[str, Any]) -> None:
        self.reset()
        self.b = deque([list(x) for x in d.get("b", [])])
        self.first = float(d.get("f", 0.0))
        for c in self.b:
            self.buy += c[1]
            self.sell += c[2]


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
        self.oi: float | None = None
        self.oi_chg: tuple[float, float] | None = None
        self.fund: float | None = None


class MarketFlowEngine:
    def __init__(self) -> None:
        self.coins = {b: Coin(b) for b in MAJORS}
        self.stop = asyncio.Event()
        self.alerter = of.NtfyAlerter(of.CONFIG)
        self._bg: set[asyncio.Task] = set()
        self._http: aiohttp.ClientSession | None = None
        self.s_conn = False
        self.p_conn = False
        self.s_msgs = 0
        self.p_msgs = 0
        self.s_last = 0.0
        self.p_last = 0.0
        self._last_map = 0.0
        self._last_hb = 0.0
        self._last_flip = 0.0
        self._sign = 0
        self._hist: dict[str, list[tuple[float, float]]] = {}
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

    def _pack(self, lines: list[str], limit: int = 538) -> list[str]:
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

    def _emit(self, title: str, lines: list[str], tags: str = "bell", prio: str = "default") -> None:
        parts = self._pack([of.clean_alert_text(x) for x in lines])
        n = len(parts)
        for i, p in enumerate(parts, 1):
            t = title if n == 1 else f"{title} {i}/{n}"
            body = p + "\n·"
            flat = body.replace("\n", " | ")
            for j in range(0, len(flat), 700):
                of.log.info("[MF] %s %s", t, flat[j:j + 700])
            self._spawn(self.alerter.send(t, body, prio, tags))

    # ---------- instant bootstrap: exchange-computed taker volume ----------
    async def _bootstrap(self) -> None:
        s = self._sess()
        now = time.time()
        for b, c in self.coins.items():
            try:
                url = f"{of.REST_BASE}/api/v3/klines?symbol={c.sym}&interval=1m&limit=240"
                rows = await of.get_json(s, url, 3)
            except Exception as exc:
                of.log.warning("[MF] bootstrap %s failed: %s", b, exc)
                continue
            if not isinstance(rows, list) or not rows:
                continue
            for r in rows:
                ts = (int(r[0]) + 60000) / 1000.0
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
            of.log.info("[MF] bootstrap %s spot 4h vol $%.0f net %s",
                        b, c.spot["4h"].vol, of.money(c.spot["4h"].net))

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
            except Exception as exc:
                of.log.warning("[MF] spot WS: %s: %s", type(exc).__name__, exc)
            self.s_conn = False
            if self.stop.is_set():
                break
            fails += 1
            if await self._sleep(min(2.0 ** (fails - 1), 30.0)):
                break

    # ---------- perp feed ----------
    async def _meta(self) -> None:
        try:
            d = await of.get_json(self._sess(), f"{FUT_REST}/public/instruments?instType=SWAP", 3)
        except Exception as exc:
            of.log.warning("[MF] instruments: %s", exc)
            return
        for x in d.get("data", []):
            i = str(x.get("instId", ""))
            b = i.split("-")[0]
            if b in self.coins and i.endswith("-USDT-SWAP"):
                try:
                    self.coins[b].ct = float(x.get("ctVal", "0") or 0) or 0.0
                except Exception:
                    pass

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
                self.p_msgs += 1
            except Exception:
                continue

    async def _perp_loop(self) -> None:
        fails = 0
        while not self.stop.is_set():
            try:
                if not any(c.ct > 0 for c in self.coins.values()):
                    await self._meta()
                insts = [c.inst for c in self.coins.values() if c.ct > 0]
                if not insts:
                    if await self._sleep(30):
                        break
                    continue
                async with websockets.connect(FUT_WS, ping_interval=None, max_size=None,
                                              close_timeout=5, open_timeout=20) as ws:
                    self.p_conn = True
                    fails = 0
                    ping = asyncio.create_task(self._ping(ws))
                    try:
                        await ws.send(json.dumps({"op": "subscribe", "args": [
                            {"channel": "trades", "instId": i} for i in insts]}))
                        of.log.info("[MF] perp subscribe %d instruments", len(insts))
                        async for raw in ws:
                            if self.stop.is_set():
                                break
                            self._ph(raw)
                    finally:
                        ping.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fails += 1
                of.log.warning("[MF] perp WS #%d: %s: %s", fails, type(exc).__name__, exc)
            self.p_conn = False
            if self.stop.is_set():
                break
            if await self._sleep(min(2.0 ** (fails - 1), 30.0)):
                break

    # ---------- real OI + funding ----------
    def _chg(self, b: str, secs: float) -> tuple[float, float] | None:
        h = self._hist.get(b, [])
        if len(h) < 2:
            return None
        now_ts, now_oi = h[-1]
        ref = h[0]
        for ts, oi in reversed(h):
            if ts <= now_ts - secs:
                ref = (ts, oi)
                break
        if ref[1] <= 0:
            return None
        return (now_oi - ref[1]) / ref[1] * 100.0, now_ts - ref[0]

    async def _oi_loop(self) -> None:
        while not self.stop.is_set():
            for b, c in self.coins.items():
                if self.stop.is_set():
                    return
                try:
                    d = await of.get_json(self._sess(),
                                          f"{FUT_REST}/public/open-interest?instId={c.inst}", 2)
                    if str(d.get("code", "0")) == "0":
                        oi = float(d["data"][0]["oi"])
                        now = time.time()
                        h = self._hist.setdefault(b, [])
                        h.append((now, oi))
                        del h[:-120]
                        c.oi = oi
                        c.oi_chg = self._chg(b, 3600)
                except Exception as exc:
                    of.log.warning("[MF] OI %s: %s", b, exc)
                try:
                    fr = await of.get_json(self._sess(),
                                           f"{FUT_REST}/public/funding-rate?instId={c.inst}", 2)
                    if str(fr.get("code", "0")) == "0":
                        c.fund = float(fr["data"][0]["fundingRate"]) * 100.0
                except Exception:
                    pass
                await asyncio.sleep(0.06)
            if await self._sleep(OI_POLL):
                return

    # ---------- aggregation + alerts ----------
    def _agg(self, venue: str):
        nets = {b: (c.spot if venue == "spot" else c.perp)["15m"].net
                for b, c in self.coins.items()}
        tot = sum(nets.values())
        breadth = sum(1 for v in nets.values() if v > 0)
        gross = sum(abs(v) for v in nets.values()) or 1.0
        share = abs(nets.get("BTC", 0.0)) / gross * 100.0
        return nets, tot, breadth, share

    def _map_lines(self, venue: str) -> list[str]:
        nets, tot, br, share = self._agg(venue)
        lines = [f"MARKET FLOW 15m ({venue})",
                 f"Net {of.money(tot)} | {br}/16 buy-side | BTC share {share:.0f}%"]
        top = sorted(nets.items(), key=lambda kv: -abs(kv[1]))[:4]
        for b, v in top:
            c = self.coins[b]
            w = (c.spot if venue == "spot" else c.perp)["15m"]
            px = c.px if venue == "spot" else c.ppx
            extra = ""
            if venue == "perp" and c.oi_chg:
                extra = f" OI{c.oi_chg[0]:+.1f}%/{of.dur(c.oi_chg[1])}"
            lines.append(f"{b} {of.money(v)} px{w.move(px):+.2f}%{extra}")
        n1 = sum((c.spot if venue == "spot" else c.perp)["1h"].net for c in self.coins.values())
        n4 = sum((c.spot if venue == "spot" else c.perp)["4h"].net for c in self.coins.values())
        lines.append(f"1h {of.money(n1)} | 4h {of.money(n4)}")
        if venue == "perp":
            live = sum(1 for c in self.coins.values() if c.p_n > 0)
            lines.append(f"perp live {live}/16")
        lines.append(f"UTC {of.hhmm(time.time())}")
        return lines

    def _check_flip(self) -> None:
        now = time.time()
        nets, tot, br, share = self._agg("spot")
        sign = 1 if tot > 0 else -1 if tot < 0 else 0
        if sign == 0:
            return
        if (self._sign and sign != self._sign and abs(tot) >= FLIP_MIN_USD
                and now - self._last_flip > FLIP_COOLDOWN):
            self._last_flip = now
            top = sorted(nets.items(), key=lambda kv: -abs(kv[1]))[:3]
            side = "BUY" if sign > 0 else "SELL"
            lines = [f"FLOW FLIP 15m -> {side} side",
                     f"Net {of.money(tot)} | breadth {br}/16",
                     " | ".join(f"{b} {of.money(v)}" for b, v in top),
                     f"UTC {of.hhmm(now)}"]
            self._emit(f"FLOW FLIP {side}", lines, "rotating_light", "high")
        self._sign = sign

    async def _loop(self) -> None:
        while not await self._sleep(20):
            now = time.time()
            self._check_flip()
            if now - self._last_map >= MAP_MIN * 60:
                self._last_map = now
                self._emit("MARKET FLOW spot", self._map_lines("spot"),
                           "chart_with_upwards_trend", "default")
                self._emit("MARKET FLOW perp", self._map_lines("perp"),
                           "chart_with_upwards_trend", "default")
            if now - self._last_hb >= HB_MIN * 60:
                self._last_hb = now
                self._emit("MF heartbeat", [
                    f"UTC {of.hhmm(now)} | up {(now - self.start) / 3600:.1f}h",
                    f"spot {'UP' if self.s_conn else 'DOWN'} {self.s_msgs} msgs | "
                    f"perp {'UP' if self.p_conn else 'DOWN'} {self.p_msgs} msgs",
                    f"last spot {now - self.s_last:.0f}s | last perp {now - self.p_last:.0f}s"],
                    "heartbeat", "low")

    # ---------- persistence ----------
    def _save(self) -> None:
        try:
            d = {"saved_at": time.time(),
                 "perp": {b: {k: w.to_dict() for k, w in c.perp.items()}
                          for b, c in self.coins.items()},
                 "px": {b: c.ppx for b, c in self.coins.items()}}
            tmp = STATE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f)
            os.replace(tmp, STATE)
        except Exception as exc:
            of.log.warning("[MF] save: %s", exc)

    def _load(self) -> None:
        if not os.path.exists(STATE):
            return
        try:
            with open(STATE, "r", encoding="utf-8") as f:
                d = json.load(f)
            if time.time() - float(d.get("saved_at", 0)) > 6 * 3600:
                return
            for b, pd in d.get("perp", {}).items():
                c = self.coins.get(b)
                if not c:
                    continue
                for k, wd in pd.items():
                    if k in c.perp:
                        c.perp[k].load(wd)
                        c.perp[k].evict(time.time())
                c.ppx = float(d.get("px", {}).get(b, 0.0))
            of.log.info("[MF] restored perp windows")
        except Exception as exc:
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
                pass
        await self.alerter.start()
        await asyncio.to_thread(self._load)
        await self._bootstrap()
        await self._meta()
        of.log.info("[MF] START majors=%d map=%dmin flip>=$%.0f | NO structure",
                    len(MAJORS), MAP_MIN, FLIP_MIN_USD)
        self._emit("MF online", [
            f"Majors {len(MAJORS)}: {','.join(MAJORS)}",
            f"Map every {MAP_MIN:.0f}min | flip >= ${FLIP_MIN_USD / 1e6:.0f}M",
            "Spot bootstrapped from klines | perp live cov shown",
            f"UTC {of.hhmm(time.time())}"], "white_check_mark", "default")
        tasks = [asyncio.create_task(c) for c in (
            self._spot_loop(), self._perp_loop(), self._oi_loop(),
            self._loop(), self._save_loop())]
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
