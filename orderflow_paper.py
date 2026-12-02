#!/usr/bin/env python3
"""Spot order-flow base engine. Rules EXACTLY as user's file.
Includes ALL module-level helpers (get_json/clean_alert_text/chunk_lines/money/dur/hhmm)
so EVERY consumer (SMC engines + market_flow) works against this one base."""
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

CONFIG: dict[str, Any] = {
    "max_symbols": 100,
    "min_quote_volume_24h": 10_000_000,
    "min_trades_24h": 10_000,
    "max_price_change_24h_pct": 30.0,
    "spread_max_bps": 40.0,
    "eval_interval_sec": 2,
    "warmup_seconds": 5,
    "bucket_seconds": 5,
    "long_bucket_seconds": 30,
    "long_bucket_from_sec": 14400,
    "min_window_fill": 0.50,
    "short_window_seconds": 900,
    "fast_window_seconds": 300,
    "diag_interval_min": 30,
    "footprint_keep_candles": 20,
    "footprint_row_bps": 3.0,
    "footprint_zone_rows": 5,
    "footprint_imbalance_ratio": 2.5,
    "footprint_imbalance_min_frac": 0.004,
    "footprint_min_stacked": 1,
    "footprint_absorb_min_frac": 0.10,
    "max_alerts_per_day": 300,
    "max_alerts_per_symbol_day": 8,
    "symbol_cooldown_min": 30,
    "symbol_dup_sec": 60,
    "block_duplicate_legs": True,
    "whale_mult": 20.0,
    "retail_mult": 2.0,
    "exclude_commodities": True,
    "exclude_equities": True,
    "exclude_non_ascii": True,
    "exclude_extra_bases": [],
    "allowed_bases": None,
    "alert_tz_offset_hours": 5.0,
    "alert_tz_label": "PKT",
    "alert_max_bytes": int(os.getenv("ALERT_MAX_BYTES", "2800")),
    "alert_split": os.getenv("ALERT_SPLIT", "1") == "1",
    "rest_schedule": {
        "enabled": False,
        "peak_hours_utc": [[7, 8], [12, 16]],
        "slow_work_min": 50, "slow_rest_min": 10,
        "off_session_rest": False, "notify_off_session": False,
    },
    "depth_levels": 20,
    "depth_update_ms": 100,
    "stale_seconds": 30,
    "ws_recv_timeout_sec": 30,
    "reconnect_wipe_after_sec": 120,
    "reconnect_backoff_max_sec": 60,
    "reconnect_fail_alert_after": 3,
    "state_save_interval_sec": 60,
    "http_timeout_sec": 60,
    "http_retries": 3,
    "ntfy_timeout_sec": 15,
    "ntfy_min_gap_sec": 1.1,
    "sessions": {"enabled": True, "alert_on_change": True,
                 "definitions": {"Asia": [0, 8], "London": [7, 16], "New York": [12, 21]}},
    "orderflow_signals": {
        "enabled": True,
        "require_footprint": False,
        "min_volume_usdt": 30_000,
        "min_trades": 50,
        "timeframes": {"30m": {"seconds": 1800}, "1h": {"seconds": 3600}, "4h": {"seconds": 14400}},
        "rules": {
            "30m+1h": {
                "enabled": True, "legs": ["30m", "1h"], "trend_frame": "4h",
                "cooldown_min": 45, "min_window_fill": 0.85,
                "cvd_pct": {"30m": 4.0, "1h": 3.0}, "short_cvd_pct": 3.0,
                "obi": 0.03, "obi_source": "short", "edge_trigger": True,
                "rearm_frac": 0.50, "freshness_min": 0.0,
                "max_move_pct": {"30m": 2.5, "1h": 4.0}, "max_vwap_dist_pct": 1.5,
            },
            "1h_daily": {
                "enabled": True, "legs": ["1h"], "trend_frame": "1d",
                "cooldown_min": 60, "min_window_fill": 0.50,
                "cvd_pct": {"1h": 2.5}, "short_cvd_pct": 2.0,
                "obi": 0.02, "obi_source": "short", "edge_trigger": False,
                "rearm_frac": 0.50, "freshness_min": 0.0,
                "max_move_pct": {}, "max_vwap_dist_pct": 1e9,
            },
            "4h": {
                "enabled": True, "legs": ["4h"], "trend_frame": "1d",
                "cooldown_min": 180, "min_window_fill": 0.50,
                "cvd_pct": {"4h": 8.0}, "short_cvd_pct": 4.0,
                "obi": 0.05, "obi_source": "4h", "edge_trigger": False,
                "rearm_frac": 0.50, "freshness_min": 0.0,
                "max_move_pct": {}, "max_vwap_dist_pct": 1e9,
            },
        },
    },
    "health": {"silent_limit_sec": 120, "check_interval_sec": 60, "alert_on_silent": True},
}

REST_BASE = os.getenv("BINANCE_REST_BASE", "https://data-api.binance.vision").rstrip("/")
TICKER_URL = REST_BASE + "/api/v3/ticker/24hr"
INFO_URL = REST_BASE + "/api/v3/exchangeInfo"
WS_BASE = os.getenv("BINANCE_WS_BASE", "wss://data-stream.binance.vision/stream")
STATE_FILE = os.getenv("ORDERFLOW_STATE_FILE", "alerts_state.json")
WINDOWS_FILE = os.getenv("ORDERFLOW_WINDOWS_FILE", "windows_state.json")
LOG_FILE = os.getenv("ORDERFLOW_LOG_FILE", "orderflow.log")

STABLE_BASES = {"USDC","BUSD","TUSD","FDUSD","DAI","EUR","GBP","AEUR","EURI","USDP","USDE","USDS","USDG","USD1","PYUSD","RLUSD","RWUSD","BFUSD","XUSD","U","TRY","BIDR","UST","USTC","USDD","FRAX","LUSD","GUSD","USDB","CRVUSD","GHO","USDJ"}
COMMODITY_BASES = {"PAXG","XAUT","XAU","XAG","SLV","GLD","IAU","XPT","XPD","PLAT","PALL","USO","WTI","BRENT","NATGAS","CORN","WHEAT","SOYB","COFFEE","SUGAR","COTTON","COPPER","ALUM","NICKEL","ZINC"}
EQUITY_STEMS = {"NVDA","TQQQ","SQQQ","QQQ","MSTR","GOOGL","GOOG","SOXL","SOXS","CRCL","INTC","SPCX","SNDK","SNXX","SKHY","AAPL","MSFT","TSLA","AMZN","META","NFLX","AMD","COIN","HOOD","PLTR","SPY","IWM","DIA","VOO","SPXL","UPRO","TLT","HYG","LQD","ARKK","IBIT","FBTC","GBTC","ETHE","BITX","MUB","MU","UNH","JNJ","WMT","JPM","BAC","XOM","CVX","PFE","KO","DIS","BA","GE","ORCL","CRM","ADBE","PYPL","SHOP","UBER","LYFT","ABNB","DASH","RBLX","DKNG","SOFI","AFRM","UPST","BRK","V","MA"}
LEVERAGED_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR")

log = logging.getLogger("orderflow")
_EXCH_RE = re.compile(r"\b(binance|okx|okex|bybit|bitget|kucoin)\b", re.IGNORECASE)
_INST_RE = re.compile(r"\b([A-Z0-9]{2,20})-(USDT|USDC)-?(SWAP|PERP)?\b")


# ============================ MODULE-LEVEL HELPERS (all consumers) ============================
def clean_alert_text(text: str) -> str:
    text = _INST_RE.sub(lambda m: m.group(1) + m.group(2), text)
    text = _EXCH_RE.sub("", text)
    text = re.sub(r"\(\s*\)", "", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return "\n".join(ln.strip() for ln in text.split("\n")).strip()


async def get_json(session: aiohttp.ClientSession, url: str, retries: int = 3) -> Any:
    last: Exception | None = None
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


def money(v: float) -> str:
    s = "-" if v < 0 else "+"
    a = abs(float(v))
    if a >= 1e9: return f"{s}${a / 1e9:.2f}B"
    if a >= 1e6: return f"{s}${a / 1e6:.2f}M"
    if a >= 1e3: return f"{s}${a / 1e3:.1f}K"
    return f"{s}${a:.0f}"


def dur(sec: float) -> str:
    sec = float(sec)
    return f"{sec / 3600:.1f}h" if sec >= 3600 else f"{max(sec, 0.0) / 60:.0f}m"


def hhmm(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


def chunk_lines(lines: list[str], budget: int) -> list[list[str]]:
    chunks: list[list[str]] = []
    cur: list[str] = []
    size = 0
    for ln in lines:
        b = len(ln.encode("utf-8")) + 1
        if b > budget:
            if cur:
                chunks.append(cur); cur = []; size = 0
            step = max(200, budget - 8)
            data = ln.encode("utf-8")
            for i in range(0, len(data), step):
                chunks.append([data[i:i + step].decode("utf-8", "ignore")])
            continue
        if cur and size + b > budget:
            chunks.append(cur); cur = []; size = 0
        cur.append(ln); size += b
    if cur:
        chunks.append(cur)
    return chunks or [[""]]


def setup_logging() -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fmt.converter = time.gmtime
    log.setLevel(logging.INFO); log.handlers.clear()
    fh = RotatingFileHandler(LOG_FILE, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    for h in (fh, ch):
        h.setFormatter(fmt); log.addHandler(h)


def utc_day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(), timezone.utc).strftime("%Y-%m-%d")


def fmt_time(ts: float, tz_hours: float = 0.0) -> str:
    dt = datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=float(tz_hours))
    return dt.strftime("%Y-%m-%d %I:%M:%S %p")


def validate_config(cfg: dict[str, Any]) -> None:
    errs: list[str] = []

    def num(d, key, lo, hi=None):
        v = d.get(key)
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            errs.append(f"'{key}' must be number"); return
        if v < lo or (hi is not None and v > hi):
            errs.append(f"'{key}' out of range [{lo},{hi}]")

    for k, lo, hi in (("max_symbols",1,500),("spread_max_bps",0.1,200),("eval_interval_sec",1,60),
                      ("bucket_seconds",1,60),("long_bucket_seconds",1,300),("min_window_fill",0.0,1.0),
                      ("short_window_seconds",60,None),("fast_window_seconds",30,None),
                      ("max_alerts_per_day",1,None),("max_alerts_per_symbol_day",1,None),
                      ("symbol_cooldown_min",0,None),("symbol_dup_sec",0,None),
                      ("whale_mult",2.0,None),("retail_mult",0.1,None),
                      ("alert_max_bytes",400,60000),("stale_seconds",1,None),
                      ("http_timeout_sec",5,None),("http_retries",1,None),
                      ("ntfy_timeout_sec",1,None),("ntfy_min_gap_sec",0,None),
                      ("diag_interval_min",1,None)):
        num(cfg, k, lo, hi)
    if float(cfg["retail_mult"]) >= float(cfg["whale_mult"]):
        errs.append("retail_mult must be < whale_mult")
    if cfg.get("depth_levels") not in (5, 10, 20):
        errs.append("depth_levels invalid")
    if cfg.get("depth_update_ms") not in (100, 1000):
        errs.append("depth_update_ms invalid")
    ofs = cfg.get("orderflow_signals", {})
    tfs = ofs.get("timeframes", {})
    for rn, rule in ofs.get("rules", {}).items():
        legs = rule.get("legs", [])
        if not legs:
            errs.append(f"rule {rn} has no legs"); continue
        for leg in legs:
            if leg not in tfs:
                errs.append(f"rule {rn} leg {leg} missing")
        for k in ("cooldown_min", "short_cvd_pct", "obi", "freshness_min"):
            num(rule, k, 0)
        num(rule, "rearm_frac", 0.05, 0.99)
        if "min_window_fill" in rule:
            num(rule, "min_window_fill", 0.0, 1.0)
        cp = rule.get("cvd_pct", {})
        for leg in legs:
            if leg not in cp:
                errs.append(f"rule {rn} cvd_pct missing {leg}")
    if errs:
        raise ValueError(" | ".join(errs))


class SymbolSelector:
    def __init__(self, cfg): self.cfg = cfg

    def is_excluded_base(self, base, trading_bases):
        cfg = self.cfg
        if base.upper() in {str(x).upper() for x in cfg.get("exclude_extra_bases", [])}: return True
        if cfg.get("exclude_non_ascii", True) and not base.isascii(): return True
        if cfg.get("exclude_commodities", True) and base in COMMODITY_BASES: return True
        if cfg.get("exclude_equities", True):
            if base in EQUITY_STEMS: return True
            if base.endswith("B") and base[:-1] in EQUITY_STEMS: return True
        if base in STABLE_BASES or base.startswith("USD"): return True
        if base.endswith("USD") and len(base) > 3: return True
        for suf in LEVERAGED_SUFFIXES:
            if base.endswith(suf) and base[:-len(suf)] in trading_bases: return True
        return False

    async def _get(self, session, url):
        last = None
        for attempt in range(1, int(self.cfg["http_retries"]) + 1):
            try:
                async with session.get(url) as resp:
                    if resp.status in (418, 429):
                        try: wait = min(float(resp.headers.get("Retry-After", "5")), 60.0)
                        except ValueError: wait = 5.0
                        log.warning("[ENGINE] REST rate limited, waiting %.0fs", wait)
                        await asyncio.sleep(wait); raise RuntimeError("rate limited")
                    resp.raise_for_status(); return await resp.json()
            except Exception as exc:
                last = exc
                log.warning("[ENGINE] REST %s failed (%d): %s", url, attempt, exc)
                await asyncio.sleep(2 ** attempt)
        raise RuntimeError(f"REST failed: {url}: {last}")

    async def select(self, session):
        tickers, info = await asyncio.gather(self._get(session, TICKER_URL), self._get(session, INFO_URL))
        symbols = [s for s in info.get("symbols", []) if s.get("status") == "TRADING"]
        ticks = {}
        for s in symbols:
            for flt in s.get("filters", []):
                if flt.get("filterType") == "PRICE_FILTER":
                    try: ticks[s["symbol"]] = float(flt.get("tickSize", 0.0))
                    except (TypeError, ValueError): pass
        trading = {s["symbol"] for s in symbols}
        trading_bases = {str(s.get("baseAsset", "")) for s in symbols}
        allowed = self.cfg.get("allowed_bases")
        allowed = {str(x).upper() for x in allowed} if allowed else None
        usdt = [t for t in tickers if str(t.get("symbol", "")).endswith("USDT")]
        picked, skipped, skipped_pair = [], 0, 0
        for t in usdt:
            item = None
            try:
                sym = str(t.get("symbol", ""))
                if not sym.endswith("USDT") or sym not in trading: continue
                base = sym[:-4]
                if not base or self.is_excluded_base(base, trading_bases):
                    skipped += 1; continue
                if allowed is not None and base.upper() not in allowed:
                    skipped_pair += 1; continue
                qv, cnt, chg = float(t["quoteVolume"]), int(t["count"]), float(t["priceChangePercent"])
                if qv < self.cfg["min_quote_volume_24h"] or cnt < self.cfg["min_trades_24h"]: continue
                if abs(chg) > self.cfg["max_price_change_24h_pct"]: continue
                item = {"symbol": sym, "quote_volume": qv, "count": cnt, "change_pct": chg}
            except (KeyError, ValueError, TypeError):
                continue
            if item:
                item["tick"] = ticks.get(item["symbol"], 0.0); picked.append(item)
        picked.sort(key=lambda x: x["quote_volume"], reverse=True)
        picked = picked[: int(self.cfg["max_symbols"])]
        log.info("[ENGINE] Selected %d symbols | excluded %d | not-on-both %d | of %d USDT pairs",
                 len(picked), skipped, skipped_pair, len(usdt))
        for i, p in enumerate(picked[:20], 1):
            log.info("[%s] #%d quoteVolume=$%s trades24h=%s change24h=%+.2f%%", p["symbol"], i,
                     f"{p['quote_volume']:,.0f}", f"{p['count']:,}", p["change_pct"])
        if len(picked) > 20:
            log.info("[ENGINE] ... and %d more symbols", len(picked) - 20)
        return picked


class RollingWindow:
    __slots__ = ("window","bucket","buckets","buy_vol","sell_vol","count","obi_sum","obi_n",
                 "pq_sum","q_sum","start_ts","whale_buy","whale_sell","mid_buy","mid_sell",
                 "retail_buy","retail_sell","whale_mult","retail_mult")

    def __init__(self, seconds, bucket_sec, whale_mult=20.0, retail_mult=2.0):
        self.window = float(seconds); self.bucket = float(bucket_sec)
        self.whale_mult = float(whale_mult); self.retail_mult = float(retail_mult)
        self.reset()

    def reset(self):
        self.buckets: deque[list[float]] = deque()
        self.buy_vol = self.sell_vol = self.obi_sum = 0.0
        self.pq_sum = self.q_sum = 0.0
        self.count = self.obi_n = 0
        self.whale_buy = self.whale_sell = 0.0
        self.mid_buy = self.mid_sell = 0.0
        self.retail_buy = self.retail_sell = 0.0
        self.start_ts = 0.0

    def _current(self, now):
        bid = int(now // self.bucket)
        if not self.buckets or self.buckets[-1][0] != bid:
            self.buckets.append([bid,0.0,0.0,0,0.0,0.0,0,0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0])
        return self.buckets[-1]

    def add_trade(self, price, quote, is_buy, now):
        if self.start_ts == 0.0: self.start_ts = now
        b = self._current(now)
        prev_total = self.buy_vol + self.sell_vol
        if self.count > 0 and prev_total > 0:
            avg = prev_total / self.count
            if quote >= self.whale_mult * avg: bi, si = 9, 10
            elif quote < self.retail_mult * avg: bi, si = 13, 14
            else: bi, si = 11, 12
        else:
            bi, si = 11, 12
        if is_buy:
            b[1] += quote; self.buy_vol += quote; b[bi] += quote
            if bi == 9: self.whale_buy += quote
            elif bi == 11: self.mid_buy += quote
            else: self.retail_buy += quote
        else:
            b[2] += quote; self.sell_vol += quote; b[si] += quote
            if si == 10: self.whale_sell += quote
            elif si == 12: self.mid_sell += quote
            else: self.retail_sell += quote
        b[3] += 1; self.count += 1
        if b[4] == 0.0: b[4] = price
        pq = price * quote
        b[7] += pq; b[8] += quote; self.pq_sum += pq; self.q_sum += quote
        self.evict(now)

    def add_obi(self, obi, now):
        if self.start_ts == 0.0: self.start_ts = now
        b = self._current(now); b[5] += obi; b[6] += 1
        self.obi_sum += obi; self.obi_n += 1

    def evict(self, now):
        limit = now - self.window
        while self.buckets and (self.buckets[0][0] + 1) * self.bucket <= limit:
            b = self.buckets.popleft()
            self.buy_vol -= b[1]; self.sell_vol -= b[2]; self.count -= int(b[3])
            self.obi_sum -= b[5]; self.obi_n -= int(b[6])
            self.pq_sum -= b[7]; self.q_sum -= b[8]
            self.whale_buy -= b[9]; self.whale_sell -= b[10]
            self.mid_buy -= b[11]; self.mid_sell -= b[12]
            self.retail_buy -= b[13]; self.retail_sell -= b[14]
        if self.count <= 0:
            self.count = 0; self.buy_vol = self.sell_vol = 0.0
            self.whale_buy = self.whale_sell = 0.0
            self.mid_buy = self.mid_sell = 0.0
            self.retail_buy = self.retail_sell = 0.0
        if self.obi_n <= 0: self.obi_n, self.obi_sum = 0, 0.0
        if self.q_sum <= 0: self.q_sum = self.pq_sum = 0.0
        if not self.buckets: self.start_ts = 0.0

    def fill(self, now):
        if self.start_ts == 0.0: return 0.0
        return min(1.0, max(0.0, (now - self.start_ts) / self.window))

    @property
    def window_volume(self): return max(self.buy_vol + self.sell_vol, 0.0)
    @property
    def trade_count(self): return self.count
    @property
    def inflow(self): return max(self.buy_vol, 0.0)
    @property
    def outflow(self): return max(self.sell_vol, 0.0)
    @property
    def delta(self): return self.buy_vol - self.sell_vol
    @property
    def cvd_pct(self):
        t = self.buy_vol + self.sell_vol
        return (self.buy_vol - self.sell_vol) / t * 100.0 if t > 0 else 0.0
    @property
    def avg_trade_size(self): return self.window_volume / self.count if self.count > 0 else 0.0
    @property
    def whale_net(self): return self.whale_buy - self.whale_sell
    @property
    def mid_net(self): return self.mid_buy - self.mid_sell
    @property
    def retail_net(self): return self.retail_buy - self.retail_sell

    def flow_source(self, side):
        sgn = 1.0 if side == "BUY" else -1.0
        w = self.whale_net * sgn; r = self.retail_net * sgn; net = abs(self.delta)
        if net <= 0: return "FLAT"
        share = w / net * 100.0
        if w > 0 and r < 0: return f"WHALE vs RETAIL divergence (whale {share:.0f}% of net)"
        if w > 0 and share >= 60.0: return f"WHALE-DRIVEN ({share:.0f}% of net)"
        if r > 0 and r >= abs(w) * 1.5: return "RETAIL-DRIVEN (chop risk)"
        return f"MIXED (whale {share:.0f}% of net)"

    def recent_side_vol(self, fast, is_buy):
        return max(float(fast.buy_vol if is_buy else fast.sell_vol), 0.0)

    def side_rate_ratio(self, fast, is_buy):
        recent = self.recent_side_vol(fast, is_buy)
        total = max(self.buy_vol if is_buy else self.sell_vol, 0.0)
        base_vol = total - recent
        base_time = self.window - fast.window
        if base_time <= 0 or base_vol <= 0 or recent <= 0:
            return None
        return (recent / fast.window) / (base_vol / base_time)

    @property
    def avg_obi(self): return self.obi_sum / self.obi_n if self.obi_n > 0 else None
    @property
    def first_price(self):
        for b in self.buckets:
            if b[4] > 0: return b[4]
        return 0.0
    @property
    def vwap(self): return self.pq_sum / self.q_sum if self.q_sum > 0 else 0.0

    def move_pct(self, last_price):
        fp = self.first_price
        if fp <= 0 or last_price <= 0: return 0.0
        return (last_price - fp) / fp * 100.0

    def dist_vwap_pct(self, last_price):
        v = self.vwap
        if v <= 0 or last_price <= 0: return 0.0
        return (last_price - v) / v * 100.0

    def to_dict(self):
        return {"buckets": list(self.buckets), "buy_vol": self.buy_vol, "sell_vol": self.sell_vol,
                "count": self.count, "obi_sum": self.obi_sum, "obi_n": self.obi_n,
                "pq_sum": self.pq_sum, "q_sum": self.q_sum, "start_ts": self.start_ts,
                "whale_buy": self.whale_buy, "whale_sell": self.whale_sell,
                "mid_buy": self.mid_buy, "mid_sell": self.mid_sell,
                "retail_buy": self.retail_buy, "retail_sell": self.retail_sell}

    def load_dict(self, d):
        self.buckets = deque([list(b) for b in d.get("buckets", [])])
        for k in ("buy_vol","sell_vol","obi_sum","pq_sum","q_sum","start_ts","whale_buy",
                  "whale_sell","mid_buy","mid_sell","retail_buy","retail_sell"):
            setattr(self, k, float(d.get(k, 0.0)))
        self.count = int(d.get("count", 0)); self.obi_n = int(d.get("obi_n", 0))


class FootprintCandle:
    __slots__ = ("id","open","high","low","close","buy","sell","levels","row","partial")
    def __init__(self, cid, price, row, partial=False):
        self.id = cid
        self.open = self.high = self.low = self.close = price
        self.buy = self.sell = 0.0
        self.levels: dict[int, list[float]] = {}
        self.row = row; self.partial = partial
    def add_trade(self, price, quote, is_buy):
        self.high = max(self.high, price); self.low = min(self.low, price); self.close = price
        if is_buy: self.buy += quote
        else: self.sell += quote
        lvl = int(price // self.row)
        cell = self.levels.get(lvl)
        if cell is None: cell = self.levels[lvl] = [0.0, 0.0]
        cell[1 if is_buy else 0] += quote
    @property
    def total(self): return self.buy + self.sell


class FootprintSeries:
    def __init__(self, candle_sec, keep, tick, row_bps):
        self.candle = float(candle_sec); self.keep = int(keep)
        self.tick = tick if tick > 0 else 1e-8
        self.row_bps = float(row_bps); self.reset()

    def reset(self): self.candles: deque[FootprintCandle] = deque(maxlen=self.keep + 2)

    def _row(self, price):
        raw = price * self.row_bps / 10_000.0
        return round(max(self.tick, round(raw / self.tick) * self.tick), 12)

    def add_trade(self, price, quote, is_buy, now):
        cid = int(now // self.candle)
        c = self.candles[-1] if self.candles else None
        if c is None or c.id != cid:
            if c is not None: c.partial = False
            partial = c is None and (now - cid * self.candle) > 5.0
            c = FootprintCandle(cid, price, self._row(price), partial=partial)
            self.candles.append(c)
        c.add_trade(price, quote, is_buy)

    def aggression_check(self, side, last_price, cfg):
        res = {"available": False, "ratio": 0.0, "stacked": 0, "ok": False, "row": 0.0,
               "absorb": False, "absorb_frac": 0.0}
        c = self.candles[-1] if self.candles else None
        if c is None or not c.levels or c.row <= 0 or c.partial: return res
        total = c.total
        if total <= 0: return res
        z = int(cfg.get("footprint_zone_rows", 5))
        ratio = float(cfg.get("footprint_imbalance_ratio", 2.5))
        min_frac = float(cfg.get("footprint_imbalance_min_frac", 0.004))
        min_stacked = int(cfg.get("footprint_min_stacked", 1))
        cur = int(last_price // c.row)
        levels = range(cur - z + 1, cur + 1) if side == "BUY" else range(cur, cur + z)

        def vol(level, idx):
            cell = c.levels.get(level)
            return cell[idx] if cell else 0.0

        buy = sum(vol(lv, 1) for lv in levels); sell = sum(vol(lv, 0) for lv in levels)
        if buy + sell < min_frac * total: return res
        res["available"] = True; res["row"] = c.row
        mine, other = (buy, sell) if side == "BUY" else (sell, buy)
        res["ratio"] = mine / other if other > 0 else 999.0
        min_vol = min_frac * total
        best = run = 0
        seq = levels if side == "BUY" else reversed(list(levels))
        for lv in seq:
            if side == "BUY":
                hit = vol(lv, 1) >= min_vol and vol(lv, 1) >= ratio * vol(lv - 1, 0)
            else:
                hit = vol(lv, 0) >= min_vol and vol(lv, 0) >= ratio * vol(lv + 1, 1)
            run = run + 1 if hit else 0
            best = max(best, run)
        res["stacked"] = best; res["ok"] = best >= min_stacked
        lo, hi = min(c.levels), max(c.levels)
        af = float(cfg.get("footprint_absorb_min_frac", 0.10))
        if side == "BUY":
            heavy = sum(vol(lv, 0) for lv in range(lo, lo + z))
            res["absorb_frac"] = heavy / total
            res["absorb"] = res["absorb_frac"] >= af and last_price >= (lo + z) * c.row
        else:
            heavy = sum(vol(lv, 1) for lv in range(hi - z + 1, hi + 1))
            res["absorb_frac"] = heavy / total
            res["absorb"] = res["absorb_frac"] >= af and last_price < (hi - z + 1) * c.row
        return res


class OrderFlowState:
    def __init__(self, symbol, timeframes, bucket_sec, levels, short_sec, tick, cfg):
        self.symbol = symbol; self.levels = levels
        long_from = float(cfg.get("long_bucket_from_sec", 14400))
        long_bucket = float(cfg.get("long_bucket_seconds", 30))
        wm = float(cfg.get("whale_mult", 20.0)); rm = float(cfg.get("retail_mult", 2.0))

        def bs(sec):
            return long_bucket if float(sec) >= long_from else float(bucket_sec)

        self.windows = {n: RollingWindow(tf["seconds"], bs(tf["seconds"]), wm, rm)
                        for n, tf in timeframes.items()}
        self.short = RollingWindow(short_sec, bucket_sec, wm, rm)
        self.fast = RollingWindow(float(cfg.get("fast_window_seconds", 300)), bucket_sec, wm, rm)
        self.footprint = FootprintSeries(60.0, int(cfg.get("footprint_keep_candles", 20)),
                                         tick, float(cfg.get("footprint_row_bps", 3.0)))
        self.reset()

    def reset(self):
        for w in self.windows.values(): w.reset()
        self.short.reset(); self.fast.reset(); self.footprint.reset()
        self.last_price = 0.0; self.last_trade_ts = 0.0
        self.bid_vol = self.ask_vol = 0.0
        self.best_bid = self.best_ask = 0.0
        self.has_depth = False; self.last_update = 0.0

    def add_trade(self, price, qty, buyer_is_maker, now):
        quote = price * qty; is_buy = not buyer_is_maker
        for w in self.windows.values(): w.add_trade(price, quote, is_buy, now)
        self.short.add_trade(price, quote, is_buy, now)
        self.fast.add_trade(price, quote, is_buy, now)
        self.footprint.add_trade(price, quote, is_buy, now)
        self.last_price = price; self.last_trade_ts = now; self.last_update = now

    def update_depth(self, bids, asks, now):
        if not bids or not asks: return
        bids, asks = bids[: self.levels], asks[: self.levels]
        if not bids or not asks: return
        bb, ba = float(bids[0][0]), float(asks[0][0])
        if bb <= 0 or ba < bb: return
        self.bid_vol = sum(float(q) for _, q in bids)
        self.ask_vol = sum(float(q) for _, q in asks)
        self.best_bid, self.best_ask, self.has_depth, self.last_update = bb, ba, True, now
        obi = self.obi_now
        for w in self.windows.values(): w.add_obi(obi, now)
        self.short.add_obi(obi, now); self.fast.add_obi(obi, now)

    def evict(self, now):
        for w in self.windows.values(): w.evict(now)
        self.short.evict(now); self.fast.evict(now)

    def is_stale(self, now, limit):
        return self.last_update == 0.0 or now - self.last_update > limit

    @property
    def obi_now(self):
        t = self.bid_vol + self.ask_vol
        return (self.bid_vol - self.ask_vol) / t if t > 0 else 0.0

    def obi_source(self, src):
        if src == "now": return self.obi_now
        w = self.fast if src == "fast" else self.short if src == "short" else self.windows.get(src)
        if w is not None:
            avg = w.avg_obi
            if avg is not None: return avg
        return self.obi_now

    @property
    def spread_bps(self):
        if not self.has_depth: return float("inf")
        mid = (self.best_ask + self.best_bid) / 2.0
        return (self.best_ask - self.best_bid) / mid * 10_000.0

    def to_dict(self):
        return {"windows": {n: w.to_dict() for n, w in self.windows.items()},
                "short": self.short.to_dict(), "fast": self.fast.to_dict(),
                "last_price": self.last_price}

    def load_dict(self, d):
        for n, wd in d.get("windows", {}).items():
            if n in self.windows: self.windows[n].load_dict(wd)
        if "short" in d: self.short.load_dict(d["short"])
        if "fast" in d: self.fast.load_dict(d["fast"])
        self.last_price = float(d.get("last_price", 0.0))


def current_sessions(now, cfg):
    defs = cfg.get("definitions", {})
    hour = datetime.fromtimestamp(now, timezone.utc).hour
    out = []
    for name, rng in defs.items():
        try: s, e = int(rng[0]), int(rng[1])
        except Exception: continue
        if (s <= hour < e) if s <= e else (hour >= s or hour < e):
            out.append(name)
    return sorted(out)


class NtfyAlerter:
    def __init__(self, cfg):
        self.cfg = cfg
        self.url = os.getenv("NTFY_URL", "").strip()
        self.token = os.getenv("NTFY_TOKEN", "").strip()
        self.session = None
        self.min_gap = float(cfg.get("ntfy_min_gap_sec", 1.1))
        self._lock = None; self._next_slot = 0.0
        if not self.url:
            log.warning("[ENGINE] ntfy disabled (NTFY_URL not set); alerts logged only")

    async def start(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.cfg["ntfy_timeout_sec"]))
        self._lock = asyncio.Lock()

    async def close(self):
        if self.session and not self.session.closed: await self.session.close()

    async def _throttle(self):
        if self._lock is None: return
        async with self._lock:
            wait = self._next_slot - time.monotonic()
            if wait > 0: await asyncio.sleep(wait)
            self._next_slot = time.monotonic() + self.min_gap

    async def send(self, title, body, priority="high", tags=""):
        title = clean_alert_text(title); body = clean_alert_text(body)
        if not self.url or self.session is None: return False
        headers = {"Title": title.encode("ascii", "ignore").decode(), "Priority": priority}
        if tags: headers["Tags"] = tags
        if self.token: headers["Authorization"] = f"Bearer {self.token}"
        for attempt in (1, 2):
            await self._throttle()
            try:
                async with self.session.post(self.url, data=body.encode("utf-8"), headers=headers) as resp:
                    if resp.status == 429 and attempt == 1:
                        try: wait = min(float(resp.headers.get("Retry-After", "5")), 30.0)
                        except ValueError: wait = 5.0
                        await asyncio.sleep(wait); continue
                    if resp.status >= 300:
                        log.warning("[ENGINE] ntfy HTTP %s for '%s'", resp.status, title)
                        return False
                    return True
            except Exception as exc:
                log.warning("[ENGINE] ntfy send failed for '%s': %s", title, exc)
                if attempt == 1: await asyncio.sleep(2.0)
        return False

    async def send_full(self, title, lines, priority="high", tags=""):
        budget = int(self.cfg.get("alert_max_bytes", 2800))
        parts = chunk_lines([clean_alert_text(x) for x in lines], budget)
        if not self.cfg.get("alert_split", True) and len(parts) > 1:
            parts = [parts[0]]
        n = len(parts)
        ok = True
        for i, part in enumerate(parts, 1):
            t = title if n == 1 else f"{title} [{i}/{n}]"
            ok = await self.send(t, "\n".join(part), priority, tags) and ok
        return ok


class HealthMonitor:
    def __init__(self, cfg, alerter):
        h = cfg.get("health", {})
        self.silent_limit = float(h.get("silent_limit_sec", 120))
        self.check_interval = float(h.get("check_interval_sec", 60))
        self.alert_on_silent = bool(h.get("alert_on_silent", True))
        self.alerter = alerter; self.spawn = None
        self.start_ts = time.time(); self.last_msg_ts = 0.0
        self.window_msgs = 0; self.total_signals = 0
        self.eval_cycles = 0; self.eval_errors = 0
        self.last_check_ts = 0.0; self.last_rate = 0.0; self.silent_alerted = False

    def note_message(self, kind, now):
        self.window_msgs += 1; self.last_msg_ts = now; self.silent_alerted = False
    def note_signal(self): self.total_signals += 1
    def note_eval(self, error=False):
        self.eval_cycles += 1
        if error: self.eval_errors += 1

    def check(self, now, connected):
        if self.last_check_ts == 0.0: self.last_check_ts = now; return
        elapsed = now - self.last_check_ts
        if elapsed < self.check_interval: return
        self.last_rate = self.window_msgs / max(elapsed, 1.0)
        self.window_msgs = 0; self.last_check_ts = now
        if connected and self.last_msg_ts > 0 and (now - self.last_msg_ts) > self.silent_limit:
            if not self.silent_alerted and self.alert_on_silent and self.spawn is not None:
                self.silent_alerted = True
                self.spawn(self.alerter.send("Orderflow bot: data stream silent",
                    f"No market data for {now - self.last_msg_ts:.0f}s.", "high", "warning"))

    def summary(self, now):
        return (f"uptime={(now - self.start_ts)/3600:.1f}h msg_rate={self.last_rate:.1f}/s "
                f"signals={self.total_signals} eval_cycles={self.eval_cycles} "
                f"eval_errors={self.eval_errors}")


class AlertBook:
    def __init__(self, cfg):
        self.cfg = cfg; self.day = utc_day(); self.alerts_today = 0
        self.last_alert: dict[str, float] = {}
        self.today_symbols: dict[str, int] = {}
        self.today_counts: dict[str, int] = {}

    def load(self):
        if not os.path.exists(STATE_FILE):
            log.info("[ENGINE] No saved state; starting fresh"); return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f: d = json.load(f)
            self.day = str(d.get("day", self.day))
            self.alerts_today = int(d.get("alerts_today", 0))
            self.last_alert = {k: float(v) for k, v in d.get("last_alert", {}).items()}
            self.today_symbols = {k: int(v) for k, v in d.get("today_symbols", {}).items()}
            self.today_counts = {k: int(v) for k, v in d.get("today_counts", {}).items()}
            log.info("[ENGINE] Loaded state: day=%s alerts_today=%d", self.day, self.alerts_today)
        except Exception as exc:
            log.error("[ENGINE] Corrupt state (%s); fresh", exc)

    def snapshot(self):
        return {"day": self.day, "alerts_today": self.alerts_today, "last_alert": self.last_alert,
                "today_symbols": self.today_symbols, "today_counts": self.today_counts,
                "saved_at": datetime.now(timezone.utc).isoformat()}

    @staticmethod
    def _write_atomic(data):
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f: json.dump(data, f, indent=2)
        os.replace(tmp, STATE_FILE)

    async def save(self):
        try: await asyncio.to_thread(self._write_atomic, self.snapshot())
        except Exception as exc: log.error("[ENGINE] State save failed: %s", exc)

    def on_cooldown(self, key, now, minutes):
        return now - self.last_alert.get(key, 0.0) < minutes * 60
    def cap_reached(self): return self.alerts_today >= self.cfg["max_alerts_per_day"]
    def symbol_cap_reached(self, s):
        return self.today_symbols.get(s, 0) >= int(self.cfg.get("max_alerts_per_symbol_day", 8))

    def register(self, key, symbol, tf, side, now, label=None):
        self.alerts_today += 1; self.last_alert[key] = now
        self.today_symbols[symbol] = self.today_symbols.get(symbol, 0) + 1
        label = label or f"{tf} {side}"
        self.today_counts[label] = self.today_counts.get(label, 0) + 1

    def build_summary(self, label):
        ranked = sorted(self.today_symbols.items(), key=lambda kv: kv[1], reverse=True)
        top = ", ".join(f"{s} x{n}" for s, n in ranked[:5]) or "n/a"
        lines = [f"Signal Summary {label}", f"Alerts sent: {self.alerts_today}"]
        lines += [f"{k}: {v}" for k, v in sorted(self.today_counts.items())]
        lines.append(f"Most active: {top}")
        return "\n".join(lines)

    def reset_day(self, new_day):
        self.day, self.alerts_today = new_day, 0
        self.today_symbols, self.today_counts = {}, {}
        cutoff = time.time() - 86400
        self.last_alert = {k: v for k, v in self.last_alert.items() if v > cutoff}


class Engine:
    def __init__(self):
        self.cfg = CONFIG
        self.book = AlertBook(self.cfg)
        self.alerter = NtfyAlerter(self.cfg)
        self.health = HealthMonitor(self.cfg, self.alerter)
        self.health.spawn = self._spawn
        self.states: dict[str, OrderFlowState] = {}
        self.stop = asyncio.Event()
        self.connected = False
        self.stream_start = time.time()
        self.last_msg_ts = 0.0
        self._wiped_since_msg = False
        self.block_counts: dict[str, int] = {}
        self._bg: set[asyncio.Task[Any]] = set()
        self._session_key = None
        self._armed: dict[str, bool] = {}
        self._resting = False; self._rest_reason = ""
        self._windows_restored = False

    def _spawn(self, coro):
        t = asyncio.create_task(coro); self._bg.add(t); t.add_done_callback(self._bg.discard)

    def request_stop(self, why):
        if not self.stop.is_set():
            log.info("[ENGINE] Stop requested (%s)", why); self.stop.set()

    async def _sleep_or_stop(self, seconds):
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=max(seconds, 0.0)); return True
        except asyncio.TimeoutError:
            return False

    def _count(self, key): self.block_counts[key] = self.block_counts.get(key, 0) + 1

    def _early_lines(self, sym, rname, side, now): return []
    def _signal_context_lines(self, sym, rname, side, now): return []
    def _session_extra_lines(self, now, sessions): return []
    def _trend_allows(self, sym, rname, side, rule): return True, ""
    async def _allowed_bases(self, session): return None

    def _rest_state(self, now):
        rs = self.cfg.get("rest_schedule", {})
        if not rs.get("enabled", False): return False, "active"
        hour = datetime.fromtimestamp(now, timezone.utc).hour
        for rng in rs.get("peak_hours_utc", []):
            try: a, b = int(rng[0]), int(rng[1])
            except Exception: continue
            if a <= hour < b: return False, "peak"
        if not current_sessions(now, self.cfg.get("sessions", {})):
            return bool(rs.get("off_session_rest", True)), "off_session"
        work = int(rs.get("slow_work_min", 50)); rest = int(rs.get("slow_rest_min", 10))
        if rest <= 0: return False, "slow"
        return (True, "slow_break") if int(now // 60) % (work + rest) >= work else (False, "slow")

    def _handle_rest(self, now):
        self._resting, self._rest_reason = self._rest_state(now)

    def _save_windows(self):
        try:
            data = {"saved_at": time.time(),
                    "states": {s: st.to_dict() for s, st in self.states.items()}}
            tmp = WINDOWS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f: json.dump(data, f)
            os.replace(tmp, WINDOWS_FILE)
        except Exception as exc:
            log.debug("[ENGINE] windows save failed: %s", exc)

    def _load_windows(self):
        if not os.path.exists(WINDOWS_FILE):
            log.info("[ENGINE] No saved windows file; warmup runs once"); return
        try:
            with open(WINDOWS_FILE, "r", encoding="utf-8") as f: d = json.load(f)
            age = time.time() - float(d.get("saved_at", 0))
            if age > 4 * 3600:
                log.info("[ENGINE] Saved windows too old (%.1fh); fresh", age / 3600); return
            n = 0
            for s, sd in d.get("states", {}).items():
                if s in self.states:
                    self.states[s].load_dict(sd); n += 1
            if n:
                self._windows_restored = True
                now = time.time()
                for st in self.states.values(): st.evict(now)
                log.info("[ENGINE] Restored warm windows for %d symbols (age %.1fmin)", n, age / 60)
        except Exception as exc:
            log.debug("[ENGINE] windows load failed: %s", exc)

    async def run(self):
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try: loop.add_signal_handler(sig, self.request_stop, sig.name)
            except NotImplementedError:
                signal.signal(sig, lambda s, f, n=sig.name: loop.call_soon_threadsafe(self.request_stop, n))
        try: validate_config(self.cfg)
        except ValueError as exc:
            log.error("[CONFIG] Startup aborted: %s", exc); return 1
        lvl = int(self.cfg["depth_levels"]); dms = int(self.cfg["depth_update_ms"])
        await self.alerter.start()
        await asyncio.to_thread(self.book.load)
        try:
            timeout = aiohttp.ClientTimeout(total=self.cfg["http_timeout_sec"])
            async with aiohttp.ClientSession(timeout=timeout) as session:
                allowed = await self._allowed_bases(session)
                if allowed:
                    self.cfg["allowed_bases"] = allowed
                    log.info("[ENGINE] Pair-universe filter: %d bases", len(allowed))
                picked = await SymbolSelector(self.cfg).select(session)
        except Exception as exc:
            log.error("[ENGINE] Symbol selection failed: %s", exc)
            await self.alerter.close(); return 1
        symbols = [p["symbol"] for p in picked]
        if not symbols:
            log.error("[ENGINE] No symbols passed filters"); await self.alerter.close(); return 1
        ticks = {p["symbol"]: float(p.get("tick", 0.0)) for p in picked}
        tf_cfg = self.cfg["orderflow_signals"]["timeframes"]
        for s in symbols:
            self.states[s] = OrderFlowState(s, tf_cfg, self.cfg["bucket_seconds"], lvl,
                                            float(self.cfg["short_window_seconds"]),
                                            ticks.get(s, 0.0), self.cfg)
        self._load_windows()
        if self.book.day != utc_day(): await self._rollover()
        url = WS_BASE + "?streams=" + "/".join(
            f"{s.lower()}@aggTrade/{s.lower()}@depth{lvl}@{dms}ms" for s in symbols)
        ofs = self.cfg["orderflow_signals"]
        rules_on = [r for r, v in ofs["rules"].items() if v.get("enabled", True)]
        log.info("[ENGINE] Starting alerts: %d symbols | rules=%s | min_volume=%.0f min_trades=%d "
                 "| dup %.0fmin/%.0fs | rest=%s | alert_max_bytes=%d split=%s",
                 len(symbols), ",".join(rules_on), float(ofs["min_volume_usdt"]),
                 int(ofs["min_trades"]), float(self.cfg["symbol_cooldown_min"]),
                 float(self.cfg["symbol_dup_sec"]), self.cfg["rest_schedule"]["enabled"],
                 int(self.cfg["alert_max_bytes"]), self.cfg["alert_split"])
        tasks = [asyncio.create_task(c) for c in (self._ws_loop(url), self._eval_loop(),
                 self._save_loop(), self._daily_loop(), self._diag_loop())]
        await self.stop.wait()
        for t in tasks: t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._shutdown()
        return 0

    async def _shutdown(self):
        await self.book.save()
        await asyncio.to_thread(self._save_windows)
        if self._bg: await asyncio.wait(self._bg, timeout=self.cfg["ntfy_timeout_sec"])
        await self.alerter.close()
        log.info("[ENGINE] Shutdown complete | alerts_today=%d", self.book.alerts_today)

    def _handle_message(self, raw):
        msg = json.loads(raw); stream, data = msg["stream"], msg["data"]
        now = time.time()
        self.last_msg_ts = now; self._wiped_since_msg = False
        self.health.note_message("trade" if "@aggTrade" in stream else "depth", now)
        sym = stream.split("@", 1)[0].upper()
        st = self.states.get(sym)
        if st is None: return
        try:
            if "@aggTrade" in stream:
                st.add_trade(float(data["p"]), float(data["q"]), bool(data["m"]), now)
            elif "@depth" in stream:
                st.update_depth(data["bids"], data["asks"], now)
        except (KeyError, ValueError, TypeError, IndexError) as exc:
            log.warning("[%s] Bad message skipped: %s", sym, exc)

    async def _prepare_state(self):
        gap = time.time() - self.last_msg_ts if self.last_msg_ts else float("inf")
        if gap <= self.cfg["reconnect_wipe_after_sec"] or self._wiped_since_msg: return
        if self._windows_restored and not self.last_msg_ts:
            self._windows_restored = False; self._wiped_since_msg = True
            log.info("[ENGINE] Keeping restored warm windows (no startup wipe)"); return
        for st in self.states.values(): st.reset()
        self._armed.clear(); self._wiped_since_msg = True
        log.info("[ENGINE] Rolling windows wiped (%s)",
                 "start" if not self.last_msg_ts else f"gap {gap:.0f}s")

    async def _ws_loop(self, url):
        fails, alerted = 0, False
        while not self.stop.is_set():
            got_data = False
            await self._prepare_state()
            try:
                log.info("[ENGINE] Connecting Spot WebSocket (%d chars URL)", len(url))
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              max_size=None, close_timeout=5) as ws:
                    self.stream_start = time.time()
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=self.cfg["ws_recv_timeout_sec"])
                        if not got_data:
                            got_data, fails, alerted, self.connected = True, 0, False, True
                            log.info("[ENGINE] Spot WebSocket connected, receiving data")
                        try: self._handle_message(raw)
                        except Exception as exc:
                            log.warning("[ENGINE] Malformed message skipped: %s", exc)
            except asyncio.CancelledError: raise
            except Exception as exc:
                log.warning("[ENGINE] Spot WS closed/error: %s: %s", type(exc).__name__, exc)
                self.connected = False
                if self.stop.is_set(): break
                if got_data: delay = 1.0
                else:
                    fails += 1
                    delay = min(2.0 ** (fails - 1), self.cfg["reconnect_backoff_max_sec"])
                    log.warning("[ENGINE] Spot WS reconnect failure #%d, retry %.0fs", fails, delay)
                    if fails >= self.cfg["reconnect_fail_alert_after"] and not alerted:
                        alerted = True
                        self._spawn(self.alerter.send("Data feed reconnect failing",
                                                      f"{fails} consecutive failures.", "high", "warning"))
                if await self._sleep_or_stop(delay): break

    async def _eval_loop(self):
        while not await self._sleep_or_stop(self.cfg["eval_interval_sec"]):
            if not self.connected: continue
            now = time.time()
            self.health.note_eval(); self.health.check(now, self.connected)
            self._handle_rest(now); self._check_session_alert(now)
            for sym, st in list(self.states.items()):
                try: self._evaluate(sym, st, now)
                except Exception as exc:
                    self.health.note_eval(error=True)
                    log.exception("[%s] Evaluation error: %s", sym, exc)

    def _global_block(self, st, now):
        c = self.cfg
        if st.is_stale(now, c["stale_seconds"]) or st.last_price <= 0: return "stale"
        if not st.has_depth: return "no_book"
        if now - self.stream_start < c["warmup_seconds"]: return "warmup"
        if st.spread_bps >= c["spread_max_bps"]: return "spread"
        return None

    def _evaluate(self, sym, st, now):
        st.evict(now)
        gb = self._global_block(st, now)
        if gb: self._count(f"all:{gb}"); return
        if self._resting: self._count(f"all:rest_{self._rest_reason}"); return
        ofs = self.cfg["orderflow_signals"]
        if not ofs.get("enabled", True): return
        for rname, rule in ofs["rules"].items():
            if rule.get("enabled", True):
                self._check_rule(sym, rname, rule, st, now, ofs)

    def _check_rule(self, sym, rname, rule, st, now, ofs):
        legs = list(rule.get("legs", []))
        if not legs: return
        ws = []
        for leg in legs:
            w = st.windows.get(leg)
            if w is None: return
            ws.append(w)
        min_fill = float(rule.get("min_window_fill", self.cfg["min_window_fill"]))
        min_vol = float(ofs.get("min_volume_usdt", 0)); min_tr = int(ofs.get("min_trades", 0))
        for w in ws:
            if w.fill(now) < min_fill: self._count(f"{rname}:underfill"); return
            if min_vol > 0 and w.window_volume < min_vol: self._count(f"{rname}:low_volume"); return
            if min_tr > 0 and w.trade_count < min_tr: self._count(f"{rname}:low_trades"); return
        if len(ws) > 1 and self.cfg.get("block_duplicate_legs", True):
            vols = [w.window_volume for w in ws]
            if max(vols) - min(vols) < 1.0: self._count(f"{rname}:duplicate_legs"); return
        thr = rule.get("cvd_pct", {})
        cvds = {leg: w.cvd_pct for leg, w in zip(legs, ws)}
        scvd = st.short.cvd_pct
        obi_src = str(rule.get("obi_source", "short")); obi = st.obi_source(obi_src)
        s_thr = float(rule.get("short_cvd_pct", 0.0)); o_thr = float(rule.get("obi", 0.0))
        if all(cvds[l] >= float(thr.get(l, 0.0)) for l in legs) and scvd >= s_thr and obi >= o_thr:
            side = "BUY"
        elif all(cvds[l] <= -float(thr.get(l, 0.0)) for l in legs) and scvd <= -s_thr and obi <= -o_thr:
            side = "SELL"
        else:
            self._count(f"{rname}:flow_weak"); return
        allowed, reason = self._trend_allows(sym, rname, side, rule)
        if not allowed: self._count(f"{rname}:trend_{reason}"); return
        ar = f"{sym}|{rname}"; lead_leg, lead_w = legs[0], ws[0]
        if abs(cvds[lead_leg]) < float(thr.get(lead_leg, 0.0)) * float(rule.get("rearm_frac", 0.5)):
            self._armed[ar] = True
        if rule.get("edge_trigger", True) and not self._armed.get(ar, True):
            self._count(f"{rname}:already_fired"); return
        fresh = 0.0; fmin = float(rule.get("freshness_min", 0.0))
        if fmin > 0:
            dw, df = lead_w.delta, st.fast.delta
            if dw != 0 and (dw > 0) == (df > 0):
                fresh = (df / st.fast.window) / (dw / lead_w.window)
            if fresh < fmin: self._count(f"{rname}:stale_flow"); return
        moves = {l: w.move_pct(st.last_price) for l, w in zip(legs, ws)}
        vwapd = {l: w.dist_vwap_pct(st.last_price) for l, w in zip(legs, ws)}
        caps = rule.get("max_move_pct", {}) or {}
        for leg in legs:
            cap = float(caps.get(leg, 1e9))
            if side == "BUY" and moves[leg] > cap: self._count(f"{rname}:extended"); return
            if side == "SELL" and moves[leg] < -cap: self._count(f"{rname}:extended"); return
        vcap = float(rule.get("max_vwap_dist_pct", 1e9))
        if side == "BUY" and vwapd[lead_leg] > vcap: self._count(f"{rname}:vwap_ext"); return
        if side == "SELL" and vwapd[lead_leg] < -vcap: self._count(f"{rname}:vwap_ext"); return
        fp = st.footprint.aggression_check(side, st.last_price, self.cfg)
        if ofs.get("require_footprint", False) and not fp.get("ok", False):
            self._count(f"{rname}:fp_weak"); return
        key = f"{sym}|{rname}|{side}"
        if self.book.on_cooldown(key, now, float(rule.get("cooldown_min", 60))):
            self._count(f"{rname}:cooldown"); return
        scd = float(self.cfg.get("symbol_cooldown_min", 0)); skey = f"{sym}|ANY|{side}"
        if scd > 0 and self.book.on_cooldown(skey, now, scd): self._count(f"{rname}:sym_dup"); return
        dup_sec = float(self.cfg.get("symbol_dup_sec", 0)); dkey = f"{sym}|DUP"
        if dup_sec > 0 and (now - self.book.last_alert.get(dkey, 0.0)) < dup_sec:
            self._count(f"{rname}:sym_dup_sec"); return
        if self.book.symbol_cap_reached(sym): self._count(f"{rname}:sym_cap"); return
        lead_score = abs(cvds[lead_leg]) / max(abs(moves[lead_leg]), 0.05)
        signed_move = moves[lead_leg] if side == "BUY" else -moves[lead_leg]
        if signed_move < -0.30: stage = "COUNTER-MOVE (price against flow)"
        elif lead_score >= 6.0 and abs(moves[lead_leg]) <= 0.8: stage = "EARLY (flow leads price)"
        elif lead_score >= 3.0: stage = "BUILDING"
        else: stage = "MOVING"
        accel = abs(scvd) / max(abs(cvds[lead_leg]), 0.1)
        accel_tag = "ACCELERATING" if accel >= 1.5 else "STEADY" if accel >= 0.5 else "DECAYING"
        if signed_move < -0.30: pressure = "ABSORPTION - flow is losing, bigger player opposite"
        elif signed_move > 0.05: pressure = "CONFIRMED - flow and price agree"
        else: pressure = "PENDING - flow present, price not responding yet"
        m = {"legs": legs, "cvd": cvds, "move": moves, "vwapd": vwapd, "scvd": scvd,
             "obi": obi, "obi_src": obi_src, "fresh": fresh, "lead": lead_score, "stage": stage,
             "accel": accel, "accel_tag": accel_tag, "pressure": pressure,
             "source": lead_w.flow_source(side), "trend_frame": rule.get("trend_frame", "")}
        self._armed[ar] = False
        if scd > 0: self.book.last_alert[skey] = now
        if dup_sec > 0: self.book.last_alert[dkey] = now
        self._count(f"{rname}:signal")
        self._send_signal(sym, rname, rule, side, st, m, fp, now, key)

    def _exit_pressure_lines(self, st, legs, side):
        out = []
        fmin = int(st.fast.window // 60)
        sell_r = st.short.side_rate_ratio(st.fast, False)
        buy_r = st.short.side_rate_ratio(st.fast, True)
        s5 = st.short.recent_side_vol(st.fast, False)
        b5 = st.short.recent_side_vol(st.fast, True)
        if side == "BUY":
            tag = "SUDDEN SELLING (exit pressure)" if (sell_r is not None and sell_r >= 2.0) else "normal"
            sr = f"{sell_r:.2f}x" if sell_r is not None else "n/a"
            out.append(f"Exit pressure (spot {fmin}m): SELL ${s5:,.0f} | BUY ${b5:,.0f} | "
                       f"sell rate {sr} [{tag}]")
        else:
            tag = "SUDDEN BUYING (cover pressure)" if (buy_r is not None and buy_r >= 2.0) else "normal"
            br = f"{buy_r:.2f}x" if buy_r is not None else "n/a"
            out.append(f"Exit pressure (spot {fmin}m): BUY ${b5:,.0f} | SELL ${s5:,.0f} | "
                       f"buy rate {br} [{tag}]")
        for leg in legs:
            w = st.windows.get(leg)
            if w is None: continue
            if side == "BUY":
                r = w.side_rate_ratio(st.fast, False)
                out.append(f"Sell rate ({leg}): " + (f"{r:.2f}x baseline" if r is not None else "n/a"))
            else:
                r = w.side_rate_ratio(st.fast, True)
                out.append(f"Buy rate ({leg}): " + (f"{r:.2f}x baseline" if r is not None else "n/a"))
        return out

    def _send_signal(self, sym, rname, rule, side, st, m, fp, now, key):
        sessions = current_sessions(now, self.cfg.get("sessions", {}))
        legs = m["legs"]
        kind = "CONFLUENCE" if len(legs) > 1 else "ORDERFLOW"
        tz_off = float(self.cfg.get("alert_tz_offset_hours", 0.0))
        tz_lbl = str(self.cfg.get("alert_tz_label", "LOCAL"))
        lines = [f"Symbol: {sym}", f"Rule: {rname} {kind}", f"Direction: {side}",
                 f"Stage: {m['stage']}"]
        lines.extend(self._early_lines(sym, rname, side, now))
        if m.get("trend_frame"): lines.append(f"Trend Filter: {m['trend_frame']} structure")
        lines.append(f"Current Price: {st.last_price:.8g}")
        for leg in legs:
            w = st.windows[leg]
            lines.append(f"CVD% ({leg}): {m['cvd'][leg]:+.2f}% | move {m['move'][leg]:+.2f}% | "
                         f"VWAP dist {m['vwapd'][leg]:+.2f}% | vol {w.window_volume:,.0f} | trades {w.trade_count}")
            lines.append(f"Flow ({leg}): INFLOW ${w.inflow:,.0f} | OUTFLOW ${w.outflow:,.0f} | NET ${w.delta:+,.0f}")
            lines.append(f"Size ({leg}): whale ${w.whale_net:+,.0f} | mid ${w.mid_net:+,.0f} | "
                         f"retail ${w.retail_net:+,.0f} | avg trade ${w.avg_trade_size:,.0f}")
        lines.append(f"CVD% (15m): {m['scvd']:+.2f}%")
        lines.append(f"Flow (15m): INFLOW ${st.short.inflow:,.0f} | OUTFLOW ${st.short.outflow:,.0f} | NET ${st.short.delta:+,.0f}")
        lines.append(f"Flow accel (15m/{legs[0]}): {m['accel']:.2f}x  [{m['accel_tag']}]")
        lines.append(f"Flow source: {m['source']}")
        lines.append(f"Pressure test: {m['pressure']}")
        lines.extend(self._exit_pressure_lines(st, legs, side))
        lines.append(f"OBI ({m['obi_src']}): {m['obi']:+.4f} | now {st.obi_now:+.4f}")
        lines.append(f"Lead score: {m['lead']:.1f}")
        lines.append(f"Spread bps: {st.spread_bps:.2f}")
        if fp.get("available"):
            lines.append(f"Footprint: row {fp['row']:.8g}, ratio {fp['ratio']:.2f}x, "
                         f"stacked x{fp['stacked']}, ok={'YES' if fp.get('ok') else 'no'}")
            lines.append(f"Footprint absorption: {'YES' if fp.get('absorb') else 'no'} "
                         f"(extreme-row volume {fp.get('absorb_frac', 0.0)*100:.1f}% of candle)")
        else:
            lines.append("Footprint: n/a")
        lines.append(f"Sessions: {', '.join(sessions) or 'none'}")
        lines.append(f"Alert Time (UTC): {fmt_time(now, 0.0)}")
        lines.append(f"Alert Time ({tz_lbl}): {fmt_time(now, tz_off)}")
        lines.append(f"Rule: {' + '.join(legs)} CVD% + 15m CVD% + OBI alignment")
        lines.extend(self._signal_context_lines(sym, rname, side, now))
        lines = [clean_alert_text(x) for x in lines]
        title = clean_alert_text(f"{sym} FLOW {side} [{rname}]")
        tags = "green_circle" if side == "BUY" else "red_circle"
        if self.book.cap_reached():
            log.info("[%s] %s (daily cap, log only)", sym, title)
            self.book.last_alert[key] = now; return
        self.book.register(key, sym, rname, side, now, label=f"{rname} FLOW {side}")
        self.health.note_signal()
        log.info("[%s] %s | %s", sym, title, " | ".join(lines))
        self._spawn(self.alerter.send_full(title, lines, "high", tags))

    def _check_session_alert(self, now):
        sc = self.cfg.get("sessions", {})
        if not sc.get("enabled", True): return
        sessions = current_sessions(now, sc); key = tuple(sessions)
        if key == self._session_key: return
        self._session_key = key
        if not sc.get("alert_on_change", True): return
        if now - self.stream_start < 60: return
        tz_off = float(self.cfg.get("alert_tz_offset_hours", 0.0))
        tz_lbl = str(self.cfg.get("alert_tz_label", "LOCAL"))
        top = sorted(self.states.items(), key=lambda kv: abs(kv[1].short.cvd_pct), reverse=True)[:5]
        lines = [f"Time (UTC): {fmt_time(now, 0.0)}", f"Time ({tz_lbl}): {fmt_time(now, tz_off)}",
                 f"Active Sessions: {', '.join(sessions) or 'none'}",
                 f"Symbols: {len(self.states)}", "Top 15m Spot CVD:"]
        for sym, st in top:
            lines.append(f"  {sym}: CVD {st.short.cvd_pct:+.2f}% | in ${st.short.inflow:,.0f} "
                         f"out ${st.short.outflow:,.0f} | OBI {st.obi_now:+.4f} | Price {st.last_price:.8g}")
        lines.extend(self._session_extra_lines(now, sessions))
        self._spawn(self.alerter.send_full(f"Session Alert: {', '.join(sessions) or 'Off-session'}",
                                           lines, "default", "clock"))

    async def _diag_loop(self):
        minutes = self.cfg["diag_interval_min"]
        while not await self._sleep_or_stop(minutes * 60):
            if not self.connected: continue
            now = time.time()
            log.info("[DIAG] health: %s | state=%s (%s)", self.health.summary(now),
                     "RESTING" if self._resting else "ACTIVE", self._rest_reason)
            counts, self.block_counts = self.block_counts, {}
            groups: dict[str, dict[str, int]] = {}
            for k, n in counts.items():
                grp, reason = k.split(":", 1)
                groups.setdefault(grp, {})[reason] = n
            for grp, d in sorted(groups.items()):
                tot = sum(d.values())
                parts = " ".join(f"{r}={n/tot*100:.0f}%" for r, n in sorted(d.items(), key=lambda kv: -kv[1]))
                log.info("[DIAG] %s gates over last %dmin: %s", grp, minutes, parts)

    async def _save_loop(self):
        while not await self._sleep_or_stop(self.cfg["state_save_interval_sec"]):
            await self.book.save()
            await asyncio.to_thread(self._save_windows)
            log.info("[ENGINE] State saved | alerts_today=%d connected=%s",
                     self.book.alerts_today, self.connected)

    async def _rollover(self):
        label = self.book.day; summary = self.book.build_summary(label)
        log.info("[ENGINE] Daily rollover:\n%s", summary)
        self._spawn(self.alerter.send_full(f"Signal Summary {label}", summary.split("\n"),
                                           "default", "chart_with_upwards_trend"))
        self.book.reset_day(utc_day()); await self.book.save()

    async def _daily_loop(self):
        while True:
            now = datetime.now(timezone.utc)
            nxt = (now + timedelta(days=1)).replace(hour=0, minute=0, second=1, microsecond=0)
            if await self._sleep_or_stop((nxt - now).total_seconds()): return
            await self._rollover()


def main():
    load_dotenv(); setup_logging()
    code = 0
    try: code = asyncio.run(Engine().run())
    except KeyboardInterrupt: log.info("[ENGINE] Interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
