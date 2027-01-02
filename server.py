#!/usr/bin/env python3
"""
Lightweight local Yahoo-Finance & Binance-Spot compatible market data gateway for Locus.
Serves Gold (XAUUSD / GC=F), Nasdaq-100 Futures (NQ / NQ=F), and 5 Major Forex pairs
(EURUSD, GBPUSD, USDJPY, AUDUSD, USDCAD):
  - 2015-01-01 ~ 2025-12-31: Local verified 1m/5m/15m/60m/1d gzip archives
  - 2026-01-01 ~ present:    Yahoo Finance live & historical bars
"""

from __future__ import annotations

import asyncio
import datetime
import gzip
import json
import logging
import os
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Optional

import aiohttp
from fastapi import FastAPI, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import uvicorn

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
HOST = os.environ.get("LOCUS_GW_HOST", "127.0.0.1")
PORT = int(os.environ.get("LOCUS_GW_PORT", "18899"))
_DEFAULT_DATA_DIR = Path(__file__).resolve().parent / "data"
ARCHIVE_ROOT = Path(
    os.environ.get("LOCUS_GW_ARCHIVE_ROOT", str(_DEFAULT_DATA_DIR))
)
LOG_LEVEL = os.environ.get("LOCUS_GW_LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("locus-gateway")

# Symbol definitions exposed to Locus (Yahoo Finance & Binance Spot compatible)
SYMBOLS: dict[str, dict[str, Any]] = {
    "XAUUSDT": {
        "symbol": "XAUUSDT",
        "baseAsset": "XAU",
        "quoteAsset": "USDT",
        "archiveSymbol": "XAUUSD",
        "yahooSymbol": "GC=F",
        "instrumentType": "FUTURE",
        "exchangeName": "CMX",
        "fullExchangeName": "COMEX",
        "decimals": 2,
        "tickSize": "0.01",
        "stepSize": "0.001",
        "aliases": {"XAUUSD", "XAUUSDT", "GOLD", "GC", "GCUSDT"},
    },
    "NQUSDT": {
        "symbol": "NQUSDT",
        "baseAsset": "NQ",
        "quoteAsset": "USDT",
        "archiveSymbol": "NQ",
        "yahooSymbol": "NQ=F",
        "instrumentType": "FUTURE",
        "exchangeName": "CME",
        "fullExchangeName": "CME",
        "decimals": 2,
        "tickSize": "0.25",
        "stepSize": "0.001",
        "aliases": {"NQ", "NQUSD", "NQUSDT"},
    },
    "EURUSDT": {
        "symbol": "EURUSDT",
        "baseAsset": "EUR",
        "quoteAsset": "USDT",
        "archiveSymbol": "EURUSD",
        "yahooSymbol": "EURUSD=X",
        "instrumentType": "CURRENCY",
        "exchangeName": "CCY",
        "fullExchangeName": "CCY",
        "decimals": 5,
        "tickSize": "0.00001",
        "stepSize": "0.001",
        "aliases": {"EURUSD", "EURUSDT"},
    },
    "GBPUSDT": {
        "symbol": "GBPUSDT",
        "baseAsset": "GBP",
        "quoteAsset": "USDT",
        "archiveSymbol": "GBPUSD",
        "yahooSymbol": "GBPUSD=X",
        "instrumentType": "CURRENCY",
        "exchangeName": "CCY",
        "fullExchangeName": "CCY",
        "decimals": 5,
        "tickSize": "0.00001",
        "stepSize": "0.001",
        "aliases": {"GBPUSD", "GBPUSDT"},
    },
    "USDJPYUSDT": {
        "symbol": "USDJPYUSDT",
        "baseAsset": "USDJPY",
        "quoteAsset": "USDT",
        "archiveSymbol": "USDJPY",
        "yahooSymbol": "USDJPY=X",
        "instrumentType": "CURRENCY",
        "exchangeName": "CCY",
        "fullExchangeName": "CCY",
        "decimals": 3,
        "tickSize": "0.001",
        "stepSize": "0.001",
        "aliases": {"USDJPY", "USDJPYUSDT", "JPYUSD"},
    },
    "AUDUSDT": {
        "symbol": "AUDUSDT",
        "baseAsset": "AUD",
        "quoteAsset": "USDT",
        "archiveSymbol": "AUDUSD",
        "yahooSymbol": "AUDUSD=X",
        "instrumentType": "CURRENCY",
        "exchangeName": "CCY",
        "fullExchangeName": "CCY",
        "decimals": 5,
        "tickSize": "0.00001",
        "stepSize": "0.001",
        "aliases": {"AUDUSD", "AUDUSDT"},
    },
    "USDCADUSDT": {
        "symbol": "USDCADUSDT",
        "baseAsset": "USDCAD",
        "quoteAsset": "USDT",
        "archiveSymbol": "USDCAD",
        "yahooSymbol": "USDCAD=X",
        "instrumentType": "CURRENCY",
        "exchangeName": "CCY",
        "fullExchangeName": "CCY",
        "decimals": 5,
        "tickSize": "0.00001",
        "stepSize": "0.001",
        "aliases": {"USDCAD", "USDCADUSDT"},
    },
}

ALIAS_MAP: dict[str, str] = {}
for _canonical, _cfg in SYMBOLS.items():
    for _alias in _cfg["aliases"]:
        ALIAS_MAP[_alias.upper()] = _canonical

# Binance interval string -> duration in seconds (approximate for 1M)
INTERVAL_SECONDS: dict[str, int] = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "2h": 7200,
    "4h": 14400,
    "6h": 21600,
    "8h": 28800,
    "12h": 43200,
    "1d": 86400,
    "3d": 259200,
    "1w": 604800,
    "1M": 2592000,
}

# ---------------------------------------------------------------------------
# Local Archive Reader (LRU cached, sub-millisecond reads)
# ---------------------------------------------------------------------------
class LocalArchiveStore:
    def __init__(self, root: Path, max_cached_parts: int = 32) -> None:
        self.root = root
        self.max_cached_parts = max_cached_parts
        self._manifest: dict[str, Any] = {}
        self._part_cache: OrderedDict[str, list[list[float]]] = OrderedDict()
        self._load_manifest()

    def _load_manifest(self) -> None:
        manifest_path = self.root / "manifest.json"
        if not manifest_path.exists():
            log.warning("Archive manifest not found at %s", manifest_path)
            return
        with manifest_path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        self._manifest = data.get("instruments", {})
        for cfg in SYMBOLS.values():
            sym = cfg["archiveSymbol"]
            info = self._manifest.get(sym)
            if info:
                log.info(
                    "Loaded archive index for %s: %d 1m bars (%s ~ %s)",
                    sym,
                    info.get("count", 0),
                    datetime.datetime.fromtimestamp(info["first"], datetime.timezone.utc).strftime("%Y-%m-%d"),
                    datetime.datetime.fromtimestamp(info["last"], datetime.timezone.utc).strftime("%Y-%m-%d"),
                )

    def get_archive_bounds(self, archive_symbol: str) -> tuple[int, int]:
        info = self._manifest.get(archive_symbol)
        if not info:
            return (0, 0)
        return (int(info["first"]), int(info["last"]))

    def _read_part(self, rel_path: str) -> list[list[float]]:
        cached = self._part_cache.get(rel_path)
        if cached is not None:
            self._part_cache.move_to_end(rel_path)
            return cached
        full_path = self.root / rel_path
        if not full_path.exists():
            return []
        with gzip.open(full_path, "rb") as f:
            rows = json.loads(f.read().decode("utf-8"))
        self._part_cache[rel_path] = rows
        while len(self._part_cache) > self.max_cached_parts:
            self._part_cache.popitem(last=False)
        return rows

    def query_bars(
        self,
        archive_symbol: str,
        interval: str,
        start_sec: Optional[int],
        end_sec: Optional[int],
        limit: int,
    ) -> list[list[float]]:
        """
        Return bars [[time_sec, o, h, l, c, v], ...] from local archive.
        - If start_sec is given: earliest bars >= start_sec (and <= end_sec if given).
        - If only end_sec is given: latest bars <= end_sec.
        """
        info = self._manifest.get(archive_symbol)
        if not info:
            return []
        partitions = info.get("partitions", {})
        target_sec = INTERVAL_SECONDS[interval]
        target_min = target_sec // 60

        # Pick largest base partition that evenly divides target_min
        if interval in ("1w", "1M", "3d"):
            base_key = "1440"
        else:
            base_key = "1"
            for cand in (1440, 60, 15, 5, 1):
                if target_min % cand == 0 and str(cand) in partitions:
                    base_key = str(cand)
                    break

        parts: list[dict[str, Any]] = partitions.get(base_key, [])
        if not parts:
            return []

        base_min = int(base_key)
        need_agg = (interval in ("1w", "1M", "3d")) or (target_min != base_min)
        agg_ratio = max(1, (target_sec // (base_min * 60)))

        # Filter relevant parts by time window
        eff_start = start_sec if start_sec is not None else -10**12
        eff_end = end_sec if end_sec is not None else 10**12

        # When aggregating, align bounds slightly wider to avoid cutting partial buckets
        pad = target_sec if need_agg else 0
        matched = [
            p for p in parts
            if p["last"] >= eff_start - pad and p["first"] <= eff_end + pad
        ]
        if not matched:
            return []

        forward = start_sec is not None
        collected: list[list[float]] = []
        raw_needed = (limit + 4) * agg_ratio

        if forward:
            for part in matched:
                rows = self._read_part(part["path"])
                for r in rows:
                    t = int(r[0])
                    if t < eff_start - pad:
                        continue
                    if t > eff_end + pad:
                        break
                    collected.append(r)
                if len(collected) >= raw_needed and (part["last"] > eff_start + limit * target_sec):
                    break
        else:
            for part in reversed(matched):
                rows = self._read_part(part["path"])
                chunk = [r for r in rows if eff_start - pad <= int(r[0]) <= eff_end + pad]
                collected = chunk + collected
                if len(collected) >= raw_needed:
                    break

        if not collected:
            return []

        if need_agg:
            bars = aggregate_bars(collected, interval)
        else:
            bars = collected

        # Apply exact time window filter
        if start_sec is not None:
            bars = [b for b in bars if int(b[0]) >= start_sec]
        if end_sec is not None:
            bars = [b for b in bars if int(b[0]) <= end_sec]

        if forward:
            return bars[:limit]
        return bars[-limit:]


def bucket_time(ts_sec: int, interval: str) -> int:
    if interval == "1M":
        dt = datetime.datetime.fromtimestamp(ts_sec, datetime.timezone.utc)
        return int(datetime.datetime(dt.year, dt.month, 1, tzinfo=datetime.timezone.utc).timestamp())
    if interval == "1w":
        # ISO week Monday 00:00 UTC (Binance weekly candle open)
        dt = datetime.datetime.fromtimestamp(ts_sec, datetime.timezone.utc)
        monday = dt - datetime.timedelta(days=dt.weekday())
        return int(datetime.datetime(monday.year, monday.month, monday.day, tzinfo=datetime.timezone.utc).timestamp())
    step = INTERVAL_SECONDS[interval]
    return (ts_sec // step) * step


def aggregate_bars(rows: list[list[float]], interval: str) -> list[list[float]]:
    if not rows:
        return []
    rows_sorted = sorted(rows, key=lambda r: r[0])
    out: list[list[float]] = []
    cur_bucket = -1
    for r in rows_sorted:
        b = bucket_time(int(r[0]), interval)
        o, h, l, c, v = float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])
        if b != cur_bucket:
            out.append([b, o, h, l, c, v])
            cur_bucket = b
        else:
            last = out[-1]
            if h > last[2]:
                last[2] = h
            if l < last[3]:
                last[3] = l
            last[4] = c
            last[5] += v
    return out


# ---------------------------------------------------------------------------
# Yahoo Finance Live & Recent History Fetcher (with caching)
# ---------------------------------------------------------------------------
class YahooFeed:
    def __init__(self) -> None:
        self._session: Optional[aiohttp.ClientSession] = None
        # cache_key -> (expires_at_monotonic, bars, meta)
        self._cache: dict[str, tuple[float, list[list[float]], dict[str, Any]]] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=12)
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                headers={
                    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
                    "Accept": "application/json",
                },
            )
        return self._session

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    def _select_yahoo_base(self, interval: str) -> tuple[str, str, float]:
        """Return (yahoo_interval, range_str, ttl_seconds)."""
        if interval in ("1d", "3d", "1w", "1M"):
            return ("1d", "5y", 60.0)
        if interval in ("1h", "2h", "4h", "6h", "8h", "12h"):
            return ("60m", "2y", 20.0)
        if interval == "30m":
            return ("30m", "60d", 12.0)
        if interval == "15m":
            return ("15m", "60d", 10.0)
        if interval == "5m":
            return ("5m", "60d", 8.0)
        # 1m / 3m
        return ("1m", "7d", 6.0)

    async def fetch_base(
        self, yahoo_symbol: str, interval: str, allow_stale: bool = False
    ) -> tuple[list[list[float]], dict[str, Any]]:
        y_iv, y_rng, ttl = self._select_yahoo_base(interval)
        cache_key = f"{yahoo_symbol}:{y_iv}:{y_rng}"
        now_m = time.monotonic()
        entry = self._cache.get(cache_key)
        if entry and now_m < entry[0]:
            return entry[1], entry[2]
        if allow_stale and entry:
            # Trigger non-blocking background refresh and return cached immediately
            lock = self._locks.setdefault(cache_key, asyncio.Lock())
            if not lock.locked():
                asyncio.create_task(self.fetch_base(yahoo_symbol, interval, allow_stale=False))
            return entry[1], entry[2]

        lock = self._locks.setdefault(cache_key, asyncio.Lock())
        async with lock:
            now_m = time.monotonic()
            entry = self._cache.get(cache_key)
            if entry and now_m < entry[0]:
                return entry[1], entry[2]

            url = (
                f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_symbol}"
                f"?interval={y_iv}&range={y_rng}&includePrePost=true"
            )
            try:
                session = await self._get_session()
                async with session.get(url) as resp:
                    if resp.status != 200:
                        log.warning("Yahoo HTTP %s for %s %s", resp.status, yahoo_symbol, y_iv)
                        if entry:
                            self._cache[cache_key] = (time.monotonic() + 10.0, entry[1], entry[2])
                            return entry[1], entry[2]
                        return [], {}
                    payload = await resp.json()
            except Exception as exc:
                log.warning("Yahoo fetch failed for %s %s: %s", yahoo_symbol, y_iv, exc)
                if entry:
                    self._cache[cache_key] = (time.monotonic() + 10.0, entry[1], entry[2])
                    return entry[1], entry[2]
                return [], {}

            result = (payload.get("chart") or {}).get("result") or []
            if not result:
                return (entry[1], entry[2]) if entry else ([], {})
            res0 = result[0]
            meta = res0.get("meta") or {}
            timestamps = res0.get("timestamp") or []
            quote = ((res0.get("indicators") or {}).get("quote") or [{}])[0]
            opens = quote.get("open") or []
            highs = quote.get("high") or []
            lows = quote.get("low") or []
            closes = quote.get("close") or []
            vols = quote.get("volume") or []

            bars_by_ts: dict[int, list[float]] = {}
            is_daily = y_iv == "1d"
            for idx, ts in enumerate(timestamps):
                if idx >= len(closes):
                    break
                o = opens[idx] if idx < len(opens) else None
                h = highs[idx] if idx < len(highs) else None
                l = lows[idx] if idx < len(lows) else None
                c = closes[idx]
                v = vols[idx] if idx < len(vols) else 0
                if ts is None or o is None or h is None or l is None or c is None:
                    continue
                if o <= 0 or h <= 0 or l <= 0 or c <= 0:
                    continue
                t_sec = (int(ts) // 86400) * 86400 if is_daily else int(ts)
                hi = max(float(h), float(o), float(c))
                lo = min(float(l), float(o), float(c))
                vol = float(v) if (v is not None and v >= 0) else 0.0
                bars_by_ts[t_sec] = [t_sec, float(o), hi, lo, float(c), vol]

            bars = [bars_by_ts[k] for k in sorted(bars_by_ts)]

            # Fold latest regularMarketPrice into the active candle if fresher
            mkt_price = meta.get("regularMarketPrice")
            mkt_time = meta.get("regularMarketTime")
            if (
                isinstance(mkt_price, (int, float))
                and mkt_price > 0
                and isinstance(mkt_time, (int, float))
                and bars
            ):
                base_sec = 86400 if is_daily else (3600 if y_iv == "60m" else int(y_iv.rstrip("m")) * 60)
                b_ts = (int(mkt_time) // base_sec) * base_sec
                last_b = bars[-1]
                if b_ts == int(last_b[0]):
                    last_b[2] = max(last_b[2], float(mkt_price))
                    last_b[3] = min(last_b[3], float(mkt_price))
                    last_b[4] = float(mkt_price)
                elif b_ts > int(last_b[0]) and (b_ts - int(last_b[0])) <= base_sec * 4:
                    bars.append([b_ts, float(mkt_price), float(mkt_price), float(mkt_price), float(mkt_price), 0.0])

            self._cache[cache_key] = (time.monotonic() + ttl, bars, meta)
            return bars, meta

    async def get_latest_ticker(self, yahoo_symbol: str) -> dict[str, Any]:
        bars_1d, meta = await self.fetch_base(yahoo_symbol, "1d", allow_stale=True)
        bars_1m, meta_1m = await self.fetch_base(yahoo_symbol, "1m", allow_stale=True)
        m = meta_1m or meta
        price = m.get("regularMarketPrice")
        if not isinstance(price, (int, float)) or price <= 0:
            if bars_1m:
                price = bars_1m[-1][4]
            elif bars_1d:
                price = bars_1d[-1][4]
            else:
                price = 0.0
        prev_close = m.get("chartPreviousClose") or m.get("previousClose")
        if not isinstance(prev_close, (int, float)) or prev_close <= 0:
            prev_close = bars_1d[-2][4] if len(bars_1d) >= 2 else price
        open_p = bars_1d[-1][1] if bars_1d else prev_close
        high_p = max(bars_1d[-1][2], price) if bars_1d else price
        low_p = min(bars_1d[-1][3], price) if bars_1d else price
        vol = bars_1d[-1][5] if bars_1d else 0.0
        ts_ms = int((m.get("regularMarketTime") or time.time()) * 1000)
        return {
            "price": float(price),
            "prevClose": float(prev_close),
            "open": float(open_p),
            "high": float(high_p),
            "low": float(low_p),
            "volume": float(vol),
            "timeMs": ts_ms,
        }


# ---------------------------------------------------------------------------
# Merged Historical + Live Service
# ---------------------------------------------------------------------------
archive_store = LocalArchiveStore(ARCHIVE_ROOT)
yahoo_feed = YahooFeed()


def resolve_symbol(raw_symbol: str) -> Optional[dict[str, Any]]:
    canonical = ALIAS_MAP.get(raw_symbol.upper().strip())
    return SYMBOLS.get(canonical) if canonical else None


def fill_continuous_bars(
    bars: list[list[float]],
    interval: str,
    limit: int,
    forward: bool,
) -> list[list[float]]:
    """
    Locus validates Crypto (Binance Spot) klines as a 24/7 continuous series
    with zero internal timestamp gaps (otherwise it rejects the chart with
    `incomplete candle history: Missing regular-session candles after ...`).

    For closed-market / CME daily maintenance / weekend slots, synthesize
    zero-volume flat continuation bars (O=H=L=C=prev_close, V=0), bounded
    strictly to `limit` bars in O(limit) time.
    """
    if len(bars) <= 1 or interval == "1M":
        return bars[:limit] if forward else bars[-limit:]

    step = INTERVAL_SECONDS[interval]

    if forward:
        out: list[list[float]] = [bars[0]]
        for b in bars[1:]:
            if len(out) >= limit:
                break
            prev = out[-1]
            t_prev = int(prev[0])
            t_curr = int(b[0])
            prev_c = float(prev[4])
            t = t_prev + step
            while t < t_curr and len(out) < limit:
                out.append([t, prev_c, prev_c, prev_c, prev_c, 0.0])
                t += step
            if len(out) < limit:
                out.append(b)
        return out[:limit]

    # Backward from the newest bar, guaranteeing at most `limit` contiguous bars
    rev: list[list[float]] = [bars[-1]]
    for idx in range(len(bars) - 2, -1, -1):
        if len(rev) >= limit:
            break
        b = bars[idx]
        t_next = int(rev[-1][0])
        t_curr = int(b[0])
        fill_c = float(b[4])
        t = t_next - step
        while t > t_curr and len(rev) < limit:
            rev.append([t, fill_c, fill_c, fill_c, fill_c, 0.0])
            t -= step
        if len(rev) < limit:
            rev.append(b)
    rev.reverse()
    return rev[-limit:]


async def get_merged_klines(
    cfg: dict[str, Any],
    interval: str,
    start_ms: Optional[int],
    end_ms: Optional[int],
    limit: int,
) -> list[list[float]]:
    start_sec = start_ms // 1000 if start_ms is not None else None
    end_sec = end_ms // 1000 if end_ms is not None else None

    arch_sym = cfg["archiveSymbol"]
    y_sym = cfg["yahooSymbol"]
    arch_first, arch_last = archive_store.get_archive_bounds(arch_sym)

    # Determine whether we need archive, live Yahoo, or both
    need_archive = arch_last > 0 and (start_sec is None or start_sec <= arch_last)
    need_live = end_sec is None or end_sec > arch_last

    live_bars: list[list[float]] = []
    if need_live:
        raw_live, _ = await yahoo_feed.fetch_base(y_sym, interval, allow_stale=True)
        if raw_live:
            agg_live = aggregate_bars(raw_live, interval)
            # Only take Yahoo bars strictly after local archive ends to avoid duplicate overlap
            live_bars = [b for b in agg_live if int(b[0]) > arch_last]
            if start_sec is not None:
                live_bars = [b for b in live_bars if int(b[0]) >= start_sec]
            if end_sec is not None:
                live_bars = [b for b in live_bars if int(b[0]) <= end_sec]

    # Fast path: scrolling/live request completely satisfied by live_bars
    if start_sec is None and len(live_bars) >= limit:
        return fill_continuous_bars(live_bars, interval, limit, forward=False)

    arch_bars: list[list[float]] = []
    if need_archive:
        arch_end = min(end_sec, arch_last) if end_sec is not None else arch_last
        if start_sec is not None:
            arch_bars = archive_store.query_bars(arch_sym, interval, start_sec, arch_end, limit)
        else:
            remain = max(1, limit - len(live_bars))
            arch_bars = archive_store.query_bars(arch_sym, interval, None, arch_end, remain)

    # Merge deduplicated by timestamp
    merged_map: dict[int, list[float]] = {}
    for b in arch_bars:
        merged_map[int(b[0])] = b
    for b in live_bars:
        merged_map[int(b[0])] = b

    merged = [merged_map[k] for k in sorted(merged_map)]
    return fill_continuous_bars(merged, interval, limit, forward=(start_sec is not None))


def format_binance_kline(bar: list[float], interval: str, decimals: int) -> list[Any]:
    open_ms = int(bar[0]) * 1000
    step_sec = INTERVAL_SECONDS[interval]
    if interval == "1M":
        dt = datetime.datetime.fromtimestamp(int(bar[0]), datetime.timezone.utc)
        ny = dt.year + (1 if dt.month == 12 else 0)
        nm = 1 if dt.month == 12 else dt.month + 1
        close_ms = int(datetime.datetime(ny, nm, 1, tzinfo=datetime.timezone.utc).timestamp()) * 1000 - 1
    else:
        close_ms = open_ms + step_sec * 1000 - 1
    fmt = f"{{:.{decimals}f}}"
    o_s = fmt.format(bar[1])
    h_s = fmt.format(bar[2])
    l_s = fmt.format(bar[3])
    c_s = fmt.format(bar[4])
    v_s = f"{bar[5]:.4f}"
    qv_s = f"{bar[5] * bar[4]:.4f}"
    return [
        open_ms,
        o_s,
        h_s,
        l_s,
        c_s,
        v_s,
        close_ms,
        qv_s,
        0,
        "0.0000",
        "0.0000",
        "0",
    ]


def build_symbol_info(cfg: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": cfg["symbol"],
        "status": "TRADING",
        "baseAsset": cfg["baseAsset"],
        "baseAssetPrecision": 8,
        "quoteAsset": cfg["quoteAsset"],
        "quotePrecision": 8,
        "quoteAssetPrecision": 8,
        "baseCommissionPrecision": 8,
        "quoteCommissionPrecision": 8,
        "orderTypes": ["LIMIT", "MARKET"],
        "icebergAllowed": False,
        "ocoAllowed": False,
        "quoteOrderQtyMarketAllowed": True,
        "allowTrailingStop": False,
        "cancelReplaceAllowed": False,
        "isSpotTradingAllowed": True,
        "isMarginTradingAllowed": False,
        "filters": [
            {
                "filterType": "PRICE_FILTER",
                "minPrice": cfg["tickSize"],
                "maxPrice": "1000000.00",
                "tickSize": cfg["tickSize"],
            },
            {
                "filterType": "LOT_SIZE",
                "minQty": cfg["stepSize"],
                "maxQty": "1000000.000",
                "stepSize": cfg["stepSize"],
            },
            {
                "filterType": "NOTIONAL",
                "minNotional": "1.00",
                "applyMinToMarket": False,
                "maxNotional": "100000000.00",
                "applyMaxToMarket": False,
                "avgPriceMins": 5,
            },
        ],
        "permissions": ["SPOT"],
        "permissionSets": [["SPOT"]],
    }


def build_24hr_ticker(cfg: dict[str, Any], t: dict[str, Any]) -> dict[str, Any]:
    dec = cfg["decimals"]
    fmt = f"{{:.{dec}f}}"
    price = t["price"]
    prev = t["prevClose"] or price
    change = price - prev
    pct = (change / prev * 100.0) if prev > 0 else 0.0
    tick = float(cfg["tickSize"])
    now_ms = int(time.time() * 1000)
    return {
        "symbol": cfg["symbol"],
        "priceChange": fmt.format(change),
        "priceChangePercent": f"{pct:.3f}",
        "weightedAvgPrice": fmt.format(price),
        "prevClosePrice": fmt.format(prev),
        "lastPrice": fmt.format(price),
        "lastQty": "1.0000",
        "bidPrice": fmt.format(price),
        "bidQty": "10.0000",
        "askPrice": fmt.format(price + tick),
        "askQty": "10.0000",
        "openPrice": fmt.format(t["open"]),
        "highPrice": fmt.format(t["high"]),
        "lowPrice": fmt.format(t["low"]),
        "volume": f"{t['volume']:.4f}",
        "quoteVolume": f"{t['volume'] * price:.4f}",
        "openTime": now_ms - 86400 * 1000,
        "closeTime": t["timeMs"],
        "firstId": 1,
        "lastId": 100,
        "count": 100,
    }


# ---------------------------------------------------------------------------
# FastAPI App (Binance Spot REST + WebSocket)
# ---------------------------------------------------------------------------
app = FastAPI(title="Locus Local Gold & NQ Gateway", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    t0 = time.monotonic()
    resp = await call_next(request)
    dt_ms = (time.monotonic() - t0) * 1000
    log.info("%s %s%s -> %d (%.1fms)", request.method, request.url.path, f"?{request.url.query}" if request.url.query else "", resp.status_code, dt_ms)
    return resp


@app.on_event("shutdown")
async def on_shutdown() -> None:
    await yahoo_feed.close()


@app.get("/")
async def root():
    return {
        "service": "locus-local-gold-nq-gateway",
        "protocol": "binance-spot",
        "symbols": list(SYMBOLS.keys()),
        "serverTime": int(time.time() * 1000),
    }


@app.get("/api/v3/ping")
async def ping():
    return {}


@app.get("/api/v3/time")
async def server_time():
    return {"serverTime": int(time.time() * 1000)}


@app.get("/api/v3/exchangeInfo")
async def exchange_info(
    symbol: Optional[str] = Query(default=None),
    symbols: Optional[str] = Query(default=None),
):
    selected: list[dict[str, Any]] = []
    if symbol:
        cfg = resolve_symbol(symbol)
        if not cfg:
            return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)
        selected.append(build_symbol_info(cfg))
    elif symbols:
        try:
            sym_list = json.loads(symbols)
        except Exception:
            sym_list = [s.strip() for s in symbols.split(",") if s.strip()]
        for s in sym_list:
            cfg = resolve_symbol(str(s))
            if cfg:
                selected.append(build_symbol_info(cfg))
    else:
        for cfg in SYMBOLS.values():
            selected.append(build_symbol_info(cfg))

    return {
        "timezone": "UTC",
        "serverTime": int(time.time() * 1000),
        "rateLimits": [],
        "exchangeFilters": [],
        "symbols": selected,
    }


@app.get("/api/v3/klines")
@app.get("/api/v3/uiKlines")
async def klines(
    symbol: str = Query(...),
    interval: str = Query(...),
    startTime: Optional[int] = Query(default=None),
    endTime: Optional[int] = Query(default=None),
    limit: int = Query(default=500, ge=1, le=1500),
):
    if interval not in INTERVAL_SECONDS:
        return JSONResponse({"code": -1120, "msg": "Invalid interval."}, status_code=400)
    cfg = resolve_symbol(symbol)
    if not cfg:
        return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)

    bars = await get_merged_klines(cfg, interval, startTime, endTime, limit)
    return [format_binance_kline(b, interval, cfg["decimals"]) for b in bars]


@app.get("/api/v3/ticker/price")
async def ticker_price(
    symbol: Optional[str] = Query(default=None),
    symbols: Optional[str] = Query(default=None),
):
    if symbol:
        cfg = resolve_symbol(symbol)
        if not cfg:
            return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)
        t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
        return {"symbol": cfg["symbol"], "price": f"{t['price']:.{cfg['decimals']}f}"}

    targets = list(SYMBOLS.values())
    if symbols:
        try:
            sym_list = json.loads(symbols)
        except Exception:
            sym_list = [s.strip() for s in symbols.split(",") if s.strip()]
        targets = [c for s in sym_list if (c := resolve_symbol(str(s)))]

    tickers = await asyncio.gather(*(yahoo_feed.get_latest_ticker(c["yahooSymbol"]) for c in targets))
    return [
        {"symbol": c["symbol"], "price": f"{t['price']:.{c['decimals']}f}"}
        for c, t in zip(targets, tickers)
    ]


@app.get("/api/v3/ticker/24hr")
async def ticker_24hr(
    symbol: Optional[str] = Query(default=None),
    symbols: Optional[str] = Query(default=None),
):
    if symbol:
        cfg = resolve_symbol(symbol)
        if not cfg:
            return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)
        t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
        return build_24hr_ticker(cfg, t)

    targets = list(SYMBOLS.values())
    if symbols:
        try:
            sym_list = json.loads(symbols)
        except Exception:
            sym_list = [s.strip() for s in symbols.split(",") if s.strip()]
        targets = [c for s in sym_list if (c := resolve_symbol(str(s)))]

    tickers = await asyncio.gather(*(yahoo_feed.get_latest_ticker(c["yahooSymbol"]) for c in targets))
    return [build_24hr_ticker(c, t) for c, t in zip(targets, tickers)]


@app.get("/api/v3/ticker/bookTicker")
async def book_ticker(symbol: Optional[str] = Query(default=None)):
    if symbol:
        cfg = resolve_symbol(symbol)
        if not cfg:
            return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)
        t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
        tick = float(cfg["tickSize"])
        return {
            "symbol": cfg["symbol"],
            "bidPrice": f"{t['price']:.{cfg['decimals']}f}",
            "bidQty": "10.0000",
            "askPrice": f"{t['price'] + tick:.{cfg['decimals']}f}",
            "askQty": "10.0000",
        }
    targets = list(SYMBOLS.values())
    tickers = await asyncio.gather(*(yahoo_feed.get_latest_ticker(c["yahooSymbol"]) for c in targets))
    out = []
    for c, t in zip(targets, tickers):
        tick = float(c["tickSize"])
        out.append({
            "symbol": c["symbol"],
            "bidPrice": f"{t['price']:.{c['decimals']}f}",
            "bidQty": "10.0000",
            "askPrice": f"{t['price'] + tick:.{c['decimals']}f}",
            "askQty": "10.0000",
        })
    return out


@app.get("/api/v3/depth")
async def depth(symbol: str = Query(...), limit: int = Query(default=20)):
    cfg = resolve_symbol(symbol)
    if not cfg:
        return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)
    t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
    tick = float(cfg["tickSize"])
    dec = cfg["decimals"]
    return {
        "lastUpdateId": int(time.time()),
        "bids": [[f"{t['price'] - i * tick:.{dec}f}", "10.0000"] for i in range(min(limit, 5))],
        "asks": [[f"{t['price'] + (i + 1) * tick:.{dec}f}", "10.0000"] for i in range(min(limit, 5))],
    }


@app.get("/api/v3/trades")
async def trades(symbol: str = Query(...), limit: int = Query(default=10)):
    cfg = resolve_symbol(symbol)
    if not cfg:
        return JSONResponse({"code": -1121, "msg": "Invalid symbol."}, status_code=400)
    t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
    return [
        {
            "id": int(t["timeMs"] // 1000),
            "price": f"{t['price']:.{cfg['decimals']}f}",
            "qty": "1.0000",
            "quoteQty": f"{t['price']:.{cfg['decimals']}f}",
            "time": t["timeMs"],
            "isBuyerMaker": False,
            "isBestMatch": True,
        }
    ]


# Yahoo Finance interval string -> our internal Binance-style interval key
YAHOO_TO_INTERVAL: dict[str, str] = {
    "1m": "1m",
    "2m": "1m",
    "3m": "3m",
    "5m": "5m",
    "15m": "15m",
    "30m": "30m",
    "60m": "1h",
    "1h": "1h",
    "2h": "2h",
    "4h": "4h",
    "1d": "1d",
    "5d": "1w",
    "1wk": "1w",
    "1w": "1w",
    "1mo": "1M",
    "1M": "1M",
}

YAHOO_RANGE_SECONDS: dict[str, int] = {
    "1d": 86400,
    "2d": 2 * 86400,
    "5d": 5 * 86400,
    "7d": 7 * 86400,
    "1mo": 31 * 86400,
    "3mo": 93 * 86400,
    "6mo": 186 * 86400,
    "1y": 366 * 86400,
    "2y": 731 * 86400,
    "5y": 1827 * 86400,
    "10y": 3653 * 86400,
    "ytd": 366 * 86400,
    "max": 20 * 366 * 86400,
}

YAHOO_LOCAL_MAP: dict[str, str] = {
    "GC=F": "XAUUSDT",
    "XAUUSD=X": "XAUUSDT",
    "XAUUSD": "XAUUSDT",
    "NQ=F": "NQUSDT",
    "NQ": "NQUSDT",
    "EURUSD=X": "EURUSDT",
    "EURUSD": "EURUSDT",
    "GBPUSD=X": "GBPUSDT",
    "GBPUSD": "GBPUSDT",
    "USDJPY=X": "USDJPYUSDT",
    "JPY=X": "USDJPYUSDT",
    "USDJPY": "USDJPYUSDT",
    "AUDUSD=X": "AUDUSDT",
    "AUDUSD": "AUDUSDT",
    "USDCAD=X": "USDCADUSDT",
    "CAD=X": "USDCADUSDT",
    "USDCAD": "USDCADUSDT",
}


async def get_raw_merged_bars(
    cfg: dict[str, Any],
    interval: str,
    start_sec: Optional[int],
    end_sec: Optional[int],
    limit: int = 50000,
) -> tuple[list[list[float]], dict[str, Any]]:
    """
    Return merged local archive (2015-2025) + live Yahoo (2026-now) bars
    WITHOUT synthetic weekend/holiday flat bars (native futures/traditional calendar).
    """
    arch_sym = cfg["archiveSymbol"]
    y_sym = cfg["yahooSymbol"]
    _, arch_last = archive_store.get_archive_bounds(arch_sym)

    need_archive = arch_last > 0 and (start_sec is None or start_sec <= arch_last)
    need_live = end_sec is None or end_sec > arch_last

    live_bars: list[list[float]] = []
    meta: dict[str, Any] = {}
    if need_live:
        raw_live, meta = await yahoo_feed.fetch_base(y_sym, interval, allow_stale=True)
        if raw_live:
            agg_live = aggregate_bars(raw_live, interval)
            live_bars = [b for b in agg_live if int(b[0]) > arch_last]
            if start_sec is not None:
                live_bars = [b for b in live_bars if int(b[0]) >= start_sec]
            if end_sec is not None:
                live_bars = [b for b in live_bars if int(b[0]) <= end_sec]
    else:
        _, meta = await yahoo_feed.fetch_base(y_sym, "1d", allow_stale=True)

    arch_bars: list[list[float]] = []
    if need_archive:
        arch_end = min(end_sec, arch_last) if end_sec is not None else arch_last
        arch_bars = archive_store.query_bars(arch_sym, interval, start_sec, arch_end, limit)

    merged_map: dict[int, list[float]] = {}
    for b in arch_bars:
        merged_map[int(b[0])] = b
    for b in live_bars:
        merged_map[int(b[0])] = b

    merged = [merged_map[k] for k in sorted(merged_map)]
    if len(merged) > limit:
        merged = merged[:limit] if start_sec is not None else merged[-limit:]
    return merged, meta


# ---------------------------------------------------------------------------
# Yahoo Finance Compatible Endpoints (for Locus "美股 / 外盘期货" Custom API)
# Skips weekends/holidays natively so Friday connects directly to Monday!
# ---------------------------------------------------------------------------
@app.get("/v8/finance/chart/{symbol:path}")
async def yahoo_chart(symbol: str, request: Request):
    sym_upper = symbol.upper().strip()
    canonical = YAHOO_LOCAL_MAP.get(sym_upper)

    # Non-Gold/NQ symbols (including Locus auto-detection probes like AAPL)
    # are transparently proxied to official Yahoo Finance.
    if not canonical:
        qs = request.url.query
        upstream = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}" + (f"?{qs}" if qs else "")
        try:
            session = await yahoo_feed._get_session()
            async with session.get(upstream) as resp:
                body = await resp.read()
                return Response(
                    content=body,
                    status_code=resp.status,
                    media_type=resp.headers.get("content-type", "application/json"),
                )
        except Exception as exc:
            log.warning("Yahoo proxy error for %s: %s", symbol, exc)
            return JSONResponse({"chart": {"result": None, "error": {"code": "Bad Gateway", "description": str(exc)}}}, status_code=502)

    cfg = SYMBOLS[canonical]
    qp = request.query_params
    raw_iv = qp.get("interval", "1d")
    interval = YAHOO_TO_INTERVAL.get(raw_iv, "1d")
    rng = qp.get("range")
    p1_raw = qp.get("period1")
    p2_raw = qp.get("period2")
    now_sec = int(time.time())

    start_sec: Optional[int] = None
    end_sec: Optional[int] = None
    if p1_raw is not None:
        try:
            start_sec = int(float(p1_raw))
        except ValueError:
            pass
    if p2_raw is not None:
        try:
            end_sec = int(float(p2_raw))
        except ValueError:
            pass
    if start_sec is None and rng:
        span = YAHOO_RANGE_SECONDS.get(rng.lower())
        if span is not None:
            # On holidays (e.g. Jan 1), 1d/5d range can miss the last trading week; widen slightly
            if raw_iv == "1m" and span < 7 * 86400:
                span = 7 * 86400
            start_sec = now_sec - span
            end_sec = now_sec
    if start_sec is None and end_sec is None:
        # Default fallback window
        default_span = 365 * 86400 if interval in ("1d", "1w", "1M") else (60 * 86400 if interval in ("1h", "2h", "4h") else 7 * 86400)
        start_sec = now_sec - default_span
        end_sec = now_sec

    bars, raw_meta = await get_raw_merged_bars(cfg, interval, start_sec, end_sec, limit=50000)

    # If a short holiday window returned empty, fall back to latest 500 real bars
    if not bars and (end_sec is None or end_sec >= now_sec - 10 * 86400):
        bars, raw_meta = await get_raw_merged_bars(cfg, interval, None, end_sec, limit=500)

    dec = cfg["decimals"]
    timestamps = [int(b[0]) for b in bars]
    opens = [round(float(b[1]), dec) for b in bars]
    highs = [round(float(b[2]), dec) for b in bars]
    lows = [round(float(b[3]), dec) for b in bars]
    closes = [round(float(b[4]), dec) for b in bars]
    volumes = [int(round(float(b[5]))) for b in bars]

    meta = dict(raw_meta) if raw_meta else {}
    meta.setdefault("currency", "USD")
    meta["symbol"] = sym_upper
    meta.setdefault("exchangeName", cfg["exchangeName"])
    meta.setdefault("fullExchangeName", cfg["fullExchangeName"])
    meta.setdefault("instrumentType", cfg["instrumentType"])
    meta["firstTradeDate"] = 1420070400  # 2015-01-01 UTC
    meta["dataGranularity"] = raw_iv
    if rng:
        meta["range"] = rng
    if bars:
        meta.setdefault("regularMarketPrice", closes[-1])
        meta.setdefault("regularMarketTime", timestamps[-1])
        meta.setdefault("chartPreviousClose", opens[0])
    meta.setdefault("priceHint", dec)
    meta.setdefault("gmtoffset", -18000)
    meta.setdefault("timezone", "EST")
    meta.setdefault("exchangeTimezoneName", "America/New_York")

    indicators: dict[str, Any] = {
        "quote": [{
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": volumes,
        }]
    }
    if interval in ("1d", "1w", "1M"):
        indicators["adjclose"] = [{"adjclose": closes}]

    return {
        "chart": {
            "result": [{
                "meta": meta,
                "timestamp": timestamps,
                "indicators": indicators,
            }],
            "error": None,
        }
    }


@app.get("/v8/finance/spark")
async def yahoo_spark(request: Request):
    raw_syms = request.query_params.get("symbols", "")
    sym_list = [s.strip() for s in raw_syms.split(",") if s.strip()]
    raw_iv = request.query_params.get("interval", "5m")
    iv = YAHOO_TO_INTERVAL.get(raw_iv, "5m")
    granularity = INTERVAL_SECONDS.get(iv, 300)

    local_syms = [s for s in sym_list if s.upper() in YAHOO_LOCAL_MAP]
    remote_syms = [s for s in sym_list if s.upper() not in YAHOO_LOCAL_MAP]

    result: dict[str, Any] = {}

    for sym in local_syms:
        cfg = SYMBOLS[YAHOO_LOCAL_MAP[sym.upper()]]
        dec = cfg["decimals"]
        t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
        bars, _ = await yahoo_feed.fetch_base(cfg["yahooSymbol"], iv, allow_stale=True)
        recent = bars[-200:] if bars else []
        prev_c = round(t["prevClose"], dec)
        price = round(t["price"], dec)
        chg = round(price - prev_c, dec)
        pct = round((chg / prev_c * 100.0), 4) if prev_c > 0 else 0.0
        result[sym] = {
            "timestamp": [int(b[0]) for b in recent],
            "close": [round(float(b[4]), dec) for b in recent],
            "start": int(recent[0][0]) if recent else None,
            "end": int(recent[-1][0]) if recent else None,
            "symbol": sym,
            "dataGranularity": granularity,
            "previousClose": prev_c,
            "chartPreviousClose": prev_c,
            "fulldayPrice": price,
            "fulldayChange": chg,
            "fulldayChangePercent": pct,
        }

    if remote_syms:
        qp = dict(request.query_params)
        qp["symbols"] = ",".join(remote_syms)
        from urllib.parse import urlencode
        upstream = f"https://query1.finance.yahoo.com/v8/finance/spark?{urlencode(qp)}"
        try:
            session = await yahoo_feed._get_session()
            async with session.get(upstream) as resp:
                if resp.status == 200:
                    remote_data = await resp.json()
                    if isinstance(remote_data, dict):
                        result.update(remote_data)
        except Exception as exc:
            log.warning("Yahoo spark proxy error: %s", exc)

    return result


@app.get("/v7/finance/quote")
@app.get("/v6/finance/quote")
@app.get("/v1/finance/search")
async def yahoo_passthrough(request: Request):
    qs = request.url.query
    upstream = f"https://query1.finance.yahoo.com{request.url.path}" + (f"?{qs}" if qs else "")
    try:
        session = await yahoo_feed._get_session()
        async with session.get(upstream) as resp:
            body = await resp.read()
            return Response(
                content=body,
                status_code=resp.status,
                media_type=resp.headers.get("content-type", "application/json"),
            )
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


# ---------------------------------------------------------------------------
# Binance Spot WebSocket Push (/ws, /ws/{stream}, /stream)
# ---------------------------------------------------------------------------
async def _build_stream_event(stream_name: str) -> Optional[dict[str, Any]]:
    if "@" not in stream_name:
        return None
    raw_sym, channel = stream_name.split("@", 1)
    cfg = resolve_symbol(raw_sym)
    if not cfg:
        return None
    dec = cfg["decimals"]
    fmt = f"{{:.{dec}f}}"
    now_ms = int(time.time() * 1000)

    if channel.startswith("kline_"):
        iv = channel[len("kline_"):]
        if iv not in INTERVAL_SECONDS:
            return None
        bars = await get_merged_klines(cfg, iv, None, None, 1)
        if not bars:
            return None
        b = bars[-1]
        k = format_binance_kline(b, iv, dec)
        return {
            "e": "kline",
            "E": now_ms,
            "s": cfg["symbol"],
            "k": {
                "t": k[0],
                "T": k[6],
                "s": cfg["symbol"],
                "i": iv,
                "f": 0,
                "L": 0,
                "o": k[1],
                "c": k[4],
                "h": k[2],
                "l": k[3],
                "v": k[5],
                "n": 0,
                "x": False,
                "q": k[7],
                "V": "0.0000",
                "Q": "0.0000",
                "B": "0",
            },
        }
    if channel in ("miniTicker", "ticker", "bookTicker"):
        t = await yahoo_feed.get_latest_ticker(cfg["yahooSymbol"])
        tick = float(cfg["tickSize"])
        if channel == "bookTicker":
            return {
                "u": now_ms,
                "s": cfg["symbol"],
                "b": fmt.format(t["price"]),
                "B": "10.0000",
                "a": fmt.format(t["price"] + tick),
                "A": "10.0000",
            }
        return {
            "e": "24hrMiniTicker",
            "E": now_ms,
            "s": cfg["symbol"],
            "c": fmt.format(t["price"]),
            "o": fmt.format(t["open"]),
            "h": fmt.format(t["high"]),
            "l": fmt.format(t["low"]),
            "v": f"{t['volume']:.4f}",
            "q": f"{t['volume'] * t['price']:.4f}",
        }
    return None


async def _handle_ws(ws: WebSocket, initial_streams: list[str], combined: bool) -> None:
    await ws.accept()
    streams: set[str] = set(s for s in initial_streams if s)
    log.info("WS connected (combined=%s, initial=%s)", combined, list(streams))

    async def reader():
        while True:
            msg = await ws.receive_json()
            method = msg.get("method")
            params = msg.get("params") or []
            req_id = msg.get("id")
            if method == "SUBSCRIBE":
                for p in params:
                    streams.add(str(p))
                await ws.send_json({"result": None, "id": req_id})
            elif method == "UNSUBSCRIBE":
                for p in params:
                    streams.discard(str(p))
                await ws.send_json({"result": None, "id": req_id})
            elif method == "LIST_SUBSCRIPTIONS":
                await ws.send_json({"result": sorted(streams), "id": req_id})

    async def pusher():
        while True:
            for s in list(streams):
                ev = await _build_stream_event(s)
                if ev:
                    payload = {"stream": s, "data": ev} if combined else ev
                    await ws.send_json(payload)
            await asyncio.sleep(2.5)

    read_task = asyncio.create_task(reader())
    push_task = asyncio.create_task(pusher())
    try:
        done, pending = await asyncio.wait(
            [read_task, push_task], return_when=asyncio.FIRST_EXCEPTION
        )
        for task in pending:
            task.cancel()
        for task in done:
            exc = task.exception()
            if exc and not isinstance(exc, (WebSocketDisconnect, asyncio.CancelledError)):
                log.debug("WS task ended: %s", exc)
    finally:
        read_task.cancel()
        push_task.cancel()


@app.websocket("/ws")
async def ws_root(ws: WebSocket):
    await _handle_ws(ws, [], combined=False)


@app.websocket("/ws/{stream_name}")
async def ws_single(ws: WebSocket, stream_name: str):
    await _handle_ws(ws, [stream_name], combined=False)


@app.websocket("/stream")
async def ws_combined(ws: WebSocket):
    raw = ws.query_params.get("streams", "")
    streams = [s.strip() for s in raw.split("/") if s.strip()]
    await _handle_ws(ws, streams, combined=True)


if __name__ == "__main__":
    log.info("Starting Locus Gold & NQ Gateway on http://%s:%d", HOST, PORT)
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")
