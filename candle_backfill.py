"""
candle_backfill.py — Fill historical CSV gaps from Pocket Option.

Reuses PO protocol: get_candles(asset, 60, count). Converts UTC → MT4
time using main_runner._get_offset_seconds(). Never touches the current
FORMING candle. Atomic file replacement.
"""
from __future__ import annotations

import asyncio
import csv
import math
import os
import tempfile

from bridge_quality import (
    DEFAULT_LOOKBACK, TF_SECONDS, active_assets, default_csv_path,
    mt4_offset_seconds, now_utc_ts, quality_report,
)

MAX_FETCH_COUNT = 600
MAX_RETRY_ROUNDS = 2


def _read_csv_dict(csv_path: str) -> dict[int, dict]:
    out: dict[int, dict] = {}
    if not os.path.isfile(csv_path):
        return out
    try:
        with open(csv_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.reader(f):
                if len(row) < 5 or row[0].strip().lower() == "time":
                    continue
                try:
                    ts = int(float(row[0]))
                    o, h, l, cl = map(float, row[1:5])
                    v = float(row[5]) if len(row) > 5 and row[5].strip() else 0.0
                except (ValueError, TypeError):
                    continue
                if ts <= 0: continue
                if not all(math.isfinite(x) and x > 0 for x in (o, h, l, cl)): continue
                if not math.isfinite(v) or v < 0: continue
                if h < max(o, cl, l) or l > min(o, cl, h): continue
                out[ts] = {"time": ts, "open": o, "high": h,
                           "low": l, "close": cl, "volume": v}
    except OSError:
        pass
    return out


def _write_csv_dict(csv_path: str, candles: dict[int, dict]) -> bool:
    directory = os.path.dirname(os.path.abspath(csv_path)) or "."
    os.makedirs(directory, exist_ok=True)
    tmp = None
    try:
        fd, tmp = tempfile.mkstemp(
            prefix="." + os.path.basename(csv_path) + ".",
            suffix=".tmp", dir=directory,
        )
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["Time", "Open", "High", "Low", "Close", "Volume"])
            for ts in sorted(candles):
                c = candles[ts]
                w.writerow([c["time"], c["open"], c["high"],
                            c["low"], c["close"], c.get("volume", 0.0)])
        os.replace(tmp, csv_path)
        return True
    except OSError as e:
        print(f"[backfill] write error: {e}")
        if tmp and os.path.exists(tmp):
            try: os.unlink(tmp)
            except OSError: pass
        return False


def merge_rows_into_csv(csv_path, rows, now_utc=None, offset_sec=None) -> int:
    if now_utc is None: now_utc = now_utc_ts()
    if offset_sec is None: offset_sec = mt4_offset_seconds()
    forming_open = ((now_utc + offset_sec) // TF_SECONDS) * TF_SECONDS

    existing = _read_csv_dict(csv_path)
    added = 0
    for r in rows:
        ts = int(r["time"])
        if ts >= forming_open: continue
        if ts in existing: continue
        existing[ts] = r
        added += 1
    if added:
        _write_csv_dict(csv_path, existing)
    return added


async def _create_client_async():
    try:
        from po_auth import extract_auth
        from po_client import PocketOptionClient
    except Exception as e:
        print(f"[backfill] PO imports unavailable: {e}")
        return None
    try:
        auth = extract_auth()
        client = PocketOptionClient(auth, debug=False)
        if not await client.connect():
            print("[backfill] PO connect failed")
            return None
        return client
    except Exception as e:
        print(f"[backfill] PO connect exception: {type(e).__name__}: {e}")
        return None


async def _fetch_via_client(client, asset, target_count) -> list[dict]:
    try:
        candles = await client.get_candles(asset, TF_SECONDS, target_count)
    except Exception as e:
        print(f"[backfill] {asset}: get_candles failed: {type(e).__name__}: {e}")
        return []
    if not candles:
        return []
    offset = mt4_offset_seconds()
    out = []
    for c in candles:
        try:
            utc_ts = int(c.timestamp.timestamp())
            mt4_ts = ((utc_ts + offset) // TF_SECONDS) * TF_SECONDS
            o, h, l, cl = float(c.open), float(c.high), float(c.low), float(c.close)
            v = float(c.volume or 0.0)
        except Exception:
            continue
        if mt4_ts <= 0: continue
        if not all(math.isfinite(x) and x > 0 for x in (o, h, l, cl)): continue
        if not math.isfinite(v) or v < 0: continue
        if h < max(o, cl, l) or l > min(o, cl, h): continue
        out.append({"time": mt4_ts, "open": o, "high": h,
                    "low": l, "close": cl, "volume": v})
    return out


def fetch_candles_from_platform(asset, target_count=MAX_FETCH_COUNT) -> list[dict]:
    loop = asyncio.new_event_loop()
    try:
        client = loop.run_until_complete(_create_client_async())
        if client is None: return []
        try:
            return loop.run_until_complete(_fetch_via_client(client, asset, target_count))
        finally:
            try: loop.run_until_complete(client.disconnect())
            except Exception: pass
    finally:
        try: loop.run_until_complete(loop.shutdown_asyncgens())
        except Exception: pass
        loop.close()


async def _backfill_one(client, asset, csv_path, lookback, fetch_count) -> bool:
    for attempt in range(1, MAX_RETRY_ROUNDS + 1):
        report = quality_report(csv_path=csv_path, asset=asset, lookback=lookback)
        cov = report["coverage"]
        if cov["ok"]:
            print(f"[backfill] {asset}: coverage OK ({cov['present_count']} candles)")
            return True
        print(f"[backfill] {asset}: attempt {attempt}/{MAX_RETRY_ROUNDS} "
              f"missing={cov['missing_count']} window=[{cov['from_ts']}..{cov['to_ts']}]")
        rows = await _fetch_via_client(client, asset, fetch_count)
        if not rows:
            print(f"[backfill] {asset}: PO returned 0 candles")
            continue
        filtered = [r for r in rows if cov["from_ts"] <= r["time"] <= cov["to_ts"]]
        added = merge_rows_into_csv(csv_path, filtered)
        print(f"[backfill] {asset}: fetched={len(rows)} "
              f"in_window={len(filtered)} merged_new={added}")
    return quality_report(csv_path=csv_path, asset=asset,
                          lookback=lookback)["coverage"]["ok"]


async def _backfill_all_async(assets, lookback, fetch_count) -> bool:
    client = await _create_client_async()
    if client is None: return False
    try:
        ok_all = True
        for asset in assets:
            ok = await _backfill_one(client, asset, default_csv_path(asset),
                                     lookback, fetch_count)
            if not ok: ok_all = False
        return ok_all
    finally:
        try: await client.disconnect()
        except Exception: pass


def backfill_if_needed(csv_path=None, asset=None,
                       lookback=DEFAULT_LOOKBACK) -> bool:
    fetch_count = min(MAX_FETCH_COUNT, max(lookback + 100, 200))

    if asset is not None or csv_path is not None:
        if csv_path is None:
            csv_path = default_csv_path(asset)  # type: ignore[arg-type]
        if asset is None:
            asset = os.path.basename(csv_path).replace("_M1.csv", "")
        loop = asyncio.new_event_loop()
        try:
            client = loop.run_until_complete(_create_client_async())
            if client is None: return False
            try:
                return loop.run_until_complete(
                    _backfill_one(client, asset, csv_path, lookback, fetch_count))
            finally:
                try: loop.run_until_complete(client.disconnect())
                except Exception: pass
        finally:
            try: loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception: pass
            loop.close()

    assets = active_assets()
    if not assets:
        print("[backfill] no active assets")
        return False
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(
            _backfill_all_async(assets, lookback, fetch_count))
    finally:
        try: loop.run_until_complete(loop.shutdown_asyncgens())
        except Exception: pass
        loop.close()