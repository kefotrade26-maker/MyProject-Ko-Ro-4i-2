"""
bridge_quality.py — Coverage verification for historical candle CSVs.

Time domain: MT4 server time (= UTC + broker offset), matching
chart_api._load_csv and main_runner._get_offset_seconds.
"""
from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone

TF_SECONDS = 60
DEFAULT_LOOKBACK = 400
MAX_REPORT_RANGES = 30
MAX_SAMPLE_TS = 50

_HERE = os.path.dirname(os.path.abspath(__file__))
if os.path.basename(_HERE).upper() == "MQL4":
    _auto_root = os.path.dirname(_HERE)
else:
    _auto_root = _HERE

if os.path.isdir(os.path.join(_auto_root, "MQL4", "Files")):
    BASE_DIR = _auto_root
else:
    BASE_DIR = _HERE

FILES_DIR = os.path.join(BASE_DIR, "MQL4", "Files")
CONTROL_ASSETS = os.path.join(FILES_DIR, "active_assets.txt")


def default_csv_path(asset: str) -> str:
    return os.path.join(FILES_DIR, f"{asset}_M1.csv")


def now_utc_ts() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp())


def mt4_offset_seconds() -> int:
    try:
        from main_runner import _get_offset_seconds  # type: ignore
        return int(_get_offset_seconds())
    except Exception:
        return 0


def active_assets() -> list[str]:
    if not os.path.isfile(CONTROL_ASSETS):
        return []
    try:
        with open(CONTROL_ASSETS, "r", encoding="utf-8") as f:
            text = f.read().strip()
    except OSError:
        return []
    if not text:
        return []
    try:
        data = json.loads(text)
        if isinstance(data, list):
            return [str(x).strip() for x in data if str(x).strip()]
    except (ValueError, TypeError):
        pass
    return [ln.strip() for ln in text.splitlines() if ln.strip()]


def read_csv_timestamps(csv_path: str) -> set[int]:
    out: set[int] = set()
    if not os.path.isfile(csv_path):
        return out
    try:
        with open(csv_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.reader(f):
                if len(row) < 5 or row[0].strip().lower() == "time":
                    continue
                try:
                    ts = int(float(row[0]))
                except (ValueError, TypeError):
                    continue
                if ts > 0:
                    out.add(ts)
    except OSError:
        pass
    return out


def verify_minute_coverage(existing_ts, from_ts: int, to_ts: int,
                           tf: int = TF_SECONDS) -> dict:
    tf = int(tf) if tf and int(tf) > 0 else TF_SECONDS
    from_ts = (int(from_ts) // tf) * tf
    to_ts = (int(to_ts) // tf) * tf

    if to_ts < from_ts:
        return {
            "ok": True, "from_ts": from_ts, "to_ts": to_ts,
            "expected_count": 0, "present_count": 0,
            "missing_count": 0, "missing_sample": [], "ranges": [],
        }

    expected = set(range(from_ts, to_ts + tf, tf))
    actual = {int(t) for t in existing_ts}
    missing = sorted(expected - actual)

    ranges: list[tuple[int, int]] = []
    if missing:
        cur = prev = missing[0]
        for ts in missing[1:]:
            if ts - prev == tf:
                prev = ts
            else:
                ranges.append((cur, prev))
                cur = prev = ts
        ranges.append((cur, prev))

    return {
        "ok": len(missing) == 0,
        "from_ts": from_ts, "to_ts": to_ts,
        "expected_count": len(expected),
        "present_count": len(expected & actual),
        "missing_count": len(missing),
        "missing_sample": missing[:MAX_SAMPLE_TS],
        "ranges": ranges[:MAX_REPORT_RANGES],
    }


def _single_report(csv_path, asset, lookback, now_utc, offset_sec):
    now_mt4 = now_utc + offset_sec
    current_open = (now_mt4 // TF_SECONDS) * TF_SECONDS
    final_end = current_open - TF_SECONDS
    final_start = final_end - (lookback - 1) * TF_SECONDS

    ts_set = read_csv_timestamps(csv_path)
    coverage = verify_minute_coverage(ts_set, final_start, final_end, TF_SECONDS)

    last_ts = max(ts_set) if ts_set else None
    lag = (now_mt4 - last_ts) if last_ts is not None else None

    return {
        "asset": asset, "csv_path": csv_path,
        "csv_exists": os.path.isfile(csv_path),
        "now_utc": now_utc, "now_mt4": now_mt4, "offset_sec": offset_sec,
        "current_open_ts": current_open,
        "final_range": (final_start, final_end),
        "last_ts": last_ts, "lag_seconds": lag,
        "coverage": coverage,
        "need_backfill": (not coverage["ok"]) or (last_ts is None),
    }


def quality_report(csv_path: str | None = None, asset: str | None = None,
                   lookback: int = DEFAULT_LOOKBACK,
                   now_utc: int | None = None) -> dict:
    if now_utc is None:
        now_utc = now_utc_ts()
    offset = mt4_offset_seconds()

    if csv_path is None and asset is None:
        assets = active_assets()
        if not assets:
            return {
                "ok": True, "need_backfill": False,
                "now_utc": now_utc, "offset_sec": offset,
                "assets": {}, "summary": {"assets": 0, "needing_backfill": 0},
            }
        per, needing = {}, 0
        for a in assets:
            r = _single_report(default_csv_path(a), a, lookback, now_utc, offset)
            per[a] = r
            if r["need_backfill"]:
                needing += 1
        return {
            "ok": needing == 0, "need_backfill": needing > 0,
            "now_utc": now_utc, "offset_sec": offset,
            "assets": per,
            "summary": {"assets": len(assets), "needing_backfill": needing},
        }

    if csv_path is None:
        csv_path = default_csv_path(asset)  # type: ignore[arg-type]
    return _single_report(csv_path, asset, lookback, now_utc, offset)