
"""
chart_api.py — KoveerBridge chart API with safe in-memory gap recovery.

Routes:
    GET /chart.html
    GET /api/chart_assets
    GET /api/chart_data?asset=SYMBOL[&last=1]

Recovered candles are merged in memory only.
Canonical CSV and HST files are never rewritten by chart recovery.
"""

from __future__ import annotations

import asyncio
import csv
import json
import math
import os
import re
import threading
from typing import Any

from flask import Blueprint, jsonify, request, send_from_directory


chart_bp = Blueprint("chart", __name__)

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
TELEMETRY_FILE = os.path.join(FILES_DIR, "bridge_telemetry.json")

_ASSET_RE = re.compile(r"^[A-Za-z0-9#_-]{1,64}$")

_RECOVERY_LOCK = threading.Lock()

_TIMEFRAME_SECONDS = 60
_RECOVERY_CANDLE_LIMIT = 500


def _valid_asset_name(asset: str) -> bool:
    return bool(
        _ASSET_RE.fullmatch(str(asset or "").strip())
    )


def _read_active_assets() -> list[str]:
    try:
        with open(CONTROL_ASSETS, "r", encoding="utf-8") as file:
            text = file.read().strip()

        if not text:
            return []

        try:
            data = json.loads(text)

            if isinstance(data, list):
                valid = [
                    str(item).strip()
                    for item in data
                    if _valid_asset_name(str(item).strip())
                ]

                return list(dict.fromkeys(valid))

        except (json.JSONDecodeError, TypeError):
            pass

        valid = [
            line.strip()
            for line in text.splitlines()
            if _valid_asset_name(line.strip())
        ]

        return list(dict.fromkeys(valid))

    except OSError:
        return []


def _get_asset_digits(asset: str) -> int:
    try:
        with open(TELEMETRY_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)

        assets = (
            data.get("assets", {})
            if isinstance(data, dict)
            else {}
        )

        info = (
            assets.get(asset, {})
            if isinstance(assets, dict)
            else {}
        )

        digits = int(info.get("digits", 0))

        if 0 <= digits <= 10:
            return digits

    except (
        OSError,
        ValueError,
        TypeError,
        json.JSONDecodeError,
    ):
        pass

    return (
        2
        if "XAU" in asset.upper() or "XAG" in asset.upper()
        else 5
    )


def _load_csv(csv_file: str) -> dict[int, dict[str, Any]]:
    candles = {}

    if not os.path.isfile(csv_file):
        return candles

    try:
        with open(
            csv_file,
            "r",
            encoding="utf-8",
            newline="",
        ) as file:

            reader = csv.reader(file)

            for row in reader:
                if len(row) < 5:
                    continue

                if row[0].strip().lower() == "time":
                    continue

                try:
                    ts = (
                        int(float(row[0]))
                        // _TIMEFRAME_SECONDS
                    ) * _TIMEFRAME_SECONDS

                    open_price, high, low, close = map(
                        float,
                        row[1:5],
                    )

                    volume = 0.0

                    if len(row) > 5 and row[5].strip():
                        volume = float(row[5])

                    prices = (
                        open_price,
                        high,
                        low,
                        close,
                    )

                    if ts <= 0:
                        continue

                    if not all(
                        math.isfinite(value) and value > 0
                        for value in prices
                    ):
                        continue

                    if not math.isfinite(volume) or volume < 0:
                        continue

                    if high < max(open_price, close, low):
                        continue

                    if low > min(open_price, close, high):
                        continue

                    candles[ts] = {
                        "time": ts,
                        "open": open_price,
                        "high": high,
                        "low": low,
                        "close": close,
                        "volume": volume,
                    }

                except (
                    ValueError,
                    TypeError,
                    IndexError,
                    OverflowError,
                ):
                    continue

    except OSError:
        return candles

    return candles


def _mt4_time_offset_seconds() -> int:
    """
    Keep the same broker-time conversion used by main_runner.
    """
    try:
        from main_runner import _get_offset_seconds
        return int(_get_offset_seconds())
    except Exception:
        return 0


async def _fetch_real_candles_from_po(
    asset: str,
    start_ts: int,
    end_ts: int,
) -> dict[int, dict]:
    """
    Fetch a bounded recent history batch.
    The client is always disconnected in finally.
    """
    client = None

    try:
        from po_auth import extract_auth
        from po_client import PocketOptionClient

        auth = extract_auth()

        client = PocketOptionClient(
            auth,
            debug=False,
        )

        if not await client.connect():
            return {}

        history = await client.get_candles(
            asset,
            _TIMEFRAME_SECONDS,
            _RECOVERY_CANDLE_LIMIT,
        )

        offset = _mt4_time_offset_seconds()

        recovered = {}

        for candle in history:
            utc_ts = int(candle.timestamp.timestamp())

            mt4_ts = (
                (utc_ts + offset)
                // _TIMEFRAME_SECONDS
            ) * _TIMEFRAME_SECONDS

            if not (start_ts <= mt4_ts <= end_ts):
                continue

            open_price = float(candle.open)
            high = float(candle.high)
            low = float(candle.low)
            close = float(candle.close)
            volume = float(candle.volume or 0.0)

            values = (
                open_price,
                high,
                low,
                close,
            )

            if not all(
                math.isfinite(value) and value > 0
                for value in values
            ):
                continue

            if not math.isfinite(volume) or volume < 0:
                continue

            if high < max(open_price, close, low):
                continue

            if low > min(open_price, close, high):
                continue

            recovered[mt4_ts] = {
                "time": mt4_ts,
                "open": open_price,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
            }

        return recovered

    except Exception as exc:
        print(
            "[SMART FIX] Recovery unavailable for {}: {}".format(
                asset,
                type(exc).__name__,
            )
        )
        return {}

    finally:
        if client is not None:
            try:
                await client.disconnect()
            except Exception:
                pass


def _find_gaps(
    sorted_times: list[int],
) -> list[tuple[int, int]]:
    gaps = []

    for previous, current in zip(
        sorted_times,
        sorted_times[1:],
    ):
        if current - previous > _TIMEFRAME_SECONDS:
            first_missing = previous + _TIMEFRAME_SECONDS
            last_missing = current - _TIMEFRAME_SECONDS

            if first_missing <= last_missing:
                gaps.append(
                    (first_missing, last_missing)
                )

    return gaps


def _recover_gaps(
    asset: str,
    candles: dict[int, dict],
) -> int:
    """
    Recover missing candles in memory only.

    This function NEVER writes to CSV or HST.
    """
    sorted_times = sorted(candles)
    gaps = _find_gaps(sorted_times)

    if not gaps:
        return 0

    start_ts = gaps[0][0]
    end_ts = gaps[-1][1]

    # Do not request a range larger than the bounded history window.
    max_span = (
        _RECOVERY_CANDLE_LIMIT
        * _TIMEFRAME_SECONDS
    )

    if end_ts - start_ts > max_span:
        start_ts = max(
            start_ts,
            end_ts - max_span,
        )

    print(
        "[SMART FIX] {}: {} gap(s), "
        "requesting bounded history.".format(
            asset,
            len(gaps),
        )
    )

    if not _RECOVERY_LOCK.acquire(blocking=False):
        return 0

    try:
        loop = asyncio.new_event_loop()

        try:
            real_data = loop.run_until_complete(
                _fetch_real_candles_from_po(
                    asset,
                    start_ts,
                    end_ts,
                )
            )

        finally:
            try:
                loop.run_until_complete(
                    loop.shutdown_asyncgens()
                )
            except Exception:
                pass

            loop.close()

    except Exception as exc:
        print(
            "[SMART FIX] Recovery loop failed: {}".format(
                type(exc).__name__,
            )
        )
        return 0

    finally:
        _RECOVERY_LOCK.release()

    added = 0

    for ts, candle in real_data.items():
        if ts not in candles:
            candles[ts] = candle
            added += 1

    if added:
        print(
            "[SMART FIX] {}: {} candle(s) restored in memory."
            .format(asset, added)
        )

    return added


@chart_bp.route("/chart.html")
def chart_page():
    return send_from_directory(
        _HERE,
        "chart.html",
    )


@chart_bp.route("/api/chart_assets")
def api_chart_assets():
    return jsonify({
        "assets": _read_active_assets()
    })


@chart_bp.route("/api/chart_data")
def api_chart_data():
    asset = (
        request.args.get("asset") or ""
    ).strip()

    only_last = request.args.get("last") == "1"

    if not asset:
        return jsonify({
            "error": "missing asset param",
            "candles": [],
        }), 400

    if not _valid_asset_name(asset):
        return jsonify({
            "error": "invalid asset name",
            "candles": [],
        }), 400

    digits = _get_asset_digits(asset)

    csv_file = os.path.join(
        FILES_DIR,
        "{}_M1.csv".format(asset),
    )

    if not os.path.isfile(csv_file):
        return jsonify({
            "asset": asset,
            "digits": digits,
            "candles": [],
            "error": "CSV not found for {}".format(asset),
        }), 404

    candles_dict = _load_csv(csv_file)

    recovered = 0

    if not only_last and len(candles_dict) > 1:
        recovered = _recover_gaps(
            asset,
            candles_dict,
        )

    sorted_candles = sorted(
        candles_dict.values(),
        key=lambda candle: candle["time"],
    )

    if only_last and sorted_candles:
        sorted_candles = [sorted_candles[-1]]

    return jsonify({
        "asset": asset,
        "digits": digits,
        "candles": sorted_candles,
        "recovered_candles": recovered,
    })



# ---- KoveerEa zones endpoint (added) ----
import os as _zos
from flask import request as _zreq, jsonify as _zjson
from zones_api import load_zones as _load_zones

_ZONES_DIR = _zos.environ.get(
    "KOVEER_FILES_DIR",
    _zos.path.join(_zos.path.dirname(_zos.path.abspath(__file__)), "Files"),
)


@chart_bp.route("/api/zones")
def api_zones():
    asset = _zreq.args.get("asset", "").strip()
    if not asset:
        return _zjson({"ok": False, "error": "asset required"}), 400
    data = _load_zones(_ZONES_DIR, asset)
    data["ok"] = True
    return _zjson(data)
