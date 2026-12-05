"""
verify_bridge.py — Verify historical order + HST integrity + live freshness.

Usage:
    python verify_bridge.py           → one-shot full check
    python verify_bridge.py --watch   → live monitor (compare with MT4)
"""
import csv
import os
import struct
import sys
import time
from datetime import datetime, timezone


# ═════════════════════════════════════════════════════════════════════════════
# CONFIGURATION — edit if needed
# ═════════════════════════════════════════════════════════════════════════════
MT4_ROOT         = r"D:\Users\ds26\AppData\Roaming\MetaQuotes\Terminal\A2C1C0A18E65438E4DF1E079A73F6849"
ASSET            = "EURUSD_otc"
PERIOD_MIN       = 1
TIME_OFFSET_HOURS = 2      # same as main_runner

FILES_DIR   = os.path.join(MT4_ROOT, "MQL4", "Files")
HISTORY_DIR = os.path.join(MT4_ROOT, "history", "default")
CSV_PATH    = os.path.join(FILES_DIR,   f"{ASSET}_M{PERIOD_MIN}.csv")
HST_PATH    = os.path.join(HISTORY_DIR, f"{ASSET}{PERIOD_MIN}.hst")


# ═════════════════════════════════════════════════════════════════════════════
# HELPERS
# ═════════════════════════════════════════════════════════════════════════════
def fmt(epoch):
    """Format epoch as MT4 server time (already includes offset)."""
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def read_csv():
    if not os.path.exists(CSV_PATH):
        return None
    try:
        rows = []
        with open(CSV_PATH, "r", encoding="utf-8") as f:
            r = csv.reader(f)
            next(r, None)
            for row in r:
                if len(row) < 6:
                    continue
                rows.append({
                    "time":   int(row[0]),
                    "open":   float(row[1]),
                    "high":   float(row[2]),
                    "low":    float(row[3]),
                    "close":  float(row[4]),
                    "volume": float(row[5]),
                })
        return rows
    except Exception as e:
        print(f"  ⚠️  CSV read error: {e}")
        return None


def read_hst():
    if not os.path.exists(HST_PATH):
        return None
    try:
        with open(HST_PATH, "rb") as f:
            header = f.read(148)
            if len(header) < 148:
                return None
            version = struct.unpack("<i", header[0:4])[0]
            symbol  = header[68:80].rstrip(b"\x00").decode("ascii", "ignore")
            period  = struct.unpack("<i", header[80:84])[0]
            digits  = struct.unpack("<i", header[84:88])[0]

            bars = []
            while True:
                data = f.read(44)
                if len(data) < 44:
                    break
                t, o, l, h, c, v = struct.unpack("<i d d d d d", data)
                bars.append({
                    "time": t, "open": o, "high": h, "low": l,
                    "close": c, "volume": v,
                })
        return {
            "version": version, "symbol": symbol,
            "period": period, "digits": digits,
            "bars": bars, "size": os.path.getsize(HST_PATH),
        }
    except Exception as e:
        print(f"  ⚠️  HST read error: {e}")
        return None


# ═════════════════════════════════════════════════════════════════════════════
# ONE-SHOT VERIFICATION
# ═════════════════════════════════════════════════════════════════════════════
def verify_once():
    now_utc = int(time.time())
    now_srv = now_utc + TIME_OFFSET_HOURS * 3600

    print("═" * 72)
    print(f"  Bridge Verification — {ASSET} M{PERIOD_MIN}")
    print("═" * 72)
    print(f"  Now MT4: {fmt(now_srv)}  (GMT+{TIME_OFFSET_HOURS})")
    print(f"  Now UTC: {fmt(now_utc)}")

    # ── CSV ─────────────────────────────────────────────────────────
    print("\n📄 CSV:", os.path.basename(CSV_PATH))
    csv_rows = read_csv()
    if not csv_rows:
        print("  ❌ Not found or empty")
    else:
        print(f"  Rows: {len(csv_rows)}")
        print(f"\n  First 3 (oldest):")
        for r in csv_rows[:3]:
            print(f"    {fmt(r['time'])}  O={r['open']:.5f} H={r['high']:.5f} L={r['low']:.5f} C={r['close']:.5f}")
        print(f"\n  Last 3 (newest):")
        for r in csv_rows[-3:]:
            print(f"    {fmt(r['time'])}  O={r['open']:.5f} H={r['high']:.5f} L={r['low']:.5f} C={r['close']:.5f}")

        times = [r["time"] for r in csv_rows]
        if all(times[i] <= times[i+1] for i in range(len(times)-1)):
            print(f"\n  ✅ CSV ascending (oldest → newest)")
        else:
            print(f"\n  ❌ CSV NOT ascending!")
            for i in range(len(times)-1):
                if times[i] > times[i+1]:
                    print(f"     Break at row {i}: {fmt(times[i])} → {fmt(times[i+1])}")
                    break

    # ── HST ─────────────────────────────────────────────────────────
    print("\n" + "─" * 72)
    print("📄 HST:", os.path.basename(HST_PATH))
    hst = read_hst()
    if not hst:
        print("  ❌ Not found or corrupt")
    else:
        print(f"  Header : version={hst['version']}  symbol={hst['symbol']!r}  period={hst['period']}  digits={hst['digits']}")
        print(f"  Bars   : {len(hst['bars'])}")

        expected = 148 + len(hst["bars"]) * 44
        if hst["size"] == expected:
            print(f"  ✅ Size   : {hst['size']} bytes = 148 + {len(hst['bars'])} × 44")
        else:
            print(f"  ❌ Size   : actual={hst['size']}, expected={expected}")
        if hst["version"] != 400:
            print(f"  ⚠️  Version={hst['version']} (expected 400)")
        if hst["period"] != PERIOD_MIN:
            print(f"  ⚠️  Period={hst['period']} (expected {PERIOD_MIN})")
        if hst["symbol"] != ASSET[:11]:
            print(f"  ⚠️  Symbol={hst['symbol']!r} (expected {ASSET[:11]!r})")

        print(f"\n  First 3 (oldest):")
        for r in hst["bars"][:3]:
            print(f"    {fmt(r['time'])}  O={r['open']:.5f} H={r['high']:.5f} L={r['low']:.5f} C={r['close']:.5f}")
        print(f"\n  Last 3 (newest):")
        for r in hst["bars"][-3:]:
            print(f"    {fmt(r['time'])}  O={r['open']:.5f} H={r['high']:.5f} L={r['low']:.5f} C={r['close']:.5f}")

        hst_times = [r["time"] for r in hst["bars"]]
        if all(hst_times[i] <= hst_times[i+1] for i in range(len(hst_times)-1)):
            print(f"\n  ✅ HST ascending (oldest → newest)")
        else:
            print(f"\n  ❌ HST NOT ascending!")
            for i in range(len(hst_times)-1):
                if hst_times[i] > hst_times[i+1]:
                    print(f"     Break at bar {i}: {fmt(hst_times[i])} → {fmt(hst_times[i+1])}")
                    break

        gaps = 0
        for i in range(len(hst_times)-1):
            diff = hst_times[i+1] - hst_times[i]
            if diff > PERIOD_MIN * 60:
                gaps += 1
                if gaps <= 3:
                    print(f"  ⚠️  Gap: {fmt(hst_times[i])} → {fmt(hst_times[i+1])} ({diff // 60} min)")
        print(f"  ✅ No time gaps" if gaps == 0 else f"  ⚠️  {gaps} gap(s)")

    # ── CSV vs HST ──────────────────────────────────────────────────
    print("\n" + "─" * 72)
    print("📊 CSV ↔ HST Consistency")
    if csv_rows and hst:
        csv_map = {r["time"]: r for r in csv_rows}
        hst_map = {r["time"]: r for r in hst["bars"]}
        common = sorted(set(csv_map) & set(hst_map))
        print(f"  Common timestamps: {len(common)}")

        if common:
            mismatches = 0
            for t in common:
                c, h = csv_map[t], hst_map[t]
                if (abs(c["open"] - h["open"]) > 1e-6 or
                    abs(c["close"] - h["close"]) > 1e-6 or
                    abs(c["high"] - h["high"]) > 1e-6 or
                    abs(c["low"] - h["low"]) > 1e-6):
                    mismatches += 1
                    if mismatches <= 3:
                        print(f"  ❌ Mismatch {fmt(t)}:")
                        print(f"     CSV: O={c['open']} H={c['high']} L={c['low']} C={c['close']}")
                        print(f"     HST: O={h['open']} H={h['high']} L={h['low']} C={h['close']}")
            if mismatches == 0:
                print(f"  ✅ All {len(common)} common bars match exactly")
            else:
                print(f"  ⚠️  {mismatches} mismatch(es)")

            csv_latest = max(csv_map)
            hst_latest = max(hst_map)
            if csv_latest == hst_latest:
                print(f"  ✅ Both files end at the same bar")
            else:
                print(f"  ℹ️  Latest differs (normal — files write at different times):")
                print(f"     CSV latest: {fmt(csv_latest)}")
                print(f"     HST latest: {fmt(hst_latest)}")

    # ── Live freshness ──────────────────────────────────────────────
    print("\n" + "─" * 72)
    print("🔴 Live Freshness")
    if os.path.exists(CSV_PATH) and os.path.exists(HST_PATH):
        csv_age = now_utc - int(os.path.getmtime(CSV_PATH))
        hst_age = now_utc - int(os.path.getmtime(HST_PATH))
        print(f"  CSV modified: {csv_age}s ago")
        print(f"  HST modified: {hst_age}s ago")
        if hst_age < 5:
            print(f"  ✅ HST is live (<5s) — main_runner is running")
        elif hst_age < 60:
            print(f"  ⚠️  HST {hst_age}s stale — maybe no ticks right now")
        else:
            print(f"  ❌ HST very stale — check main_runner.py is running")

    print("═" * 72)


# ═════════════════════════════════════════════════════════════════════════════
# LIVE WATCH
# ═════════════════════════════════════════════════════════════════════════════
def watch_loop():
    print("═" * 72)
    print(f"  Live Watch — {ASSET} M{PERIOD_MIN} (Ctrl+C to stop)")
    print(f"  Compare the 'Last bar' below with your MT4 chart in real time")
    print("═" * 72)

    prev = None
    while True:
        try:
            now_utc = int(time.time())
            now_srv = now_utc + TIME_OFFSET_HOURS * 3600
            hst = read_hst()

            if hst and hst["bars"]:
                bar = hst["bars"][-1]
                age = now_utc - int(os.path.getmtime(HST_PATH))

                marker = ""
                if prev is not None:
                    if bar["time"] != prev["time"]:
                        marker = "  🆕 NEW BAR"
                    elif bar["close"] != prev["close"]:
                        delta = bar["close"] - prev["close"]
                        marker = f"  Δ={delta:+.5f}"

                line = (f"[{fmt(now_srv)}] "
                        f"LastBar={fmt(bar['time'])} "
                        f"O={bar['open']:.5f} H={bar['high']:.5f} "
                        f"L={bar['low']:.5f} C={bar['close']:.5f} "
                        f"({age}s ago){marker}")
                print(line.ljust(160))

                prev = bar
            else:
                print(f"[{fmt(now_srv)}] Waiting for HST...".ljust(160))

            time.sleep(1)
        except KeyboardInterrupt:
            print("\nStopped.")
            break
        except Exception as e:
            print(f"Error: {e}")
            time.sleep(1)


# ═════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    if "--watch" in sys.argv:
        watch_loop()
    else:
        verify_once()