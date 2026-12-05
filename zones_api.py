import csv
import os
from datetime import datetime, timezone

ZONES_ACTIVE = "KoveerEa_Zones_Active.csv"
ZONES_EVENTS = "KoveerEa_Zones_Events.csv"
FAR_FUTURE_YEAR = 2030


def _parse_time(s):
    dt = datetime.strptime(s.strip(), "%Y.%m.%d %H:%M:%S")
    return int(dt.replace(tzinfo=timezone.utc).timestamp())


def _bgr_to_hex(v):
    v = int(v)
    return "#%02x%02x%02x" % (v & 0xFF, (v >> 8) & 0xFF, (v >> 16) & 0xFF)


def _read_rows(path):
    if not os.path.isfile(path):
        return []
    with open(path, newline="", encoding="utf-8-sig", errors="replace") as f:
        return list(csv.DictReader(f))


def _events_to_current(rows):
    cur = {}
    for r in rows:
        key = (r["Symbol"], r["ObjectName"])
        if r["Event"] in ("ADD", "UPDATE", "BASELINE", "ACTIVE"):
            cur[key] = r
        elif r["Event"] == "DELETE":
            cur.pop(key, None)
    return list(cur.values())


def load_zones(files_dir, asset, time_fn=_parse_time):
    rows = _read_rows(os.path.join(files_dir, ZONES_ACTIVE))
    source = "active"
    if not rows:
        rows = _events_to_current(
            _read_rows(os.path.join(files_dir, ZONES_EVENTS)))
        source = "events" if rows else "none"

    names = {asset.lower(), asset.replace("#", "").lower()}
    zones = {}
    for r in rows:
        if r["Symbol"].strip().lower() not in names:
            continue
        zid, _, rest = r["ObjectName"].partition("-")
        kind = rest.split("-")[0]
        try:
            t1 = time_fn(r["Time1"])
            t2_raw = r["Time2"].strip()
            t2 = None if t2_raw.startswith(str(FAR_FUTURE_YEAR)) else time_fn(t2_raw)
            p1, p2 = float(r["Price1"]), float(r["Price2"])
        except (ValueError, KeyError):
            continue
        z = zones.setdefault(zid, {"id": zid, "t1": t1, "t2": None,
                                   "top": None, "bottom": None,
                                   "color": "#888888",
                                   "high": None, "low": None})
        if kind == "Box":
            z.update(t1=t1, t2=t2, top=max(p1, p2), bottom=min(p1, p2),
                     color=_bgr_to_hex(r["Color"]))
        elif kind in ("HighLine", "LowLine"):
            z["high" if kind == "HighLine" else "low"] = {
                "t1": t1, "t2": t2, "price": p1}
    out = [z for z in zones.values() if z["top"] is not None]
    out.sort(key=lambda z: z["t1"])
    return {"asset": asset, "source": source, "zones": out}
