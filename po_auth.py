
"""
po_auth.py — Secure Pocket Option DEMO session extraction.

Public API:
    extract_auth(force_reload=False) -> dict
    build_ssid(auth) -> str

Python 3.8+
"""

import json
import os
import time

HAR_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "session.har",
)

# HAR parsing limits
MAX_HAR_SIZE_BYTES = 50 * 1024 * 1024
MIN_HAR_SIZE_BYTES = 1000

# Cache is invalidated when HAR size or mtime changes.
_CACHE = {
    "auth": None,
    "loaded_at": 0.0,
    "signature": None,
}
_CACHE_TTL = 300

HAR_WARN_AGE_HOURS = 12
HAR_REJECT_AGE_HOURS = 24
FUTURE_MTIME_TOLERANCE_SECONDS = 300


def _log(message):
    print("[po_auth] " + str(message))


def _file_signature(path):
    stat = os.stat(path)
    return stat.st_size, stat.st_mtime_ns


def _validate(info):
    if not isinstance(info, dict):
        raise ValueError("Invalid auth payload")

    session = info.get("session")
    uid = info.get("uid")
    is_demo = info.get("isDemo")

    if not isinstance(session, str):
        raise ValueError("Invalid session format")

    session = session.strip()

    if len(session) < 20:
        raise ValueError("Session is missing or too short")

    if len(session) > 20000:
        raise ValueError("Session value exceeds allowed length")

    if uid is None:
        raise ValueError("Missing uid")

    if is_demo is None:
        raise ValueError("Missing isDemo")

    try:
        is_demo = int(is_demo)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("Invalid isDemo value")

    if is_demo != 1:
        raise RuntimeError(
            "Real account detected. Only DEMO accounts are allowed."
        )

    try:
        uid_value = int(uid)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("Invalid uid")

    try:
        platform = int(info.get("platform", 2))
    except (TypeError, ValueError, OverflowError):
        platform = 2

    return {
        "session": session,
        "uid": uid_value,
        "isDemo": 1,
        "platform": platform,
    }


def _parse_auth_frame(data):
    if not isinstance(data, str):
        return None

    if not data.startswith('42["auth"'):
        return None

    try:
        payload = json.loads(data[2:])
    except (ValueError, TypeError):
        return None

    if (
        not isinstance(payload, list)
        or len(payload) < 2
        or payload[0] != "auth"
        or not isinstance(payload[1], dict)
    ):
        return None

    info = payload[1]

    if not all(k in info for k in ("session", "uid", "isDemo")):
        return None

    return info


def _iter_auth_from_parsed_har(har):
    if not isinstance(har, dict):
        raise ValueError("Invalid HAR root")

    log_data = har.get("log")
    if not isinstance(log_data, dict):
        raise ValueError("Invalid HAR log section")

    entries = log_data.get("entries")
    if not isinstance(entries, list):
        raise ValueError("Invalid HAR entries")

    real_account_seen = False

    for entry in reversed(entries):
        if not isinstance(entry, dict):
            continue

        messages = entry.get("_webSocketMessages", [])
        if not isinstance(messages, list):
            continue

        for message in reversed(messages):
            if not isinstance(message, dict):
                continue

            info = _parse_auth_frame(message.get("data", ""))
            if info is None:
                continue

            try:
                return _validate(info)
            except RuntimeError:
                real_account_seen = True
            except ValueError:
                continue

    if real_account_seen:
        raise RuntimeError(
            "Only real-account sessions found. Switch to DEMO."
        )

    raise RuntimeError(
        "No valid auth message found in HAR. "
        "Open a Pocket Option chart and export a fresh HAR."
    )


def _extract_auth_messages_from_raw(raw_text):
    """
    Fallback parser for truncated HAR files.
    It only extracts WebSocket auth frames and never logs their contents.
    """
    results = []
    i = 0
    length = len(raw_text)

    while i < length:
        idx = raw_text.find('"data"', i)

        if idx < 0:
            break

        j = idx + 6

        while j < length and raw_text[j] in " \t\r\n:":
            j += 1

        if j >= length or raw_text[j] != '"':
            i = idx + 6
            continue

        start = j + 1
        k = start

        while k < length:
            char = raw_text[k]

            if char == "\\":
                k += 2
                continue

            if char == '"':
                if k + 1 >= length or raw_text[k + 1] in ',} \t\r\n':
                    break

            k += 1

        if k >= length:
            break

        raw_value = raw_text[start:k]

        if (
            raw_value.startswith('42[\\"auth\\"')
            or raw_value.startswith('42["auth"')
        ):
            try:
                unescaped = json.loads('"' + raw_value + '"')
            except (ValueError, TypeError):
                i = k + 1
                continue

            info = _parse_auth_frame(unescaped)

            if info is not None:
                results.append(info)

        i = k + 1

    return results


def _iter_auth_from_raw_text(raw_text):
    candidates = _extract_auth_messages_from_raw(raw_text)

    if not candidates:
        raise RuntimeError(
            "No auth message found in HAR fallback scan. "
            "Re-export the HAR from Chrome."
        )

    real_account_seen = False

    for info in reversed(candidates):
        try:
            return _validate(info)
        except RuntimeError:
            real_account_seen = True
        except ValueError:
            continue

    if real_account_seen:
        raise RuntimeError(
            "Only real-account sessions found. Switch to DEMO."
        )

    raise RuntimeError(
        "Auth entries found, but none contain valid credentials."
    )


def _parse_har(path):
    if not os.path.isfile(path):
        raise FileNotFoundError(
            "session.har not found. Export a HAR from Chrome DevTools."
        )

    size = os.path.getsize(path)

    if size < MIN_HAR_SIZE_BYTES:
        raise ValueError("session.har is too small or incomplete")

    if size > MAX_HAR_SIZE_BYTES:
        raise ValueError(
            "session.har exceeds the maximum allowed size (50 MB)"
        )

    # First attempt: standard JSON parser.
    try:
        with open(path, "r", encoding="utf-8") as file:
            har = json.load(file)

        return _iter_auth_from_parsed_har(har)

    except json.JSONDecodeError:
        # Chrome may export a truncated HAR; try the bounded fallback.
        pass

    # The file size has already been checked above.
    with open(
        path,
        "r",
        encoding="utf-8",
        errors="replace",
    ) as file:
        raw_text = file.read(MAX_HAR_SIZE_BYTES + 1)

    if len(raw_text) > MAX_HAR_SIZE_BYTES:
        raise ValueError("HAR file exceeds the maximum allowed size")

    return _iter_auth_from_raw_text(raw_text)


def _check_har_age(path):
    now = time.time()
    modified = os.path.getmtime(path)
    age_seconds = now - modified

    if age_seconds < -FUTURE_MTIME_TOLERANCE_SECONDS:
        raise RuntimeError(
            "session.har has an invalid future modification time."
        )

    age_hours = max(0.0, age_seconds / 3600.0)

    if age_hours > HAR_REJECT_AGE_HOURS:
        raise RuntimeError(
            "session.har is {:.1f} hours old. "
            "Export a fresh DEMO session.".format(age_hours)
        )

    if age_hours > HAR_WARN_AGE_HOURS:
        _log(
            "WARNING: session.har is {:.1f} hours old.".format(age_hours)
        )


def extract_auth(force_reload=False):
    """
    Extract and validate a DEMO session.

    Raises:
        FileNotFoundError
        ValueError
        RuntimeError
    """
    try:
        signature = _file_signature(HAR_FILE)
    except OSError:
        raise FileNotFoundError(
            "session.har is missing or cannot be accessed."
        )

    now = time.time()

    cached_auth = _CACHE["auth"]
    cache_age = now - _CACHE["loaded_at"]

    if (
        not force_reload
        and cached_auth is not None
        and _CACHE["signature"] == signature
        and 0 <= cache_age < _CACHE_TTL
    ):
        return dict(cached_auth)

    _check_har_age(HAR_FILE)

    auth = _parse_har(HAR_FILE)

    # Check whether the file changed while it was being read.
    try:
        signature_after = _file_signature(HAR_FILE)
    except OSError:
        raise RuntimeError(
            "session.har became unavailable during authentication."
        )

    if signature_after != signature:
        raise RuntimeError(
            "session.har changed while being read. Try again."
        )

    _CACHE["auth"] = dict(auth)
    _CACHE["loaded_at"] = time.time()
    _CACHE["signature"] = signature_after

    return dict(auth)


def build_ssid(auth):
    """
    Build the Socket.IO authentication frame.
    Never print or log the returned value.
    """
    validated = _validate(auth)

    payload = {
        "session": validated["session"],
        "isDemo": validated["isDemo"],
        "uid": validated["uid"],
        "platform": validated["platform"],
    }

    return (
        '42["auth",'
        + json.dumps(payload, separators=(",", ":"))
        + "]"
    )


if __name__ == "__main__":
    auth = extract_auth(force_reload=True)

    _log("Pocket Option authentication OK")
    _log("UID      : {}".format(auth["uid"]))
    _log("Account  : DEMO")
    _log("Platform : {}".format(auth["platform"]))
    _log(
        "Session  : <redacted, {} characters>".format(
            len(auth["session"])
        )
    )

