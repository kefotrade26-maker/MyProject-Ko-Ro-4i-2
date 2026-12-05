# po_bridge.py
import json
import struct
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from pocketoptionapi_async import AsyncPocketOptionClient

logger = logging.getLogger("po_bridge")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)


class POCandlesBridge(AsyncPocketOptionClient):
    """
    يضيف للمكتبة الأصلية:
    1. التقاط الإطارات الثنائية (Socket.IO binary attachment) بعد 451-[...]
    2. معالجة أحداث 42[...] العادية (المكتبة بتتجاهلها إلا لو NotAuthorized)
    3. فك ترميز الـ binary frames الخاصة بـ updateStream
    4. تسجيل كل إطار خام في po_raw_frames.log للتحليل
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._pending_binary: Optional[Dict[str, Any]] = None
        self.raw_frames: List[Dict[str, Any]] = []
        # نستبدل معالج الرسائل المنخفض المستوى
        self._websocket._process_message = self._process_message_v2

    # ---------------- راوتر الرسائل ----------------
    async def _process_message_v2(self, message) -> None:
        try:
            if isinstance(message, (bytes, bytearray, memoryview)):
                await self._on_binary_frame(bytes(message))
                return
            if not isinstance(message, str):
                return

            # Engine.IO handshake
            if message.startswith("0") and "sid" in message:
                await self._websocket.send_message("40")
                return
            if message == "2":
                await self._websocket.send_message("3")
                return
            if message.startswith("40") and "sid" in message:
                await self._websocket._emit_event("connected", {})
                return

            # 451-[...] حدث Socket.IO مع احتمال binary attachment
            if message.startswith("451-["):
                payload = message.split("-", 1)[1]
                try:
                    data = json.loads(payload)
                except json.JSONDecodeError:
                    return
                if isinstance(data, list) and len(data) >= 2:
                    evt, args = data[0], data[1]
                    if isinstance(args, dict) and args.get("_placeholder"):
                        # سلّم الإطار التالي للثنائي
                        self._pending_binary = {"event": evt, "args": args}
                        return
                    await self._handle_json_message(data)
                return

            # 42[...] حدث عادي — المكتبة الأصلية بتتجاهله!
            if message.startswith("42"):
                try:
                    data = json.loads(message[2:])
                except json.JSONDecodeError:
                    return
                if isinstance(data, list) and data:
                    if "NotAuthorized" in str(data[0]):
                        await self._websocket._emit_event(
                            "auth_error",
                            {"message": "Invalid or expired SSID"},
                        )
                        return
                    await self._handle_json_message(data)
                return

        except Exception as e:
            logger.error(f"[bridge] message processing error: {e}")

    # ---------------- الإطار الثنائي ----------------
    async def _on_binary_frame(self, raw: bytes) -> None:
        pending = self._pending_binary
        self._pending_binary = None

        if pending is None:
            self._record_frame(None, raw)
            return

        self._record_frame(pending, raw)

        decoded = self._decode_stream_binary(raw)
        if decoded is None:
            logger.warning(
                f"[bridge] تعذر فك الترميز | event={pending.get('event')} "
                f"len={len(raw)} first16={raw[:16].hex()}"
            )
            return

        merged = dict(pending.get("args") or {})
        merged["data"] = decoded
        # نبعت للحدث اللي المكتبة بتستقبله
        try:
            await self._on_stream_update(merged)
        except Exception as e:
            logger.error(f"[bridge] on_stream_update error: {e}")

    def _record_frame(self, pending, raw: bytes):
        rec = {
            "event": (pending or {}).get("event"),
            "len": len(raw),
            "hex_preview": raw[:64].hex(),
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        self.raw_frames.append(rec)
        try:
            with open("po_raw_frames.log", "a", encoding="utf-8") as f:
                f.write(json.dumps(rec) + "\n")
        except Exception:
            pass

    def _decode_stream_binary(self, raw: bytes) -> Optional[List]:
        # تخطي رأس 1 بايت (0x00 / 0x01) لو موجود
        payload = raw[1:] if len(raw) > 0 and raw[0] in (0, 1) else raw

        # محاولة 1: أزواج (timestamp, price) كـ float64
        if len(payload) % 16 == 0 and len(payload) >= 16:
            n = len(payload) // 8
            vals = struct.unpack(f"<{n}d", payload)
            pairs = [list(vals[i:i + 2]) for i in range(0, len(vals), 2)]
            if pairs and pairs[0][0] > 1_000_000_000:
                return pairs

        # محاولة 2: خماسيات (ts, o, h, l, c) كـ float64
        if len(payload) % 40 == 0 and len(payload) >= 40:
            n = len(payload) // 8
            vals = struct.unpack(f"<{n}d", payload)
            rows = [list(vals[i:i + 5]) for i in range(0, len(vals), 5)]
            if rows and rows[0][0] > 1_000_000_000:
                return rows

        return None