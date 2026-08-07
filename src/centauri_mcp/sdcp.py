"""SDCP 3.0 client for the Elegoo Centauri Carbon.

Implements the protocol as documented by the OpenCentauri project
(docs/software/api.md). Communication is JSON over WebSocket on port 3030,
UDP discovery on port 3000, MJPEG video on port 3031, HTTP file upload.

Note: several field names are misspelled in the protocol itself
(CurrenCoord, RelaseFilmState, MaximumCloudSDCPSercicesAllowed) and must be
used as-is; parsing checks both spellings where relevant.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import time
import uuid
from collections import deque
from typing import Any, Optional

import httpx
import websockets

DISCOVERY_PORT = 3000
WEBSOCKET_PORT = 3030
DISCOVERY_MESSAGE = b"M99999"

# ---------------------------------------------------------------------------
# Command IDs (from OpenCentauri api.md)
# ---------------------------------------------------------------------------
CMD_STATUS_REFRESH = 0
CMD_ATTRIBUTES_REFRESH = 1
CMD_START_PRINT = 128
CMD_PAUSE_PRINT = 129
CMD_STOP_PRINT = 130
CMD_CONTINUE_PRINT = 131
CMD_STOP_FEEDING = 132
CMD_SKIP_PREHEAT = 133
CMD_CHANGE_NAME = 192
CMD_TERMINATE_TRANSFER = 255
CMD_FILE_LIST = 258
CMD_DELETE_FILES = 259
CMD_HISTORY_LIST = 320
CMD_TASK_DETAILS = 321
CMD_VIDEO_STREAM = 386
CMD_TIMELAPSE = 387
CMD_SET_PRINT_PARAMS = 403  # PrintSpeedPct and/or TargetFanSpeed

# ---------------------------------------------------------------------------
# Lookup tables
# ---------------------------------------------------------------------------
MACHINE_STATUS = {
    0: "Idle",
    1: "Printing",
    2: "File Transferring",
    3: "Calibrating",
    4: "Device Testing",
}

PRINT_STATUS = {
    0: "Idle",
    1: "Homing",
    2: "Dropping",
    3: "Printing",  # SDCP calls this "Exposuring" (SLA legacy); means printing on FDM
    4: "Lifting",
    5: "Pausing",
    6: "Paused",
    7: "Stopping",
    8: "Stopped",
    9: "Complete",
    10: "File Checking",
}

PRINT_FILE_ERRORS = {
    0: "Normal",
    1: "File MD5 check failed",
    2: "File read failed",
    3: "Resolution mismatch",
    4: "Format mismatch",
    5: "Machine model mismatch",
}

# ErrorStatusReason -> (meaning, suggested fix)
ERROR_REASONS = {
    0: ("Normal", "No action needed."),
    1: ("Over-temperature (nozzle or bed)", "Power cycle, check thermistor seating and wiring; verify silicone sock isn't damaged."),
    3: ("Filament runout detected", "Load new filament and resume the print."),
    6: ("Filament jam or clog detected", "Check the extruder path and nozzle for clogs; cold-pull or swap nozzle if needed."),
    7: ("Auto-bed leveling failed", "Clean the nozzle tip and bed surface, then re-run calibration."),
    12: ("USB drive removed during print", "Reinsert the USB drive; prefer printing from internal storage."),
    13: ("X-axis homing failure", "Check X motor/endstop and belt; look for obstructions."),
    14: ("Z-axis homing failure", "Check Z motor/leadscrews; look for obstructions."),
    17: ("General homing failure", "Check all axes for obstructions and loose belts."),
    18: ("Print detached from bed (adhesion failure)", "Clean the plate with IPA/soap, re-level, increase first-layer squish or use adhesive."),
    19: ("General printing exception", "Check printer screen for details; inspect the print and restart if needed."),
    20: ("Motor movement abnormality", "Check belts, pulleys, and rail obstructions."),
    23: ("Y-axis homing failure", "Check Y motor/endstop and belt; look for obstructions."),
    24: ("G-code file error", "Re-slice the file; verify slicer profile targets the Centauri Carbon."),
    25: ("Camera connection error", "Reseat camera cable; power cycle the printer."),
    26: ("Network connection error", "Check Wi-Fi/Ethernet; move printer closer to AP if on Wi-Fi."),
    27: ("Server connection failed", "Cloud service unreachable; local printing is unaffected."),
    28: ("App disconnected during print", "Reconnect the app; print may have continued."),
    33: ("Nozzle thermistor offline", "Check hotend thermistor connector and wiring."),
    34: ("Bed thermistor offline", "Check bed thermistor connector and wiring."),
}

TASK_STATUS = {0: "Other", 1: "Completed", 2: "Failed (exceptional)", 3: "Stopped"}

TIMELAPSE_STATUS = {
    0: "Not recorded",
    1: "Available",
    2: "Deleted",
    3: "Generating",
    4: "Generation failed",
}

SPEED_PROFILES = {"silent": 50, "balanced": 100, "sport": 130, "ludicrous": 160}

PRINT_CTRL_ACK = {
    0: "OK",
    1: "Printer busy",
    2: "File not found",
    3: "MD5 check failed",
    4: "File IO failed",
    5: "Invalid resolution",
    6: "Unknown file format",
    7: "Wrong machine model",
}

VIDEO_ACK = {
    0: "OK",
    1: "Exceeded maximum stream limit",
    2: "Camera does not exist",
    3: "Unknown error",
}


def discover(timeout: float = 3.0, target_ip: Optional[str] = None) -> list[dict]:
    """UDP-broadcast M99999 on port 3000 and collect printer replies.

    If target_ip is given, send unicast to that printer only.
    Blocking — call via asyncio.to_thread.
    """
    results: list[dict] = []
    seen: set[str] = set()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.settimeout(timeout)
    try:
        dest = target_ip if target_ip else "255.255.255.255"
        sock.sendto(DISCOVERY_MESSAGE, (dest, DISCOVERY_PORT))
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                data, addr = sock.recvfrom(8192)
            except socket.timeout:
                break
            try:
                msg = json.loads(data.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                continue
            info = msg.get("Data", msg)
            ip = info.get("MainboardIP", addr[0])
            if ip in seen:
                continue
            seen.add(ip)
            results.append(
                {
                    "ip": ip,
                    "name": info.get("Name"),
                    "machine": info.get("MachineName"),
                    "brand": info.get("BrandName"),
                    "mainboard_id": info.get("MainboardID"),
                    "protocol": info.get("ProtocolVersion"),
                    "firmware": info.get("FirmwareVersion"),
                }
            )
    finally:
        sock.close()
    return results


class SDCPError(Exception):
    pass


class CentauriClient:
    """Persistent WebSocket connection to one printer."""

    def __init__(self, ip: str, mainboard_id: Optional[str] = None):
        self.ip = ip
        self.mainboard_id = mainboard_id or ""
        self.connection_id = uuid.uuid4().hex
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.last_status: dict = {}
        self.last_attributes: dict = {}
        self.events: deque[dict] = deque(maxlen=200)
        # Optional async callbacks, invoked on every pushed message so no
        # state transition can be missed between polls.
        self.on_status: Optional[Any] = None
        self.on_event: Optional[Any] = None
        self._pending: dict[str, asyncio.Future] = {}
        self._status_event = asyncio.Event()
        self._listen_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._alive = False

    # -- connection ---------------------------------------------------------

    @property
    def connected(self) -> bool:
        return self._alive and self.ws is not None

    async def connect(self) -> None:
        if self.connected:
            return
        if not self.mainboard_id:
            found = await asyncio.to_thread(discover, 3.0, self.ip)
            if found:
                self.mainboard_id = found[0].get("mainboard_id") or ""
        self.ws = await websockets.connect(
            f"ws://{self.ip}:{WEBSOCKET_PORT}/websocket",
            ping_interval=None,
            max_size=16 * 1024 * 1024,
            open_timeout=10,
        )
        self._alive = True
        self._listen_task = asyncio.create_task(self._listen())
        self._heartbeat_task = asyncio.create_task(self._heartbeat())
        # Printer may not have answered discovery; learn MainboardID from a push.
        if not self.mainboard_id:
            try:
                await self.request_status(timeout=5)
            except Exception:
                pass
        if not self.mainboard_id:
            raise SDCPError(
                f"Connected to {self.ip} but could not determine MainboardID"
            )

    async def close(self) -> None:
        self._alive = False
        for task in (self._listen_task, self._heartbeat_task):
            if task:
                task.cancel()
        if self.ws:
            try:
                await self.ws.close()
            except Exception:
                pass
        self.ws = None

    async def _heartbeat(self) -> None:
        try:
            while self._alive and self.ws:
                await asyncio.sleep(30)
                try:
                    await self.ws.send("ping")
                except Exception:
                    break
        except asyncio.CancelledError:
            pass

    async def _listen(self) -> None:
        try:
            async for raw in self.ws:
                if not isinstance(raw, str) or raw == "pong":
                    continue
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                self._handle(msg)
        except Exception:
            pass
        finally:
            self._alive = False
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(SDCPError("WebSocket connection lost"))
            self._pending.clear()

    def _handle(self, msg: dict) -> None:
        topic = msg.get("Topic", "")
        data = msg.get("Data", {}) or {}
        mb = msg.get("MainboardID") or data.get("MainboardID")
        if mb and not self.mainboard_id:
            self.mainboard_id = mb

        if "/response/" in topic:
            rid = data.get("RequestID")
            fut = self._pending.pop(rid, None)
            if fut and not fut.done():
                fut.set_result(data.get("Data", {}) or {})
        elif "/status/" in topic:
            status = msg.get("Status") or data.get("Status") or {}
            if status:
                self.last_status = status
                self._status_event.set()
                self._fire(self.on_status, status)
        elif "/attributes/" in topic:
            attrs = msg.get("Attributes") or data.get("Attributes") or {}
            if attrs:
                self.last_attributes = attrs
        elif "/error/" in topic or "/notice/" in topic:
            event = {
                "kind": "error" if "/error/" in topic else "notice",
                "time": time.time(),
                "data": data.get("Data", data),
            }
            self.events.append(event)
            self._fire(self.on_event, event)

    @staticmethod
    def _fire(callback, payload) -> None:
        """Schedule an async callback without blocking the listen loop."""
        if callback is None:
            return
        try:
            result = callback(payload)
            if asyncio.iscoroutine(result):
                asyncio.create_task(result)
        except Exception:
            pass

    # -- requests -----------------------------------------------------------

    async def request(self, cmd: int, data: Optional[dict] = None, timeout: float = 10) -> dict:
        await self.connect()
        rid = uuid.uuid4().hex
        envelope = {
            "Id": self.connection_id,
            "Data": {
                "Cmd": cmd,
                "Data": data or {},
                "RequestID": rid,
                "MainboardID": self.mainboard_id,
                "TimeStamp": int(time.time()),
                "From": 0,
            },
            "Topic": f"sdcp/request/{self.mainboard_id}",
        }
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        await self.ws.send(json.dumps(envelope))
        try:
            return await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            self._pending.pop(rid, None)
            raise SDCPError(f"Timed out waiting for response to Cmd {cmd}")

    async def request_status(self, timeout: float = 5) -> dict:
        """Cmd 0, then wait for the pushed status message."""
        self._status_event.clear()
        await self.request(CMD_STATUS_REFRESH, timeout=timeout)
        try:
            await asyncio.wait_for(self._status_event.wait(), timeout)
        except asyncio.TimeoutError:
            pass  # fall back to whatever we have cached
        return self.last_status

    async def request_attributes(self, timeout: float = 5) -> dict:
        await self.request(CMD_ATTRIBUTES_REFRESH, timeout=timeout)
        # Attributes arrive as a push shortly after the ack.
        for _ in range(20):
            if self.last_attributes:
                break
            await asyncio.sleep(0.25)
        return self.last_attributes

    # -- file upload (HTTP) -------------------------------------------------

    async def upload_file(self, local_path: str, timeout: float = 600) -> dict:
        """Upload a G-code file via the HTTP endpoint with MD5 verification.

        The OpenCentauri docs give both http://ip/uploadFile/upload and
        http://ip:3030/uploadFile/upload; try the tested port-80 form first.
        """
        with open(local_path, "rb") as f:
            blob = f.read()
        filename = os.path.basename(local_path)
        md5 = hashlib.md5(blob).hexdigest()
        form = {
            "TotalSize": str(len(blob)),
            "Uuid": uuid.uuid4().hex,
            "Offset": "0",
            "Check": "1",
            "S-File-MD5": md5,
        }
        files = {"File": (filename, blob, "application/octet-stream")}
        urls = [
            f"http://{self.ip}/uploadFile/upload",
            f"http://{self.ip}:{WEBSOCKET_PORT}/uploadFile/upload",
        ]
        last_error: Any = None
        async with httpx.AsyncClient(timeout=httpx.Timeout(timeout, connect=10)) as client:
            for url in urls:
                try:
                    resp = await client.post(url, data=form, files=files)
                    if resp.status_code == 404:
                        last_error = f"404 at {url}"
                        continue
                    resp.raise_for_status()
                    body = resp.json()
                    if not body.get("success"):
                        raise SDCPError(f"Upload rejected: {body}")
                    return {"filename": filename, "size": len(blob), "md5": md5, "url": url}
                except (httpx.ConnectError, httpx.ConnectTimeout) as e:
                    last_error = e
                    continue
        raise SDCPError(f"Upload failed on all endpoints: {last_error}")

    # -- camera -------------------------------------------------------------

    def _normalize_url(self, url: str, default_port: int = 3031) -> str:
        # Printer returns URLs like "192.168.1.50:3031/video" (no scheme)
        # or bare paths like "/local/aic_tlp/x.mp4".
        if url.startswith("http://") or url.startswith("https://"):
            return url
        if url.startswith("/"):
            return f"http://{self.ip}{url}"
        return f"http://{url}"

    async def get_video_url(self) -> str:
        resp = await self.request(CMD_VIDEO_STREAM, {"Enable": 1})
        ack = resp.get("Ack", 3)
        url = resp.get("VideoUrl")
        if ack == 0 and url:
            return self._normalize_url(url)
        if ack == 1:
            # Stream slot already taken (max 1) — the default URL usually works.
            return self._normalize_url(url) if url else f"http://{self.ip}:3031/video"
        raise SDCPError(f"Video stream unavailable: {VIDEO_ACK.get(ack, ack)}")

    async def stop_video(self) -> None:
        try:
            await self.request(CMD_VIDEO_STREAM, {"Enable": 0}, timeout=5)
        except Exception:
            pass

    async def snapshot(self, keep_stream: bool = False) -> bytes:
        """Grab one JPEG frame from the MJPEG stream."""
        url = await self.get_video_url()
        buf = b""
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                async with client.stream("GET", url) as resp:
                    resp.raise_for_status()
                    async for chunk in resp.aiter_bytes():
                        buf += chunk
                        start = buf.find(b"\xff\xd8")
                        if start != -1:
                            end = buf.find(b"\xff\xd9", start + 2)
                            if end != -1:
                                return buf[start : end + 2]
                        if len(buf) > 8 * 1024 * 1024:
                            raise SDCPError("No JPEG frame found in stream")
        finally:
            if not keep_stream:
                await self.stop_video()
        raise SDCPError("Video stream ended before a full frame arrived")


# ---------------------------------------------------------------------------
# Status summarization helpers
# ---------------------------------------------------------------------------

def summarize_status(status: dict) -> dict:
    """Flatten a raw SDCP status push into a readable summary."""
    if not status:
        return {"error": "No status received from printer"}
    current = status.get("CurrentStatus")
    if isinstance(current, list):
        machine = [MACHINE_STATUS.get(s, f"Unknown({s})") for s in current]
    else:
        machine = [MACHINE_STATUS.get(current, f"Unknown({current})")]
    info = status.get("PrintInfo", {}) or {}
    fans = status.get("CurrentFanSpeed", {}) or {}
    total_layers = info.get("TotalLayer") or 0
    cur_layer = info.get("CurrentLayer") or 0
    total_ticks = info.get("TotalTicks") or 0
    cur_ticks = info.get("CurrentTicks") or 0
    summary = {
        "machine_status": machine,
        "temperatures": {
            "nozzle": {"current": status.get("TempOfNozzle"), "target": status.get("TempTargetNozzle")},
            "bed": {"current": status.get("TempOfHotbed"), "target": status.get("TempTargetHotbed")},
            "chamber": {"current": status.get("TempOfBox"), "target": status.get("TempTargetBox")},
        },
        # Field name 'CurrenCoord' is a protocol typo — check both spellings.
        "position": status.get("CurrenCoord") or status.get("CurrentCoord"),
        "z_offset": status.get("ZOffset"),
        "fans_pct": {
            "model": fans.get("ModelFan", fans.get("ModeFan")),
            "auxiliary": fans.get("AuxiliaryFan"),
            "box": fans.get("BoxFan"),
        },
        "lights": {"led": status.get("LightStatus", {}).get("SecondLight"), "rgb": status.get("RgbLight")},
        "print_speed_pct": status.get("PrintSpeed") or info.get("PrintSpeed"),
    }
    if info:
        pct = round(100 * cur_layer / total_layers, 1) if total_layers else None
        remaining = max(total_ticks - cur_ticks, 0) if total_ticks else None
        summary["print_job"] = {
            "state": PRINT_STATUS.get(info.get("Status"), f"Unknown({info.get('Status')})"),
            "file": info.get("Filename"),
            "layer": f"{cur_layer}/{total_layers}",
            "progress_pct": pct,
            "elapsed_seconds": cur_ticks or None,
            "remaining_seconds": remaining,
            "error": PRINT_FILE_ERRORS.get(info.get("ErrorNumber", 0), info.get("ErrorNumber")),
            "task_id": info.get("TaskId"),
        }
    return summary


def summarize_task(task: dict) -> dict:
    begin, end = task.get("BeginTime"), task.get("EndTime")
    reason_code = task.get("ErrorStatusReason", 0)
    reason, fix = ERROR_REASONS.get(reason_code, (f"Unknown reason ({reason_code})", "Check printer screen."))
    out = {
        "task_id": task.get("TaskId"),
        "name": task.get("TaskName"),
        "status": TASK_STATUS.get(task.get("TaskStatus"), task.get("TaskStatus")),
        "begin_time": begin,
        "end_time": end,
        "duration_seconds": (end - begin) if begin and end else None,
        "layers_printed": task.get("AlreadyPrintLayer"),
        "thumbnail_url": task.get("Thumbnail"),
        "timelapse": {
            "status": TIMELAPSE_STATUS.get(task.get("TimeLapseVideoStatus"), task.get("TimeLapseVideoStatus")),
            "url": task.get("TimeLapseVideoUrl") or None,
        },
    }
    if reason_code:
        out["failure_reason"] = reason
        out["suggested_fix"] = fix
    return out
