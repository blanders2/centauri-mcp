"""MCP server for the Elegoo Centauri Carbon 3D printer.

Speaks SDCP 3.0 as documented by the OpenCentauri project. Read-only tools
(status, history, camera, files) are annotated readOnlyHint so clients can
allow them freely; anything that can affect a running print or delete data
is annotated as non-read-only/destructive so MCP clients require approval.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from collections import Counter
from typing import Optional

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from . import paths, pushover, sdcp
from .sdcp import (
    CentauriClient,
    SDCPError,
    SPEED_PROFILES,
    PRINT_CTRL_ACK,
    summarize_status,
    summarize_task,
)

mcp = FastMCP("centauri-carbon")

READ_ONLY = ToolAnnotations(readOnlyHint=True)
CONTROL = ToolAnnotations(readOnlyHint=False, destructiveHint=False)
DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True)

_clients: dict[str, CentauriClient] = {}
_default_ip: Optional[str] = os.environ.get("CENTAURI_IP") or None


def _json(obj) -> str:
    return json.dumps(obj, indent=2, default=str)


async def _get_client(ip: Optional[str] = None) -> CentauriClient:
    global _default_ip
    target = ip or _default_ip
    if not target:
        printers = await asyncio.to_thread(sdcp.discover, 3.0)
        if not printers:
            raise SDCPError(
                "No printer found. Ensure the printer is on and on the same "
                "network, or set the CENTAURI_IP environment variable / pass ip=."
            )
        target = printers[0]["ip"]
        _default_ip = target
    client = _clients.get(target)
    if client is None or not client.connected:
        if client is None:
            client = CentauriClient(target)
            _clients[target] = client
        await client.connect()
    return client


def _check_ack(resp: dict, action: str) -> None:
    ack = resp.get("Ack", 0)
    if ack != 0:
        raise SDCPError(f"{action} failed: {PRINT_CTRL_ACK.get(ack, f'Ack={ack}')}")


# ===========================================================================
# Read-only tools
# ===========================================================================

@mcp.tool(annotations=READ_ONLY)
async def discover_printers(timeout: float = 3.0) -> str:
    """Discover Centauri Carbon printers on the local network via UDP broadcast.

    Returns each printer's IP, name, mainboard ID, and firmware version.
    """
    printers = await asyncio.to_thread(sdcp.discover, timeout)
    if not printers:
        return "No printers found on the local network."
    return _json(printers)


@mcp.tool(annotations=READ_ONLY)
async def get_status(ip: Optional[str] = None) -> str:
    """Get live printer status: temperatures (nozzle/bed/chamber), position,
    fan speeds, lights, machine state, and current print job progress
    (file, layer, percent, elapsed/remaining time, errors)."""
    client = await _get_client(ip)
    status = await client.request_status()
    return _json(summarize_status(status))


@mcp.tool(annotations=READ_ONLY)
async def get_attributes(ip: Optional[str] = None) -> str:
    """Get printer attributes: model, firmware version, build volume, network
    info, camera status, storage remaining, and supported capabilities."""
    client = await _get_client(ip)
    attrs = await client.request_attributes()
    return _json(attrs or {"error": "No attributes received"})


@mcp.tool(annotations=READ_ONLY)
async def list_files(path: str = "/local/", ip: Optional[str] = None) -> str:
    """List printable files on the printer. Use path '/local/' for internal
    storage or '/usb/' for a USB drive."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_FILE_LIST, {"Url": path})
    _check_ack(resp, "File listing")
    files = resp.get("FileList", [])
    out = [
        {
            "name": f.get("name"),
            "type": "folder" if f.get("type") == 0 else "file",
            "size_bytes": f.get("usedSize"),
            "storage": "internal" if f.get("storageType") == 0 else "external",
        }
        for f in files
    ]
    return _json(out) if out else f"No files found in {path}"


@mcp.tool(annotations=READ_ONLY)
async def get_print_history(limit: int = 20, ip: Optional[str] = None) -> str:
    """Get recent print jobs with outcome, duration, failure reason (decoded
    with suggested fixes), thumbnail URL, and timelapse availability."""
    client = await _get_client(ip)
    hist = await client.request(sdcp.CMD_HISTORY_LIST)
    task_ids = hist.get("HistoryData", []) or []
    if not task_ids:
        return "No print history on this printer."
    task_ids = task_ids[:limit]
    details = await client.request(sdcp.CMD_TASK_DETAILS, {"Id": task_ids}, timeout=20)
    tasks = details.get("HistoryDetailList", []) or []
    return _json([summarize_task(t) for t in tasks])


@mcp.tool(annotations=READ_ONLY)
async def get_print_stats(ip: Optional[str] = None) -> str:
    """Compute print statistics from the full history: success rate, total
    print hours, outcome breakdown, most common failure causes, and the files
    that fail most often. Useful for answering 'why do my prints keep failing?'"""
    client = await _get_client(ip)
    hist = await client.request(sdcp.CMD_HISTORY_LIST)
    task_ids = hist.get("HistoryData", []) or []
    if not task_ids:
        return "No print history on this printer."
    details = await client.request(sdcp.CMD_TASK_DETAILS, {"Id": task_ids}, timeout=30)
    tasks = [summarize_task(t) for t in details.get("HistoryDetailList", []) or []]
    outcomes = Counter(t["status"] for t in tasks)
    failures = [t for t in tasks if t["status"] in ("Failed (exceptional)", "Stopped")]
    fail_reasons = Counter(
        t.get(
            "failure_reason",
            "Stopped manually (no error)" if t["status"] == "Stopped" else "Unknown",
        )
        for t in failures
    )
    fail_files = Counter(t["name"] for t in failures if t.get("name"))
    total_secs = sum(t["duration_seconds"] or 0 for t in tasks)
    completed = outcomes.get("Completed", 0)
    finished = completed + len(failures)
    stats = {
        "total_jobs": len(tasks),
        "outcomes": dict(outcomes),
        "success_rate_pct": round(100 * completed / finished, 1) if finished else None,
        "total_print_hours": round(total_secs / 3600, 1),
        "failure_causes": dict(fail_reasons.most_common()),
        "most_failed_files": dict(fail_files.most_common(5)),
    }
    return _json(stats)


@mcp.tool(annotations=READ_ONLY)
async def decode_error(code: int) -> str:
    """Decode an SDCP ErrorStatusReason code into a human-readable cause and
    suggested fix (e.g. 18 = bed adhesion failure)."""
    reason, fix = sdcp.ERROR_REASONS.get(
        code, (f"Unknown error code {code}", "Check the printer screen and OpenCentauri docs.")
    )
    return _json({"code": code, "meaning": reason, "suggested_fix": fix})


@mcp.tool(annotations=READ_ONLY)
async def get_timelapse(
    task_id: Optional[str] = None,
    download_to: Optional[str] = None,
    ip: Optional[str] = None,
) -> str:
    """Get the timelapse video for a print job. With no task_id, uses the most
    recent job that has a timelapse. Returns the video URL; if download_to is
    given, downloads the MP4 there."""
    client = await _get_client(ip)
    hist = await client.request(sdcp.CMD_HISTORY_LIST)
    task_ids = hist.get("HistoryData", []) or []
    if not task_ids:
        return "No print history on this printer."
    ids = [task_id] if task_id else task_ids
    details = await client.request(sdcp.CMD_TASK_DETAILS, {"Id": ids}, timeout=30)
    tasks = [summarize_task(t) for t in details.get("HistoryDetailList", []) or []]
    candidates = [t for t in tasks if t["timelapse"]["url"] and t["timelapse"]["status"] == "Available"]
    if not candidates:
        statuses = {t["name"]: t["timelapse"]["status"] for t in tasks}
        return _json({"error": "No available timelapse found", "timelapse_status_by_job": statuses})
    chosen = candidates[0]
    # Printer reports a local path like /local/aic_tlp/x.mp4; it is served
    # over HTTP at the printer root, but only while the printer is idle.
    url = client._normalize_url(chosen["timelapse"]["url"])
    result = {"job": chosen["name"], "task_id": chosen["task_id"], "video_url": url}
    if download_to:
        import httpx

        async with httpx.AsyncClient(timeout=300) as http:
            resp = await http.get(url)
            if resp.status_code == 500 and b"busy" in resp.content[:64]:
                result["download_error"] = (
                    "Printer refused the download ('device busy') — it only "
                    "serves stored files while no print job is active. Try "
                    "again when the printer is idle."
                )
                return _json(result)
            resp.raise_for_status()
            with open(download_to, "wb") as f:
                f.write(resp.content)
        result["downloaded_to"] = download_to
        result["size_bytes"] = len(resp.content)
    return _json(result)


@mcp.tool(annotations=CONTROL)
async def get_snapshot(save_to: Optional[str] = None, ip: Optional[str] = None) -> str:
    """Capture a still JPEG from the printer's chamber camera and save it to a
    file. Briefly enables the video stream (the printer allows only one
    concurrent stream) and disables it afterwards."""
    client = await _get_client(ip)
    jpeg = await client.snapshot()
    path = save_to or os.path.join(
        tempfile.gettempdir(), f"centauri_snapshot_{int(time.time())}.jpg"
    )
    with open(path, "wb") as f:
        f.write(jpeg)
    return _json({"saved_to": path, "size_bytes": len(jpeg)})


@mcp.tool(annotations=READ_ONLY)
async def get_recent_events(ip: Optional[str] = None) -> str:
    """Get recent error and notice messages pushed by the printer over the
    WebSocket (only collected while this server is connected)."""
    client = await _get_client(ip)
    if not client.events:
        return "No error/notice events received during this connection."
    return _json(list(client.events))


# ===========================================================================
# Print control (requires approval)
# ===========================================================================

@mcp.tool(annotations=CONTROL)
async def start_print(filename: str, start_layer: int = 0, ip: Optional[str] = None) -> str:
    """Start printing a file already on the printer (use list_files to find
    names, e.g. '/local/model.gcode'). start_layer > 0 resumes a failed print
    from that layer — clear the bed of the failed part first if restarting.
    AFFECTS THE PRINTER: begins heating and printing immediately."""
    client = await _get_client(ip)
    resp = await client.request(
        sdcp.CMD_START_PRINT, {"Filename": filename, "StartLayer": start_layer}
    )
    _check_ack(resp, "Start print")
    at = f" from layer {start_layer}" if start_layer else ""
    return f"Print started: {filename}{at}"


@mcp.tool(annotations=CONTROL)
async def pause_print(ip: Optional[str] = None) -> str:
    """Pause the current print job. AFFECTS THE ACTIVE PRINT."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_PAUSE_PRINT)
    _check_ack(resp, "Pause")
    return "Print paused."


@mcp.tool(annotations=CONTROL)
async def resume_print(ip: Optional[str] = None) -> str:
    """Resume a paused print job. AFFECTS THE ACTIVE PRINT."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_CONTINUE_PRINT)
    _check_ack(resp, "Resume")
    return "Print resumed."


@mcp.tool(annotations=DESTRUCTIVE)
async def stop_print(confirm: bool = False, ip: Optional[str] = None) -> str:
    """STOP (cancel) the current print job. This is IRREVERSIBLE — the print
    cannot be resumed after stopping (only restarted, optionally from a layer
    via start_print). Requires confirm=true."""
    if not confirm:
        return (
            "Refusing to stop: stopping cancels the print irreversibly. "
            "Call again with confirm=true after checking with the user."
        )
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_STOP_PRINT)
    _check_ack(resp, "Stop")
    return "Print stopped (cancelled)."


@mcp.tool(annotations=CONTROL)
async def skip_preheating(ip: Optional[str] = None) -> str:
    """Skip the preheating phase of the current job and start printing right
    away. AFFECTS THE ACTIVE PRINT: printing on an under-heated bed/nozzle can
    hurt first-layer adhesion."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_SKIP_PREHEAT)
    _check_ack(resp, "Skip preheating")
    return "Preheating skipped."


@mcp.tool(annotations=CONTROL)
async def stop_material_feeding(ip: Optional[str] = None) -> str:
    """Stop automatic material (filament) feeding. AFFECTS THE PRINTER."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_STOP_FEEDING)
    _check_ack(resp, "Stop feeding")
    return "Material feeding stopped."


@mcp.tool(annotations=CONTROL)
async def set_speed_profile(profile: str, ip: Optional[str] = None) -> str:
    """Set print speed for the current job. Accepts a profile name — silent
    (50%), balanced (100%), sport (130%), ludicrous (160%) — or a percentage
    like '120'. AFFECTS THE ACTIVE PRINT."""
    key = profile.strip().lower().rstrip("%")
    if key in SPEED_PROFILES:
        pct = SPEED_PROFILES[key]
    else:
        try:
            pct = int(key)
        except ValueError:
            return f"Unknown profile '{profile}'. Use one of {list(SPEED_PROFILES)} or a percentage."
        if not 10 <= pct <= 200:
            return "Percentage out of sane range (10-200)."
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_SET_PRINT_PARAMS, {"PrintSpeedPct": pct})
    _check_ack(resp, "Set speed")
    return f"Print speed set to {pct}%."


@mcp.tool(annotations=CONTROL)
async def set_fan_speeds(
    model_fan: Optional[int] = None,
    auxiliary_fan: Optional[int] = None,
    box_fan: Optional[int] = None,
    ip: Optional[str] = None,
) -> str:
    """Set fan speeds (0-100%). model_fan = part cooling, auxiliary_fan =
    auxiliary cooling, box_fan = chamber fan. Only provided fans are changed.
    AFFECTS THE ACTIVE PRINT: part cooling changes affect print quality.
    Tip: for high-temp materials (ABS/ASA) keep box_fan at 0 to hold chamber
    heat; for PLA use model_fan 100."""
    target = {}
    for name, val in (("ModelFan", model_fan), ("AuxiliaryFan", auxiliary_fan), ("BoxFan", box_fan)):
        if val is not None:
            if not 0 <= val <= 100:
                return f"{name} must be 0-100."
            target[name] = val
    if not target:
        return "No fan values provided."
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_SET_PRINT_PARAMS, {"TargetFanSpeed": target})
    _check_ack(resp, "Set fans")
    return f"Fan speeds updated: {target}"


@mcp.tool(annotations=CONTROL)
async def set_timelapse(enabled: bool, ip: Optional[str] = None) -> str:
    """Enable or disable timelapse recording for the current/next print."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_TIMELAPSE, {"Enable": 1 if enabled else 0})
    ack = resp.get("Ack", 0)
    if ack != 0:
        return f"Printer rejected timelapse change (Ack={ack})."
    return f"Timelapse {'enabled' if enabled else 'disabled'}."


@mcp.tool(annotations=CONTROL)
async def set_printer_name(name: str, ip: Optional[str] = None) -> str:
    """Change the printer's display name."""
    client = await _get_client(ip)
    resp = await client.request(sdcp.CMD_CHANGE_NAME, {"Name": name})
    ack = resp.get("Ack", 0)
    if ack != 0:
        return f"Printer rejected rename (Ack={ack})."
    return f"Printer renamed to '{name}'."


# ===========================================================================
# Files (upload requires approval; delete is destructive)
# ===========================================================================

@mcp.tool(annotations=CONTROL)
async def upload_gcode(local_path: str, ip: Optional[str] = None) -> str:
    """Upload a local G-code file to the printer's internal storage over HTTP
    with MD5 verification. Does NOT start printing (use start_print, or
    send_and_print for both)."""
    if not os.path.isfile(local_path):
        return f"File not found: {local_path}"
    client = await _get_client(ip)
    result = await client.upload_file(local_path)
    return _json(result)


@mcp.tool(annotations=CONTROL)
async def send_and_print(
    local_path: str, start_layer: int = 0, ip: Optional[str] = None
) -> str:
    """Upload a local G-code file to the printer and immediately start
    printing it. AFFECTS THE PRINTER: begins heating and printing."""
    if not os.path.isfile(local_path):
        return f"File not found: {local_path}"
    client = await _get_client(ip)
    up = await client.upload_file(local_path)
    filename = f"/local/{up['filename']}"
    resp = await client.request(
        sdcp.CMD_START_PRINT, {"Filename": filename, "StartLayer": start_layer}
    )
    _check_ack(resp, "Start print after upload")
    return f"Uploaded ({up['size_bytes']} bytes, md5 {up['md5']}) and started printing {filename}."


@mcp.tool(annotations=DESTRUCTIVE)
async def delete_files(
    files: Optional[list[str]] = None,
    folders: Optional[list[str]] = None,
    confirm: bool = False,
    ip: Optional[str] = None,
) -> str:
    """PERMANENTLY delete files/folders from printer storage (paths like
    '/local/model.gcode'). Irreversible. Requires confirm=true."""
    if not files and not folders:
        return "Nothing to delete: provide files and/or folders."
    if not confirm:
        return (
            "Refusing to delete: deletion is permanent. "
            "Call again with confirm=true after checking with the user."
        )
    client = await _get_client(ip)
    resp = await client.request(
        sdcp.CMD_DELETE_FILES,
        {"FileList": files or [], "FolderList": folders or []},
    )
    failed = resp.get("ErrData") or []
    if failed:
        return _json({"deleted": "partial", "failed_paths": failed})
    return "Deleted successfully."


# ===========================================================================
# Print monitor with Pushover notifications
# ===========================================================================

def _watcher_pid() -> Optional[int]:
    """PID of a live watcher process, or None."""
    try:
        pid = int(paths.pid_file().read_text().strip())
    except (OSError, ValueError):
        return None
    if _pid_alive(pid):
        return pid
    paths.pid_file().unlink(missing_ok=True)
    return None


def _pid_alive(pid: int) -> bool:
    if os.name == "nt":
        out = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True, text=True,
        ).stdout
        return str(pid) in out
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def _read_watcher_state() -> dict:
    try:
        with open(paths.state_file(), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}


@mcp.tool(annotations=CONTROL)
async def start_monitor(
    with_snapshots: bool = True,
    stop_after_print: bool = False,
    ip: Optional[str] = None,
) -> str:
    """Start the background print watcher as a DETACHED process that keeps
    running after this MCP server and your client session exit — so you still
    get alerts hours into a print with nothing open.

    It holds a WebSocket to the printer and reacts to every pushed status
    change (event-driven, so brief transitions are never missed), sending a
    Pushover notification on print paused / stopped / complete and on printer
    error events, with a camera snapshot attached when with_snapshots.

    stop_after_print=True makes it one-shot: it shuts itself down once the
    current print completes or is stopped, after the notification has been
    sent. A pause does not end it, since the print can still resume. Default
    is continuous — it keeps watching subsequent prints until stop_monitor.

    Needs PUSHOVER_TOKEN and PUSHOVER_USER (from this server's environment, or
    from pushover.json in the config dir); without them it logs events only.
    Use get_monitor_status to inspect it and stop_monitor to end it."""
    existing = _watcher_pid()
    if existing:
        state = _read_watcher_state()
        return f"Watcher already running (pid {existing}) for {state.get('printer_ip')}."

    target = ip or _default_ip
    if not target:
        client = await _get_client()
        target = client.ip

    cmd = [sys.executable, "-m", "centauri_mcp.watcher", "--ip", target]
    if not with_snapshots:
        cmd.append("--no-snapshots")
    if stop_after_print:
        cmd.append("--exit-on-complete")

    paths.stop_flag().unlink(missing_ok=True)
    kwargs: dict = {
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "close_fds": True,
        "cwd": str(paths.config_dir()),
    }
    if os.name == "nt":
        # DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP — outlives this server.
        kwargs["creationflags"] = 0x00000008 | 0x00000200
    else:
        kwargs["start_new_session"] = True

    proc = subprocess.Popen(cmd, **kwargs)

    # Give it a moment to connect and write its first state file.
    for _ in range(20):
        await asyncio.sleep(0.5)
        state = _read_watcher_state()
        if state.get("pid") and state.get("connected"):
            break

    state = _read_watcher_state()
    if not _pid_alive(proc.pid):
        return (
            f"Watcher exited immediately. Check the log at {paths.log_file()}."
        )
    po = (
        "Pushover configured."
        if state.get("pushover_configured")
        else "Pushover NOT configured — events will be logged only. Set "
        "PUSHOVER_TOKEN/PUSHOVER_USER or run set_pushover_credentials."
    )
    return _json(
        {
            "started": True,
            "pid": proc.pid,
            "printer_ip": target,
            "connected": state.get("connected", False),
            "detached": "survives MCP server and client exit",
            "mode": state.get("mode"),
            "pushover": po,
            "log_file": str(paths.log_file()),
        }
    )


@mcp.tool(annotations=CONTROL)
async def stop_monitor() -> str:
    """Stop the detached background watcher process."""
    pid = _watcher_pid()
    if not pid:
        return "Watcher is not running."
    paths.stop_flag().touch()
    for _ in range(12):  # graceful: it checks the stop flag on its heartbeat
        await asyncio.sleep(1)
        if not _pid_alive(pid):
            paths.stop_flag().unlink(missing_ok=True)
            return f"Watcher (pid {pid}) stopped."
    try:  # it was blocked; terminate
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True)
        else:
            os.kill(pid, signal.SIGTERM)
    except Exception as e:
        return f"Could not stop watcher (pid {pid}): {e}"
    paths.pid_file().unlink(missing_ok=True)
    paths.stop_flag().unlink(missing_ok=True)
    return f"Watcher (pid {pid}) terminated."


@mcp.tool(annotations=READ_ONLY)
async def get_monitor_status() -> str:
    """Get the detached watcher's state: whether it is alive and connected,
    uptime, notification counts, the job it is following, and recent log."""
    pid = _watcher_pid()
    state = _read_watcher_state()
    if not pid:
        if state:
            state["running"] = False
            state["note"] = "Watcher is not running; this is its last recorded state."
            return _json(state)
        return "Watcher has never been started on this machine."
    stale = time.time() - state.get("heartbeat", 0) > 90
    state["running"] = True
    state["pid"] = pid
    if stale:
        state["warning"] = "Heartbeat is stale (>90s) — the watcher may be wedged."
    return _json(state)


@mcp.tool(annotations=CONTROL)
async def set_pushover_credentials(token: str, user_key: str) -> str:
    """Save Pushover credentials for the detached watcher to a local config
    file, so it can send notifications when started at boot or outside an MCP
    session. Stored in plain text in the config dir, readable only by your
    user account. Takes effect immediately — no watcher restart needed."""
    pushover.save_settings(PUSHOVER_TOKEN=token, PUSHOVER_USER=user_key)
    return f"Credentials saved to {paths.creds_file()}."


@mcp.tool(annotations=CONTROL)
async def set_notification_settings(
    priority: Optional[int] = None, sound: Optional[str] = None
) -> str:
    """Set the priority and sound used for ALL Pushover notifications from the
    watcher (one global setting, not per event type).

    priority: -2 lowest (badge only), -1 low (no sound/vibration),
              0 normal, 1 high (bypasses quiet hours),
              2 emergency (repeats until you acknowledge it)
    sound:    pushover, bike, bugle, cashregister, classical, cosmic, falling,
              gamelan, incoming, intermission, magic, mechanical, pianobar,
              siren, spacealarm, tugboat, alien, climb, persistent, echo,
              updown, vibrate, none

    Either may be given alone; the other is left unchanged. Applies to a
    running watcher immediately — settings are re-read on every send."""
    changes: dict = {}
    if priority is not None:
        if priority not in pushover.PRIORITIES:
            return f"Priority must be -2..2. {_json(pushover.PRIORITIES)}"
        changes["priority"] = priority
    if sound is not None:
        key = sound.strip().lower()
        if key not in pushover.SOUNDS:
            return f"Unknown sound '{sound}'. Valid: {', '.join(pushover.SOUNDS)}"
        changes["sound"] = key
    if not changes:
        return _json(
            {
                "current": pushover.describe_settings(),
                "valid_priorities": pushover.PRIORITIES,
                "valid_sounds": pushover.SOUNDS,
            }
        )
    pushover.save_settings(**changes)
    return _json({"updated": changes, "current": pushover.describe_settings()})


@mcp.tool(annotations=READ_ONLY)
async def get_notification_settings() -> str:
    """Show the current global Pushover priority and sound, plus every valid
    option for each."""
    return _json(
        {
            "current": pushover.describe_settings(),
            "config_file": str(paths.creds_file()),
            "valid_priorities": pushover.PRIORITIES,
            "valid_sounds": pushover.SOUNDS,
        }
    )


@mcp.tool(annotations=CONTROL)
async def send_test_notification() -> str:
    """Send a test Pushover notification with a current camera snapshot, to
    verify the notification path end to end (including priority and sound)."""
    if not pushover.configured():
        return (
            "Pushover is not configured. Set PUSHOVER_TOKEN and PUSHOVER_USER, "
            "or call set_pushover_credentials."
        )
    client = await _get_client()
    jpeg = None
    try:
        jpeg = await client.snapshot()
    except Exception:
        pass
    status = summarize_status(await client.request_status())
    job = status.get("print_job", {})
    body = f"Test from centauri-mcp\nPrinter: {client.ip}\nState: {job.get('state', 'idle')}"
    ok = await pushover.notify("Centauri: test", body, 0, jpeg)
    if not ok:
        return "Pushover rejected the test — check your token and user key."
    return _json(
        {
            "sent": True,
            "snapshot_attached": bool(jpeg),
            "settings_used": pushover.describe_settings(),
        }
    )


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
