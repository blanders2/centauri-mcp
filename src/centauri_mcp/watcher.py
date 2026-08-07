"""Standalone print watcher.

Runs as its own detached process so it survives the MCP server (and the MCP
client session) exiting. Holds a WebSocket to the printer and reacts to every
pushed status message — event-driven, so brief transitions such as
Complete -> Idle cannot be missed the way a periodic poll can.

Run directly:
    python -m centauri_mcp.watcher --ip 192.168.1.50

Communicates with the MCP server through files in paths.config_dir():
    watcher.pid    - process id, for liveness checks and stopping
    watcher_state.json - current state, event log, heartbeat
    watcher.stop   - touch to request a graceful exit
    watcher.log    - human-readable log
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from typing import Optional

from . import paths, pushover, sdcp
from .sdcp import CentauriClient

# Print states worth telling a human about, with Pushover priority.
NOTIFY_STATES = {
    6: ("Print paused", 1),
    8: ("Print stopped", 0),
    9: ("Print complete", 0),
}

# States that mean the job is over. A pause is not terminal — the print can
# still resume — so one-shot mode keeps watching through it.
TERMINAL_STATES = {8, 9}

HEARTBEAT_SECONDS = 20
STOP_CHECK_SECONDS = 2


class Watcher:
    def __init__(
        self, ip: str, with_snapshots: bool = True, exit_on_complete: bool = False
    ):
        self.ip = ip
        self.with_snapshots = with_snapshots
        self.exit_on_complete = exit_on_complete
        self.client = CentauriClient(ip)
        self.prev_state: Optional[int] = None
        self.started = time.time()
        self.notifications_sent = 0
        self.notifications_failed = 0
        self.log: list[str] = []
        self.connected = False
        self.last_job: dict = {}
        self.exit_reason: Optional[str] = None
        self._notify_lock = asyncio.Lock()
        self._exit_requested = asyncio.Event()

    # -- persistence --------------------------------------------------------

    def _log(self, line: str) -> None:
        stamp = time.strftime("%Y-%m-%d %H:%M:%S")
        entry = f"[{stamp}] {line}"
        self.log.append(entry)
        self.log = self.log[-100:]
        try:
            with open(paths.log_file(), "a", encoding="utf-8") as f:
                f.write(entry + "\n")
        except OSError:
            pass

    def write_state(self) -> None:
        state = {
            "pid": os.getpid(),
            "printer_ip": self.ip,
            "connected": self.connected,
            "started_at": self.started,
            "uptime_seconds": round(time.time() - self.started),
            "heartbeat": time.time(),
            "snapshots_enabled": self.with_snapshots,
            "mode": "one-shot (exits when the print ends)"
            if self.exit_on_complete
            else "continuous (watches every print until stopped)",
            "exit_reason": self.exit_reason,
            "pushover_configured": pushover.configured(),
            "notification_settings": pushover.describe_settings(),
            "notifications_sent": self.notifications_sent,
            "notifications_failed": self.notifications_failed,
            "current_state": sdcp.PRINT_STATUS.get(self.prev_state, self.prev_state),
            "current_job": self.last_job,
            "recent_log": self.log[-25:],
        }
        tmp = paths.state_file().with_suffix(".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2, default=str)
            os.replace(tmp, paths.state_file())
        except OSError:
            pass

    # -- notification -------------------------------------------------------

    async def _pause_reason(self, task_id: Optional[str]) -> Optional[str]:
        """Best-effort: live status has no ErrorStatusReason, but the history
        entry for the in-flight task sometimes already carries one."""
        if not task_id:
            return None
        try:
            details = await self.client.request(
                sdcp.CMD_TASK_DETAILS, {"Id": [task_id]}, timeout=8
            )
            for task in details.get("HistoryDetailList", []) or []:
                code = task.get("ErrorStatusReason", 0)
                if code:
                    reason, fix = sdcp.ERROR_REASONS.get(code, (f"code {code}", ""))
                    return f"{reason}\n{fix}" if fix else reason
        except Exception:
            pass
        return None

    async def notify_transition(self, state: int, info: dict) -> None:
        title, priority = NOTIFY_STATES[state]
        fname = os.path.basename(info.get("Filename") or "") or "unknown file"
        layer = f"{info.get('CurrentLayer')}/{info.get('TotalLayer')}"
        lines = [f"{fname}", f"Layer {layer}"]

        total = info.get("TotalLayer") or 0
        cur = info.get("CurrentLayer") or 0
        if total:
            lines.append(f"{round(100 * cur / total, 1)}% complete")

        err = info.get("ErrorNumber", 0)
        if err:
            lines.append(f"Error: {sdcp.PRINT_FILE_ERRORS.get(err, err)}")

        if state == 6:
            reason = await self._pause_reason(info.get("TaskId"))
            if reason:
                lines.append(f"Reason: {reason}")

        message = "\n".join(lines)
        jpeg = None
        if self.with_snapshots:
            try:
                jpeg = await self.client.snapshot()
            except Exception as e:
                self._log(f"Snapshot failed for notification: {e}")

        sent = await pushover.notify(f"Centauri: {title}", message, priority, jpeg)
        if sent:
            self.notifications_sent += 1
        else:
            self.notifications_failed += 1
        how = "pushover sent" if sent else "logged only (pushover not configured/failed)"
        self._log(f"{title} — {fname} layer {layer} [{how}]")

    # -- event handlers -----------------------------------------------------

    async def handle_status(self, status: dict) -> None:
        info = (status or {}).get("PrintInfo", {}) or {}
        state = info.get("Status")
        self.last_job = {
            "file": info.get("Filename"),
            "state": sdcp.PRINT_STATUS.get(state, state),
            "layer": f"{info.get('CurrentLayer')}/{info.get('TotalLayer')}",
        }
        if state is None or state == self.prev_state:
            self.write_state()
            return
        previous, self.prev_state = self.prev_state, state
        # Skip the very first observation so starting the watcher mid-print
        # doesn't fire a spurious alert.
        if previous is not None and state in NOTIFY_STATES:
            async with self._notify_lock:
                # Awaited fully, so the alert is delivered before any
                # one-shot shutdown below.
                await self.notify_transition(state, info)
            if self.exit_on_complete and state in TERMINAL_STATES:
                label = sdcp.PRINT_STATUS.get(state, state)
                self.exit_reason = f"one-shot: print reached {label}"
                self._log(f"One-shot mode — exiting after {label.lower()}")
                self._exit_requested.set()
        else:
            self._log(
                f"State: {sdcp.PRINT_STATUS.get(previous, previous)} -> "
                f"{sdcp.PRINT_STATUS.get(state, state)}"
            )
        self.write_state()

    async def handle_event(self, event: dict) -> None:
        if event.get("kind") != "error":
            return
        payload = json.dumps(event.get("data"), default=str)
        sent = await pushover.notify("Centauri: printer error", payload, 1)
        self.notifications_sent += 1 if sent else 0
        self._log(f"Printer error event: {payload}")
        self.write_state()

    # -- main loop ----------------------------------------------------------

    async def run(self) -> None:
        self.client.on_status = self.handle_status
        self.client.on_event = self.handle_event
        self._log(f"Watcher started (pid {os.getpid()}) for {self.ip}")
        if not pushover.configured():
            self._log(
                "Pushover not configured — events will be logged only. Set "
                "PUSHOVER_TOKEN/PUSHOVER_USER or create pushover.json."
            )
        backoff = 5
        while not self._done():
            try:
                if not self.client.connected:
                    await self.client.connect()
                    self.connected = True
                    backoff = 5
                    self._log("Connected to printer")
                    await self.client.request_status()
                # Sleep in short slices so a stop request is noticed promptly
                # rather than at the end of a full heartbeat interval.
                for _ in range(HEARTBEAT_SECONDS // STOP_CHECK_SECONDS):
                    if self._done():
                        break
                    await asyncio.sleep(STOP_CHECK_SECONDS)
                self.write_state()
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.connected = False
                self._log(f"Connection problem ({e}); retrying in {backoff}s")
                self.write_state()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 120)
        if not self.exit_reason:
            self.exit_reason = "stop requested"
        self._log(f"Shutting down ({self.exit_reason})")
        self.connected = False
        self.write_state()
        await self.client.close()

    def _done(self) -> bool:
        return self._exit_requested.is_set() or paths.stop_flag().exists()


async def _amain(ip: str, with_snapshots: bool, exit_on_complete: bool) -> None:
    watcher = Watcher(ip, with_snapshots, exit_on_complete)
    try:
        await watcher.run()
    finally:
        for f in (paths.pid_file(), paths.stop_flag()):
            try:
                f.unlink(missing_ok=True)
            except OSError:
                pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Centauri Carbon print watcher")
    parser.add_argument("--ip", default=os.environ.get("CENTAURI_IP"))
    parser.add_argument("--no-snapshots", action="store_true")
    parser.add_argument(
        "--exit-on-complete",
        action="store_true",
        help="one-shot: shut down once the print completes or is stopped, "
        "after the notification has been sent",
    )
    args = parser.parse_args()

    ip = args.ip
    if not ip:
        found = sdcp.discover(4.0)
        if not found:
            print("No printer found and no --ip given", file=sys.stderr)
            sys.exit(1)
        ip = found[0]["ip"]

    paths.stop_flag().unlink(missing_ok=True)
    with open(paths.pid_file(), "w", encoding="utf-8") as f:
        f.write(str(os.getpid()))

    try:
        asyncio.run(_amain(ip, not args.no_snapshots, args.exit_on_complete))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
