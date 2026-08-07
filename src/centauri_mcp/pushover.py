"""Pushover notifications for the print watcher.

Credentials and global notification settings are read fresh on every send, so
changes take effect without restarting the detached watcher.

Sources, later overriding earlier:
  1. Environment: PUSHOVER_TOKEN, PUSHOVER_USER, PUSHOVER_PRIORITY,
     PUSHOVER_SOUND
  2. ~/.centauri-mcp/pushover.json (written by the MCP tools)

Priority and sound are deliberately global rather than per-event: set them
once and every notification the watcher sends uses them.
"""

from __future__ import annotations

import json
import os
from typing import Optional

import httpx

from . import paths

API_URL = "https://api.pushover.net/1/messages.json"

# Sound names accepted by the Pushover API.
SOUNDS = {
    "pushover": "Pushover (default)",
    "bike": "Bike",
    "bugle": "Bugle",
    "cashregister": "Cash Register",
    "classical": "Classical",
    "cosmic": "Cosmic",
    "falling": "Falling",
    "gamelan": "Gamelan",
    "incoming": "Incoming",
    "intermission": "Intermission",
    "magic": "Magic",
    "mechanical": "Mechanical",
    "pianobar": "Piano Bar",
    "siren": "Siren",
    "spacealarm": "Space Alarm",
    "tugboat": "Tug Boat",
    "alien": "Alien Alarm (long)",
    "climb": "Climb (long)",
    "persistent": "Persistent (long)",
    "echo": "Pushover Echo (long)",
    "updown": "Up Down (long)",
    "vibrate": "Vibrate Only",
    "none": "None (silent)",
}

PRIORITIES = {
    -2: "Lowest — no notification, badge only",
    -1: "Low — no sound or vibration",
    0: "Normal — default alert",
    1: "High — bypasses quiet hours, always alerts",
    2: "Emergency — repeats until acknowledged",
}

# Priority 2 repeats until acknowledged and requires these; Pushover enforces
# retry >= 30 and expire <= 10800.
DEFAULT_RETRY = 60
DEFAULT_EXPIRE = 3600


def load_config() -> dict:
    """Merge environment and config file into one settings dict."""
    cfg: dict = {
        "token": os.environ.get("PUSHOVER_TOKEN"),
        "user": os.environ.get("PUSHOVER_USER"),
        "priority": None,
        "sound": os.environ.get("PUSHOVER_SOUND"),
        "retry": DEFAULT_RETRY,
        "expire": DEFAULT_EXPIRE,
    }
    env_priority = os.environ.get("PUSHOVER_PRIORITY")
    if env_priority is not None:
        try:
            cfg["priority"] = int(env_priority)
        except ValueError:
            pass

    try:
        with open(paths.creds_file(), encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return cfg

    if data.get("PUSHOVER_TOKEN"):
        cfg["token"] = data["PUSHOVER_TOKEN"]
    if data.get("PUSHOVER_USER"):
        cfg["user"] = data["PUSHOVER_USER"]
    if data.get("priority") is not None:
        try:
            cfg["priority"] = int(data["priority"])
        except (TypeError, ValueError):
            pass
    if data.get("sound"):
        cfg["sound"] = str(data["sound"])
    for key in ("retry", "expire"):
        if data.get(key) is not None:
            try:
                cfg[key] = int(data[key])
            except (TypeError, ValueError):
                pass
    return cfg


def save_settings(**changes) -> dict:
    """Read-modify-write the config file so credentials and notification
    settings can be updated independently."""
    path = paths.creds_file()
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        data = {}
    for key, value in changes.items():
        if value is None:
            continue
        data[key] = value
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    if os.name != "nt":
        os.chmod(path, 0o600)
    return data


def configured() -> bool:
    cfg = load_config()
    return bool(cfg["token"] and cfg["user"])


def describe_settings() -> dict:
    cfg = load_config()
    priority = cfg["priority"]
    out = {
        "configured": bool(cfg["token"] and cfg["user"]),
        "priority": priority if priority is not None else "per-event default (pause/error high, others normal)",
        "priority_meaning": PRIORITIES.get(priority) if priority is not None else None,
        "sound": cfg["sound"] or "Pushover account default",
    }
    if priority == 2:
        out["retry_seconds"] = cfg["retry"]
        out["expire_seconds"] = cfg["expire"]
    return out


async def notify(
    title: str,
    message: str,
    priority: int = 0,
    attachment_jpeg: Optional[bytes] = None,
) -> bool:
    """Send a notification. A globally configured priority/sound overrides the
    per-event `priority` passed in by the caller.
    """
    cfg = load_config()
    if not cfg["token"] or not cfg["user"]:
        return False

    effective = cfg["priority"] if cfg["priority"] is not None else priority
    effective = max(-2, min(2, effective))

    data = {
        "token": cfg["token"],
        "user": cfg["user"],
        "title": title,
        "message": message,
        "priority": str(effective),
    }
    if cfg["sound"]:
        data["sound"] = cfg["sound"]
    if effective == 2:
        data["retry"] = str(max(30, cfg["retry"]))
        data["expire"] = str(min(10800, cfg["expire"]))

    files = None
    if attachment_jpeg:
        files = {"attachment": ("snapshot.jpg", attachment_jpeg, "image/jpeg")}
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(API_URL, data=data, files=files)
            return resp.status_code == 200
    except httpx.HTTPError:
        return False
