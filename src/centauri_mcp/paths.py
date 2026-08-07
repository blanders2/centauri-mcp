"""Shared on-disk locations for the detached watcher process.

The watcher runs independently of any MCP client session, so the MCP server
and the watcher communicate through these files rather than in-memory state.
"""

from __future__ import annotations

import os
from pathlib import Path


def config_dir() -> Path:
    """Watcher state directory, overridable with CENTAURI_MCP_HOME.

    Deliberately under the user profile rather than %LOCALAPPDATA%: the
    Microsoft Store build of Python virtualizes AppData into a per-package
    sandbox, which would hide these files from the user (and from any
    non-Store interpreter running the watcher).
    """
    override = os.environ.get("CENTAURI_MCP_HOME")
    d = Path(override) if override else Path(os.path.expanduser("~")) / ".centauri-mcp"
    d.mkdir(parents=True, exist_ok=True)
    return d


def state_file() -> Path:
    return config_dir() / "watcher_state.json"


def pid_file() -> Path:
    return config_dir() / "watcher.pid"


def stop_flag() -> Path:
    return config_dir() / "watcher.stop"


def log_file() -> Path:
    return config_dir() / "watcher.log"


def creds_file() -> Path:
    """Optional JSON with {"PUSHOVER_TOKEN": "...", "PUSHOVER_USER": "..."}.

    Lets the watcher run at boot without inheriting an MCP client's env.
    """
    return config_dir() / "pushover.json"
