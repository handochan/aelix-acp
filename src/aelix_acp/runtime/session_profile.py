"""A new session that starts under a profile its client recorded (ACP #85, Studio #146).

Studio's teams, schedules and channels open a conversation and send its first
turn with no user present, so a profile applied after session/new would come too
late. Only session/new takes one: session/load and session/fork keep the profile
the session recorded, and its approval when that profile changed.
"""
from __future__ import annotations

import contextlib
import json
from pathlib import Path

from .leases import acquire_file
from .profile_refs import valid_ref
from ..wire.errors import ProtocolError, require_object

META = "aelix/sessionProfile"
VERSION = {"version": 1}


def requested(metadata):
    """The ProfileRef for one session/new, or None when the client named none.

    A value that is present is never ignored, null included: the client expects
    the profile's restrictions.
    """
    metadata = require_object(metadata or {}, "_meta")
    if META not in metadata:
        return None
    value = metadata[META]
    if (not isinstance(value, dict) or set(value) != {"version", "profile"} or type(value["version"]) is not int
            or value["version"] != 1 or not valid_ref(value["profile"])):
        raise ProtocolError(f'{META} must be {{"version": 1, "profile": {{"name", "scope", "revision"}}}}')
    return value["profile"]


def discard_native_file(filename):
    """Remove the file native created for a start that did not open a session.

    Native writes a new session's header while it starts, before any profile
    applies (aelix-ai v0.1.1 cli/entry.py `_build_session`). The file is kept if
    another writer holds it or if it has a message.
    """
    file, lock = Path(filename), Path(filename + ".lock")
    with acquire_file(lock):
        if file.is_file():
            with file.open("rb") as entries:
                if any(json.loads(line).get("type") == "message" for line in entries):
                    return
            file.unlink()
    with contextlib.suppress(OSError):
        lock.unlink()
