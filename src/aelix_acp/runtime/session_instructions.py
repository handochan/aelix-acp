"""Client instructions for the model, kept out of the user's messages (Studio #182).

A host has context of its own: an assistant's rules, the skills it offers. Put in
front of the first prompt, that text becomes the user's words: native stores it,
titles the session with it and replays it. Native also takes it as an appended
system prompt, which it applies again to every prompt it rebuilds (a profile, a
reload, a fork) and never writes to the session file.
"""
from __future__ import annotations

from contextlib import suppress
import os
from pathlib import Path

from ..wire.errors import ProtocolError, require_object

META = "aelix/sessionInstructions"
VERSION = {"version": 1}
# Native exits at startup on a larger --append-system-prompt-file (aelix-ai
# v0.1.1 cli/entry.py _read_prompt_file).
MAX_BYTES = 1024 * 1024
_FILE = "instructions.md"


def requested(metadata):
    """The prompt file for one session/new, session/load or session/fork, or None."""
    value = require_object(metadata or {}, "_meta").get(META)
    if value is None:
        return None
    if (not isinstance(value, dict) or set(value) != {"version", "text"} or type(value["version"]) is not int
            or value["version"] != 1 or not isinstance(value["text"], str)):
        raise ProtocolError(f'{META} must be {{"version": 1, "text": string}}')
    text = value["text"]
    if not text.strip():
        return None
    if text.startswith("---"):
        # Native reads a file that opens with YAML as an agent profile and
        # drops that block (_strip_prompt_frontmatter).
        text = "\n" + text
    try:
        content = text.encode("utf-8")
    except UnicodeEncodeError:
        raise ProtocolError(f"{META} text must be valid Unicode") from None
    if len(content) > MAX_BYTES:
        raise ProtocolError(f"{META} text exceeds {MAX_BYTES} bytes")
    return content


def arguments(content, directory):
    """Native arguments for `content`, written to the worker's private directory."""
    if content is None:
        return []
    path = Path(directory) / _FILE
    path.write_bytes(content)
    os.chmod(path, 0o600)
    return ["--append-system-prompt-file", str(path)]


def discard(directory):
    """Delete the file once native has read it, which it does before it answers requests.

    A killed adapter does not clean up its temporary directories, and this text
    is the user's.
    """
    with suppress(OSError):
        (Path(directory) / _FILE).unlink(missing_ok=True)
