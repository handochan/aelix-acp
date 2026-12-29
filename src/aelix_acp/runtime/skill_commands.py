"""The skill command that a user typed, from the text that native made of it.

`commands/run` expands `/skill:<name> <arguments>` to the whole text of the
skill, and that is what native stores as the user's message. Native 0.1.1 has
the writer, `format_skill_invocation` (aelix-ai, harness/skills.py), and no
parser:

    <skill name="{name}" location="{path}">
    References are relative to {directory of the path}.

    {the skill's text}
    </skill>

    {arguments, if there are any}
"""
from __future__ import annotations

import re

_OPENING = re.compile(r'<skill name="(\S+)" location="([^\n]+)">\nReferences are relative to ([^\n]+)\.\n\n')
_CLOSING = "\n</skill>"


def _directory(path):
    """Native's `_dirname`, which splits at both separators."""
    path = path.rstrip("/\\")
    index = max(path.rfind("/"), path.rfind("\\"))
    return path[:index] if index > 0 else "/"


def typed_command(text):
    """What the user typed, or None for a text that is not exactly such an expansion.

    The skill's text and the arguments can hold the closing tag as well. If the
    block can end at more than one place, nothing says where the user's words
    begin, and the text stays as it is.
    """
    opening = _OPENING.match(text)
    if opening is None or opening[3] != _directory(opening[2]):
        return None
    ends = []
    found = text.find(_CLOSING, opening.end())
    while found >= 0:
        end = found + len(_CLOSING)
        if end == len(text) or (text.startswith("\n\n", end) and len(text) > end + 2):
            ends.append(end)
        found = text.find(_CLOSING, end)
    if len(ends) != 1:
        return None
    arguments = text[ends[0] + 2:]
    return f"/skill:{opening[1]} {arguments}" if arguments else f"/skill:{opening[1]}"
