"""Tool call ids that name one call only, over all sessions of a client.

A model's id is unique in one answer, and not always beyond it. Some models and
gateways count their calls: `functions.bash:0` from 0 in every session, `bash_1`
from 1 in every native process, `call_0` in every answer. A client that keeps
calls by their id then takes a later call for an earlier one. Such an id is
replaced on its way out, by one made from the place where native stored the call:
the live call and its history row get the same one, a fork's row another.

Native keeps the model's own id. It goes back to the model, and some models
cannot continue a history whose ids have another form.
"""
from __future__ import annotations

import json
import re
import uuid

PREFIX = "aelix-call-"
# A UUID, or the form of Amazon Bedrock, whose random part can hold separators.
_KNOWN = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\btooluse_[A-Za-z0-9_-]{22}")
_RUN = re.compile(r"[A-Za-z0-9]{16,}")
_WORD_OR_NUMBER = re.compile(r"(?:[A-Z]?[a-z]*|[A-Z]*)[0-9]*")


def unique(call_id, name):
    """Whether the id alone tells this call from every other one.

    It does when it has a known random form or, beside the tool's name, a run of
    16 or more letters and digits that is not a word, a number or a word with a
    number behind it. A shorter random part counts as repeating: replacing it is
    harmless.
    """
    if call_id.startswith(PREFIX) or _KNOWN.search(call_id):
        return True
    if name:
        # A counter can stand right behind the name.
        call_id = re.sub(rf"(?<![A-Za-z0-9]){re.escape(name)}(?![A-Za-z])", " ", call_id)
    return any(not _WORD_OR_NUMBER.fullmatch(run) for run in _RUN.findall(call_id))


def wire_id(call_id, name, origin):
    """The id of a call outside native: the model's own, if it is unique.

    `origin` is the call's (native session, entry, occurrence of this id in the
    entry), or None for a call native did not store.
    """
    if not isinstance(call_id, str) or unique(call_id, name):
        return call_id
    if origin is None:
        return PREFIX + uuid.uuid4().hex
    return PREFIX + uuid.uuid5(uuid.NAMESPACE_OID, json.dumps([*origin, call_id])).hex
