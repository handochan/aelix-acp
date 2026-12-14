"""Connection-scoped D16 manual approval over ACP's permission request."""
from __future__ import annotations

from .controls import PERMISSION_MODES
from ..wire.errors import ProtocolError

META_KEY = "aelix/manualApproval"
VERSION = {"version": 1}
LOAD = "load"
LIVE_METHODS = frozenset({"profiles/use", "selections/set"})
MAX_CARD_BYTES = 64 * 1024
# The fixed refusal detail when the card fields cannot describe a change, or
# a card cannot be sent. The D16 cause or reason stays `unanswered`: nothing
# was asked.
UNDISPLAYABLE = "undisplayable-change"
MODE_NAMES = {mode: name for mode, name, _description in PERMISSION_MODES}


class CardTooLarge(ProtocolError):
    """A card frame over MAX_CARD_BYTES. ACP sends nothing, so nothing was shown."""

    def __init__(self):
        super().__init__("Manual approval card exceeds the byte limit")


def permission_consent(mode):
    """Fixed card fields for the session permission mode, which no card changes."""
    ask = mode == "default"
    return {"permissionMode": {"before": mode, "after": mode},
            "writesNeedApproval": {"before": ask, "after": ask}}


def permission_line(mode):
    answer = "yes" if mode == "default" else "no"
    return (f"Permission mode: {MODE_NAMES.get(mode, mode)} (unchanged). "
            f"Writes need approval: {answer} (unchanged).")


def outcome_fields(reason, key):
    """D16 refusal fields for a decision other than allow-once, under `key`."""
    if reason == UNDISPLAYABLE:
        return {key: "unanswered", "detail": UNDISPLAYABLE}
    return {key: reason}


def offered(capabilities):
    offer = (capabilities.get("_meta") or {}).get(META_KEY)
    return isinstance(offer, dict) and offer == VERSION and type(offer["version"]) is int


def live_operation(metadata):
    marker = metadata.get(META_KEY) if isinstance(metadata, dict) else None
    if not isinstance(marker, dict) or marker.keys() != {"operation"}:
        return None
    token = marker["operation"]
    # The relay generates an opaque UUID. The reserved opening token is valid
    # only for session/load.
    if isinstance(token, str) and 0 < len(token) <= 128 and token != LOAD:
        return token
    return None


def available(operation):
    return (operation.session.server.manual_approval_enabled
            and operation.binding is not None and operation.manual_operation is not None)


def decision(response, nonce):
    outcome = response.get("outcome")
    if not isinstance(outcome, dict):
        return "unanswered"
    if outcome == {"outcome": "cancelled"}:
        return "cancelled"
    meta = response.get("_meta")
    if (isinstance(meta, dict) and meta.get(META_KEY) == {"nonce": nonce}
            and outcome.keys() == {"outcome", "optionId"} and outcome["outcome"] == "selected"):
        if outcome["optionId"] == "allow-once":
            return None
        if outcome["optionId"] == "reject-once":
            return "declined"
    return "unanswered"
