"""One conversation's managed extension overrides over the Studio session relay (ACP #80).

`managed_extensions` owns the launcher snapshot and the stored overrides, and
`Session.apply_extension_override` owns the restart, its verification and its recovery.
This module adds what a client outside the conversation needs around them: the names a
connection with a snapshot is offered, one manual card for each change, and a finite
answer for every way a change can end.
"""
from __future__ import annotations

import json
import uuid

from . import managed_extensions, manual_approval, profile_reselection
from .extensions import run_management_task
from .session_relay import METHOD_PREFIX, require_fields
from .store import load_preferences
from .studio_resources import refusal
from ..wire.errors import BackendError, ProtocolError

LIST = METHOD_PREFIX + managed_extensions.LIST
SET = METHOD_PREFIX + managed_extensions.SET
PURPOSE = "extension-override"
TITLE = "Change this extension for this conversation?"


def advertise(advertised, managed):
    """The handshake's relay advertisement, with the override methods for an adapter that has a snapshot."""
    if advertised is None or managed is None:
        return advertised
    return {**advertised, "requests": [*advertised["requests"], *REQUESTS]}


async def list_overrides(relay, payload, *, response_id):
    # Without the selection lock, which a change holds while its card is open. The
    # relay drops a snapshot that a restart overtook.
    return await relay.list_page(payload, (managed_extensions.LIST, None), "extensions",
                                 lambda: snapshot(relay.session))


async def snapshot(session):
    # A Stop's control frames must not wait behind a fresh native read.
    if session.changing or session.rpc_closed or session._close_task is not None or session.stop_pending():
        return refusal("unreadable")
    try:
        status = await session.server.managed_extensions.status(session)
    except (BackendError, KeyError, TypeError, ValueError):
        return refusal("unreadable")
    # The snapshot's own order is the load order. Pages need a stable one.
    return {**status, "extensions": sorted(status["extensions"], key=lambda row: row["extensionId"])}


async def set_override(relay, payload, *, response_id, manual_operation=None):
    require_fields(payload, {"extensionId", "value", "requestId"})
    extension_id, value = payload["extensionId"], payload["value"]
    if not managed_extensions.valid_id(extension_id) or value not in managed_extensions.VALUES:
        raise ProtocolError("Invalid managed extension override")
    return await relay.resource_write(managed_extensions.SET, {"extensionId": extension_id, "value": value},
                                      payload["requestId"], response_id, manual_operation, change=change)


async def change(session, wanted, operation):
    """Apply one override under the relay's write admission, which holds the session's locks and lease."""
    managed = session.server.managed_extensions
    extension_id, value = wanted["extensionId"], wanted["value"]
    try:
        planned = await managed.plan(session, extension_id, value)
    except ProtocolError as error:
        if (error.data or {}).get("kind") != managed_extensions.UNAVAILABLE:
            raise
        return refusal("extension-unavailable")
    if planned is None:
        return accepted(extension_id, await managed.status(session))
    if session.children.live():
        # The restart would end delegated agents that outlive the turn which started them.
        return refusal("busy", detail="children-running")
    if not await restores_profile(session):
        return refusal("profile-changed")
    cause = await approve(session, planned, operation)
    if cause is not None:
        return refusal("consent-required", **manual_approval.outcome_fields(cause, "cause"))
    if not await restores_profile(session):
        return refusal("profile-changed")  # It changed while the card was open.
    # From here Stop reaches the change as a management task, as it does for the slash command.
    operation.before_write()
    try:
        status = await run_management_task(session, session.apply_extension_override(planned))
    except ProtocolError as error:
        failure = error
    else:
        return accepted(extension_id, status)
    # SQLite holds the override that every later start uses, whatever ended this one.
    saved = managed_extensions.managed_preferences(load_preferences(session.server.db, session.id))
    override, recovered = saved.get(extension_id, "inherit"), running(session)
    if recovered and override == value:
        return accepted(extension_id, await managed.status(session))
    return failed(failure, override, recovered)


def accepted(extension_id, status):
    # Clearing the override of an extension that is not installed leaves no row.
    row = next((row for row in status["extensions"] if row["extensionId"] == extension_id), None)
    return {"accepted": True, "generation": status["generation"], "extension": row}


def failed(error, override, recovered):
    data = error.data or {}
    code, culprit = data.get("reason"), data.get("failedExtensionId")
    if code not in managed_extensions.FAILURES:
        code = "cancelled" if error.code == -32003 else "restart_failed"
    return refusal("apply-failed", code=code, override=override, recovered=recovered,
                   failedExtensionId=culprit if managed_extensions.valid_id(culprit) else None)


def running(session):
    try:
        session.require_live_worker()
    except ProtocolError:
        return False
    return session.server.sessions.get(session.id) is session


async def restores_profile(session):
    """Whether a worker restart can restore the session's profile without asking about it.

    A restart has no card of its own to ask with. A profile that is missing, or whose file
    changed since it was recorded, would fail the change and its recovery alike, and leave
    the conversation closed.
    """
    resources = session.studio_resources
    if resources.recorded is None:
        # `/agents use` and older sessions save the name alone, which selects whatever it finds.
        name = session.controls.capabilities.get("activeAgent")
        return name is None or await resources.inspect(name, revision_bound=False) is not None
    ref = resources.recorded["ref"]
    current = await resources.inspect(ref["name"], revision_bound=resources.guarded())
    return isinstance(current, dict) and current["ref"] == ref


def consent(session, planned):
    """The card's fixed consent fields. The ID is the launcher's, and nothing else is text from a request."""
    entry = session.server.managed_extensions.entry(planned.extension_id)
    before, after = session.extension_overrides, planned.overrides
    return {
        **manual_approval.permission_consent(session.controls.permission_mode),
        "extensionId": planned.extension_id,
        "override": {"before": before.get(planned.extension_id, "inherit"),
                     "after": after.get(planned.extension_id, "inherit")},
        "enabled": {"before": entry is not None and entry.enabled(before),
                    "after": entry is not None and entry.enabled(after)},
        "defaultEnabled": entry.default_enabled if entry is not None else None,
    }


def card_lines(fields, mode):
    """The card description: the consent fields as lines that ACP writes."""
    def enabled(when):
        return "yes" if fields["enabled"][when] else "no"

    default = {True: "on (unchanged)", False: "off (unchanged)", None: "none, not installed"}[fields["defaultEnabled"]]
    return [
        f"Extension: {json.dumps(fields['extensionId'])}",
        profile_reselection.transition("Setting", fields["override"]["before"], fields["override"]["after"]),
        profile_reselection.transition("Enabled", enabled("before"), enabled("after")),
        f"App default: {default}.",
        manual_approval.permission_line(mode),
        # Native gives an RPC client no list of its background commands, so the card cannot name them.
        "This takes effect now: the agent of this conversation restarts, and its background commands stop.",
        "Other conversations keep their setting.",
        TITLE,
    ]


async def approve(session, planned, operation):
    """The refusal cause for `planned`, or None once its own card was allowed."""
    if not manual_approval.available(operation):
        return "unanswered"
    fields = consent(session, planned)
    return await profile_reselection.request_approval(operation, PURPOSE, {
        "sessionId": session.id,
        "toolCall": {"toolCallId": "extension-override-" + uuid.uuid4().hex, "title": TITLE,
                     "kind": "execute", "status": "pending",
                     "rawInput": {"description": "\n".join(card_lines(fields, session.controls.permission_mode)),
                                  "consent": fields}},
        "options": [
            {"optionId": "allow-once", "name": "Change it", "kind": "allow_once"},
            {"optionId": "reject-once", "name": "Keep the current setting", "kind": "reject_once"},
        ],
    })


# This finite table is both the advertisement of a connection with a snapshot and its only dispatch.
REQUESTS = {
    LIST: list_overrides,
    SET: set_override,
}
