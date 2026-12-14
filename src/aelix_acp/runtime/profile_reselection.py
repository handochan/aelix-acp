"""One standard ACP permission for one recorded-to-candidate profile change."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import secrets
import uuid

from . import manual_approval
from .profile_refs import (CONSENT_GROUPS, DisplayTooLarge, POLICY_FIELDS, TEXT_LENGTHS, consent_integrity,
                           safe_preview, valid_preview, valid_ref)
from ..wire.errors import ProtocolError

APPROVAL_SECONDS = 45
RESTORE_MESSAGE = "Restore the original profile, then reopen this session."


class Stopped(ProtocolError):
    def __init__(self):
        super().__init__("Profile operation cancelled.", -32004)


class Operation:
    """Lifetime of one write on one worker and binding generation."""

    def __init__(self, resources, *, original=None, manual_operation=None):
        self.resources = resources
        self.session = resources.session
        self.worker = self.session.proc
        self.generation = self.session.cancel_generation
        self.binding = resources.binding()
        self.original = original
        self.manual_operation = manual_operation
        self.dispatched = False
        self.no_effect = False
        self.retired = False
        self.permission = None
        self.pre_dispatch = None

    @property
    def uncertain_effect(self):
        return self.dispatched and not self.no_effect

    def require_restore_current(self):
        try:
            self.require_current()
        except Stopped:
            raise load_error("outcome-unknown" if self.uncertain_effect else "cancelled", self.original) from None

    def retire(self):
        self.retired = True
        if self.permission is not None:
            self.permission.cancel()
        if not self.dispatched and self.pre_dispatch is not None and not self.pre_dispatch.expired():
            self.pre_dispatch.reschedule(asyncio.get_running_loop().time())

    @asynccontextmanager
    async def cancel_on_retirement(self):
        # Cover every pre-dispatch await with one cancellation scope. Native
        # dispatch commits the operation to the usual reply/outcome handling.
        deadline = asyncio.timeout(None)
        self.pre_dispatch = deadline
        try:
            async with deadline:
                yield
        except TimeoutError:
            if deadline.expired() and self.retired:
                raise Stopped() from None
            raise
        finally:
            self.pre_dispatch = None

    def require_admission(self, *, allow_cancelled=False):
        s = self.session
        if (self.retired or (s.cancelled and not allow_cancelled) or s.cancel_generation != self.generation
                or s.server.closing or s.server.input_closed or self.resources.binding() != self.binding
                or (self.binding is not None and self.binding == self.resources.retired_binding)):
            raise Stopped()

    def require_current(self, *, allow_cancelled=False):
        self.require_admission(allow_cancelled=allow_cancelled)
        s = self.session
        if (self.worker is None or self.worker.returncode is not None
                or s.proc is not self.worker or s.rpc_closed or s.ending):
            raise Stopped()

    def before_write(self, *, allow_cancelled=False):
        self.require_current(allow_cancelled=allow_cancelled)
        self.dispatched = True
        if self.resources.profile_operation is self:
            self.resources.invalidate_pages()


def recovery(original):
    return {"action": "restore-original-and-reopen", "original": original}


def load_error(reason, original):
    message = ("A revision-bound profile cannot be applied by this runtime."
               if reason == "guard-unavailable" else RESTORE_MESSAGE)
    return ProtocolError(message, -32004, {
        "kind": "profile_reselection_required", **manual_approval.outcome_fields(reason, "reason"),
        "recovery": recovery(original),
    })


def recorded_profile(preferences):
    if "agentRef" not in preferences and "agentPreview" not in preferences:
        return None
    ref, preview = preferences.get("agentRef"), preferences.get("agentPreview")
    if not valid_ref(ref) or ref["name"] != preferences.get("agent"):
        raise load_error("invalid-record", None)
    if not valid_preview(preview, ref):
        raise load_error("invalid-record", ref)
    try:
        return safe_preview(preview, stored=True)
    except DisplayTooLarge:
        raise load_error("invalid-record", ref) from None


def differences(before_ref, after_ref, before=None, after=None):
    changes = []

    def add(field, old, new):
        if old != new:
            changes.append({"field": field, "before": old, "after": new})

    if before and after:
        add("source", before["source"], after["source"])
    elif before_ref["scope"] != after_ref["scope"]:
        add("source", before_ref["scope"], after_ref["scope"])
    add("revision", before_ref["revision"], after_ref["revision"])
    if before and after:
        for field in ("tools", "approvalMode", "provider", "model", "promptMode", "promptPreview",
                      "promptTruncated", "skills", "description"):
            add(field, before[field], after[field])
        for field in POLICY_FIELDS:
            add(field, before["policy"][field], after["policy"][field])
        if before.get("omittedPromptDigest") and after.get("omittedPromptDigest"):
            if before["omittedPromptDigest"] != after["omittedPromptDigest"]:
                add("omittedPrompt", "omitted", "changed")
    return changes


def changed(recorded, candidate, original, before=None, after=None):
    return {"accepted": False, "reason": "profile-changed", "recorded": recorded,
            "candidate": candidate,
            "differences": differences(recorded, candidate, before, after) if candidate else [],
            "recovery": recovery(original)}


def consent(before, after, old, new, mode):
    """The card's fixed, enumerated consent fields. None of them carries profile text."""
    summary: dict[str, object] = {
        **manual_approval.permission_consent(mode),
        "approvalMode": {"before": before["approvalMode"], "after": after["approvalMode"]},
        "scope": {"before": before["ref"]["scope"], "after": after["ref"]["scope"]},
        **{group: "changed" if old[group] != new[group] else "unchanged" for group in CONSENT_GROUPS},
        "characters": {text: {"before": old[text + "Length"], "after": new[text + "Length"]}
                       for text in TEXT_LENGTHS},
    }
    return summary


def transition(label, before, after):
    return f"{label}: {before} (unchanged)." if before == after else f"{label}: {before} → {after}."


def card_lines(before, after, old, new, mode):
    """The card description: lines that ACP writes, with no text taken from either profile."""
    original, candidate = before["ref"], after["ref"]
    changed = [group for group in CONSENT_GROUPS if old[group] != new[group]]
    unchanged = [group for group in CONSENT_GROUPS if old[group] == new[group]]
    lines = [
        # D16 validates the name; native allows only lowercase ASCII, digits and hyphens.
        f"Profile: {json.dumps(original['name'])}",
        f"Revision: {original['revision']} → {candidate['revision']}",
        transition("Scope", original["scope"], candidate["scope"]),
        manual_approval.permission_line(mode),
        transition("Delegation approval mode", before["approvalMode"], after["approvalMode"]),
        f"Changed: {', '.join(changed) or 'none'}. Unchanged: {', '.join(unchanged) or 'none'}.",
    ]
    for text in TEXT_LENGTHS:
        if text in changed:
            lines.append(f"{text.capitalize()}: {old[text + 'Length']} → {new[text + 'Length']} characters.")
    if not changed and before["approvalMode"] == after["approvalMode"]:
        lines.append("Only the file changed. Its profile fields and text are the same.")
    lines.append("Use this version of the profile?")
    return lines


def card_mode(operation):
    # During an opening load the saved mode is applied after the profile.
    session = operation.session
    if operation.manual_operation == manual_approval.LOAD:
        return session.launch_mode
    return session.controls.permission_mode


async def approve(operation, before, after):
    session = operation.session
    try:
        operation.require_current()
    except Stopped:
        return "cancelled"
    if not manual_approval.available(operation):
        return "unanswered"
    old, new = consent_integrity(before), consent_integrity(after)
    if old is None or new is None:
        # A native field that ACP does not project, or a record without
        # digests whose values were redacted or truncated.
        return manual_approval.UNDISPLAYABLE
    mode = card_mode(operation)
    params = {
        "sessionId": session.id,
        "toolCall": {"toolCallId": "profile-change-" + uuid.uuid4().hex,
                     "title": "Use the changed profile?", "kind": "read", "status": "pending",
                     "rawInput": {"description": "\n".join(card_lines(before, after, old, new, mode)),
                                  "recorded": before["ref"], "candidate": after["ref"],
                                  "consent": consent(before, after, old, new, mode)}},
        "options": [
            {"optionId": "allow-once", "name": "Use this profile once", "kind": "allow_once"},
            {"optionId": "reject-once", "name": "Restore the original profile", "kind": "reject_once"},
        ],
    }
    return await request_approval(operation, "profile-reselection", params)


async def request_approval(operation, purpose, params, *, before_send=None):
    before_send = before_send or operation.require_current
    session = operation.session
    nonce = secrets.token_hex(32)
    params["_meta"] = {manual_approval.META_KEY: {
        "bindingId": operation.binding, "operation": operation.manual_operation,
        "purpose": purpose, "nonce": nonce,
    }}
    task = asyncio.create_task(session.server.client_request(
        "session/request_permission", params, withdraw=True, timeout=APPROVAL_SECONDS,
        max_response_bytes=4096, before_send=before_send, manual=True,
    ))
    operation.permission = task
    session.permissions.add(task)
    try:
        response = await task
        before_send()
    except asyncio.CancelledError:
        if asyncio.current_task().cancelling():
            raise
        return "cancelled"
    except Stopped:
        return "cancelled"
    except manual_approval.CardTooLarge:
        return manual_approval.UNDISPLAYABLE
    except (TimeoutError, ProtocolError, OSError):
        return "unanswered"
    finally:
        operation.permission = None
        session.permissions.discard(task)
    return manual_approval.decision(response, nonce)
