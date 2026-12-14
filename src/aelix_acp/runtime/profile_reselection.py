"""One standard ACP permission for one recorded-to-candidate profile change."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import secrets
import uuid

from . import manual_approval
from .profile_refs import DisplayTooLarge, POLICY_FIELDS, safe_preview, shown_text, valid_preview, valid_ref
from ..wire.errors import ProtocolError

APPROVAL_SECONDS = 45
RESTORE_MESSAGE = "Restore the original profile, then reopen this session."
# The card's fixed consent fields: each group reports changed or unchanged.
# Free text is compared through raw-text digests, never through its display.
CONSENT_GROUPS = {
    "tools": ("tools", "builtinTools", "excludeTools"),
    "skills": ("skills", "inheritSkills"),
    "extensions": ("extensions", "inheritExtensions"),
    "delegation": ("role", "agents", "outputCap", "timeoutMs"),
    "model": ("provider", "model", "thinking"),
    "prompt": ("promptMode", "contextFiles"),
    "description": (),
}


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


def field_value(preview, field):
    return preview["policy"][field] if field in POLICY_FIELDS else preview[field]


def displayable(before, after):
    """Whether every changed free-text field appears on the card as its raw text."""
    (old_prompt, old_exact), (new_prompt, new_exact) = before["prompt"], after["prompt"]
    # A change past the displayed head of the prompt is never shown.
    if old_prompt != new_prompt and not (old_exact and new_exact and old_prompt[1] == new_prompt[1]):
        return False
    (old_text, old_exact), (new_text, new_exact) = before["description"], after["description"]
    return old_text == new_text or (old_exact and new_exact)


def consent(before, after, shown, mode):
    """The card's fixed, enumerated consent fields. None of them carries free text."""
    summary: dict[str, object] = {
        **manual_approval.permission_consent(mode),
        "approvalMode": {"before": before["approvalMode"], "after": after["approvalMode"]},
    }
    for group, fields in CONSENT_GROUPS.items():
        changed = any(field_value(before, field) != field_value(after, field) for field in fields)
        if group in shown[0]:
            changed = changed or shown[0][group][0] != shown[1][group][0]
        summary[group] = "changed" if changed else "unchanged"
    return summary


def consent_lines(before, after, summary):
    old, new = before["approvalMode"], after["approvalMode"]
    approval = f"{old} (unchanged)" if old == new else f"{old} → {new}"
    changed = [group for group in CONSENT_GROUPS if summary[group] == "changed"]
    unchanged = [group for group in CONSENT_GROUPS if summary[group] == "unchanged"]
    return [f"Delegation approval mode: {approval}.",
            f"Changed: {', '.join(changed) or 'none'}. Unchanged: {', '.join(unchanged) or 'none'}."]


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
    shown = shown_text(before), shown_text(after)
    if (not before.get("safeForConsent", True) or not after.get("safeForConsent", True)
            or None in shown or not displayable(*shown)):
        # Redaction, truncation or a hidden character could hide part of the
        # change. Refuse rather than ask about something the card cannot show.
        return manual_approval.UNDISPLAYABLE
    mode = card_mode(operation)
    original, candidate = before["ref"], after["ref"]
    delta = differences(original, candidate, before, after)
    summary = consent(before, after, shown, mode)
    lines = [
        f"{original['name']}: {before['source']} ({original['revision']})",
        f"Candidate: {after['source']} ({candidate['revision']})",
        manual_approval.permission_line(mode),
        *consent_lines(before, after, summary),
    ]
    for field in delta:
        # A changed omitted prompt was refused above. Line endings can still
        # move its raw cut without changing the text.
        if field["field"] not in {"source", "revision", "omittedPrompt"}:
            lines.append(f"{field['field']}: {json.dumps(field['before'], ensure_ascii=False)} → "
                         f"{json.dumps(field['after'], ensure_ascii=False)}")
    if (before["approvalMode"] == after["approvalMode"]
            and all(summary[group] == "unchanged" for group in CONSENT_GROUPS)):
        lines.append("Only the file changed. Its profile fields and prompt text are the same.")
    lines.append("Use this version of the profile?")
    params = {
        "sessionId": session.id,
        "toolCall": {"toolCallId": "profile-change-" + uuid.uuid4().hex,
                     "title": "Use the changed profile?", "kind": "read", "status": "pending",
                     "rawInput": {"description": "\n".join(lines), "recorded": original,
                                  "candidate": candidate, "differences": delta, "consent": summary}},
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
    except (TimeoutError, ProtocolError, OSError):
        return "unanswered"
    finally:
        operation.permission = None
        session.permissions.discard(task)
    return manual_approval.decision(response, nonce)
