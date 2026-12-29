"""Studio S3: one parent's delegated children over the session relay (ACP #66).

The contract is docs/studio-93-s3-contract.md. This module holds the finite S3 table, the
lists a binding is given for its own parent, and the binding's requests. What the worker
published is `child_hub.ChildHub`; the coalesced hints are `child_activity.ChildActivity`.

The handshake offers S3 as an upper bound to a host that takes notifications. An open reply
narrows it to what this live worker's `capabilities.methods` proves. Every request is
checked again when it is served: a method the worker lost is gone at once, and one it
gained waits for the next open.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import uuid

from . import session_relay
from .child_activity import ChildActivity
from .child_hub import MAX_NAME, STATES, UNKNOWN_CHILD, native_methods, sequence, valid_row
from .child_wake import ChildWake
from .leases import acquire as acquire_lease
from .session_relay import (MAX_RELAY_FRAME, METHOD_PREFIX, SCOPE_DENIED, ListPage, fits_resource_reply,
                            request_key, require_fields)
from .studio_resources import refusal
from ..wire.errors import BackendError, ProtocolError, require_object
from ..wire.transport import encode_frame

LIST = METHOD_PREFIX + "children/list"
EVENTS = METHOD_PREFIX + "children/events"
STEER = METHOD_PREFIX + "children/steer"
WRAP_UP = METHOD_PREFIX + "children/wrap-up"
STOP = METHOD_PREFIX + "children/stop"
NOTICES = METHOD_PREFIX + "children/notices"
ACTIVITY = METHOD_PREFIX + "children/activity"
NOTICE = METHOD_PREFIX + "children/notice"

WRITES = frozenset({STEER, WRAP_UP, STOP})
# The writes whose target fence is demonstrated (child_hub.py). A write that is not here is
# neither granted by an open reply nor served.
FENCED = frozenset({STEER, WRAP_UP, STOP})
STEER_MODES = ("steer", "follow_up")
MAX_STEER = 100_000  # Native's bound, in characters.
# Native answers a wrap-up within two inbox rounds of 5 + 30 s, a steer within one and a stop within 10 s.
WRITE_SECONDS = 90
# Why native ran no notice turn. v0.1.1 cannot say busy here: its gate refuses the line first.
NOTICE_REASONS = (None, "nothing", "held", "disposed", "refused", "busy")
NOTICE_COUNTS = ("placed", "placedInTurn", "remaining")

# A page is cut by bytes. This also bounds the rows of one reply.
MAX_PAGE_ROWS = 256
ROW_FIELDS = ("id", "parentToolCallId", "profile", "state", "end", "seq", "lowSeq")
# Every relay error names its class only. Native text and paths stay out of it.
ERROR_MESSAGES = {-32602: "Invalid params", SCOPE_DENIED: "Scope denied",
                  session_relay.OUTCOME_UNKNOWN: "Delivery unknown"}


def scope_denied():
    return ProtocolError(ERROR_MESSAGES[SCOPE_DENIED], SCOPE_DENIED)


def unreadable():
    return ProtocolError("Request refused.", -32603)


def error_fields(code):
    """The safe wire form of a failed child request."""
    if code == -32601:
        return {"code": code, "message": "Unsupported session relay method."}
    if code not in ERROR_MESSAGES:
        return {"code": -32603, "message": "Request refused."}
    return {"code": code, "message": ERROR_MESSAGES[code]}


def advertise(advertised, capabilities):
    """The handshake's relay advertisement with S3, for a host that takes notifications."""
    if advertised is None or capabilities["_meta"][session_relay.META_KEY]["notifications"] is not True:
        return advertised
    running = len(session_relay.REQUESTS)
    requests = advertised["requests"]
    return {**advertised, "requests": [*requests[:running], *REQUESTS, *requests[running:]],
            "notifications": list(NOTIFICATIONS)}


def negotiated(server):
    """Whether this connection's handshake offered S3."""
    advertised = getattr(server, "relay_ad", None)
    return advertised is not None and bool(advertised["notifications"])


def permitted(name, methods):
    """Whether a worker with `methods` serves the S3 name `name`: its own methods and a parent it can list."""
    return "children/list" in methods and NATIVE[name] <= methods and (name not in WRITES or name in FENCED)


def bind_session(session, result, binding_id):
    """The open reply's relay echo: the nonce and, once S3 was offered, this parent's finite lists."""
    if binding_id is None or not negotiated(getattr(session, "server", None)):
        return session_relay.bind_session(session, result, binding_id)
    methods = native_methods(session.controls.capabilities)
    # Queued input and its companions need a worker that reports its queue modes. A receipt
    # lookup serves whatever else was granted. Neither says anything about children.
    running = session_relay.supports_running_input(session.state)
    children = [name for name in REQUESTS if permitted(name, methods)]
    if not running and not children:
        return result
    advertised = session.server.relay_ad
    requests = [name for name in advertised["requests"]
                if (name in children if name in REQUESTS else running or name == session_relay.LOOKUP_METHOD)]
    notifications = [name for name in NOTIFICATIONS if permitted(name, methods)]
    relay = session_relay.attach(session, binding_id)
    relay.children = ChildBinding(relay, requests, notifications)
    result.setdefault("_meta", {})[session_relay.META_KEY] = {
        "bindingId": binding_id, "requests": requests, "notifications": notifications}
    return result


class NotSent(ProtocolError):
    """The fence refused a write in the step that would have written its line."""

    def __init__(self, reason):
        super().__init__(reason, -32000)
        self.reason = reason


# A receipt's outcome. An unknown one names no result: native may have acted.
UNKNOWN = {"status": "unknown"}


def completed(result):
    return {"status": "completed", "result": result}


def not_handed_over(error):
    """The outcome of a request that ended before its line was written: nothing happened, and why."""
    if getattr(error, "code", None) == SCOPE_DENIED:
        return {"status": "completed", "rpcCode": SCOPE_DENIED}
    return completed(refusal(getattr(error, "reason", "session-changing")))


def delivery(answer, verb):
    """What native did with a steer or a wrap-up. Its reason is a sentence, so it stays here."""
    if answer.get("outcome") not in ("queued", "not_sent"):
        return UNKNOWN
    phase = answer.get("phase")
    return completed({"outcome": answer["outcome"], "phase": phase if phase in ("streaming", "idle") else None,
                      "verb": verb, "ended": answer.get("ended") is True, "reason": None})


def stopped(answer):
    """The state native saw when its stop returned, often still running."""
    state = answer.get("state")
    return completed({"state": state}) if isinstance(state, str) and state in STATES else UNKNOWN


def drained(answer):
    """A notice turn as native counted it, with how it stopped. A cancelled one may carry no count."""
    stop = {"stopReason": answer["stopReason"]}
    if "started" not in answer:
        return completed(stop) if stop["stopReason"] == "cancelled" else UNKNOWN
    counts = {name: answer[name] for name in NOTICE_COUNTS if name in answer}
    if (type(answer["started"]) is not bool or answer.get("reason") not in NOTICE_REASONS
            or not all(type(count) is int and count >= 0 for count in counts.values())):
        return UNKNOWN
    return completed({"started": answer["started"], **counts, "reason": answer.get("reason"), **stop})


def intent_digest(name, intent):
    return hashlib.sha256(json.dumps([name, intent], sort_keys=True).encode()).digest()


def short_name(value):
    if not isinstance(value, str) or not value or len(value) > MAX_NAME:
        raise ProtocolError(ERROR_MESSAGES[-32602])
    return value


class ChildBinding:
    """What one open reply granted for one parent, and the state that ends with it."""

    ACTIVITY = ACTIVITY

    def __init__(self, relay, requests, notifications):
        self.relay = relay
        self.session = relay.session
        self.requests = frozenset(requests)
        self.notifications = frozenset(notifications)
        self.announced = False  # The open reply that carries this binding is on stdout.
        self.activity = ChildActivity(self)
        # Native may have announced notices during the open, before there was a binding.
        self.wake = ChildWake(self, waiting=self.session.notice_queued)
        self.sending = set()  # Notifications on their way to stdout.

    # === lifetime ===

    def announce(self):
        """The open reply is queued: what follows it on stdout may name this binding."""
        self.announced = True
        self.session.open_reply.set()
        self.activity.schedule()
        if NOTICE in self.notifications:
            self.wake.arm()
        elif self.session.notice_queued:
            # A worker with jobs but no children keeps the direct notice, held back until now.
            self.soon(self.session.direct_notice({"event": "queued"}))

    def live(self):
        session, server = self.session, self.session.server
        return (self.announced and not server.closing and session.input_relay is self.relay
                and server.sessions.get(session.id) is session
                and session.studio_resources.retired_binding != self.relay.binding_id)

    def changing(self):
        """Whether the worker is being replaced or has ended: nothing is read or written then."""
        session = self.session
        return (bool(session.changing) or session._close_task is not None or session.rpc_closed
                or session.proc is None or session.proc.returncode is not None)

    def child_changed(self, child_id, child):
        if self.sends(ACTIVITY):
            self.activity.changed(self.session.child_hub.epoch, child_id, child)

    def epoch_changed(self):
        """Another hub answers now. A page of the old one names children it does not have."""
        for page in tuple(self.relay.list_pages.values()):
            if page.selector[0] == LIST and page.snapshot_id in self.relay.list_snapshots:
                self.relay.drop_list_snapshot(page.snapshot_id)
        self.wake.epoch_changed()

    def worker_ended(self):
        self.wake.clear()
        self.epoch_changed()

    def replaced(self, epoch):
        """The hub of `epoch` may be gone while the binding stays: ask the client to list again."""
        if epoch is not None and self.sends(ACTIVITY):
            self.activity.void(epoch)
        self.wake.replaced()

    def offers_wake(self):
        return self.live() and not self.changing() and self.sends(NOTICE)

    def wake_armed(self, key):
        self.soon(self.notify(NOTICE, {"event": "queued", "data": {}, "requestId": key}))

    # === authority ===

    def served(self, name):
        """Whether the live worker still proves `name`. It proves nothing while it is being replaced."""
        return permitted(name, native_methods(self.session.controls.capabilities))

    def sends(self, name):
        return name in self.notifications and self.served(name)

    def grant(self, name):
        if name not in self.requests:
            raise scope_denied()

    def admit(self, name):
        """The refusal of a session that is changing, or None. Raises for what this binding may not do."""
        self.grant(name)
        if self.changing():
            return refusal("session-changing")
        if not self.served(name):
            raise scope_denied()
        return None

    # === frames ===

    def notification(self, method, payload):
        return {"jsonrpc": "2.0", "method": method, "params": {
            "sessionId": self.session.id, "bindingId": self.relay.binding_id, "payload": payload}}

    def fits_notification(self, method, payload):
        return len(encode_frame(self.notification(method, payload))) - 1 <= MAX_RELAY_FRAME

    def soon(self, sending):
        def sent(task):
            self.sending.discard(task)
            if not task.cancelled():
                task.exception()  # A client that is gone misses a hint, nothing else.

        task = asyncio.create_task(sending)
        self.sending.add(task)
        task.add_done_callback(sent)

    async def notify(self, method, payload):
        def require_live():
            # stdout may have been full while this binding was retired.
            if not self.live():
                raise ProtocolError("Session relay binding is unavailable.", SCOPE_DENIED)

        try:
            await self.session.server.send(self.notification(method, payload), before_send=require_live)
        except (ProtocolError, OSError):
            pass  # A hint has no receipt. The next snapshot carries what it said.

    async def read(self, method, params):
        """One lock-free native read, or the refusal of a worker that went away under it."""
        try:
            return await self.session.intervene(method, params)
        except BackendError:
            raise
        except ProtocolError:
            if self.changing():
                return refusal("session-changing")
            raise

    # === records ===

    async def list(self, payload, *, response_id):
        first = payload == {}
        if not first:
            payload = require_fields(payload, {"epoch", "page"})
            epoch, token = short_name(payload["epoch"]), short_name(payload["page"])
        if (refused := self.admit(LIST)) is not None:
            return refused
        if first:
            return await self.first_page()
        self.relay.purge_list_snapshots()
        page = self.relay.list_pages.get(token)
        if page is None or page.selector != (LIST, epoch):  # `epoch_changed` drops an older epoch's.
            return refusal("stale-page")
        if page.result is None:
            page.result = self.cut_page(page)
        return page.result

    async def first_page(self):
        try:
            answer = await self.read("children/list", {})
        except BackendError:
            raise unreadable() from None
        if answer.get("accepted") is False:
            return answer
        try:
            snapshot = {"epoch": short_name(answer["epoch"]),
                        "children": [self.row(row, answer["epoch"]) for row in answer["children"]],
                        "childApprovals": self.session.child_approvals,
                        "notice": {"requestId": self.wake.key} if self.wake.key and self.sends(NOTICE) else None}
        except (KeyError, TypeError, ValueError, ProtocolError):
            raise unreadable() from None
        if self.changing() or snapshot["epoch"] != self.session.child_hub.epoch:
            return refusal("session-changing")
        self.relay.purge_list_snapshots()
        return self.cut_page(ListPage(uuid.uuid4().hex, snapshot, (LIST, snapshot["epoch"]), MAX_PAGE_ROWS, 0))

    def row(self, row, epoch):
        """The seven S3 fields of a native row. One word outside the vocabulary voids the snapshot."""
        if not valid_row(row):
            raise ValueError("Invalid child row")
        # Native names the call by the model's id, a long one hashed. The client knows the card by the id ACP sent.
        parent = self.session.children.card_of(row["parentToolCallId"], (epoch, row["id"]))
        return {**{field: row[field] for field in ROW_FIELDS}, "parentToolCallId": parent}

    def cut_page(self, page):
        """The rows from `page.start` that fit one reply, and the token that continues their snapshot."""
        rows = page.snapshot["children"]
        end = min(page.start + min(page.limit, MAX_PAGE_ROWS), len(rows))
        token = uuid.uuid4().hex
        while True:
            following = token if end < len(rows) else None
            result = {**page.snapshot, "children": rows[page.start:end], "nextPage": following}
            if fits_resource_reply(result):
                break
            end -= 1
            if end <= page.start:
                return refusal("result-too-large")
        if following is not None:
            relay = self.relay
            if page.start == 0 and not relay.retain_list_snapshot(page.snapshot_id, page.snapshot, "children"):
                return refusal("result-too-large")
            relay.list_pages[following] = ListPage(page.snapshot_id, page.snapshot, page.selector, page.limit, end)
        return result

    async def events(self, payload, *, response_id):
        payload = require_object(payload)
        require_fields(payload, {"epoch", "childId"} | ({"afterSeq"} & payload.keys()))
        epoch, child_id = short_name(payload["epoch"]), short_name(payload["childId"])
        after = payload.get("afterSeq")
        if "afterSeq" in payload and type(after) is not int:
            raise ProtocolError(ERROR_MESSAGES[-32602])
        if (refused := self.admit(EVENTS)) is not None:
            return refused
        hub = self.session.child_hub
        if epoch != hub.epoch:
            return refusal("stale-epoch")
        child = hub.children.get(child_id)
        if child is None:
            raise scope_denied()
        # No reply can have given out a cursor past the last frame read here.
        if after is not None and (after < 0 or (child.streamed and after > child.seq)):
            return refusal("invalid-cursor")
        try:
            answer = await self.read("children/events", {"id": child_id, **({} if after is None else {"afterSeq": after})})
        except BackendError:
            if epoch != hub.epoch:
                return refusal("stale-epoch")
            child = hub.children.get(child_id)
            if child is None:
                raise scope_denied() from None
            if after is not None and after > child.seq:
                return refusal("invalid-cursor")
            raise unreadable() from None
        if answer.get("accepted") is False:
            return answer
        if answer.get("epoch") != epoch:
            return refusal("stale-epoch")
        try:
            return self.event_page(answer, epoch, child_id, after or 0, response_id)
        except (KeyError, TypeError, ValueError):
            raise unreadable() from None

    @staticmethod
    def event_page(answer, epoch, child_id, after, response_id):
        """The leading whole records of native's answer that fit one reply."""
        following, low, gap = sequence(answer["nextSeq"]), sequence(answer["lowSeq"]), answer["gap"]
        if type(gap) is not bool:
            raise ValueError("Invalid gap")
        previous = low - 1 if gap else after
        for record in answer["events"]:
            data = record["data"]
            if (data["epoch"], data["id"]) != (epoch, child_id) or not previous < sequence(data["seq"]) < following:
                raise ValueError("Invalid child event")
            previous = data["seq"]

        def reply(events):
            last = events[-1]["data"]["seq"] if events else following - 1
            return {"epoch": epoch, "events": events, "nextSeq": following, "lowSeq": low, "gap": gap,
                    "hasMore": last < following - 1}

        def line(result):
            return len(encode_frame({"jsonrpc": "2.0", "id": response_id, "result": result})) - 1

        # Encoded records and their separators add up exactly. Only `false` is longer than `true`.
        size, count = line({**reply([]), "hasMore": True}), 0
        for index, record in enumerate(answer["events"][:MAX_PAGE_ROWS]):
            size += len(encode_frame(record)) - 1 + (2 if index else 0)
            if size + (record["data"]["seq"] == following - 1) > MAX_RELAY_FRAME:
                break
            count += 1
        if answer["events"] and not count:
            return refusal("result-too-large")
        return reply(answer["events"][:count])

    # === control ===

    async def steer(self, payload, *, response_id):
        payload = require_object(payload)
        require_fields(payload, {"epoch", "childId", "text", "requestId"} | ({"mode"} & payload.keys()))
        text, mode = payload["text"], payload.get("mode", "steer")
        # Native refuses the same texts, but only after the hand-over, where a refusal is unknown.
        if (not isinstance(text, str) or not text.strip() or "\0" in text or len(text) > MAX_STEER
                or mode not in STEER_MODES):
            raise ProtocolError(ERROR_MESSAGES[-32602])
        return await self.write(STEER, "children/steer", payload, {"text": text, "mode": mode},
                                {"text": text, **({"mode": mode} if "mode" in payload else {})},
                                lambda answer: delivery(answer, mode))

    async def wrap_up(self, payload, *, response_id):
        require_fields(payload, {"epoch", "childId", "requestId"})
        return await self.write(WRAP_UP, "children/wrap_up", payload, {}, {},
                                lambda answer: delivery(answer, "wrap_up"))

    async def stop(self, payload, *, response_id):
        require_fields(payload, {"epoch", "childId", "requestId"})
        return await self.write(STOP, "children/stop", payload, {}, {}, stopped)

    async def write(self, name, method, payload, intent, params, project):
        """One write of a client's intent: recorded first, and handed to native at most once.

        A repeated intent gets its receipt before anything else is looked at, so a lost
        reply is read again without a second effect, also after the child ended or
        native's epoch changed. The target is checked where the line is written.
        """
        epoch, child_id = short_name(payload["epoch"]), short_name(payload["childId"])
        key = request_key(payload["requestId"])
        fingerprint = intent_digest(name, {"epoch": epoch, "childId": child_id, **intent})
        receipt = self.relay.recorded(key, fingerprint)
        if receipt is not None:
            return session_relay.resource_write_result(await asyncio.shield(receipt.outcome))
        self.grant(name)
        receipt, _ = self.relay.reserve(key, fingerprint)
        if receipt is None:
            return refusal("dedup-capacity")
        handed_over = False

        def fence():
            nonlocal handed_over
            if not self.live() or not self.served(name):
                raise scope_denied()
            reason = self.session.child_hub.refusal(epoch, child_id)
            if reason == UNKNOWN_CHILD:
                raise scope_denied()
            if reason is not None:
                raise NotSent(reason)
            handed_over = True

        outcome = UNKNOWN
        try:
            answer = await self.session.intervene(method, {"id": child_id, **params}, before_write=fence,
                                                  timeout=WRITE_SECONDS)
            if isinstance(answer, dict):
                outcome = project(answer)
        except Exception as error:
            # Past the hand-over native may have acted, whatever the error says, a broken pipe too.
            if not handed_over:
                outcome = not_handed_over(error)
        finally:
            receipt.outcome.set_result(outcome)
        return session_relay.resource_write_result(outcome)

    # === the parent's wake ===

    async def notices(self, payload, *, response_id):
        """Run the notice turn one wake key buys, under the lock of every other turn and mutation.

        Busy is ACP's own word, from before admission: something it drives holds that
        lock. It leaves no receipt and the key stays armed. Once the line is written the
        key is spent, and a native refusal that says why only in words is unknown.
        """
        require_fields(payload, {"requestId"})
        key = request_key(payload["requestId"])
        fingerprint = intent_digest(NOTICES, {})
        receipt = self.relay.recorded(key, fingerprint)
        current = self.wake.round
        if current is not None and request_key(current.key) != key:
            current = None
        if receipt is not None:
            if current is not None:
                current.callers.add(asyncio.current_task())
            return session_relay.resource_write_result(await asyncio.shield(receipt.outcome))
        if (refused := self.admit(NOTICES)) is not None:
            return refused
        if current is None:
            return refusal("stale-wake")
        session = self.session
        if session.mutation_lock.locked():
            return refusal("busy")
        if session.child_hub.replacing or session.studio_resources.uncertain:
            return refusal("session-changing")
        try:
            lease = acquire_lease(session.server.args.state_dir, session.id, purpose="activity")
        except ProtocolError as error:
            if error.code == -32000:
                return refusal("busy")  # Another request holds the session, a fork of it for example.
            raise
        with lease:
            receipt, _ = self.relay.reserve(key, fingerprint)
            if receipt is None:
                return refusal("dedup-capacity")
            async with session.mutation_lock:
                return await self.drain(current, receipt, response_id)

    async def drain(self, current, receipt, response_id):
        def hand_over():
            if not self.live() or not self.served(NOTICES):
                raise scope_denied()
            if self.wake.round is not current:
                raise NotSent("stale-wake")
            current.sent = True

        current.callers.add(asyncio.current_task())
        outcome = UNKNOWN
        try:
            outcome = drained(await self.session.notice_turn(origin=response_id, before_write=hand_over))
        except Exception as error:
            if not current.sent:
                outcome = not_handed_over(error)
        finally:
            receipt.outcome.set_result(outcome)
            result = outcome.get("result", {})
            # Only a turn that ran to its end leaves the next round something to do. One
            # that never reached native left everything waiting.
            self.wake.finish(current, rearm=not current.sent or (
                result.get("started") is True and result["stopReason"] == "end_turn" and result.get("remaining", 0) > 0))
        return session_relay.resource_write_result(outcome)


# This finite table is both the S3 advertisement and its only dispatch.
REQUESTS = {
    LIST: ChildBinding.list,
    EVENTS: ChildBinding.events,
    STEER: ChildBinding.steer,
    WRAP_UP: ChildBinding.wrap_up,
    STOP: ChildBinding.stop,
    NOTICES: ChildBinding.notices,
}
NOTIFICATIONS = (ACTIVITY, NOTICE)
# The native methods each name needs, besides a parent that can be listed.
NATIVE = {
    LIST: {"children/list"},
    EVENTS: {"children/events"},
    STEER: {"children/steer"},
    WRAP_UP: {"children/wrap_up"},
    STOP: {"children/stop"},
    NOTICES: {"children/notices"},
    ACTIVITY: {"children/events"},
    NOTICE: {"children/notices"},
}
