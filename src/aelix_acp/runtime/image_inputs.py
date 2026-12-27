"""What became of each image submission sent during a run (Studio #105).

Native v0.1.1 answers a queue write, but it reports neither which input a stored
message came from nor an input lost with its worker. It does keep an image block's
`source` string, so the submitting request travels there (`image_policy`). A stored
user message then names its request, and native's own history settles what a lost
reply or a lost worker left open. Nothing here ever writes to a native queue.

Records hold counts, sizes and states. They never hold pixels, text or paths.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, field
import json
import re
import time
import uuid

from . import native_history, transcript
from .store import write_store
from .. import image_policy
from ..stdio import write_diagnostic
from ..wire.errors import ProtocolError

MARKER, END_MARKER = "[[AELIX_RUNNING_IMAGES]]", "[[/AELIX_RUNNING_IMAGES]]"
MAX_RECORDS = 64
MAX_CONSUMED = 16
WRITE_FAILED = "image_input_write_failed"
INVALID_RECORD = "image_input_record_invalid"
# A worker outlives its adapter by a few stored messages at most.
TAIL_MESSAGES = 64
# Base64 and the envelope stay inside the relay's 256 KiB frame.
READ_BYTES = 180_000
READ_SECONDS = 20
OPENED_SECONDS = 30
COLUMNS = "request_id,mode,turn_id,image_count,created,state,reason,caption,images,dismissed"
REQUEST = re.compile(r"[0-9a-f]{32}")
# A later fact replaces an earlier one, never the reverse: a late queue reply
# cannot undo a consumption or a withdrawal that native already reported.
RANK = {"preparing": 0, "sent": 1, "refused": 2, "unknown": 2, "queued": 3, "consumed": 4, "withdrawn": 5, "undelivered": 5}
OPEN = ("sent", "queued", "unknown")


@dataclass
class Record:
    request: str
    mode: str
    turn: str
    count: int
    created: int = field(default_factory=lambda: time.time_ns() // 1_000_000)
    state: str = "preparing"
    reason: str | None = None
    caption: bool | None = None
    images: list = field(default_factory=list)
    dismissed: bool = False
    # The worker holding the queue entry. A record read back has none left.
    worker: str | None = None

    @classmethod
    def stored(cls, row):
        """The record of an earlier process. A damaged row raises ValueError or TypeError."""
        request, mode, turn, count, created, state, reason, caption, images, dismissed = row
        images = json.loads(images)
        if (not REQUEST.fullmatch(request) or mode not in ("steer", "follow_up") or state not in RANK
                or type(turn) is not str or type(count) is not int or type(created) is not int
                or type(reason) not in (str, type(None)) or type(images) is not list
                or not all(type(image) is dict for image in images)):
            raise ValueError
        return cls(request, mode, turn, count, created, state, reason, None if caption is None else bool(caption),
                   images, bool(dismissed))

    def row(self, session_id):
        return (session_id, self.request, self.mode, self.turn, self.count, self.created, self.state, self.reason,
                self.caption, json.dumps(self.images), self.dismissed)

    def public(self):
        value = {"requestId": str(uuid.UUID(self.request)), "mode": "follow-up" if self.mode == "follow_up" else "steer",
                 "turnId": self.turn, "status": "pending" if self.state in ("preparing", "sent") else self.state}
        if self.state == "consumed":
            return value  # The conversation shows it now.
        return {**value, "count": self.count, "images": self.images,
                **({} if self.reason is None else {"reason": self.reason}),
                **({} if self.caption is None else {"captionAdded": self.caption})}

    def outcome(self):
        """The receipt a repeated request ID gets on a later binding, instead of a second write.

        It follows what became of the input: one that Stop or a lost worker took away is not accepted.
        """
        if self.state in ("queued", "consumed"):
            return {"status": "completed", "result": {
                "accepted": True, "delivery": "native-queue", "turnId": self.turn, "inputKind": "pixels",
                "captionAdded": self.caption}}
        reason = {"refused": self.reason, "withdrawn": "cancelled", "undelivered": "stale-turn"}.get(self.state)
        if reason is None:
            return {"status": "unknown"}
        return {"status": "completed", "result": {"accepted": False, "reason": reason}}


@dataclass
class RunningImages:
    """The queued images of one native user message, in block order."""

    request: str
    caption: bool
    blocks: list  # (block, MIME type, base64 pixels)

    def hides(self, block):
        """Its images show as a marker, and text that ACP wrote is not the user's."""
        return any(block is image for image, _, _ in self.blocks) or (
            self.caption and block.get("type") == "text" and block.get("text") == image_policy.CAPTION)

    def marker(self, position):
        """Studio's display block. The entry locates the pixels in native history."""
        images = []
        for _, mime, encoded in self.blocks:
            head = base64.b64decode(encoded[:image_policy.MAX_HEADER // 3 * 4])
            width, height = image_policy.image_size(head)
            images.append({"mimeType": mime, "width": width, "height": height,
                           "bytes": len(encoded) // 4 * 3 - encoded[-2:].count("=")})
        value = {"v": 1, "requestId": str(uuid.UUID(self.request)), "captionAdded": self.caption,
                 "entryId": position.get("entryId"), "sequence": position.get("sequence"), "images": images}
        return "\n".join((MARKER, json.dumps(value, separators=(",", ":")), END_MARKER))


def running_images(message):
    """The images a native user message received through a running-input request, or None."""
    content = message.get("content") if message.get("role") == "user" else None
    found, blocks = None, []
    for block in content if isinstance(content, list) else ():
        if not isinstance(block, dict) or block.get("type") != "image":
            continue
        source, data = block.get("source") or "", block.get("data")
        if not isinstance(source, str) or not isinstance(data, str):
            continue
        tag, data = image_policy.split_running_image(source, data)
        origin = image_policy.RUNNING_IMAGE_TAG.fullmatch(tag) if tag else None
        if origin is None or origin["request"] is None or (found is not None and origin[0] != found[0]):
            continue
        found = origin
        blocks.append((block, block.get("mime_type") or block.get("mimeType"), data))
    return RunningImages(found["request"], found["caption"] == "1", blocks) if found is not None else None


def visible(message, position):
    """A running-image message as Studio displays it: the blocks it keeps and the images' marker, or None."""
    images = running_images(message)
    if images is None:
        return None
    try:
        marker = images.marker(position)
    except (image_policy.ImageRejected, ValueError):
        return None  # A changed or damaged image keeps the ordinary placeholder.
    return [block for block in message["content"] if not (isinstance(block, dict) and images.hides(block))], marker


def save(db, rows, removed):
    db.executemany(f"INSERT OR REPLACE INTO image_inputs(session_id,{COLUMNS}) VALUES(?,?,?,?,?,?,?,?,?,?,?)", rows)
    db.executemany("DELETE FROM image_inputs WHERE session_id=? AND request_id=?", removed)


class ImageInputs:
    """One session's submissions across bindings, workers and adapter processes."""

    def __init__(self, session):
        self.session = session
        self.records: dict[str, Record] = {}
        self.dirty: dict[str, Record] = {}
        self.removed = []
        self.writer = None
        self.reading = asyncio.Lock()
        self.opened = None  # The last stored message read for display, with its timer.

    @property
    def directory(self):
        return self.session.server.args.state_dir

    def load(self):
        """Read what earlier processes recorded. The caller holds the session lease."""
        if self.records:
            return
        for row in self.session.server.db.execute(
                f"SELECT {COLUMNS} FROM image_inputs WHERE session_id=? ORDER BY created,request_id", (self.session.id,)):
            try:
                record = Record.stored(row)
            except (ValueError, TypeError):
                # A lost notice must not keep the conversation from opening.
                write_diagnostic(INVALID_RECORD)
            else:
                self.records[record.request] = record

    def begin(self, request, mode, turn, count):
        """Follow one reserved write. None when 64 submissions are still open."""
        if len(self.records) >= MAX_RECORDS:
            settled = next((record for record in self.records.values()
                            if record.state not in ("preparing", *OPEN)), None)
            if settled is None:
                return None
            del self.records[settled.request]
            self.dirty.pop(settled.request, None)
            self.removed.append((self.session.id, settled.request))
        record = self.records[request] = Record(request, mode, turn, count, worker=self.session.image_generation)
        return record

    async def sending(self, record, images, caption):
        """Store the write before native can see it. A process lost after this leaves it to native's history."""
        record.images, record.caption, record.state = images, caption, "sent"
        await write_store(self.directory, save, [record.row(self.session.id)], [], diagnostic=WRITE_FAILED)

    def replied(self, record, outcome):
        """Take over the outcome of the request's relay receipt."""
        result = outcome.get("result")
        if result is None:
            self.move(record, "unknown")
        elif result["accepted"]:
            self.move(record, "queued")
        else:
            record.reason = result["reason"]
            self.move(record, "refused")

    def move(self, record, state):
        if record.state == "refused" or RANK[state] <= RANK[record.state]:
            return False
        record.state = state
        record.dismissed = False  # A changed outcome is news again.
        self.changed(record)
        return True

    def changed(self, record):
        self.dirty[record.request] = record
        if self.writer is None:
            self.writer = asyncio.create_task(self.drain())

    async def drain(self):
        try:
            while self.dirty or self.removed:
                rows = [record.row(self.session.id) for record in self.dirty.values()]
                removed, self.removed = self.removed, []
                self.dirty.clear()
                try:
                    await write_store(self.directory, save, rows, removed, diagnostic=WRITE_FAILED)
                except Exception:
                    write_diagnostic(WRITE_FAILED)
        finally:
            self.writer = None

    async def flush(self):
        while (writer := self.writer) is not None:
            await asyncio.shield(writer)

    def consumed(self, message):
        """Native put this message into the conversation."""
        images = running_images(message)
        if images is not None and (record := self.records.get(images.request)) is not None:
            self.move(record, "consumed")

    def withdrawn(self, event):
        """Stop took these inputs back: the queued ones, and those the model had not answered."""
        requests = event.get("runningImages")
        if requests is None:
            found = (running_images(message) for message in event.get("messages") or () if isinstance(message, dict))
            requests = [images.request for images in found if images is not None]
        for request in requests:
            if (record := self.records.get(request)) is not None:
                self.move(record, "withdrawn")

    def waiting(self):
        """Inputs that this worker accepted, or may have accepted, and that nothing has settled."""
        return [record for record in self.records.values()
                if record.state in ("queued", "unknown") and record.worker == self.session.image_generation]

    async def settle(self, waiting, *, stopped):
        """Native is idle and its queue is empty, so these earlier inputs are stored or lost.

        v0.1.1 reports nothing for an input it had taken from its queue, but not yet
        stored, when Stop ended the turn. In a notice turn it can also store one
        without a message_end. Only its transcript tells the two apart.
        """
        if any(record.state in ("queued", "unknown") for record in waiting):
            stored = await self.stored_requests()
            for record in waiting if stored is not None else ():
                if record.state in ("queued", "unknown"):  # An event may have settled it meanwhile.
                    self.move(record, "consumed" if record.request in stored
                              else "withdrawn" if stopped else "undelivered")

    async def recover(self):
        """A queue ends with its worker. What an earlier one left open is in native's history or was never read."""
        left = [record for record in self.records.values()
                if record.state in OPEN and record.worker != self.session.image_generation]
        if not left:
            return
        stored = await self.stored_requests()
        for record in left:
            if stored is not None:
                self.move(record, "consumed" if record.request in stored else "undelivered")
            elif record.state != "unknown":
                record.state = "unknown"  # Still undecided. The next worker asks again.
                self.changed(record)

    async def stored_requests(self):
        """The requests of the latest stored messages, or None while native's transcript cannot be read."""
        try:
            page = await self.page({"limit": 1})
            first = max(1, page["totalMessages"] - TAIL_MESSAGES + 1)
            return {images.request async for _, message in self.messages({"firstSequence": first, "limit": 100})
                    if (images := running_images(message)) is not None}
        except (ProtocolError, OSError, TimeoutError, ValueError, TypeError, KeyError):
            return None

    async def past_end(self, sequence):
        """Whether native refused a position because its history ends before it."""
        try:
            return (await self.page({"limit": 1}))["totalMessages"] < sequence
        except (ProtocolError, OSError, TimeoutError, KeyError, TypeError):
            return False

    async def page(self, params):
        if not self.session.native_transcript():
            raise ProtocolError("Native transcript is unavailable", -32004)
        return await self.session.rpc("aelix_control", method=transcript.METHOD, params=params, _timeout=READ_SECONDS)

    async def messages(self, params, *, limit=None):
        """Stored messages from one position on, or only the first `limit` of them."""
        fragment, count = bytearray(), 0
        while limit is None or count < limit:
            page = await self.page(params)
            for entry in page["entries"]:
                message = entry.get("message")
                if "messagePart" in entry:
                    total, part = transcript._decode_part(entry["messagePart"], len(fragment))
                    fragment.extend(part)
                    if len(fragment) < total:
                        continue
                    message = json.loads(fragment)
                    fragment.clear()
                count += 1
                if isinstance(message, dict):
                    yield transcript.position(entry), message
            if page["nextCursor"] is None:
                return
            params = {"cursor": page["nextCursor"], "limit": params["limit"]}

    def listed(self):
        """Every submission the user has not dismissed, oldest first, and the latest ones now in the conversation."""
        shown = [record for record in self.records.values() if record.state == "consumed"][-MAX_CONSUMED:]
        return [record.public() for record in self.records.values()
                if (record.state != "consumed" and not record.dismissed) or any(record is latest for latest in shown)]

    async def dismiss(self, requests):
        """Hide outcomes the user has read. A record stays, so its request ID can never be written again."""
        for request in requests:
            if (record := self.records.get(request)) is not None and record.state not in ("preparing", "sent"):
                record.dismissed = True
                self.changed(record)
        await self.flush()

    async def read(self, entry_id, sequence, index, offset):
        """Part of one image that native stored for a running-input request."""
        async with self.reading:
            opened = self.opened
            if opened is None or opened[0] != entry_id:
                images = await self.stored_images(entry_id, sequence)
                if not images:
                    return {"status": "busy" if images is None else "unavailable"}
                self.release()
                timer = asyncio.get_running_loop().call_later(OPENED_SECONDS, self.release)
                opened = self.opened = (entry_id, images, timer)
            images = opened[1]
        if index >= len(images) or offset >= len(images[index][1]):
            return {"status": "unavailable"}
        mime, body = images[index]
        part = body[offset:offset + READ_BYTES]
        return {"status": "available", "mimeType": mime, "byteLength": len(body), "offset": offset,
                "eof": offset + len(part) == len(body), "data": base64.b64encode(part).decode("ascii")}

    async def stored_images(self, entry_id, sequence):
        """The running images of one stored message, [] if it has none, or None while native cannot answer."""
        try:
            async for position, message in self.messages({"firstSequence": sequence, "limit": 1}, limit=1):
                images = running_images(message) if position["entryId"] == entry_id else None
                if images is not None:
                    return [(mime, base64.b64decode(data, validate=True)) for _, mime, data in images.blocks]
        except (native_history.InvalidHistory, ValueError, TypeError, KeyError):
            return []
        except (ProtocolError, OSError, TimeoutError):
            return [] if await self.past_end(sequence) else None
        return []

    def release(self):
        """Drop the pixels held for the last read."""
        if self.opened is not None:
            self.opened[2].cancel()
            self.opened = None
