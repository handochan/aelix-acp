"""Image submissions sent during a run: their recorded outcome, display and stored pixels (Studio #105)."""

import asyncio
import base64
import hashlib
import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import test_running_images as images

from aelix_acp import image_policy
from aelix_acp.runtime import image_inputs, native_frames, session_relay, store, transcript
from aelix_acp.session import Session
from aelix_acp.wire.errors import BackendError, ProtocolError

REQUEST = "019b0000000070008000000000000001"
REQUEST_ID = "019b0000-0000-7000-8000-000000000001"
POSITION = {"entryId": "entry-3", "sequence": 3}


def block(raw, *, request=REQUEST, caption=False, stored=True):
    """One image block as native stores it, or as its message_end event carries it."""
    tag, data = image_policy.running_image_tag(request, caption), base64.b64encode(raw).decode()
    return {"type": "image", "mime_type": "image/png",
            **({"source": tag, "data": data} if stored else {"source": "", "data": f"{tag},{data}"})}


def user(*blocks):
    return {"role": "user", "content": list(blocks)}


def text(value):
    return {"type": "text", "text": value}


def marker(shown):
    lines = shown[1].split("\n")
    assert (lines[0], lines[2]) == (image_inputs.MARKER, image_inputs.END_MARKER) and len(lines) == 3
    return json.loads(lines[1])


class DisplayTests(unittest.TestCase):
    def test_marker_describes_every_image_before_and_after_the_message_end_reducer(self):
        first, second = images.png(3, 2), images.png(640, 480, images.png_chunk(b"npAD", bytes(200_000)))
        for stored in (True, False):
            with self.subTest(stored=stored):
                message = user(text("look"), block(first, stored=stored), block(second, stored=stored))
                shown = image_inputs.visible(message, POSITION)
                self.assertEqual(shown[0], [text("look")])
                self.assertEqual(marker(shown), {
                    "v": 1, "requestId": REQUEST_ID, "captionAdded": False, "entryId": "entry-3", "sequence": 3,
                    "images": [{"mimeType": "image/png", "width": 3, "height": 2, "bytes": len(first)},
                               {"mimeType": "image/png", "width": 640, "height": 480, "bytes": len(second)}]})

    def test_only_text_that_acp_wrote_is_hidden(self):
        caption = text(image_policy.CAPTION)
        for added in (True, False):
            with self.subTest(added=added):
                shown = image_inputs.visible(user(caption, block(images.png(), caption=added)), POSITION)
                self.assertEqual(shown[0], [] if added else [caption])
                self.assertEqual(marker(shown)["captionAdded"], added)

    def test_other_images_keep_the_ordinary_placeholder(self):
        encoded = base64.b64encode(images.png()).decode()
        ordinary = {"type": "image", "source": "", "mime_type": "image/png", "data": encoded}
        legacy = {**ordinary, "source": images.LEGACY_TAG}
        damaged = {**block(images.png()), "data": encoded[:20]}
        for message in (user(text("x"), ordinary), user(legacy), user(damaged), user(), {"role": "user", "content": "x"},
                        {"role": "toolResult", "content": [block(images.png())]}):
            self.assertIsNone(image_inputs.visible(message, POSITION))
        shown = image_inputs.visible(user(ordinary, block(images.png())), POSITION)
        self.assertEqual(shown[0], [ordinary])
        self.assertEqual(len(marker(shown)["images"]), 1)


class RecordTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await images.ImageRelayTests.asyncSetUp(self)
        self.inputs = self.session.image_inputs
        self.session.native_transcript = lambda: True
        self.stored = {}
        self.native = self.session.rpc.side_effect

        async def rpc(command, **kwargs):
            if command == "aelix_control":
                return self.transcript(**kwargs)
            return await self.native(command, **kwargs)

        self.session.rpc.side_effect = rpc

    params = images.ImageRelayTests.params
    request = images.ImageRelayTests.request
    input = images.ImageRelayTests.input
    submit = images.ImageRelayTests.submit
    assert_rpc_error = images.ImageRelayTests.assert_rpc_error

    def transcript(self, *, method, params, **_):
        """Native transcript/list over `self.stored`, one entry a page and large messages in two parts."""
        self.assertEqual(method, transcript.METHOD)
        rows = [{"entryId": entry, "parentEntryId": None, "sequence": index, "message": message}
                for index, (entry, message) in enumerate(self.stored.items(), 1)]
        first, part = json.loads(params["cursor"].replace("_", ",").join("[]")) if "cursor" in params else (
            params.get("firstSequence", 1), 0)
        if first > len(rows) + 1:
            raise BackendError("Invalid transcript selectors", "aelix_control")
        page = {"nativeSessionId": "native", "bindingId": "native-binding", "leafId": "leaf", "totalMessages": len(rows),
                "entries": [], "nextCursor": None}
        if first <= len(rows):
            row, following = rows[first - 1], (first + 1, 0)
            payload = json.dumps(row["message"]).encode()
            if len(payload) > 1024:
                half = len(payload) // 2
                piece = payload[half:] if part else payload[:half]
                row = {**{key: row[key] for key in transcript.POSITIONS},
                       "messagePart": {"offset": half if part else 0, "totalBytes": len(payload),
                                       "base64": base64.b64encode(piece).decode()}}
                following = following if part else (first, 1)
            page["entries"] = [row]
            if following[0] <= len(rows):
                page["nextCursor"] = f"{following[0]}_{following[1]}"
        return page

    def key(self, number=1):
        return session_relay.request_key(self.input(number)["requestId"])

    async def statuses(self):
        state = await self.request("_aelix/session/input/image-state", {})
        return [(row["requestId"], row["status"]) for row in state["receipts"]]

    def rows(self):
        with closing(sqlite3.connect(Path(self.server.args.state_dir) / "sessions.sqlite3")) as db:
            return dict(db.execute("SELECT request_id,state FROM image_inputs"))

    async def reopen(self, generation="next-worker", *, process=True):
        """The session on a new binding and worker, and by default in a new adapter process."""
        await self.inputs.flush()
        self.session.image_generation = generation
        if process:
            self.inputs = self.session.image_inputs = image_inputs.ImageInputs(self.session)
            self.addAsyncCleanup(self.inputs.flush)
            self.inputs.load()
        await self.inputs.recover()
        self.relay = session_relay.SessionRelay(self.session, "binding-1", clock=lambda: self.now)
        self.session.input_relay = self.relay
        self.relay.turn_id = self.turn_id
        self.session.rpc.reset_mock()

    async def lose_reply(self, command, **kwargs):
        if command == "get_state":
            return {"isStreaming": True, "model": self.session.state["model"]}
        kwargs["_image_write"][1]()
        raise BrokenPipeError

    async def test_each_outcome_is_listed_after_a_reconnect(self):
        await self.submit(1)
        await self.submit(2, turnId="ended")
        self.native, accept = self.lose_reply, self.native
        with self.assertRaises(ProtocolError):
            await self.submit(3)
        self.native = accept
        await self.submit(4)
        ids = [self.input(number)["requestId"] for number in range(1, 5)]
        self.assertEqual(await self.statuses(), list(zip(ids, ("queued", "refused", "unknown", "queued"))))
        state = await self.request("_aelix/session/input/image-state", {})
        raw = len(images.png())
        self.assertEqual(state["receipts"][:2], [
            {"requestId": ids[0], "mode": "steer", "turnId": self.turn_id, "status": "queued", "count": 1,
             "images": [{"mimeType": "image/png", "width": 1, "height": 1, "bytes": raw}], "captionAdded": True},
            {"requestId": ids[1], "mode": "steer", "turnId": "ended", "status": "refused", "count": 1, "images": [],
             "reason": "stale-turn"}])

        # The model read 1 and 3. Input 4 was still queued when its worker ended.
        self.stored = {"a": user(text("prompt")), "b": user(block(images.png(), request=self.key(1))),
                       "c": user(text("x" * 2000), block(images.png(), request=self.key(3)))}
        await self.reopen()
        self.assertEqual(await self.statuses(), list(zip(ids, ("consumed", "refused", "consumed", "undelivered"))))
        await self.inputs.flush()
        self.assertEqual(self.rows(), dict(zip(map(self.key, range(1, 5)),
                                               ("consumed", "refused", "consumed", "undelivered"))))
        self.assertNotIn("steer", [entry.args[0] for entry in self.session.rpc.await_args_list])

    async def test_an_unreadable_history_stays_uncertain_until_the_next_worker(self):
        await self.submit(1)
        self.session.native_transcript = lambda: False
        await self.reopen(process=False)
        self.assertEqual([status for _, status in await self.statuses()], ["unknown"])
        self.session.native_transcript = lambda: True
        self.stored = {"a": user(block(images.png(), request=self.key(1)))}
        await self.reopen("third-worker")
        self.assertEqual([status for _, status in await self.statuses()], ["consumed"])

    async def test_a_request_id_never_reaches_native_twice(self):
        await self.submit(1)
        refused = await self.submit(2, turnId="ended")
        self.native, accept = self.lose_reply, self.native
        with self.assertRaises(ProtocolError):
            await self.submit(3)
        self.native = accept
        reads = self.server.host_bytes.acquire.await_count
        self.session.native_transcript = lambda: False
        await self.reopen()
        self.assertEqual(await self.submit(2), refused)
        for uncertain in (1, 3):  # The next worker could not read whether the first one arrived.
            with self.assertRaises(ProtocolError) as error:
                await self.submit(uncertain)
            self.assertEqual(error.exception.code, session_relay.OUTCOME_UNKNOWN)
        self.assertEqual(self.server.host_bytes.acquire.await_count, reads)
        self.session.rpc.assert_not_awaited()
        self.assertTrue((await self.submit(4))["accepted"])

    async def test_a_repeated_request_is_not_told_that_a_lost_image_was_accepted(self):
        accepted = await self.submit(1)
        await self.inputs.flush()
        for state, answer in (("consumed", accepted), ("withdrawn", {"accepted": False, "reason": "cancelled"}),
                              ("undelivered", {"accepted": False, "reason": "stale-turn"}), ("unknown", None)):
            with self.subTest(state=state):
                self.inputs.records[self.key(1)].state = state
                self.relay = self.session.input_relay = session_relay.SessionRelay(
                    self.session, "binding-1", clock=lambda: self.now)
                self.relay.turn_id = self.turn_id
                self.session.rpc.reset_mock()
                if answer is not None:
                    self.assertEqual(await self.submit(1), answer)
                else:
                    with self.assertRaises(ProtocolError) as error:
                        await self.submit(1)
                    self.assertEqual(error.exception.code, session_relay.OUTCOME_UNKNOWN)
                self.session.rpc.assert_not_awaited()

    async def test_a_damaged_record_is_dropped_and_the_others_stay(self):
        for number in range(1, 4):
            await self.submit(number)
        database = Path(self.server.args.state_dir) / "sessions.sqlite3"
        for column, value in (("images", "{"), ("images", "{}"), ("images", "[1]"), ("request_id", "x"),
                              ("state", "later"), ("mode", ""), ("turn_id", b"t"), ("reason", b"r")):
            with self.subTest(column=column, value=value):
                for record in self.inputs.records.values():
                    self.inputs.changed(record)
                await self.inputs.flush()
                with closing(sqlite3.connect(database)) as db, db:
                    db.execute(f"UPDATE image_inputs SET {column}=? WHERE request_id=?", (value, self.key(2)))
                other = image_inputs.ImageInputs(self.session)
                with patch.object(image_inputs, "write_diagnostic") as told:
                    other.load()
                with closing(sqlite3.connect(database)) as db, db:
                    db.execute("DELETE FROM image_inputs")
                told.assert_called_once_with(image_inputs.INVALID_RECORD)
                self.assertEqual(list(other.records), [self.key(1), self.key(3)])
                json.dumps(other.listed())

    async def test_the_write_is_stored_before_native_can_see_it(self):
        seen = []

        async def native(command, **kwargs):
            if command == "steer":
                seen.append(self.rows())
            return await self.native_rpc(command, **kwargs)

        self.native_rpc, self.native = self.native, native
        await self.submit(1)
        self.assertEqual(seen, [{self.key(1): "sent"}])
        # A record that cannot be stored refuses the input instead of losing its trace.
        with patch.object(image_inputs, "write_store", side_effect=ProtocolError("private detail")), patch.object(
                image_inputs, "write_diagnostic") as diagnostic:
            self.assertEqual(await self.submit(2), {"accepted": False, "reason": "preflight-unavailable"})
            await self.inputs.flush()
        diagnostic.assert_called_with(image_inputs.WRITE_FAILED)
        self.assertEqual(len(seen), 1)

    async def test_native_facts_outrank_a_late_reply(self):
        release = asyncio.Event()

        async def held(command, **kwargs):
            result = await self.native_rpc(command, **kwargs)
            if command == "steer":
                await release.wait()
            return result

        self.native_rpc, self.native = self.native, held
        first, second = asyncio.create_task(self.submit(1)), asyncio.create_task(self.submit(2))
        async with asyncio.timeout(5):
            while [status for _, status in await self.statuses()] != ["pending", "pending"] or (
                    self.inputs.records[self.key(1)].state != "sent"):
                await asyncio.sleep(0)
            self.inputs.consumed(user(block(images.png(), request=self.key(1), stored=False)))
            release.set()
            self.assertTrue((await first)["accepted"] and (await second)["accepted"])
        self.inputs.withdrawn({"messages": [user(block(images.png(), request=self.key(2), stored=False))]})
        self.assertEqual([status for _, status in await self.statuses()], ["consumed", "withdrawn"])
        # Stop also takes back an input the model had read but not answered.
        self.inputs.withdrawn({"runningImages": [self.key(1), "f" * 32]})
        self.assertEqual([status for _, status in await self.statuses()], ["withdrawn", "withdrawn"])

    async def test_a_refusal_is_stored_before_its_answer(self):
        self.server.host_bytes.acquire.return_value = b"not an image", "digest"
        self.assertEqual(await self.submit(), {"accepted": False, "reason": "unsupported-image"})
        # The adapter could be lost at this very moment.
        self.assertEqual(self.rows(), {self.key(): "refused"})

    async def test_an_idle_worker_with_an_empty_queue_settles_what_native_did_not_report(self):
        # v0.1.1 loses an input that Stop meets between the queue and the transcript. A notice
        # turn can store it without a message_end, so only the transcript decides.
        state = self.session.state
        for number, (stopped, waiting, history, status) in enumerate((
                (True, 0, "without it", "withdrawn"), (False, 0, "without it", "undelivered"),
                (True, 0, "with it", "consumed"), (True, 0, "unreadable", "queued"), (True, 0, "event", "consumed"),
                (True, 1, "without it", "queued"), (False, None, "without it", "queued")), 1):
            with self.subTest(stopped=stopped, waiting=waiting, history=history):
                self.session.cancelled = False
                self.assertTrue((await self.submit(number))["accepted"])
                late = []

                async def rpc(command, **kwargs):
                    if command == "aelix_control":
                        if history == "unreadable":
                            raise BackendError("settlementPending", command)
                        if history == "event":  # Native's message_end arrives while the transcript is read.
                            self.inputs.consumed(user(block(images.png(), request=self.key(number))))
                        return self.transcript(**kwargs)
                    self.assertEqual(command, "get_state")
                    # Native accepts this one after it looked at its queue.
                    late.append(self.inputs.begin(f"{number:032x}", "steer", self.turn_id, 1))
                    self.inputs.move(late[0], "queued")
                    return {**state, "isStreaming": False, **({} if waiting is None else {"pendingMessageCount": waiting})}

                self.stored = {"a": user(text("prompt"))}
                if history == "with it":
                    self.stored["b"] = user(block(images.png(), request=self.key(number)))
                self.session.cancelled = stopped
                with patch.object(self.session, "rpc", rpc):
                    await Session.wait_until_idle(self.session)
                self.assertEqual(self.inputs.records[self.key(number)].state, status)
                self.assertEqual(late[0].state, "queued")
        earlier = self.inputs.begin("f" * 32, "steer", self.turn_id, 1)
        earlier.state, earlier.worker = "unknown", "another worker"
        self.assertNotIn(earlier, self.inputs.waiting())

    async def test_dismissal_lasts_and_a_new_fact_shows_again(self):
        await self.submit(1)
        await self.submit(2, turnId="ended")
        ids = [self.input(number)["requestId"] for number in (1, 2)]
        await self.request("_aelix/session/input/image-dismiss", {"requestIds": ids})
        self.assertEqual(await self.statuses(), [])
        await self.reopen()
        self.assertEqual(await self.statuses(), [(ids[0], "undelivered")])
        for payload in ({"requestIds": []}, {"requestIds": ids * 33}, {"requestIds": ["x"]}, {"requestIds": ids, "x": 1}):
            await self.assert_rpc_error("_aelix/session/input/image-dismiss", payload, -32602)

    async def test_records_are_bounded(self):
        for number in range(1, image_inputs.MAX_RECORDS + 1):
            await self.submit(number)
        self.assertEqual(await self.submit(99), {"accepted": False, "reason": "dedup-capacity"})
        for number in range(1, 31):
            self.inputs.consumed(user(block(images.png(), request=self.key(number))))
        self.assertTrue((await self.submit(100))["accepted"])
        await self.inputs.flush()
        self.assertEqual(len(self.rows()), image_inputs.MAX_RECORDS)
        self.assertNotIn(self.key(1), self.rows())
        statuses = [status for _, status in await self.statuses()]
        self.assertEqual((statuses.count("consumed"), statuses.count("queued")), (image_inputs.MAX_CONSUMED, 35))

    async def test_records_hold_no_pixels_text_or_grant(self):
        raw = images.png(7, 5)
        self.server.host_bytes.acquire.return_value = raw, hashlib.sha256(raw).hexdigest()
        await self.submit(1, message="private words", grants=["private-grant"])
        await self.inputs.flush()
        with closing(sqlite3.connect(Path(self.server.args.state_dir) / "sessions.sqlite3")) as db:
            dump = "\n".join(line for line in db.iterdump() if "image_inputs" in line)
        self.assertIn('"width": 7', dump)
        for private in ("private", base64.b64encode(raw).decode()[:24], hashlib.sha256(raw).hexdigest()):
            self.assertNotIn(private, dump)

    async def read(self, **changes):
        return await self.request("_aelix/session/input/image-read", {**POSITION, "index": 0, "offset": 0, **changes})

    async def test_stored_pixels_are_read_in_order_and_released(self):
        first, second = images.png(2, 2), images.png() + bytes(200_000)
        self.stored = {"a": user(text("prompt")), "b": {"role": "assistant", "content": []},
                       "entry-3": user(text("two"), block(first), block(second)), "d": user(text("later"))}
        self.assertEqual(base64.b64decode((await self.read())["data"]), first)
        body, offset = b"", 0
        while True:
            part = await self.read(index=1, offset=offset)
            self.assertLessEqual(len(json.dumps(part)), session_relay.MAX_RELAY_FRAME - 1024)
            self.assertEqual((part["offset"], part["byteLength"], part["mimeType"]), (offset, len(second), "image/png"))
            body += base64.b64decode(part["data"])
            offset = len(body)
            if part["eof"]:
                break
        self.assertEqual(body, second)
        # One read of the stored message served every part.
        self.assertEqual([entry.kwargs["params"] for entry in self.session.rpc.await_args_list],
                         [{"firstSequence": 3, "limit": 1}, {"cursor": "3_1", "limit": 1}])
        self.inputs.release()
        self.assertIsNone(self.inputs.opened)
        # A wrong position must not hide the entry from the next read.
        self.assertEqual(await self.read(sequence=1), {"status": "unavailable"})
        self.assertEqual((await self.read())["status"], "available")
        # Native refuses a position beyond the one after its last message, for example after Stop took two back.
        for changes in ({"index": 2}, {"index": 1, "offset": len(second)}, {"entryId": "other"},
                        {"entryId": "a", "sequence": 1}, {"entryId": "b", "sequence": 2},
                        {"entryId": "gone", "sequence": 5}, {"entryId": "gone", "sequence": 9}):
            self.assertEqual(await self.read(**changes), {"status": "unavailable"})
        for changes in ({"sequence": 0}, {"index": -1}, {"offset": True}, {"entryId": ""}, {"entryId": "x" * 129}, {"x": 1}):
            await self.assert_rpc_error("_aelix/session/input/image-read",
                                        {**POSITION, "index": 0, "offset": 0, **changes}, -32602)

    async def test_unused_pixels_are_released_after_a_while(self):
        self.stored = {"a": user(text("one")), "b": user(text("two")), "entry-3": user(block(images.png()))}
        with patch.object(image_inputs, "OPENED_SECONDS", 0.05):
            self.assertEqual((await self.read())["status"], "available")
            self.assertIsNotNone(self.inputs.opened)
            async with asyncio.timeout(5):
                while self.inputs.opened is not None:
                    await asyncio.sleep(0.01)

    async def test_only_a_host_that_serves_bytes_gets_the_image_block(self):
        session = SimpleNamespace(private_host=False)
        message = user(text("look"), block(images.png()))
        for private, expected in ((False, ["look", "[Image omitted from recovered history.]"]), (True, ["look"])):
            with self.subTest(private=private):
                session.private_host = private
                updates = [update["content"]["text"] for update in self.server.native_message_updates(
                    session, message, canonical=True, position=POSITION)]
                self.assertEqual(updates[:len(expected)], expected)
                self.assertEqual(any(image_inputs.MARKER in shown for shown in updates), private)

    async def test_an_older_page_says_where_a_running_image_is_stored(self):
        """Its marker names the entry whose pixels `input/image-read` returns."""
        async def native(command, *, method, params, _timeout=None):
            stored = (("entry-1", None, user(block(images.png()))), ("entry-2", "entry-1", user(text("later"))))
            return {"nativeSessionId": "native", "bindingId": "native-binding", "leafId": "entry-2", "totalMessages": 2,
                    "nextCursor": None, "entries": [
                        {"entryId": entry, "parentEntryId": parent, "sequence": sequence, "message": message}
                        for sequence, (entry, parent, message) in enumerate(stored, 1)]}
        self.server.client_capabilities = {"_meta": {transcript.META: transcript.PAGES}}
        session = Session(self.server, "paged", self.server.args.state_dir)
        session.controls.capabilities = {"version": 1, "methods": [transcript.METHOD]}
        session.private_host, session.rpc = True, native
        (update,) = (await self.server.older_history(session, {"beforeEntryId": "entry-2"}))["updates"]
        shown = marker([None, update["content"]["text"]])
        self.assertEqual((shown["entryId"], shown["sequence"]), ("entry-1", 1))

    async def test_a_native_refusal_asks_the_client_to_try_again(self):
        self.stored = {}
        self.session.rpc.side_effect = BackendError("settlementPending", "aelix_control")
        self.assertEqual(await self.read(), {"status": "busy"})
        self.assertIsNone(self.inputs.opened)

    async def test_deleting_a_session_removes_its_records(self):
        await self.submit(1)
        await self.inputs.flush()
        await store.write_store(self.server.args.state_dir, lambda db: db.execute(
            "INSERT INTO sessions VALUES('saved','/','coding','',?,0)", ("title",)))
        await store.write_store(self.server.args.state_dir, lambda db: db.execute(
            "UPDATE image_inputs SET session_id='saved'"))
        await self.server.dispatch("session/delete", {"sessionId": "saved"})
        self.assertEqual(self.rows(), {})


class WithdrawnFrameTests(unittest.IsolatedAsyncioTestCase):
    async def frames(self, *lines, private=True):
        reader = asyncio.StreamReader()
        reader.feed_data(b"".join(lines))
        reader.feed_eof()
        return [envelope async for _, envelope, _ in native_frames.read_frames(
            reader, private=private, wants_history=lambda _: False)]

    async def test_withdrawn_requests_are_found_in_a_drained_line(self):
        second = "019b0000000070008000000000000002"
        messages = [user(text("one"), block(images.png(), stored=False)),
                    user(block(images.png() + bytes(300_000), request=second, stored=False))]
        withdrawn = {"messages": messages, "prompt_withdrawn": False, "type": "input_withdrawn"}
        ended = {"messages": messages, "type": "agent_end"}
        self.assertEqual(await self.frames(*(json.dumps(line).encode() + b"\n" for line in (ended, withdrawn, ended))),
                         [{"type": "input_withdrawn", "runningImages": [REQUEST, second]}])
        # Move the tag across the 64 KiB read boundary, one byte at a time.
        line = json.dumps({**withdrawn, "messages": [user(block(images.png(), stored=False))]}).encode() + b"\n"
        tag, boundaries = image_policy.running_image_tag(REQUEST, False).encode(), set()
        for shift in range(80):
            padding = json.dumps(user(text("x" * (65536 - line.index(REQUEST.encode()) - 100 + shift)))).encode()
            padded = line.replace(b'"messages": [', b'"messages": [' + padding + b", ", 1)
            boundaries.add(65536 - padded.index(tag))
            self.assertEqual(await self.frames(padded), [{"type": "input_withdrawn", "runningImages": [REQUEST]}])
        self.assertLessEqual(set(range(len(tag) + 1)), boundaries)


if __name__ == "__main__":
    unittest.main()
