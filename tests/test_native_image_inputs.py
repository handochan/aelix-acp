"""Images sent during a run, through the real native worker: outcome, display and pixels (Studio #105)."""

import asyncio
import base64
import contextlib
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path

from support import AcpClient
from test_running_images import png, png_chunk
from test_session_relay import META, request_id

from aelix_acp import image_policy

EXECUTABLE = os.environ.get("AELIX_ACP_TEST_AELIX")
MARKER, END_MARKER = "[[AELIX_RUNNING_IMAGES]]", "[[/AELIX_RUNNING_IMAGES]]"
INPUT = "_aelix/session/input/"
# The production route needs a live account. Qualify the loopback model instead.
ENTRY = """
import json, os
from aelix_acp import server

class FixtureServer(server.Server):
    def __init__(self, args):
        super().__init__(args)
        self.image_policies = (json.loads(os.environ["FIXTURE_IMAGE_POLICY"]),)

server.Server = FixtureServer
server.main()
"""


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to the pinned native executable")
class NativeImageInputTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="acp-image-inputs-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        for name in ("home", "agent"):
            (self.root / name).mkdir()
        self.gates, self.grants = [], {}
        self.model_requests = asyncio.Queue()
        self.listener = await asyncio.start_server(self.model, "127.0.0.1", 0)
        self.addAsyncCleanup(self.close_model)
        endpoint = f"http://127.0.0.1:{self.listener.sockets[0].getsockname()[1]}/v1"
        model = {"id": "one", "name": "Fixture", "input": ["text", "image"], "contextWindow": 196608, "maxTokens": 4096}
        (self.root / "agent/models.json").write_text(json.dumps({"providers": {"fixture": {
            "baseUrl": endpoint, "api": "openai-completions", "apiKey": "synthetic-fixture-key", "models": [model],
        }}}), encoding="utf-8")
        (self.root / "agent/settings.json").write_text(json.dumps({
            "defaultProvider": "fixture", "defaultModel": "one", "compaction": {"enabled": False},
            "retry": {"enabled": False},
        }), encoding="utf-8")
        (self.root / "entry.py").write_text(ENTRY, encoding="utf-8")
        self.policy = json.dumps({
            "route": ["fixture", "one", "openai-completions", endpoint], "imageBytes": 3_750_000, "sidePixels": 8000,
            "rawBytes": 8 << 20, "count": 20, "bodyBytes": 12 << 20, "contextTokens": 196608, "imageTokens": 8192,
            "outputTokens": 4096})
        self.binding = "binding-1"
        await self.start()
        created = await self.client.request("session/new", self.open_params(), timeout=120)
        self.session_id = created["sessionId"]

    async def start(self):
        # What the Studio Host declares: the relay, its byte source and the transcript.
        meta = {META: {"version": 1, "notifications": False}, "aelix/hostBytes": {"version": 1},
                "aelix/transcript": {"version": 1}}
        self.client = await AcpClient.start(
            self.root, EXECUTABLE, capabilities={"_meta": meta}, entry=(str(self.root / "entry.py"),),
            adapter_args=("--permission-mode", "yolo"), extra_env={"FIXTURE_IMAGE_POLICY": self.policy})
        self.client.dialog = self.host_bytes
        self.addAsyncCleanup(self.client.close)

    async def close_model(self):
        for gate in self.gates:
            gate.set()
        self.listener.close()
        await self.listener.wait_closed()

    def host_bytes(self, params):
        data = self.grants[params["ref"]]
        if params.get("finish"):
            return {"released": True}
        part = data[params["offset"]:params["offset"] + params["maxBytes"]]
        return {"offset": params["offset"], "byteLength": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                "eof": params["offset"] + len(part) == len(data), "data": base64.b64encode(part).decode()}

    async def model(self, reader, writer):
        try:
            header = await reader.readuntil(b"\r\n\r\n")
            length = next(int(line.split(b":", 1)[1]) for line in header.splitlines()
                          if line.lower().startswith(b"content-length:"))
            request = json.loads(await reader.readexactly(length))
            users = [message["content"] for message in request["messages"] if message["role"] == "user"]
            gate = asyncio.Event()
            self.gates.append(gate)
            self.model_requests.put_nowait((users, gate))
            await gate.wait()
            frame = {"id": "fixture", "object": "chat.completion.chunk", "created": 0, "model": "one"}
            parts = [{"delta": {"role": "assistant", "content": "native answer"}, "finish_reason": None},
                     {"delta": {}, "finish_reason": "stop"}]
            body = ("".join("data: " + json.dumps({**frame, "choices": [{"index": 0, **part}]}) + "\n\n" for part in parts)
                    + "data: [DONE]\n\n").encode()
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n"
                         + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()

    def open_params(self):
        return {"cwd": str(self.root), "mcpServers": [], "_meta": {META: {"bindingId": self.binding}}}

    async def relay(self, method, payload):
        return await self.client.request(INPUT + method, {
            "sessionId": self.session_id, "bindingId": self.binding, "payload": payload})

    async def begin(self, text):
        """A prompt whose first model request is held, and its native turn."""
        prompt = asyncio.create_task(self.client.request("session/prompt", {
            "sessionId": self.session_id, "prompt": [{"type": "text", "text": text}]}, timeout=60))
        _, gate = await self.model_turn()
        async with asyncio.timeout(20):
            while not (state := await self.relay("state", {}))["active"]:
                await asyncio.sleep(0.01)
        return prompt, gate, state["turnId"]

    async def model_turn(self):
        return await asyncio.wait_for(self.model_requests.get(), 20)

    async def finish(self, prompt, requests):
        for _ in range(requests):
            (await self.model_turn())[1].set()
        self.assertEqual(await prompt, {"stopReason": "end_turn"})

    async def send(self, mode, number, turn, *raw, message=""):
        self.grants.update({f"grant-{number}-{index}": data for index, data in enumerate(raw)})
        return await self.relay(f"{mode}-images", {"turnId": turn, "requestId": request_id(number), "message": message,
                                                   "grants": [f"grant-{number}-{index}" for index in range(len(raw))]})

    async def stop(self, prompt):
        await self.client.request("session/cancel", {"sessionId": self.session_id})
        self.assertEqual(await prompt, {"stopReason": "cancelled"})

    async def statuses(self):
        rows = (await self.relay("image-state", {}))["receipts"]
        return {int(row["requestId"][-12:], 16): row["status"] for row in rows}

    async def reopen(self, *, killed=False):
        """Load the session on a new binding, optionally after its adapter died. Returns the replayed user rows."""
        if killed:
            self.client.process.kill()
            await self.client.process.wait()
            await self.client.close()
            await self.start()
        self.binding = "binding-" + str(int(self.binding[-1]) + 1)
        seen = len(self.client.updates)
        await self.client.request("session/load", {**self.open_params(), "sessionId": self.session_id}, timeout=120)
        return self.rows(self.client.updates[seen:])

    @staticmethod
    def rows(updates):
        """User rows as the Host builds them: the chunks of one native entry in order."""
        rows = {}
        for frame in updates:
            update = frame["params"].get("update", {})
            if update.get("sessionUpdate") == "user_message_chunk":
                entry = update["_meta"]["aelix/transcript"]["entryId"]
                rows[entry] = rows.get(entry, "") + update["content"]["text"]
        return list(rows.items())

    def shown(self, row):
        """The user's text and the image block of one displayed row."""
        entry, value = row
        text, _, block = value.partition(MARKER + "\n")
        block, end, rest = block.partition("\n" + END_MARKER)
        self.assertEqual((end, rest), ("\n" + END_MARKER, ""), value)
        images = json.loads(block)
        self.assertEqual(images["entryId"], entry)
        return text.rstrip("\n"), images

    async def pixels(self, images, index):
        body = b""
        async with asyncio.timeout(20):
            while True:
                part = await self.relay("image-read", {"entryId": images["entryId"], "sequence": images["sequence"],
                                                       "index": index, "offset": len(body)})
                self.assertEqual(part["status"], "available")
                body += base64.b64decode(part["data"])
                if part["eof"]:
                    return body

    async def test_a_read_image_is_shown_once_with_its_pixels_before_and_after_a_replay(self):
        first, second = png(8, 6), png(30, 20) + png_chunk(b"npAD", bytes(250_000))
        prompt, gate, turn = await self.begin("start")
        # The same sentence twice: ACP wrote the first, the user typed the second.
        self.assertTrue((await self.send("steer", 1, turn, first))["captionAdded"])
        self.assertFalse((await self.send("follow-up", 2, turn, first, second, message=image_policy.CAPTION))["captionAdded"])
        self.assertEqual(await self.statuses(), {1: "queued", 2: "queued"})
        gate.set()
        await self.finish(prompt, 2)

        chunks = [frame["params"]["update"] for frame in self.client.updates if frame["method"] == "session/update"
                  and frame["params"]["update"]["sessionUpdate"] == "user_message_chunk"]
        # Only an input that names its request gets a message ID, which makes the Host add its row.
        self.assertEqual([chunk.get("messageId") for chunk in chunks[:1]], [None])
        self.assertEqual([chunk["messageId"] for chunk in chunks[1:]],
                         [chunk["_meta"]["aelix/transcript"]["entryId"] for chunk in chunks[1:]])
        live = self.rows(self.client.updates)
        self.assertEqual(live[0][1], "start")
        shown = [self.shown(row) for row in live[1:]]
        self.assertEqual([(text, images["requestId"], images["captionAdded"]) for text, images in shown],
                         [("", request_id(1), True), (image_policy.CAPTION, request_id(2), False)])
        self.assertEqual(shown[1][1]["images"], [
            {"mimeType": "image/png", "width": 8, "height": 6, "bytes": len(first)},
            {"mimeType": "image/png", "width": 30, "height": 20, "bytes": len(second)}])

        for killed in (False, True):
            self.assertEqual(await self.reopen(killed=killed), live)
            self.assertEqual(await self.statuses(), {1: "consumed", 2: "consumed"})
            self.assertEqual(await self.pixels(shown[0][1], 0), first)
            self.assertEqual([await self.pixels(shown[1][1], index) for index in (0, 1)], [first, second])
        self.assertEqual(await self.relay("image-read", {"entryId": live[0][0], "sequence": 1, "index": 0, "offset": 0}),
                         {"status": "unavailable"})
        self.assertNotIn(b"iVBOR", self.client.stderr)

    async def test_stop_reports_the_images_it_took_back(self):
        prompt, gate, turn = await self.begin("stopped before the read")
        self.assertTrue((await self.send("follow-up", 1, turn, png()))["accepted"])
        await self.stop(prompt)
        self.assertEqual(await self.statuses(), {1: "withdrawn"})

        prompt, gate, turn = await self.begin("stopped before the answer")
        self.assertTrue((await self.send("steer", 2, turn, png(), message="late words"))["accepted"])
        gate.set()
        users, _ = await self.model_turn()
        self.assertEqual(users[-1][0], {"type": "text", "text": "late words"})
        self.assertEqual(await self.statuses(), {1: "withdrawn", 2: "consumed"})
        await self.stop(prompt)
        self.assertEqual(await self.statuses(), {1: "withdrawn", 2: "withdrawn"})
        self.assertFalse([text for _, text in await self.reopen() if MARKER in text])
        self.assertEqual(await self.statuses(), {1: "withdrawn", 2: "withdrawn"})

    async def test_an_image_lost_with_its_worker_is_reported_and_never_sent_again(self):
        prompt, gate, turn = await self.begin("interrupted")
        self.assertTrue((await self.send("follow-up", 1, turn, png()))["accepted"])
        self.assertEqual((await self.send("steer", 2, "another-turn", png())), {"accepted": False, "reason": "stale-turn"})
        rows = await self.reopen(killed=True)
        with self.assertRaises(RuntimeError):
            await prompt
        gate.set()
        self.assertEqual([text for _, text in rows], ["interrupted"])
        self.assertEqual(await self.statuses(), {1: "undelivered", 2: "refused"})

        # Repeating the original request reports what became of it. Native gets no second copy.
        prompt, gate, turn = await self.begin("next")
        self.assertEqual(await self.send("follow-up", 1, turn, png()), {"accepted": False, "reason": "stale-turn"})
        self.assertEqual((await self.send("steer", 2, turn, png()))["reason"], "stale-turn")
        gate.set()
        self.assertEqual(await prompt, {"stopReason": "end_turn"})
        self.assertTrue(self.model_requests.empty())
        self.assertEqual(await self.statuses(), {1: "undelivered", 2: "refused"})


if __name__ == "__main__":
    unittest.main()
