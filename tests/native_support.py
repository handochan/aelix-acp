"""A scratch home and a local model endpoint for tests that drive the pinned native release."""
import asyncio
import contextlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from support import AcpClient

EXECUTABLE = os.environ.get("AELIX_ACP_TEST_AELIX")
TRANSCRIPT = {"_meta": {"aelix/transcript": {"version": 1}}}


class NativeSessions:
    """Mix into an IsolatedAsyncioTestCase. Nothing here reads the account's own Aelix files."""

    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory(prefix="acp-native-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.workspace = self.root / "한글 프로젝트"
        for directory in (self.root / "home", self.root / "agent", self.workspace):
            directory.mkdir()
        self.model_requests = []
        listener = await asyncio.start_server(self.model, "127.0.0.1", 0)

        async def stop():
            listener.close()
            await listener.wait_closed()

        self.addAsyncCleanup(stop)
        port = listener.sockets[0].getsockname()[1]
        (self.root / "agent/models.json").write_text(json.dumps({"providers": {"fixture": {
            "baseUrl": f"http://127.0.0.1:{port}/v1", "api": "openai-completions", "apiKey": "synthetic-fixture-key",
            "models": [{"id": name, "name": name, "reasoning": False, "input": ["text"],
                        "contextWindow": 32768, "maxTokens": 2048} for name in ("one", "two")]}}}), encoding="utf-8")
        (self.root / "agent/settings.json").write_text(json.dumps({
            "defaultProvider": "fixture", "defaultModel": "one"}), encoding="utf-8")
        self.client = await self.connect()

    async def connect(self, **options):
        client = await AcpClient.start(self.root, EXECUTABLE, **{"capabilities": TRANSCRIPT, **options})
        self.addAsyncCleanup(client.close)
        return client

    def tool_calls(self, request, text, step):
        """The calls of the model's answer number `step` to a user's text, each an id, a tool and its arguments."""
        if step or "USE_TOOL" not in text:
            return []
        return [(f"call_{len(self.model_requests)}", "read", {"path": str(self.root / "agent/settings.json")})]

    async def model(self, reader, writer):
        """Echo the last user text. USE_TOOL asks for one `read` call first, REFUSE is an error."""
        with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
            header = (await reader.readuntil(b"\r\n\r\n")).decode()
            length = next(line.partition(":")[2] for line in header.split("\r\n")
                          if line.lower().startswith("content-length:"))
            request = json.loads(await reader.readexactly(int(length)))
            self.model_requests.append(request)
            last = request["messages"][-1]
            turn = max(index for index, message in enumerate(request["messages"]) if message["role"] == "user")
            step = sum(message["role"] == "assistant" for message in request["messages"][turn:])
            calls = self.tool_calls(request, str(request["messages"][turn]["content"]), step)
            delta, stop = {"role": "assistant", "content": f"REPLY {last.get('content')}"}, "stop"
            if calls:
                delta, stop = {"role": "assistant", "content": "CHECKING", "tool_calls": [
                    {"index": index, "id": call_id, "type": "function",
                     "function": {"name": name, "arguments": json.dumps(arguments)}}
                    for index, (call_id, name, arguments) in enumerate(calls)]}, "tool_calls"
            elif last["role"] == "tool":
                delta["content"] = "REPLY after the tool"
            frames = [{"index": 0, "delta": delta, "finish_reason": None}, {"index": 0, "delta": {}, "finish_reason": stop}]
            usage = {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}
            body = "".join("data: " + json.dumps({"id": "fixture", "object": "chat.completion.chunk", "created": 0,
                                                  "model": "one", "choices": [frame], "usage": usage}) + "\n\n" for frame in frames)
            body = (body + "data: [DONE]\n\n").encode()
            refused = last["role"] == "user" and "REFUSE" in str(last["content"])
            writer.write(b"HTTP/1.1 " + (b"400 Bad Request" if refused else b"200 OK")
                         + b"\r\nContent-Type: text/event-stream\r\nConnection: close\r\n"
                         + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
            await writer.drain()
        writer.close()
        with contextlib.suppress(ConnectionError):
            await writer.wait_closed()

    def open_params(self, session_id=None, **metadata):
        return {"cwd": str(self.workspace), "mcpServers": [], **({"sessionId": session_id} if session_id else {}),
                **({"_meta": metadata} if metadata else {})}

    async def new_session(self):
        return (await self.client.request("session/new", self.open_params(), timeout=120))["sessionId"]

    async def prompt(self, session_id, text, *, client=None, **metadata):
        return await (client or self.client).request("session/prompt", {
            "sessionId": session_id, "prompt": [{"type": "text", "text": text}], "_meta": metadata}, timeout=60)

    def row(self, query, *values):
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            return db.execute(query, values).fetchone()

    def native_file(self, session_id):
        return Path(self.row("SELECT file FROM sessions WHERE id=?", session_id)[0])

    @staticmethod
    def native_entries(filename):
        return [json.loads(line) for line in filename.read_text(encoding="utf-8").splitlines()]

    @classmethod
    def native_texts(cls, filename):
        """The role and text of every stored message, in file order."""
        messages = [entry["message"] for entry in cls.native_entries(filename) if entry["type"] == "message"]
        return [(message["role"], "".join(block.get("text", "") for block in message["content"])) for message in messages]

    async def cli(self, *arguments):
        """Run the terminal client on the scratch home and wait for it."""
        env = {key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP") if key in os.environ}
        env.update(HOME=str(self.root / "home"), USERPROFILE=str(self.root / "home"),
                   AELIX_CODING_AGENT_DIR=str(self.root / "agent"),
                   AELIX_SETTINGS_PATH=str(self.root / "agent/settings.json"))
        process = await asyncio.create_subprocess_exec(
            EXECUTABLE, "--mode", "json", "--offline", "--no-extensions", *arguments,
            cwd=self.workspace, env=env, stdin=-3, stdout=-1, stderr=-1)
        output, errors = await asyncio.wait_for(process.communicate(), 60)
        self.assertEqual(process.returncode, 0, errors.decode(errors="replace"))
        return output
