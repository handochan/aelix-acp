"""Session instructions through the real native worker and the CLI's own /resume label (Studio #182)."""
import asyncio
import contextlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest

from support import AcpClient

EXECUTABLE = os.environ.get("AELIX_ACP_TEST_AELIX")
META = "aelix/sessionInstructions"
RULE = "Always answer as the quarterly report assistant."
RULES = f"[Assistant Rules]\n{RULE}\n\n## Available Skills\n\n- **aionui-config**: Configure Studio\n[/Assistant Rules]"
REPLACING_PROFILE = "---\nname: replacing\ndescription: Replaces the base prompt\nsystem_prompt: replace\n---\nOnly this role.\n"


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to the pinned native executable")
class NativeSessionInstructionsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="acp-rules-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "home").mkdir()
        (self.root / "agent/agents").mkdir(parents=True)
        (self.root / "agent/agents/replacing.md").write_text(REPLACING_PROFILE, encoding="utf-8")
        self.requests = []
        listener = await asyncio.start_server(self.model, "127.0.0.1", 0)
        self.addAsyncCleanup(listener.wait_closed)
        self.addCleanup(listener.close)
        port = listener.sockets[0].getsockname()[1]
        (self.root / "agent/models.json").write_text(json.dumps({"providers": {"fixture": {
            "baseUrl": f"http://127.0.0.1:{port}/v1", "api": "openai-completions", "apiKey": "synthetic-fixture-key",
            "models": [{"id": "one", "name": "Fixture", "input": ["text"], "contextWindow": 32768, "maxTokens": 2048}],
        }}}), encoding="utf-8")
        (self.root / "agent/settings.json").write_text(json.dumps({
            "defaultProvider": "fixture", "defaultModel": "one", "compaction": {"keepRecentTokens": 0},
        }), encoding="utf-8")
        self.client = None
        self.addAsyncCleanup(self.close)
        await self.connect()

    async def connect(self):
        await self.close()
        self.client = await AcpClient.start(self.root, EXECUTABLE)
        self.assertEqual(self.client.initialize_result["agentCapabilities"]["_meta"][META], {"version": 1})

    async def close(self):
        client, self.client = self.client, None
        if client is not None:
            await client.close()

    async def model(self, reader, writer):
        with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
            header = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
            length = int(header.split("content-length:", 1)[1].split("\r\n", 1)[0])
            request = json.loads(await reader.readexactly(length))
            self.requests.append(request["messages"])
            chunk = {"id": "fixture", "object": "chat.completion.chunk", "created": 0, "model": "one"}
            choices = [{"index": 0, "delta": {"role": "assistant", "content": "Done"}, "finish_reason": None}], [
                {"index": 0, "delta": {}, "finish_reason": "stop"}]
            body = "".join(f"data: {json.dumps({**chunk, 'choices': choice})}\n\n" for choice in choices)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
                         + body.encode() + b"data: [DONE]\n\n")
            await writer.drain()
        writer.close()

    async def open(self, method="session/new", *, rules=RULES, meta=None, **params):
        metadata = {**(meta or {}), **({META: {"version": 1, "text": rules}} if rules else {})}
        return await self.client.request(method, {"cwd": str(self.root), "mcpServers": [], "_meta": metadata, **params},
                                         timeout=120)

    async def ask(self, session, text, **metadata):
        """Send one prompt; return the system prompt and the user messages its model request carried."""
        await self.client.request("session/prompt", {"sessionId": session, "_meta": metadata,
                                                     "prompt": [{"type": "text", "text": text}]})
        system, users = [], []
        for message in self.requests[-1]:
            content = message.get("content") or ""
            if not isinstance(content, str):
                content = "\n".join(block.get("text", "") for block in content)
            (system if message["role"] in ("system", "developer") else users if message["role"] == "user" else []).append(content)
        return "\n".join(system), users

    def native_file(self, session):
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            return Path(db.execute("SELECT file FROM sessions WHERE id=?", (session,)).fetchone()[0])

    async def test_native_stores_only_the_users_words_and_titles_the_session_with_them(self):
        from aelix_agent_core.session.jsonl_repo import JsonlSessionRepo
        from aelix_coding_agent.cli.session_labels import session_choice_label, with_conversation

        typed = "Compare the two quarterly reports"
        session = (await self.open())["sessionId"]
        system, users = await self.ask(session, typed)
        self.assertEqual(system.count(RULES), 1)
        self.assertEqual(users, [typed])

        await self.close()
        file = self.native_file(session)
        stored = [json.loads(line) for line in file.read_text(encoding="utf-8").splitlines()]
        messages = [entry["message"] for entry in stored if entry["type"] == "message"]
        self.assertEqual([message["role"] for message in messages], ["user", "assistant"])
        self.assertEqual([block["text"] for block in messages[0]["content"]], [typed])
        self.assertNotIn(RULE, file.read_text(encoding="utf-8"))
        # The rows of the CLI's two resume pickers, /resume and `aelix -r`.
        listed = with_conversation(await JsonlSessionRepo(sessions_root=str(file.parent.parent)).list())
        self.assertEqual([session_choice_label(item, time.time()).split(maxsplit=1)[1] for item in listed], [typed])

    async def test_the_model_keeps_the_instructions_when_native_rebuilds_its_prompt(self):
        session = (await self.open())["sessionId"]
        await self.ask(session, "First", **{"aelix/forkHead": "turn-1"})
        fork = (await self.open("session/fork", sessionId=session, meta={"aelix/expectedHead": "turn-1"}))["sessionId"]
        system, users = await self.ask(fork, "In the fork")
        self.assertEqual((system.count(RULES), users), (1, ["First", "In the fork"]))

        manage = {"sessionId": session, "arguments": {}}
        await self.client.request("_aelix/manage", {**manage, "action": "resources/reload"})
        system, _ = await self.ask(session, "After a reload")
        self.assertEqual(system.count(RULES), 1)
        await self.client.request("_aelix/manage", {**manage, "action": "agents/use", "arguments": {"name": "replacing"}})
        system, _ = await self.ask(session, "With a profile that replaces the prompt")
        self.assertIn("Only this role.", system)
        self.assertEqual(system.count(RULES), 1)

        await self.connect()
        await self.open("session/load", sessionId=session)
        system, users = await self.ask(session, "Reopened")
        self.assertEqual((system.count(RULES), users[0], users[-1]), (1, "First", "Reopened"))
        await self.ask(session, "/compact")
        system, users = await self.ask(session, "After compaction")
        self.assertNotIn("First", users)
        self.assertEqual(system.count(RULES), 1)
        await self.connect()
        await self.open("session/load", sessionId=session, rules=None)
        system, _ = await self.ask(session, "Opened by a client that sends none")
        self.assertNotIn(RULE, system)

    async def test_text_that_opens_like_a_profile_reaches_the_model_whole(self):
        text = f"---\nname: not-a-profile\n---\n{RULE}"
        session = (await self.open(rules=text))["sessionId"]
        system, _ = await self.ask(session, "Hello")
        self.assertIn(text, system)


if __name__ == "__main__":
    unittest.main()
