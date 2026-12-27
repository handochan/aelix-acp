"""Client instructions reach native as an appended prompt file, never as a stored message (Studio #182)."""
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from aelix_acp.runtime.session_instructions import MAX_BYTES, META
from aelix_acp.server import ProtocolError, Server
from test_model_selection import FAKE_NATIVE

RULES = "[Assistant Rules]\nAnswer in Korean — 간결하게.\n[/Assistant Rules]"
# Native reads each prompt file once, at startup.
RECORD_PROMPTS = '''import json, sys
from pathlib import Path
files = [Path(sys.argv[index + 1]) for index, name in enumerate(sys.argv) if name == "--append-system-prompt-file"]
with open("native.prompts", "a", encoding="utf-8") as log:
    log.write(json.dumps([[str(file), file.read_bytes().decode("utf-8"), file.stat().st_mode & 0o777]
                          for file in files]) + "\\n")
'''


def offer(text):
    return {"_meta": {META: {"version": 1, "text": text}}}


class SessionInstructionsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        (self.root / "fake_native.py").write_text(RECORD_PROMPTS + FAKE_NATIVE, encoding="utf-8")
        self.server = None
        self.addAsyncCleanup(self.close_server)
        await self.open_server()

    async def open_server(self):
        await self.close_server()
        self.server = Server(SimpleNamespace(
            state_dir=str(self.root / "state"), profile="coding", aelix=sys.executable,
            aelix_arg=[str(self.root / "fake_native.py")], provider=None, model=None))

        async def send(_message):
            pass

        self.server.send = send
        self.initialized = await self.server.dispatch("initialize", {"protocolVersion": 1, "clientCapabilities": {}})

    async def close_server(self):
        server, self.server = self.server, None
        if server is not None:
            for session in list(server.sessions.values()):
                await session.close()
            server.db.close()

    async def open(self, method="session/new", **params):
        return await self.server.dispatch(method, {"cwd": str(self.root), "mcpServers": [], **params})

    def started(self):
        """The prompt files of each worker started so far, as [path, text, mode]."""
        log = self.root / "native.prompts"
        return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()] if log.exists() else []

    async def test_every_worker_of_the_session_starts_with_the_clients_instructions(self):
        self.assertEqual(self.initialized["agentCapabilities"]["_meta"][META], {"version": 1})
        session_id = (await self.open(**offer(RULES)))["sessionId"]
        session = self.server.sessions[session_id]
        profile, instructions = self.started()[0]
        self.assertTrue(profile[0].endswith("coding.md"))
        self.assertEqual(instructions[1], RULES)
        file = Path(instructions[0])
        self.assertEqual(file.parent, Path(session.socket_dir))
        if os.name == "posix":
            self.assertEqual(instructions[2], 0o600)
        # The worker has read the file. An adapter that is killed later leaves no copy.
        self.assertFalse(file.exists())

        # A worker the adapter replaces by itself keeps them.
        await session.restart(trust_project=True)
        self.assertEqual([text for _, text, _ in self.started()[1]], [profile[1], RULES])
        self.assertFalse(Path(self.started()[1][1][0]).exists())

        # The client sends them again when it opens the saved session, so an edit applies there.
        await self.open_server()
        await self.open("session/load", sessionId=session_id, **offer(RULES + "\nedited"))
        self.assertEqual([text for _, text, _ in self.started()[2]], [profile[1], RULES + "\nedited"])
        await self.close_server()
        for stored in (self.root / "state").iterdir():
            if stored.is_file():
                self.assertNotIn(b"Answer in Korean", stored.read_bytes(), stored.name)

    async def test_a_client_without_instructions_starts_only_the_adapter_profile(self):
        for extra in ({}, {"_meta": None}, {"_meta": {META: None}}, offer(""), offer(" \n")):
            with self.subTest(extra=extra):
                await self.open(**extra)
                self.assertEqual(len(self.started()[-1]), 1)

    async def test_text_that_opens_like_a_native_profile_is_not_read_as_one(self):
        text = "---\nname: not-a-profile\n---\nKeep this line."
        await self.open(**offer(text))
        self.assertEqual(self.started()[0][1][1], "\n" + text)

    async def test_malformed_instructions_are_refused_before_a_worker_starts(self):
        for value in ("text", [], {}, {"text": "x"}, {"version": 2, "text": "x"}, {"version": True, "text": "x"},
                      {"version": 1, "text": 1}, {"version": 1, "text": "x", "other": 1},
                      {"version": 1, "text": "\ud800"}, {"version": 1, "text": "가" * (MAX_BYTES // 3 + 1)}):
            with self.subTest(value=str(value)[:60]), self.assertRaises(ProtocolError) as caught:
                await self.open(_meta={META: value})
            self.assertEqual(caught.exception.code, -32602)
        self.assertEqual(self.started(), [])
        self.assertEqual(self.server.sessions, {})
        await self.open(**offer("가" * (MAX_BYTES // 3)))
        self.assertEqual(len(self.started()), 1)


if __name__ == "__main__":
    unittest.main()
