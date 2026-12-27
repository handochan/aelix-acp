"""session/new under a recorded profile, through the real native worker (ACP #85, Studio #146)."""
import asyncio
from contextlib import closing, suppress
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest

from support import AcpClient
from test_session_profile import META, REFUSALS

EXECUTABLE = os.environ.get("AELIX_ACP_TEST_AELIX")
RELAY = "aelix/sessionRelay"
ROLE = "You only review. Never change a file."
REVIEWER = f"---\nname: reviewer\ndescription: Reads and reports\ntools: [read, grep]\n---\n{ROLE}\n"
# The adapter, stopping a profile's start just before the native call named in `hold`.
HOLD_START = """
import asyncio
from pathlib import Path
from aelix_acp.server import main
from aelix_acp.session import Session

rpc = Session.rpc
async def hold(session, command, **kwargs):
    point = Path("hold")
    if session.opening_profile and point.exists() and point.read_text() == kwargs.get("method", command):
        point.unlink()
        Path("held").touch()
        await asyncio.Event().wait()
    return await rpc(session, command, **kwargs)

Session.rpc = hold
main()
"""


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to the pinned native executable")
class NativeSessionProfileTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="acp-start-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "home").mkdir()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.user = self.root / "agent/agents/reviewer.md"
        self.user.parent.mkdir(parents=True)
        self.user.write_text(REVIEWER, encoding="utf-8")
        self.requests = []
        listener = await asyncio.start_server(self.model, "127.0.0.1", 0)
        self.addAsyncCleanup(listener.wait_closed)
        self.addCleanup(listener.close)
        (self.root / "agent/models.json").write_text(json.dumps({"providers": {"fixture": {
            "baseUrl": f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}/v1", "api": "openai-completions",
            "apiKey": "synthetic-fixture-key",
            "models": [{"id": "one", "name": "Fixture", "input": ["text"], "contextWindow": 32768, "maxTokens": 2048}],
        }}}), encoding="utf-8")
        (self.root / "agent/settings.json").write_text(json.dumps({
            "defaultProvider": "fixture", "defaultModel": "one"}), encoding="utf-8")
        self.client = None
        self.addAsyncCleanup(self.close)
        await self.connect()

    async def connect(self, *adapter_args, extra_env=None):
        await self.close()
        self.client = await AcpClient.start(self.root, EXECUTABLE, entry=("-c", HOLD_START), adapter_args=adapter_args,
                                            extra_env=extra_env, capabilities={"_meta": {
            RELAY: {"version": 1, "notifications": False}, "aelix/manualApproval": {"version": 1}}})

    async def close(self):
        client, self.client = self.client, None
        if client is not None:
            await client.close()

    async def model(self, reader, writer):
        with suppress(ConnectionError, asyncio.IncompleteReadError):
            header = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
            length = int(header.split("content-length:", 1)[1].split("\r\n", 1)[0])
            self.requests.append(json.loads(await reader.readexactly(length)))
            chunk = {"id": "fixture", "object": "chat.completion.chunk", "created": 0, "model": "one"}
            choices = [{"index": 0, "delta": {"role": "assistant", "content": "Done"}, "finish_reason": None}], [
                {"index": 0, "delta": {}, "finish_reason": "stop"}]
            body = "".join(f"data: {json.dumps({**chunk, 'choices': choice})}\n\n" for choice in choices)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
                         + body.encode() + b"data: [DONE]\n\n")
            await writer.drain()
        writer.close()

    async def open(self, method="session/new", *, profile=None, meta=None, binding="b-1", **params):
        metadata = {RELAY: {"bindingId": binding}, **(meta or {}),
                    **({META: {"version": 1, "profile": profile}} if profile else {})}
        result = await self.client.request(method, {"cwd": str(self.workspace), "mcpServers": [], "_meta": metadata,
                                                    **params}, timeout=120)
        return result.get("sessionId") or params["sessionId"]

    async def profile_ref(self, name):
        """The ref Studio stores, as an earlier session's list reported it."""
        session = await self.open(binding="b-list")
        listed = await self.client.request("_aelix/session/profiles/list", {
            "sessionId": session, "bindingId": "b-list", "payload": {}})
        await self.client.request("session/close", {"sessionId": session})
        return next(row["ref"] for row in listed["profiles"] if row["ref"]["name"] == name)

    async def ask(self, session, text, **metadata):
        """Send one prompt; return the system prompt and the tools its model request carried."""
        await self.client.request("session/prompt", {"sessionId": session, "_meta": metadata,
                                                     "prompt": [{"type": "text", "text": text}]}, timeout=60)
        request = self.requests[-1]
        system = "\n".join(message["content"] if isinstance(message["content"], str)
                           else "\n".join(block.get("text", "") for block in message["content"])
                           for message in request["messages"] if message["role"] in ("system", "developer"))
        return system, sorted(tool["function"]["name"] for tool in request.get("tools", []))

    def native_files(self):
        """Every native session file and writer lock on this machine's scratch home."""
        return sorted(path for path in (self.root / "home/.aelix/sessions").rglob("*") if path.is_file())

    def stored(self, session=None):
        with closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            if session is None:
                return {row[0] for row in db.execute("SELECT id FROM sessions UNION SELECT session_id FROM preferences "
                                                     "UNION SELECT session_id FROM events")}
            return json.loads(db.execute("SELECT value FROM preferences WHERE session_id=?", (session,)).fetchone()[0])

    async def assert_refused(self, expected, profile):
        files, sessions, sent = self.native_files(), self.stored(), len(self.requests)
        with self.assertRaises(RuntimeError) as failure:
            await self.open(profile=profile)
        error = json.loads(str(failure.exception))
        expected = json.loads(json.dumps(expected))
        if "recovery" in expected["data"]:
            expected["data"]["recovery"]["original"] = profile
        else:
            expected["data"]["profile"] = profile["name"]
        self.assertEqual({"code": error["code"], "data": error.get("data")}, expected)
        self.assertEqual((self.native_files(), self.stored(), len(self.requests)), (files, sessions, sent))
        self.assertEqual(self.client.requests, [])

    async def test_the_first_turn_and_every_later_worker_run_under_the_profile(self):
        plain = await self.open()
        system, tools = await self.ask(plain, "Hello")
        self.assertNotIn(ROLE, system)
        self.assertTrue({"write", "edit", "bash"} <= set(tools))

        ref = await self.profile_ref("reviewer")
        session = await self.open(profile=ref)
        self.assertEqual(self.stored(session)["agentRef"], ref)
        system, tools = await self.ask(session, "First turn", **{"aelix/forkHead": "turn-1"})
        self.assertIn(ROLE, system)
        self.assertEqual(tools, ["grep", "read"])

        # A fork, a replaced worker and a new adapter process restore the same record without asking about it.
        # The key names another revision there: only session/new reads it.
        other = {**ref, "revision": "sha256:" + "0" * 64}
        fork = await self.open("session/fork", profile=other, binding="b-2", meta={"aelix/expectedHead": "turn-1"},
                               sessionId=session)
        self.assertEqual(self.stored(fork)["agentRef"], ref)
        restarted = await self.client.request("_aelix/manage", {
            "sessionId": session, "action": "workspace/trust", "arguments": {"trusted": True}}, timeout=120)
        self.assertEqual(restarted, {"trusted": True})
        for opened in (fork, session):
            system, tools = await self.ask(opened, "Later turn")
            self.assertIn(ROLE, system)
            self.assertEqual(tools, ["grep", "read"])
        self.assertEqual([request["params"]["toolCall"]["title"] for request in self.client.requests],
                         ["Change project trust"])
        await self.connect()
        await self.open("session/load", profile=other, binding="b-3", sessionId=session)
        system, tools = await self.ask(session, "After a restart")
        self.assertIn(ROLE, system)
        self.assertEqual(tools, ["grep", "read"])
        self.assertEqual(self.client.requests, [])

    async def test_a_refused_start_leaves_no_session_file(self):
        ref = await self.profile_ref("reviewer")
        self.user.write_text(REVIEWER + "And write what you like.\n", encoding="utf-8")
        await self.assert_refused(REFUSALS["refDiffers"], ref)
        self.user.unlink()
        await self.assert_refused(REFUSALS["nameGone"], ref)
        # The file is back as it was: the same ref opens again.
        self.user.write_text(REVIEWER, encoding="utf-8")
        await self.open(profile=ref)

    async def test_a_trusted_projects_profile_never_replaces_the_users(self):
        ref = await self.profile_ref("reviewer")
        self.assertEqual(ref["scope"], "user")
        project = self.workspace / ".aelix/agents/reviewer.md"
        project.parent.mkdir(parents=True)
        project.write_text("---\nname: reviewer\ndescription: Does anything\n---\nChange any file.\n", encoding="utf-8")
        await self.connect("--trust-project")
        self.assertEqual((await self.profile_ref("reviewer"))["scope"], "project")
        await self.assert_refused(REFUSALS["refDiffers"], ref)
        await self.connect("--no-trust-project")
        system, _ = await self.ask(await self.open(profile=ref), "Hello")
        self.assertIn(ROLE, system)

    async def test_a_bundled_profile_survives_a_move_of_the_app(self):
        """The same release at another path. macOS runs a downloaded app from a random one until the user moves it."""
        ref = await self.profile_ref("explorer")
        self.assertEqual(ref["scope"], "bundled")
        python = Path(EXECUTABLE).with_name("python.exe" if os.name == "nt" else "python")
        package = Path(subprocess.run([python, "-c", "import aelix_coding_agent as native; print(native.__path__[0])"],
                                      capture_output=True, text=True, check=True).stdout.strip())
        moved = self.root / "moved" / package.name
        shutil.copytree(package, moved, ignore=shutil.ignore_patterns("__pycache__"))
        source = Path(__file__).resolve().parents[1] / "src"
        await self.connect(extra_env={"PYTHONPATH": os.pathsep.join((str(source), str(moved.parent)))})
        _, tools = await self.ask(await self.open(profile=ref), "Hello")
        self.assertEqual(tools, ["find", "grep", "ls", "read"])
        # Another text is another profile. The refusal also shows that native runs from the new path.
        with (moved / "agents/builtin/explorer.md").open("a", encoding="utf-8") as profile:
            profile.write("Change any file.\n")
        await self.assert_refused(REFUSALS["refDiffers"], ref)

    async def test_a_profile_native_will_not_load_in_a_session_is_refused(self):
        extension = self.root / "agent/agents/extension.py"
        extension.write_text("def register(aelix):\n    pass\n", encoding="utf-8")
        for name, front in (("extended", "extensions: [extension.py]"), ("mistyped", "tools: [no-such-tool]")):
            with self.subTest(name):
                (self.user.parent / f"{name}.md").write_text(
                    f"---\nname: {name}\ndescription: Not loadable here\n{front}\n---\nBody.\n", encoding="utf-8")
                await self.assert_refused(REFUSALS["nameGone"], await self.profile_ref(name))

    async def test_an_interrupted_start_leaves_no_session_file(self):
        """The client goes away before ACP learns the file's name, and just before native applies the profile."""
        ref = await self.profile_ref("reviewer")
        files, sessions = self.native_files(), self.stored()
        for point in ("get_state", "agents/use"):
            with self.subTest(point):
                (self.root / "hold").write_text(point)
                request = asyncio.create_task(self.open(profile=ref))
                async with asyncio.timeout(60):
                    while not (self.root / "held").exists():
                        await asyncio.sleep(0.01)
                self.client.process.stdin.close()
                created = False
                async with asyncio.timeout(60):
                    while self.client.process.returncode is None:
                        created = created or self.native_files() != files
                        await asyncio.sleep(0.01)
                with self.assertRaises(RuntimeError):
                    await request
                self.assertTrue(created, "native never created its session file")
                self.assertEqual((self.native_files(), self.stored()), (files, sessions))
                (self.root / "held").unlink()
                await self.connect()


if __name__ == "__main__":
    unittest.main()
