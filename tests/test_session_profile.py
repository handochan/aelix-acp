"""session/new under a recorded profile, through ACP stdio and a synthetic native worker (ACP #85, Studio #146)."""
import asyncio
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from aelix_acp.runtime.leases import acquire_file
from aelix_acp.runtime.profile_refs import profile_ref
from aelix_acp.runtime.session_profile import META, discard_native_file, requested
from aelix_acp.wire.errors import ProtocolError
from support import AcpClient, process_alive
from test_profile_reselection import GUARDED_CHILD
from test_session_relay import initialize_offer, request_id
from test_studio_resources import CASES

VECTORS = json.loads((Path(__file__).parent / "fixtures/studio-146-session-profile-v1.json").read_text(encoding="utf-8"))
REFUSALS = VECTORS["refusals"]


def worker(*changes):
    """GUARDED_CHILD, which also creates its session file at startup, as native does."""
    source = GUARDED_CHILD
    for old, new in changes:
        assert source.count(old) == 1, old
        source = source.replace(old, new)
    return source


WORKER = worker(
    ("active = None\n", '''active = None
if "--session" in sys.argv:
    session_file = Path(sys.argv[sys.argv.index("--session") + 1])
else:
    session_file = root / "native" / f"{os.getpid()}.jsonl"
    session_file.parent.mkdir(exist_ok=True)
    session_file.write_text(json.dumps({"type": "session", "id": "fixture"}) + "\\n")
    Path(str(session_file) + ".lock").touch()
if Path("no-agents").exists():
    methods = [method for method in methods if not method.startswith("agents/")]

def pause(name):
    if Path("pause-" + name).exists():
        Path(name + "-blocked").touch()
        deadline = time.monotonic() + 8
        while Path("pause-" + name).exists() and time.monotonic() < deadline:
            time.sleep(0.005)

'''),
    ('for line in sys.stdin:\n', 'log("started", {"pid": os.getpid(), "file": session_file.exists()})\nfor line in sys.stdin:\n'),
    ('''        result = {"messageCount": 0, "steeringMode": "one-at-a-time", "followUpMode": "all"}
''', '''        pause("state")
        result = {"messageCount": 0, "steeringMode": "one-at-a-time", "followUpMode": "all",
                  "sessionFile": str(session_file)}
'''),
    ('''    elif name == "agents/use":
        ref, profile = read_profile()
''', '''    elif name == "get_commands":
        pause("commands")
    elif name == "commands/run":  # The selector guard of a reopened session.
        result = {"outcome": "handled", "messages": [{"text": "selector-startup-ok"}]}
    elif name == "agents/use" and Path("refuse-use").exists():
        success = False
    elif name == "agents/use" and Path("vanish-before-use").exists():
        (root / "agent/agents/quiet.md").unlink()
        result = {"accepted": False, "reason": "profile-changed", "currentRef": None}
    elif name == "agents/use":
        if Path("change-before-use").exists():
            (root / "agent/agents/quiet.md").write_bytes(Path("replacement").read_bytes())
        ref, profile = read_profile()
'''),
)


# The adapter, with a worker shutdown that reports a failure once the worker is gone.
FAILING_CLOSE = """
from aelix_acp.server import main
from aelix_acp.session import Session

close = Session.close
async def fail(session):
    await close(session)
    raise RuntimeError("fixture")

Session.close = fail
main()
"""


class RequestedTests(unittest.TestCase):
    def test_vectors(self):
        self.assertEqual(requested(VECTORS["sessionNewMeta"]), VECTORS["sessionNewMeta"][META]["profile"])
        for absent in (None, {}, {"aelix/other": 1}):
            self.assertIsNone(requested(absent))
        for vector in VECTORS["malformed"]:
            with self.subTest(vector["why"]), self.assertRaises(ProtocolError) as refused:
                requested({META: vector["value"]})
            self.assertEqual(refused.exception.code, REFUSALS["malformed"]["code"])

    def test_the_bundled_profile_vector(self):
        """Studio computes the same revision for the profiles it offers."""
        bundled = VECTORS["bundledProfile"]
        ref = bundled["ref"]
        self.assertEqual(profile_ref(ref["name"], ref["scope"], bundled["source"], bundled["rawUtf8"].encode()), ref)


class DiscardNativeFileTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.file = Path(directory.name) / "native.jsonl"
        self.file.write_text('{"type": "session"}\n{"type": "model_change"}\n')
        self.lock = Path(f"{self.file}.lock")

    def test_a_file_without_messages_goes_with_its_lock(self):
        discard_native_file(str(self.file))
        self.assertFalse(self.file.exists() or self.lock.exists())
        discard_native_file(str(self.file))  # Native may not have created it yet.
        self.assertFalse(self.file.exists() or self.lock.exists())

    def test_a_file_with_a_message_or_another_writer_stays(self):
        with acquire_file(self.lock), self.assertRaises(BlockingIOError):
            discard_native_file(str(self.file))
        self.assertTrue(self.file.exists())
        with self.file.open("a") as stream:
            stream.write('{"type": "message", "message": {"role": "user"}}\n')
        discard_native_file(str(self.file))
        self.assertTrue(self.file.exists())


class SessionProfileTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="acp-start-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "home").mkdir()
        self.user = self.root / "agent/agents/quiet.md"
        self.project = self.root / ".aelix/agents/quiet.md"
        self.user.parent.mkdir(parents=True)
        self.project.parent.mkdir(parents=True)
        self.ref = self.write_profile(self.user, 0)
        (self.root / "worker.py").write_text(WORKER, encoding="utf-8")
        self.client = await self.connect()

    async def connect(self, **adapter):
        capabilities = initialize_offer()["clientCapabilities"]
        capabilities["_meta"]["aelix/manualApproval"] = {"version": 1}
        client = await AcpClient.start(self.root, sys.executable, prefix=[str(self.root / "worker.py")],
                                       capabilities=capabilities, **adapter)
        self.addAsyncCleanup(client.close)
        return client

    def write_profile(self, path, index, suffix=b""):
        vector = CASES["profile-ref"]["vectors"][index]
        raw = vector["rawUtf8"].encode() + suffix
        path.write_bytes(raw)
        prefix = f"studio-profile/1\0{vector['ref']['scope']}\0{path.as_uri()}\0".encode()
        return {**vector["ref"], "revision": "sha256:" + hashlib.sha256(prefix + raw).hexdigest()}

    def params(self, profile, binding="b-1", **params):
        return {"cwd": str(self.root), "mcpServers": [], **params, "_meta": {
            "aelix/sessionRelay": {"bindingId": binding},
            **({META: {"version": 1, "profile": profile}} if profile else {})}}

    async def new(self, profile):
        return (await self.client.request("session/new", self.params(profile)))["sessionId"]

    def flag(self, name, on=True):
        path = self.root / name
        path.touch() if on else path.unlink(missing_ok=True)

    def calls(self, name=None):
        log = self.root / "worker.jsonl"
        rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()] if log.exists() else []
        return rows if name is None else [data for method, data in rows if method == name]

    def rows(self):
        with closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            return {table: db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                    for table in ("sessions", "preferences", "events", "recovered_history", "turns")}

    def preferences(self, session):
        with closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            return json.loads(db.execute("SELECT value FROM preferences WHERE session_id=?", (session,)).fetchone()[0])

    def native_files(self):
        folder = self.root / "native"
        return sorted(path.name for path in folder.iterdir()) if folder.exists() else []

    def assert_nothing_left(self):
        """The last worker had created its session file, and nothing of that start remains."""
        worker = self.calls("started")[-1]
        self.assertTrue(worker["file"])
        self.assertFalse(process_alive(worker["pid"]))
        self.assertEqual(self.native_files(), [])
        self.assertEqual(set(self.rows().values()), {0})

    async def assert_refused(self, expected, profile=None, *, original=None):
        """The start fails with exactly this vector, and no session is left."""
        workers = len(self.calls("started"))
        with self.assertRaises(RuntimeError) as failure:
            await self.new(profile or self.ref)
        error = json.loads(str(failure.exception))
        expected = json.loads(json.dumps(expected))
        if "recovery" in expected["data"]:
            expected["data"]["recovery"]["original"] = original or profile or self.ref
        self.assertEqual({"code": error["code"], "data": error.get("data")}, expected)
        self.assertEqual(len(self.calls("started")), workers + 1)
        self.assert_nothing_left()
        self.assertEqual(self.calls("prompt"), [])

    async def test_the_reply_follows_the_exact_profile_and_its_record(self):
        advertised = self.client.initialize_result["agentCapabilities"]["_meta"]
        self.assertEqual(advertised[META], VECTORS["agentCapabilitiesMeta"][META])
        for unguarded in (False, True):
            with self.subTest(unguarded=unguarded):
                self.flag("unguarded", unguarded)
                before = len(self.calls("profile-applied"))
                session = await self.new(self.ref)
                # Nothing was sent after the reply yet: native already runs under the chosen bytes.
                self.assertEqual([applied["ref"] for applied in self.calls("profile-applied")[before:]], [self.ref])
                used = self.calls("agents/use")[-1]
                self.assertEqual(used, {"name": "quiet", **({} if unguarded else {"expectedProfile": self.ref})})
                stored = self.preferences(session)
                self.assertEqual((stored["agent"], stored["agentRef"]), ("quiet", self.ref))
                self.assertEqual(stored["agentPreview"]["ref"], self.ref)
                self.assertIsNone(stored["activeTools"])
                self.assertEqual(self.client.requests, [])

    async def test_later_workers_of_the_session_restore_the_record(self):
        session = await self.new(self.ref)
        await self.client.request("_aelix/manage", {"sessionId": session, "action": "sessions/close"})
        self.client = await self.connect()
        # session/load keeps the recorded profile. The key belongs to session/new.
        other = {**self.ref, "revision": "sha256:" + "0" * 64}
        await self.client.request("session/load", self.params(other, "b-2", sessionId=session))
        self.assertEqual([applied["ref"] for applied in self.calls("profile-applied")], [self.ref, self.ref])
        self.assertEqual(self.preferences(session)["agentRef"], self.ref)
        self.assertEqual(self.client.requests, [])
        await self.client.request("session/close", {"sessionId": session})

        # A changed profile still asks on load, and is refused without an answer.
        self.write_profile(self.user, 0, b"\nChanged.\n")
        self.client.permission = "reject-once"
        with self.assertRaises(RuntimeError) as failure:
            await self.client.request("session/load", self.params(None, "b-3", sessionId=session))
        self.assertEqual(json.loads(str(failure.exception))["data"]["reason"], "declined")
        self.assertEqual(len(self.client.requests), 1)
        self.assertEqual(self.preferences(session)["agentRef"], self.ref)
        self.assertEqual(len(self.native_files()), 2)  # The saved session keeps its file.

    async def test_a_missing_name_is_refused(self):
        self.user.unlink()
        for unguarded in (False, True):
            with self.subTest(unguarded=unguarded):
                self.flag("unguarded", unguarded)
                await self.assert_refused(REFUSALS["nameGone"])
        self.assertEqual(self.calls("agents/use"), [])

    async def test_another_revision_or_scope_is_refused_and_never_applied(self):
        changed = self.write_profile(self.user, 0, b"\nChanged.\n")
        self.assertNotEqual(changed, self.ref)
        for unguarded in (False, True):
            self.flag("unguarded", unguarded)
            with self.subTest(unguarded=unguarded, change="revision"):
                await self.assert_refused(REFUSALS["refDiffers"])
            # A trusted project's own `quiet` wins the name over the user's.
            self.write_profile(self.user, 0)
            self.write_profile(self.project, 1)
            with self.subTest(unguarded=unguarded, change="scope"):
                await self.assert_refused(REFUSALS["refDiffers"])
            self.project.unlink()
            self.write_profile(self.user, 0, b"\nChanged.\n")
        self.assertEqual(self.calls("agents/use"), [])
        self.assertEqual(self.client.requests, [])  # Nobody is asked to accept the change.

    async def test_a_change_while_native_applies_the_profile_is_refused(self):
        (self.root / "replacement").write_bytes(self.user.read_bytes() + b"\nChanged.\n")
        original = self.user.read_bytes()
        for flag, unguarded, expected in (
                ("change-before-use", False, "refDiffers"), ("vanish-before-use", False, "nameGone"),
                ("change-before-use", True, "refDiffers"), ("replace-after-guard", True, "refDiffers"),
                ("refuse-use", False, "nameGone"), ("refuse-use", True, "nameGone")):
            with self.subTest(flag=flag, unguarded=unguarded):
                self.user.write_bytes(original)
                self.flag("unguarded", unguarded)
                self.flag(flag)
                applied = len(self.calls("agents/use"))
                await self.assert_refused(REFUSALS[expected])
                self.assertEqual(len(self.calls("agents/use")), applied + 1)
                self.flag(flag, False)

    async def test_a_runtime_without_profiles_is_refused(self):
        self.flag("no-agents")
        await self.assert_refused(REFUSALS["runtimeCannotApply"])

    async def test_the_refusal_and_the_cleanup_survive_a_failed_worker_shutdown(self):
        self.client = await self.connect(entry=("-c", FAILING_CLOSE))
        self.user.unlink()
        await self.assert_refused(REFUSALS["nameGone"])

    async def test_a_malformed_value_is_refused_before_a_worker_starts(self):
        for vector in VECTORS["malformed"]:
            with self.subTest(vector["why"]), self.assertRaises(RuntimeError) as failure:
                await self.client.request("session/new", {
                    "cwd": str(self.root), "mcpServers": [], "_meta": {META: vector["value"]}})
            self.assertEqual(json.loads(str(failure.exception))["code"], REFUSALS["malformed"]["code"])
        self.assertEqual((self.calls(), self.native_files()), ([], []))
        self.assertEqual(set(self.rows().values()), {0})

    async def test_an_interrupted_start_leaves_nothing(self):
        """The client goes away before native names its file, while the profile is checked, or after the record is saved."""
        for point, marker, saved in (("pause-state", "state-blocked", 0), ("pause-show", "inspecting", 0),
                                     ("pause-commands", "commands-blocked", 1)):
            with self.subTest(point=point):
                self.flag(point)
                (self.root / marker).unlink(missing_ok=True)
                request = asyncio.create_task(self.new(self.ref))
                async with asyncio.timeout(20):
                    while not (self.root / marker).exists():
                        await asyncio.sleep(0.01)
                self.assertEqual(self.rows()["sessions"], saved)
                self.client.process.stdin.close()
                # The worker answers again while the adapter is shutting down.
                await asyncio.sleep(1.5)
                self.flag(point, False)
                async with asyncio.timeout(30):
                    await self.client.process.wait()
                with self.assertRaises(RuntimeError):
                    await request
                self.assert_nothing_left()
                self.assertEqual(len(self.calls("agents/use")), saved)
                self.client = await self.connect()

    async def test_a_profile_chosen_later_replaces_the_opening_one(self):
        session = await self.new(self.ref)
        chosen = self.write_profile(self.user, 0, b"\nChanged.\n")
        used = await self.client.request("_aelix/session/profiles/use", {
            "sessionId": session, "bindingId": "b-1", "_meta": {"aelix/manualApproval": {"operation": "op-1"}},
            "payload": {"profile": chosen, "requestId": request_id(1)}})
        self.assertEqual(used["activeRef"], chosen)
        # A worker that replaces this one restores the record, not what session/new named.
        await self.client.request("_aelix/manage", {"sessionId": session, "action": "workspace/trust",
                                                    "arguments": {"trusted": True}})
        self.assertEqual([applied["ref"] for applied in self.calls("profile-applied")], [self.ref, chosen, chosen])
        self.assertEqual(self.preferences(session)["agentRef"], chosen)

    async def test_a_start_without_a_profile_is_unchanged(self):
        session = await self.new(None)
        self.assertEqual([name for name, _ in self.calls() if name.startswith("agents/")], [])
        stored = self.preferences(session)
        self.assertIsNone(stored["agent"])
        self.assertNotIn("agentRef", stored)
        self.assertEqual(len(self.native_files()), 2)


if __name__ == "__main__":
    unittest.main()
