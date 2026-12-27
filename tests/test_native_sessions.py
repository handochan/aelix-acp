"""Sessions created by the terminal client: listing, opening and returning them."""
import asyncio
import base64
import contextlib
import errno
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from native_support import EXECUTABLE, NativeSessions
from aelix_acp import catalog
from aelix_acp.runtime import native_sessions
from aelix_acp.runtime.leases import acquire
from aelix_acp.runtime.store import open_store
from aelix_acp.server import Server
from aelix_acp.wire.errors import ProtocolError, SESSION_LOCKED

NATIVE = {"_meta": {native_sessions.META: 1}}
HEADER = {"type": "session", "version": 3, "timestamp": "2026-01-01T00:00:00.000Z"}


def message(identifier, parent, text, timestamp="2026-01-02T00:00:00.000Z"):
    return {"type": "message", "id": identifier, "parentId": parent, "timestamp": timestamp,
            "message": {"role": "user", "content": [{"type": "text", "text": text}], "timestamp": 0}}


def write(filename, workspace, *entries, **header):
    header = {**HEADER, "id": filename.stem, "cwd": str(workspace), **header}
    filename.write_text("".join(json.dumps(line, ensure_ascii=False) + "\n" for line in (header, *entries)), encoding="utf-8")


class CatalogIndexTests(unittest.IsolatedAsyncioTestCase):
    folder = Path(__file__).resolve().parent

    def entry(self, **change):
        return {"id": "native", "file": str(self.folder / "a.jsonl"), "cwd": str(self.folder), "title": "Title",
                "updated": 7, "stamp": "1:2", **change}

    def server(self):
        """A server on a folder of its own, without an Aelix executable."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        server = Server(SimpleNamespace(state_dir=str(folder), profile="coding", aelix=str(self.folder / "no-aelix")))
        # Cleanups run in reverse order. Windows does not remove a folder that holds an open file.
        self.addCleanup(server.db.close)
        return folder, server

    def test_only_sessions_native_can_reopen_here_are_offered(self):
        self.assertEqual(native_sessions.index_row(self.entry(), {}),
                         ("native", str(self.folder / "a.jsonl"), str(self.folder), "Title", 7, "1:2", True))
        file = os.path.realpath(self.folder / "a.jsonl")
        # An ACP session has its own ID. An adopted one kept the native ID.
        for owners, offered in (({"acp-id"}, False), ({"native"}, True), ({"native", "acp-id"}, False)):
            self.assertIs(native_sessions.index_row(self.entry(), {file: owners})[-1], offered)
        for change in ({"title": None}, {"cwd": str(self.folder / "missing")}, {"cwd": "."}, {"id": ""},
                       {"id": "x" * 129}, {"id": "a\nb"}, {"id": "\x1b[31m"}, {"id": "세션"}):
            self.assertIs(native_sessions.index_row(self.entry(**change), {})[-1], False, change)
        self.assertEqual(native_sessions.index_row(self.entry(title="a\ud800"), {})[3], "a?")
        self.assertIsNone(native_sessions.index_row(self.entry(file="/tmp/\udcff.jsonl"), {}))
        for updated, stored in ((-5, 0), (10**15, native_sessions.LATEST)):
            self.assertEqual(native_sessions.index_row(self.entry(updated=updated), {})[4], stored)

    def test_a_request_is_exact(self):
        self.assertFalse(native_sessions.requested({}))
        self.assertFalse(native_sessions.requested({"_meta": {"other": 1}}))
        self.assertTrue(native_sessions.requested(NATIVE))
        for metadata in ("x", {native_sessions.META: 2}, {native_sessions.META: True}, {native_sessions.META: None}):
            with self.subTest(metadata=metadata), self.assertRaises(ProtocolError) as error:
                native_sessions.requested({"_meta": metadata})
            self.assertEqual(error.exception.code, -32602)

    async def test_a_failed_open_keeps_the_record_of_the_adapter_that_serves_the_session(self):
        folder, server = self.server()
        file = folder / "native.jsonl"
        file.touch()
        native_sessions.replace(server.db, [native_sessions.index_row(self.entry(file=str(file), cwd=str(folder)), {})])
        with server.db:
            server.db.execute("INSERT INTO recovered_history VALUES('native',-1,NULL)")
        for served in (False, True):
            # Windows starts native through a gate process, so there a missing executable is a closed stream.
            with (acquire(str(folder), "native") if served else contextlib.nullcontext(),
                  self.assertRaises((FileNotFoundError, ProtocolError)) as error):
                await server.dispatch("session/load", {"sessionId": "native", "cwd": str(folder), "mcpServers": []})
            self.assertEqual(getattr(error.exception, "code", None) == SESSION_LOCKED, served)
            kept = server.db.execute("SELECT 1 FROM sessions WHERE id='native'").fetchone()
            self.assertEqual(kept is not None, served)
            self.assertIsNone(server.db.execute("SELECT 1 FROM recovered_history").fetchone())

    async def test_sessions_that_acp_creates_during_a_scan_are_left_out(self):
        """A fork stores its history before its session row, and a listing can run in between."""
        folder, server = self.server()
        files = {name: str(folder / f"{name}.jsonl") for name in ("fork", "new", "terminal")}

        async def scan(args, known):
            with server.db:
                server.db.execute("INSERT INTO pending_forks VALUES('acp-1','parent','fork',?)", (files["fork"],))
                server.db.execute("INSERT INTO sessions VALUES('acp-2',?,'coding',?,'new',1)", (str(folder), files["new"]))
            return {"complete": False, "rows": [self.entry(id=name, file=file) for name, file in files.items()]}
        with mock.patch.object(native_sessions, "scan", scan):
            listed = await server.dispatch_request("session/list", NATIVE)
        self.assertEqual([row["sessionId"] for row in listed["sessions"]], ["terminal"])
        self.assertEqual(listed["_meta"], {native_sessions.META: {"complete": False}})

    async def test_an_odd_time_hides_no_session(self):
        """The C library of Windows converts only the years 1970 to 3000."""
        _, server = self.server()
        rows = [self.entry(id=name, file=f"/{name}.jsonl", updated=updated) for name, updated in
                (("late", 10**15), ("usual", 1_767_312_000), ("early", -5))]
        with mock.patch.object(native_sessions, "scan", return_value={"complete": True, "rows": rows}):
            listed = await server.dispatch_request("session/list", NATIVE)
        self.assertEqual([(row["sessionId"], row["updatedAt"]) for row in listed["sessions"]],
                         [("late", "9999-12-31T23:59:59+00:00"), ("usual", "2026-01-02T00:00:00+00:00"),
                          ("early", "1970-01-01T00:00:00+00:00")])

    async def test_a_folder_that_cannot_be_read_does_not_look_empty(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.assertEqual(await catalog.scan(str(root / "missing"), {}, 60), ([], True))
        for name in ("open", "closed"):
            (root / name).mkdir()
        file = root / "open/a.jsonl"
        file.touch()
        with self.assertRaises(OSError):
            await catalog.scan(str(file), {}, 60)
        stat, scandir = file.stat(), os.scandir
        known = {str(file): [f"{stat.st_size}:{stat.st_mtime_ns}", "a", str(root), "Title", 1]}

        def refuse(path):
            if path == str(root / "closed"):
                raise PermissionError(errno.EACCES, "Permission denied")
            return scandir(path)
        with mock.patch.object(os, "scandir", refuse):
            rows, complete = await catalog.scan(str(root), known, 60)
        self.assertEqual(([row["id"] for row in rows], complete), (["a"], False))


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class CatalogScanTests(unittest.IsolatedAsyncioTestCase):
    """The scan itself, run here with the pinned native release's library."""

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.sessions = self.root / "sessions"
        (self.sessions / "--project--").mkdir(parents=True)

    def path(self, name):
        return self.sessions / "--project--" / f"{name}.jsonl"

    async def scan(self, known=None, seconds=60):
        rows, complete = await catalog.scan(str(self.sessions), known or {}, seconds)
        return [row["id"] for row in rows], complete

    async def test_a_damaged_file_does_not_hide_the_others(self):
        write(self.path("good"), self.root, message("m1", None, "질문"))
        nested = '{"a":' * 60000 + "1" + "}" * 60000
        name = {"type": "session_info", "id": "n", "parentId": "m1", "timestamp": "2026-01-03T00:00:00.000Z"}
        self.path("not-text").write_bytes(b"\xff\xfe{}\n")
        self.path("no-lines").write_bytes(b"{" + b" " * 200_000)
        self.path("header-only-link").symlink_to(self.root / "missing.jsonl")
        write(self.path("deep"), self.root, message("m1", None, "x" * 1_200_000), {**name, "name": "NESTED"})
        deep = self.path("deep")
        deep.write_text(deep.read_text(encoding="utf-8").replace('"NESTED"', nested), encoding="utf-8")
        (self.root / "outside").mkdir()
        write(self.root / "outside/linked.jsonl", self.root, message("m1", None, "다른 폴더"))
        self.path("linked").symlink_to(self.root / "outside/linked.jsonl")
        (self.sessions / "--link--").symlink_to(self.root / "outside", target_is_directory=True)
        (self.sessions / "stray.jsonl").write_text("x", encoding="utf-8")
        found, complete = await self.scan()
        self.assertTrue(complete)
        self.assertIn("good", found)
        self.assertLessEqual(set(found), {"good", "deep"})
        if os.name != "nt" and os.geteuid():
            # A session without read permission is missing from the list, so the list says so.
            write(self.path("locked"), self.root, message("m1", None, "권한 없음"))
            self.path("locked").chmod(0)
            self.assertEqual(await self.scan(), (found, False))
            self.path("locked").unlink()
            (self.sessions / "--locked--").mkdir(mode=0)
            self.addCleanup((self.sessions / "--locked--").chmod, 0o700)
            self.assertEqual(await self.scan(), (found, False))

    async def test_a_title_needs_no_package_of_the_terminal_client(self):
        """A bundle can leave native's `tui` extra out. Every session was missing from the list then."""
        from aelix_coding_agent.cli import session_labels
        narrow = "one\ttwo \x1b[31m\x9b0m\x7f\u0085 three\u2003" + "x" * 300
        self.assertEqual(catalog.one_line(narrow), session_labels.short_field(narrow, catalog.TITLE_LENGTH))
        write(self.path("first"), self.root, message("m1", None, "첫\n질문 " + "가" * 300))
        with mock.patch.dict(sys.modules, dict.fromkeys(("prompt_toolkit", "prompt_toolkit.utils", "rich", "wcwidth"))):
            (row,), complete = await catalog.scan(str(self.sessions), {}, 60)
        self.assertEqual((row["title"], complete), ("첫 질문 " + "가" * 195, True))

    async def test_a_list_that_misses_every_session_is_not_complete(self):
        from aelix_coding_agent.cli import session_labels
        write(self.path("asked"), self.root, message("m1", None, "질문"))
        write(self.path("unused"), self.root)  # It has no conversation, so it would not be listed anyway.
        with mock.patch.object(session_labels, "first_user_message", side_effect=ValueError):
            self.assertEqual(await self.scan(), (["unused"], False))
        # A missing module is no fault of the file. The command fails, and the client reads that nothing was listed.
        with mock.patch.object(session_labels, "first_user_message", side_effect=ModuleNotFoundError):
            with self.assertRaises(ModuleNotFoundError):
                await self.scan()

    async def test_a_time_without_a_zone_hides_no_session(self):
        """Native converts it with the C library. That of Windows refuses years before 1970 and after 3000."""
        from aelix_coding_agent.cli import session_labels
        for name, time in (("early", "1969-01-01T00:00:00"), ("late", "3500-01-01T00:00:00")):
            write(self.path(name), self.root, message("m1", None, "질문", time), timestamp=time)
            os.utime(self.path(name), (7, 7))
        found, complete = await self.scan()
        self.assertEqual((sorted(found), complete), (["early", "late"], True))
        refused = OSError(errno.EINVAL, "Invalid argument")
        with mock.patch.object(session_labels, "session_activity_epoch", side_effect=refused):
            rows, complete = await catalog.scan(str(self.sessions), {}, 60)
        self.assertEqual(([row["updated"] for row in rows], complete), ([7, 7], True))

    async def test_a_scan_that_runs_out_of_time_says_so_and_keeps_known_facts(self):
        for name in ("read", "unread"):
            write(self.path(name), self.root, message("m1", None, "질문"))
        stat = self.path("read").stat()
        known = {str(self.path("read")): [f"{stat.st_size}:{stat.st_mtime_ns}", "read", str(self.root), "Title", 1]}
        self.assertEqual(await self.scan(known, seconds=0), (["read"], False))
        found, complete = await self.scan(known)
        self.assertEqual((sorted(found), complete), (["read", "unread"], True))


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeSessionListTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    async def listed(self, **params):
        result = await self.client.request("session/list", {**NATIVE, **params}, timeout=90)
        self.assertEqual(result["_meta"], {native_sessions.META: {"complete": True}})
        return result["sessions"]

    async def standard(self):
        return [row["sessionId"] for row in (await self.client.request("session/list", {}))["sessions"]]

    def cli_files(self):
        return sorted((self.root / "home/.aelix/sessions").glob("*/*.jsonl"), key=os.path.getmtime)

    async def test_terminal_sessions_open_in_acp_and_continue_in_the_same_file(self):
        self.assertEqual(self.client.initialize_result["agentCapabilities"]["sessionCapabilities"]["list"], NATIVE)
        # A session folder that cannot be read is not one without sessions.
        folder = self.root / "home/.aelix/sessions"
        folder.parent.mkdir(exist_ok=True)
        folder.touch()
        with self.assertRaisesRegex(RuntimeError, "native_sessions_unavailable"):
            await self.listed()
        folder.unlink()
        self.assertEqual(await self.listed(), [])
        await self.cli("--print", "터미널에서 시작한 질문")
        (cli_file,) = self.cli_files()
        own = await self.new_session()
        await self.prompt(own, "ACP에서 시작한 질문")

        # A listing must not start the user's own MCP servers.
        marker, servers = self.root / "mcp-started", self.root / "agent/mcp.json"
        servers.write_text(json.dumps({"mcpServers": {"probe": {
            "command": sys.executable, "args": ["-c", f"open({str(marker)!r}, 'w')"]}}}), encoding="utf-8")
        (found,) = await self.listed()
        self.assertFalse(marker.exists())
        servers.unlink()
        native_id = self.native_entries(cli_file)[0]["id"]
        self.assertEqual((found["sessionId"], found["cwd"], found["title"]),
                         (native_id, str(self.workspace), "터미널에서 시작한 질문"))
        self.assertNotIn(str(self.root / "home"), json.dumps(found, ensure_ascii=False))
        # The standard list still holds only what ACP serves.
        self.assertEqual(await self.standard(), [own])

        with self.assertRaisesRegex(RuntimeError, "does not match this workspace"):
            await self.client.request("session/load", {**self.open_params(native_id), "cwd": str(self.root)})
        before = cli_file.read_bytes()
        loaded = await self.client.request("session/load", self.open_params(native_id), timeout=120)
        self.assertEqual(loaded["_meta"]["aelix/transcript"]["nativeSessionId"], native_id)
        self.assertIn("REPLY 터미널에서 시작한 질문", self.client.text())
        self.assertTrue(cli_file.read_bytes().startswith(before))
        self.assertEqual(await self.prompt(native_id, "ACP에서 이어 쓴 질문"), {"stopReason": "end_turn"})
        self.assertIn("터미널에서 시작한 질문", json.dumps(self.model_requests[-1]["messages"], ensure_ascii=False))
        self.assertEqual(self.native_file(native_id), cli_file)
        self.assertEqual([text for role, text in self.native_texts(cli_file) if role == "user"],
                         ["터미널에서 시작한 질문", "ACP에서 이어 쓴 질문"])
        # It stays a terminal session: the host decides whether it already shows it.
        self.assertEqual([row["sessionId"] for row in await self.listed()], [native_id])

    async def test_a_session_open_in_the_terminal_is_listed_and_refused_until_released(self):
        await self.cli("--print", "잠긴 세션")
        (file,) = self.cli_files()
        env = {**{key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "TEMP", "TMP") if key in os.environ},
               "HOME": str(self.root / "home"), "USERPROFILE": str(self.root / "home"),
               "AELIX_CODING_AGENT_DIR": str(self.root / "agent"),
               "AELIX_SETTINGS_PATH": str(self.root / "agent/settings.json")}
        holder = await asyncio.create_subprocess_exec(
            EXECUTABLE, "--mode", "rpc", "--offline", "--no-extensions", "--session", str(file),
            cwd=self.workspace, env=env, stdin=-1, stdout=-1, stderr=-3)
        try:
            holder.stdin.write(b'{"id":"1","type":"get_state"}\n')
            await holder.stdin.drain()
            await asyncio.wait_for(holder.stdout.readline(), 60)
            (found,) = await self.listed()
            with self.assertRaises(RuntimeError) as error:
                await self.client.request("session/load", self.open_params(found["sessionId"]), timeout=120)
            error = json.loads(str(error.exception))
            self.assertEqual((error["code"], error["data"]["lockedBy"]), (SESSION_LOCKED, "native"))
            self.assertEqual(await self.standard(), [])
        finally:
            holder.stdin.close()
            await asyncio.wait_for(holder.wait(), 30)
        await self.client.request("session/load", self.open_params(found["sessionId"]), timeout=120)

    async def test_names_order_and_files_without_a_conversation(self):
        other = self.root / "other folder"
        other.mkdir()
        for text in ("먼저 만든 세션", "나중에 만든 세션"):
            await self.cli("--print", text)
        folder = self.cli_files()[0].parent
        named = {"type": "session_info", "id": "n1", "parentId": "m1", "timestamp": "2026-01-03T00:00:00.000Z", "name": "저장한 이름"}
        write(folder / "named.jsonl", other, message("m1", None, "첫 질문"), named)
        # Too large for native's decoding rule, so its name is found by a scan.
        write(folder / "large.jsonl", other, message("m1", None, "x" * 1_200_000), named)
        write(folder / "empty.jsonl", self.workspace)
        write(folder / "gone.jsonl", self.root / "deleted folder", message("m1", None, "없는 폴더"))
        # A time after the last one that a date can hold.
        write(folder / "late.jsonl", other, message("m1", None, "먼 미래", "9999-12-31T23:59:59-14:00"))

        late, *rows = await self.listed()
        self.assertEqual((late["sessionId"], late["updatedAt"]), ("late", "9999-12-31T23:59:59+00:00"))
        self.assertEqual([(row["title"], row["cwd"]) for row in rows[:2]],
                         [("나중에 만든 세션", str(self.workspace)), ("먼저 만든 세션", str(self.workspace))])
        self.assertEqual({(row["sessionId"], row["title"], row["cwd"]) for row in rows[2:]},
                         {("named", "저장한 이름", str(other)), ("large", "저장한 이름", str(other))})
        self.assertEqual({row["updatedAt"] for row in rows[2:]}, {"2026-01-03T00:00:00+00:00"})
        self.assertEqual({row["sessionId"] for row in await self.listed(cwd=str(other))}, {"named", "large", "late"})

        # An unchanged file keeps its facts. A changed one is read again.
        with open_store(self.root / "state") as db:
            db.execute("UPDATE native_sessions SET title='kept' WHERE id IN ('named', 'large')")
        db.close()
        write(folder / "named.jsonl", other, message("m1", None, "바뀐 질문"))
        titles = {row["sessionId"]: row["title"] for row in await self.listed(cwd=str(other))}
        self.assertEqual(titles, {"named": "바뀐 질문", "large": "kept", "late": "먼 미래"})

        # Only an offered session can be opened, and a failed open leaves nothing behind.
        (folder / "named.jsonl").unlink()
        for identifier, workspace in (("empty", self.workspace), ("named", other)):
            with self.assertRaises(RuntimeError):
                await self.client.request("session/load", {
                    "sessionId": identifier, "cwd": str(workspace), "mcpServers": []}, timeout=120)
            self.assertEqual(await self.standard(), [])

    async def test_pages_come_from_one_scan(self):
        with open_store(self.root / "state") as db:
            db.executemany("INSERT INTO native_sessions VALUES(?,?,?,?,?,?,1)", [
                (f"id-{index:03}", f"/tmp/{index}", str(self.workspace), "title", 1, "1:1") for index in range(150)])
        db.close()
        cursor = base64.urlsafe_b64encode(json.dumps([1, "id-050"]).encode()).decode()
        page = await self.client.request("session/list", {**NATIVE, "cursor": cursor})
        self.assertEqual([row["sessionId"] for row in page["sessions"]], [f"id-{index:03}" for index in range(49, -1, -1)])
        self.assertNotIn("nextCursor", page)
