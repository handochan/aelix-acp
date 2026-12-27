"""Sessions created by the terminal client: listing, opening and returning them."""
import asyncio
import base64
import json
import os
from pathlib import Path
import sys
import unittest

from native_support import EXECUTABLE, NativeSessions
from aelix_acp.runtime import native_sessions
from aelix_acp.runtime.store import open_store
from aelix_acp.wire.errors import SESSION_LOCKED

NATIVE = {"_meta": {native_sessions.META: 1}}


class CatalogIndexTests(unittest.TestCase):
    def test_only_sessions_native_can_reopen_here_are_offered(self):
        root = Path(__file__).resolve().parent
        entry = {"id": "native", "file": str(root / "a.jsonl"), "cwd": str(root), "title": "Title", "updated": 7, "stamp": "1:2"}
        self.assertEqual(native_sessions.index_row(entry, {}),
                         ("native", entry["file"], str(root), "Title", 7, "1:2", True))
        file = os.path.realpath(entry["file"])
        # An ACP session has its own ID. An adopted one kept the native ID.
        for created, offered in (({file: "acp-id"}, False), ({file: "native"}, True)):
            self.assertIs(native_sessions.index_row(entry, created)[-1], offered)
        for change in ({"title": None}, {"cwd": str(root / "missing")}):
            self.assertIs(native_sessions.index_row({**entry, **change}, {})[-1], False)
        self.assertEqual(native_sessions.index_row({**entry, "title": "a\ud800"}, {})[3], "a?")
        self.assertIsNone(native_sessions.index_row({**entry, "file": "/tmp/\udcff.jsonl"}, {}))


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeSessionListTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    async def listed(self, **params):
        result = await self.client.request("session/list", {**NATIVE, **params}, timeout=90)
        return result["sessions"]

    def cli_files(self):
        return sorted((self.root / "home/.aelix/sessions").glob("*/*.jsonl"), key=os.path.getmtime)

    async def test_terminal_sessions_open_in_acp_and_continue_in_the_same_file(self):
        self.assertEqual(self.client.initialize_result["agentCapabilities"]["sessionCapabilities"]["list"], NATIVE)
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
        standard = await self.client.request("session/list", {})
        self.assertEqual([row["sessionId"] for row in standard["sessions"]], [own])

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
        finally:
            holder.stdin.close()
            await asyncio.wait_for(holder.wait(), 30)
        await self.client.request("session/load", self.open_params(found["sessionId"]), timeout=120)

    async def test_names_order_and_files_without_a_conversation(self):
        other = self.root / "other folder"
        other.mkdir()
        for text in ("먼저 만든 세션", "나중에 만든 세션"):
            await self.cli("--print", text)
        older, newer = self.cli_files()

        def write(filename, workspace, entries):
            header = {"type": "session", "version": 3, "id": filename.stem, "timestamp": "2026-01-01T00:00:00.000Z", "cwd": str(workspace)}
            filename.write_text("".join(json.dumps(line, ensure_ascii=False) + "\n" for line in (header, *entries)), encoding="utf-8")

        def message(identifier, parent, text):
            return {"type": "message", "id": identifier, "parentId": parent, "timestamp": "2026-01-02T00:00:00.000Z",
                    "message": {"role": "user", "content": [{"type": "text", "text": text}], "timestamp": 0}}

        folder = older.parent
        named = {"type": "session_info", "id": "n1", "parentId": "m1", "timestamp": "2026-01-03T00:00:00.000Z", "name": "저장한 이름"}
        write(folder / "named.jsonl", other, [message("m1", None, "첫 질문"), named])
        # Too large for native's decoding rule, so its name is found by a scan.
        write(folder / "large.jsonl", other, [message("m1", None, "x" * 1_200_000), named])
        write(folder / "empty.jsonl", self.workspace, [])
        write(folder / "gone.jsonl", self.root / "deleted folder", [message("m1", None, "없는 폴더")])

        rows = await self.listed()
        self.assertEqual([(row["title"], row["cwd"]) for row in rows[:2]],
                         [("나중에 만든 세션", str(self.workspace)), ("먼저 만든 세션", str(self.workspace))])
        self.assertEqual({(row["sessionId"], row["title"], row["cwd"]) for row in rows[2:]},
                         {("named", "저장한 이름", str(other)), ("large", "저장한 이름", str(other))})
        self.assertEqual({row["updatedAt"] for row in rows[2:]}, {"2026-01-03T00:00:00+00:00"})
        self.assertEqual({row["sessionId"] for row in await self.listed(cwd=str(other))}, {"named", "large"})

        # An unchanged file keeps its facts. A changed one is read again.
        with open_store(self.root / "state") as db:
            db.execute("UPDATE native_sessions SET title='kept' WHERE id IN ('named', 'large')")
        db.close()
        write(folder / "named.jsonl", other, [message("m1", None, "바뀐 질문")])
        titles = {row["sessionId"]: row["title"] for row in await self.listed(cwd=str(other))}
        self.assertEqual(titles, {"named": "바뀐 질문", "large": "kept"})

    async def test_pages_come_from_one_scan(self):
        with open_store(self.root / "state") as db:
            db.executemany("INSERT INTO native_sessions VALUES(?,?,?,?,?,?,1)", [
                (f"id-{index:03}", f"/tmp/{index}", str(self.workspace), "title", 1, "1:1") for index in range(150)])
        db.close()
        cursor = base64.urlsafe_b64encode(json.dumps([1, "id-050"]).encode()).decode()
        page = await self.client.request("session/list", {**NATIVE, "cursor": cursor})
        self.assertEqual([row["sessionId"] for row in page["sessions"]], [f"id-{index:03}" for index in range(49, -1, -1)])
        self.assertNotIn("nextCursor", page)
