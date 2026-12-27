"""Long sessions: the newest part first, older pages on request, against the pinned native release."""
import contextlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import unittest

from native_support import EXECUTABLE, NativeSessions, TRANSCRIPT
from aelix_acp.runtime import transcript

META = transcript.META
PAGES = {"_meta": {META: {"version": 1, "pages": 1}}}
RECIPE = Path(__file__).resolve().parents[1] / "scripts/make_long_session.py"


def write_session(*arguments, **options):
    spec = importlib.util.spec_from_file_location("make_long_session", RECIPE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.write_session(*arguments, **options)


def entries(updates):
    """The distinct native entries of replayed updates, in order."""
    found = []
    for update in updates:
        coordinates = update["_meta"][META]
        entry = {key: coordinates[key] for key in ("entryId", "sequence", "role")}
        if not found or found[-1] != entry:
            found.append(entry)
    return found


def without_time(updates):
    return [{**update, "_meta": {**update["_meta"], META: {
        key: value for key, value in update["_meta"][META].items() if key != "timestamp"}}} for update in updates]


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeHistoryPageTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    def long_session(self, **size):
        """Store a synthetic session and let ACP know it, as if the terminal client had been opened here."""
        filename, session_id, count = write_session(self.root / "home/.aelix/sessions", self.workspace, **size)
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db, db:
            db.execute("INSERT INTO sessions(id,cwd,profile,file,title,updated) VALUES(?,?,'coding',?,'long',1)",
                       (session_id, str(self.workspace), str(filename)))
        return filename, session_id, count

    async def load(self, session_id, capabilities):
        client = await self.connect(capabilities=capabilities)
        result = await client.request("session/load", self.open_params(session_id), timeout=120)
        updates = [event["params"]["update"] for event in client.updates if event.get("method") == "session/update"]
        replayed = [update for update in updates if (update.get("_meta") or {}).get(META, {}).get("source") == "replay"]
        return client, result["_meta"][META], replayed

    async def test_pages_and_the_newest_part_equal_one_complete_replay(self):
        self.assertEqual(self.client.initialize_result["agentCapabilities"]["_meta"][META], PAGES["_meta"][META])
        filename, session_id, count = self.long_session(turns=250, tools=2, result_bytes=20)
        before = filename.read_bytes()
        client, marker, everything = await self.load(session_id, TRANSCRIPT)
        self.assertEqual((marker["totalMessages"], "firstSequence" in marker), (count, False))
        with self.assertRaisesRegex(RuntimeError, "-32601"):
            await client.request(transcript.PAGE, {"sessionId": session_id, "beforeEntryId": "00000002"})
        await client.close()

        client, marker, newest = await self.load(session_id, PAGES)
        # The message right after the cut is the result of a call in front of it.
        first = count - transcript.NEWEST_MESSAGES + 2
        self.assertEqual(marker, {"version": 1, "nativeSessionId": session_id, "leafId": f"{count:08x}", "recovered": False,
                                  "firstSequence": first, "totalMessages": count, "totalFrames": len(newest)})
        self.assertEqual([entry["sequence"] for entry in entries(newest)], list(range(first, count + 1)))

        # A small page and large ones. None starts with the result of a call that is not in it.
        updates = newest
        for limit in (3, 200, 500):
            top = entries(updates)[0]
            page = await client.request(transcript.PAGE, {
                "sessionId": session_id, "beforeEntryId": top["entryId"], "limit": limit}, timeout=60)
            found = entries(page["updates"])
            self.assertEqual(page["firstSequence"], found[0]["sequence"])
            self.assertEqual(found[-1]["sequence"], top["sequence"] - 1)
            self.assertNotEqual(found[0]["role"], "toolResult")
            self.assertLessEqual(len(found), limit)
            updates = page["updates"] + updates
        self.assertEqual(page["firstSequence"], 1)
        self.assertEqual(without_time(updates), everything)
        # Native has no time for a question.
        times = [update["_meta"][META].get("timestamp") for update in updates if update["_meta"][META]["role"] != "user"]
        self.assertEqual(times, sorted(times))
        self.assertEqual(times[0], self.native_entries(filename)[2]["message"]["timestamp"])
        self.assertNotIn("timestamp", updates[0]["_meta"][META])

        end = {"sessionId": session_id, "beforeEntryId": entries(updates)[0]["entryId"]}
        self.assertEqual(await client.request(transcript.PAGE, end),
                         {"version": 1, "nativeSessionId": session_id, "firstSequence": 1, "recovered": False, "updates": []})
        self.assertTrue(filename.read_bytes().startswith(before))

    async def test_a_page_stays_the_same_while_the_session_continues(self):
        _, session_id, count = self.long_session(turns=300, tools=1, result_bytes=20)
        client, marker, newest = await self.load(session_id, PAGES)
        params = {"sessionId": session_id, "beforeEntryId": entries(newest)[0]["entryId"], "limit": 10}
        page = await client.request(transcript.PAGE, params, timeout=60)
        self.assertEqual(await self.prompt(session_id, "이어서 질문", client=client), {"stopReason": "end_turn"})
        self.assertEqual(await client.request(transcript.PAGE, params, timeout=60), page)
        for change, message in (({"beforeEntryId": "ffffffff"}, "native_history_unavailable"), ({"limit": 0}, "-32602"),
                                ({"limit": transcript.MAX_PAGE_MESSAGES + 1}, "-32602"), ({"beforeEntryId": ""}, "-32602"),
                                ({"sessionId": "another"}, "Unknown")):
            with self.subTest(change=change), self.assertRaisesRegex(RuntimeError, message):
                await client.request(transcript.PAGE, {**params, **change}, timeout=60)

    async def test_a_damaged_session_is_readable_to_its_front(self):
        filename, session_id, count = self.long_session(turns=300, tools=1, result_bytes=20)
        filename.write_bytes(filename.read_bytes()[:-30])
        client, marker, newest = await self.load(session_id, PAGES)
        self.assertEqual((marker["recovered"], marker["totalMessages"]), (True, count - 1))
        page = await client.request(transcript.PAGE, {
            "sessionId": session_id, "beforeEntryId": entries(newest)[0]["entryId"], "limit": 500}, timeout=60)
        self.assertEqual((page["recovered"], page["firstSequence"]), (True, 1))
        self.assertEqual([entry["sequence"] for entry in entries(page["updates"] + newest)], list(range(1, count)))

    async def test_a_short_session_is_replayed_completely(self):
        _, session_id, count = self.long_session(turns=3)
        _, marker, newest = await self.load(session_id, PAGES)
        self.assertEqual((marker["firstSequence"], marker["totalMessages"], len(entries(newest))), (1, count, count))
