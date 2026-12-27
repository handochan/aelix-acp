"""Forks at an earlier native entry, against the pinned native release."""
import json
from types import SimpleNamespace
import unittest

from native_support import EXECUTABLE, NativeSessions
from aelix_acp.runtime.forks import requested_point
from aelix_acp.wire.errors import FORK_HEAD_CHANGED, ProtocolError

META = "aelix/transcript"
POINT = "aelix/forkPoint"


class ForkPointRequestTests(unittest.TestCase):
    def test_a_request_names_one_exact_reference(self):
        entry = {"nativeSessionId": "native", "entryId": "4ad1b348"}
        self.assertIsNone(requested_point({"aelix/expectedHead": "turn"}))
        self.assertEqual(requested_point({POINT: entry}), entry)
        self.assertEqual(requested_point({POINT: {"turn": "turn-1"}}), {"turn": "turn-1"})
        for metadata in ({POINT: None}, {POINT: {}}, {POINT: {"entryId": "4ad1b348"}}, {POINT: {"turn": ""}},
                         {POINT: {"turn": 1}}, {POINT: {"turn": "x" * 129}}, {POINT: {**entry, "turn": "turn-1"}},
                         {POINT: {**entry, "extra": "x"}}, {POINT: entry, "aelix/expectedHead": "turn"}):
            with self.subTest(metadata=metadata), self.assertRaises(ProtocolError) as error:
                requested_point(metadata)
            self.assertEqual(error.exception.code, -32602)


    @unittest.skipUnless(EXECUTABLE, "The cut runs inside the pinned native release")
    def test_the_cut_ends_before_anything_new_for_the_model(self):
        from aelix_acp.bridge import cut_after

        def entry(identifier, kind, role=None):
            return SimpleNamespace(id=identifier, type=kind, message=SimpleNamespace(role=role))

        reply = entry("reply", "message", "assistant")
        for kind in ("model_change", "thinking_level_change", "compaction", "custom", "label"):
            self.assertEqual(cut_after([reply, entry("next", kind)], "reply"), "next", kind)
        self.assertEqual(cut_after([reply, entry("next", "message", "toolResult")], "reply"), "next")
        for kind, role in (("custom_message", None), ("branch_summary", None), ("message", "user"), ("message", "assistant")):
            path = [reply, entry("setting", "model_change"), entry("next", kind, role), entry("last", "compaction")]
            self.assertEqual(cut_after(path, "reply"), "setting", (kind, role))
        self.assertIsNone(cut_after([entry("reply", "custom")], "reply"))


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeForkPointTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    def stored(self, role):
        """Coordinates of this connection's stored live messages of one role, in order."""
        found = [event["params"] for event in self.client.updates if event["method"] == "_aelix/transcript/settled"]
        return [{key: event[key] for key in ("nativeSessionId", "entryId")} for event in found
                if event["role"] == role and event["status"] == "stored"]

    async def fork(self, session_id, point):
        result = await self.client.request("session/fork", self.open_params(session_id, **{POINT: point}), timeout=120)
        return result["sessionId"]

    async def refused(self, session_id, point):
        with self.assertRaises(RuntimeError) as error:
            await self.fork(session_id, point)
        error = json.loads(str(error.exception))
        self.assertEqual((error["code"], error["data"]["kind"]), (FORK_HEAD_CHANGED, "fork_point_unavailable"))

    def measurement(self, session_id):
        return json.loads(self.row("SELECT value FROM preferences WHERE session_id=?", session_id)[0]).get("lastContextMeasurement")

    async def test_fork_at_an_earlier_reply_keeps_only_the_path_through_it(self):
        self.assertEqual(self.client.initialize_result["agentCapabilities"]["sessionCapabilities"]["fork"],
                         {"_meta": {"aelix/expectedHead": 1, POINT: 1}})
        parent = await self.new_session()
        for text in ("첫 질문", "둘째 질문", "셋째 질문"):
            await self.prompt(parent, text, **{"aelix/forkHead": text})
        source = self.native_file(parent)
        before = source.read_bytes()
        first, second, _ = self.stored("assistant")

        child = await self.fork(parent, second)
        target = self.native_file(child)
        header = self.native_entries(target)[0]
        self.assertNotEqual(header["id"], second["nativeSessionId"])
        self.assertEqual(header["parentSession"], str(source))
        copied = [("user", "첫 질문"), ("assistant", "REPLY 첫 질문"), ("user", "둘째 질문"), ("assistant", "REPLY 둘째 질문")]
        self.assertEqual(self.native_texts(target), copied)

        # A turn reference stays valid after later turns, where the HEAD digest no longer matches.
        by_turn = await self.fork(parent, {"turn": "첫 질문"})
        self.assertEqual(self.native_texts(self.native_file(by_turn)), copied[:2])
        with self.assertRaisesRegex(RuntimeError, "fork_head_changed"):
            await self.client.request("session/fork", self.open_params(parent, **{"aelix/expectedHead": "첫 질문"}))
        self.assertEqual(source.read_bytes(), before)

        # The model gets exactly the visible prefix, now and after a restart.
        await self.prompt(child, "자식 질문")
        context = json.dumps(self.model_requests[-1]["messages"], ensure_ascii=False)
        self.assertIn("둘째 질문", context)
        self.assertNotIn("셋째 질문", context)
        await self.client.close()
        self.client = await self.connect()
        loaded = await self.client.request("session/load", self.open_params(child), timeout=120)
        self.assertEqual(loaded["_meta"][META]["totalMessages"], 6)
        self.assertNotIn("셋째 질문", self.client.text())
        self.assertIn("REPLY 자식 질문", self.client.text())
        # The child copied the entry itself, so it can be forked at the same place.
        again = await self.fork(child, {**first, "nativeSessionId": header["id"]})
        self.assertEqual(self.native_texts(self.native_file(again)), copied[:2])

    async def test_a_cut_at_a_tool_call_keeps_its_result(self):
        parent = await self.new_session()
        await self.prompt(parent, "USE_TOOL 설정 확인")
        await self.prompt(parent, "다음 질문")
        call = self.stored("assistant")[0]
        child = self.native_texts(self.native_file(await self.fork(parent, call)))
        self.assertEqual([role for role, _ in child], ["user", "assistant", "toolResult"])
        self.assertEqual(child[1][1], "CHECKING")

        # A user entry is a cut of its own: nothing that answered it comes along.
        question = self.stored("user")[1]
        child = self.native_texts(self.native_file(await self.fork(parent, question)))
        self.assertEqual(child[-1], ("user", "다음 질문"))
        self.assertEqual(len(child), 5)

    async def test_a_cut_keeps_what_was_recorded_before_the_next_message(self):
        parent = await self.new_session()
        await self.prompt(parent, "첫 질문")
        await self.client.request("session/set_config_option", {
            "sessionId": parent, "configId": "model", "value": "fixture/two"})
        await self.prompt(parent, "둘째 질문")
        first, last = self.stored("assistant")
        entries = self.native_entries(self.native_file(parent))
        for point, size in ((first, next(index for index, entry in enumerate(entries)
                                         if entry.get("message", {}).get("content") == [
                                             {"text": "둘째 질문", "text_signature": "", "type": "text"}])),
                            (last, len(entries))):
            child = await self.fork(parent, point)
            self.assertEqual(self.native_entries(self.native_file(child))[1:], entries[1:size])
            await self.prompt(child, "자식 질문")
            self.assertEqual(self.model_requests[-1]["model"], "two")

    async def test_only_a_turn_that_stored_a_message_has_a_reference(self):
        parent = await self.new_session()
        await self.prompt(parent, "첫 질문", **{"aelix/forkHead": "first"})
        await self.prompt(parent, "/compact", **{"aelix/forkHead": "compact"})
        with self.assertRaises(RuntimeError):
            await self.prompt(parent, "REFUSE", **{"aelix/forkHead": "failed"})
        await self.prompt(parent, "다음 질문", **{"aelix/forkHead": "next"})
        await self.refused(parent, {"turn": "compact"})
        failed = self.native_texts(self.native_file(await self.fork(parent, {"turn": "failed"})))
        self.assertEqual([text for role, text in failed if role == "user"], ["첫 질문", "REFUSE"])

        # A reference belongs to the ACP session whose turn it names.
        other = await self.new_session()
        await self.prompt(other, "다른 세션", **{"aelix/forkHead": "first"})
        child = await self.fork(parent, {"turn": "first"})
        for session, question in ((child, "첫 질문"), (await self.fork(other, {"turn": "first"}), "다른 세션")):
            self.assertEqual(self.native_texts(self.native_file(session))[0], ("user", question))
        await self.refused(child, {"turn": "first"})

        # The parent measured a longer context than this child has. A HEAD fork has the same.
        self.assertIsNotNone(self.measurement(parent))
        self.assertIsNone(self.measurement(child))
        whole = await self.client.request("session/fork", self.open_params(parent, **{"aelix/expectedHead": "next"}), timeout=120)
        self.assertEqual(self.measurement(whole["sessionId"]), self.measurement(parent))

    async def test_a_point_off_the_current_branch_leaves_no_child(self):
        parent = await self.new_session()
        await self.prompt(parent, "남는 질문", **{"aelix/forkHead": "kept"})
        await self.prompt(parent, "되돌린 질문", **{"aelix/forkHead": "rewound"})
        kept, rewound = self.stored("assistant")
        source = self.native_file(parent)
        await self.client.close()
        # What the terminal client writes when it moves back to an earlier reply.
        leaf = self.native_entries(source)[-1]["id"]
        with source.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"type": "leaf", "id": "ffffff01", "parentId": leaf, "targetId": kept["entryId"],
                                     "timestamp": "2026-12-27T00:00:00.000Z"}) + "\n")
        before = source.read_bytes()
        self.client = await self.connect()
        setting = next(entry for entry in self.native_entries(source)[1:] if entry["type"] != "message")
        for point in (rewound, {"turn": "rewound"}, {"turn": "unknown"}, {**kept, "entryId": "00000000"},
                      {**kept, "entryId": setting["id"]}, {**kept, "nativeSessionId": "another-session"}):
            with self.subTest(point=point):
                await self.refused(parent, point)
        self.assertEqual(list(source.parent.glob("*.jsonl")), [source])
        self.assertIsNone(self.row("SELECT 1 FROM pending_forks"))
        self.assertEqual(source.read_bytes(), before)
        child = await self.fork(parent, {"turn": "kept"})
        self.assertEqual(self.native_texts(self.native_file(child))[-1], ("assistant", "REPLY 남는 질문"))

        await self.client.request("session/delete", {"sessionId": parent})
        self.assertIsNone(self.row("SELECT 1 FROM fork_points WHERE session_id=?", parent))
