"""Models that count their calls, against the pinned native release: each call keeps one id of its own."""
import asyncio
from collections import Counter
import contextlib
import json
import re
import sqlite3
import unittest

from native_support import EXECUTABLE, NativeSessions
from aelix_acp.runtime import transcript

PAGES = {"_meta": {transcript.META: transcript.PAGES}}
FORMS = {
    "session": "functions.bash:{made}",  # From 0 in every session.
    "process": "bash_{counted}",  # From 1 in every native process.
    "answer": "tool_{index}_bash",  # From 0 in every answer.
}


def cards(updates):
    """The id, command, last status and text of each call, in the order in which the cards opened."""
    found = {}
    for update in updates:
        if update.get("toolCallId", "").startswith("aelix-compact-"):
            continue
        if update.get("sessionUpdate") == "tool_call":
            if update["toolCallId"] in found:
                raise AssertionError(f"Two calls have the id {update['toolCallId']}")
            found[update["toolCallId"]] = dict(update)
        elif update.get("sessionUpdate") == "tool_call_update":
            found[update["toolCallId"]].update(update)
    return [(call_id, card["rawInput"]["command"], card["status"], card["content"][0]["content"]["text"].strip())
            for call_id, card in found.items()]


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeCallIdTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.form, self.counted = None, Counter()
        await super().asyncSetUp()
        self.client.permission = self.answer

    @staticmethod
    def answer(params):
        return "reject-once" if "NO" in params["toolCall"]["rawInput"]["command"] else "allow-once"

    def tool_calls(self, request, text, step):
        """`RUN_a+b RUN_c` asks for an answer with two commands, then for one with a third command."""
        groups = re.findall(r"RUN_(\S+)", text)
        if step >= len(groups):
            return []
        made = sum(len(message.get("tool_calls") or ()) for message in request["messages"])
        session = str(next(message["content"] for message in request["messages"] if message["role"] == "user"))
        calls = []
        for index, key in enumerate(groups[step].split("+")):
            self.counted[session] += 1
            call_id = FORMS[self.form].format(made=made + index, counted=self.counted[session], index=index)
            calls.append((call_id, "bash", {"command": f"echo OUT_{key}" + ("; sleep 60" if key == "SLOW" else "")}))
        return calls

    def updates(self, client, session_id, start=0):
        return [event["params"]["update"] for event in client.updates[start:]
                if event.get("method") == "session/update" and event["params"]["sessionId"] == session_id]

    async def turn(self, session_id, text, client=None):
        client = client or self.client
        start = len(client.updates)
        await self.prompt(session_id, text, client=client, **{"aelix/forkHead": text})
        return cards(self.updates(client, session_id, start))

    async def load(self, session_id, **options):
        client = await self.connect(**options)
        client.permission = self.answer
        await client.request("session/load", self.open_params(session_id), timeout=120)
        return client, cards(self.updates(client, session_id))

    async def test_every_call_has_one_id_live_in_the_history_and_after_a_restart(self):
        known = set()
        for self.form in FORMS:
            with self.subTest(self.form):
                self.counted.clear()
                live = {}
                for name in "AB":
                    session_id = await self.new_session()
                    live[session_id] = [
                        *await self.turn(session_id, f"RUN_{name}1+{name}2NO RUN_{name}3"),
                        *await self.turn(session_id, f"RUN_{name}4+{name}5")]
                    self.assertEqual([(command, status) for _, command, status, _ in live[session_id]], [
                        (f"echo OUT_{name}1", "completed"), (f"echo OUT_{name}2NO", "failed"),
                        (f"echo OUT_{name}3", "completed"), (f"echo OUT_{name}4", "completed"),
                        (f"echo OUT_{name}5", "completed")])
                    for _, command, status, text in live[session_id]:
                        self.assertEqual(status == "completed", command == f"echo {text}")
                asked = [(request["params"]["toolCall"]["toolCallId"], request["params"]["toolCall"]["rawInput"]["command"])
                         for request in self.client.requests if request["params"]["sessionId"] in live]
                self.assertEqual(asked, [card[:2] for calls in live.values() for card in calls])

                self.counted.clear()  # The next workers are new processes.
                await self.client.close()
                for session_id, before in live.items():
                    client, replayed = await self.load(session_id)
                    self.assertEqual(replayed, before)
                    before += await self.turn(session_id, "RUN_LATER", client)
                    # The model gets the ids that it gave.
                    sent = [call["id"] for message in self.model_requests[-1]["messages"]
                            for call in message.get("tool_calls") or ()]
                    self.assertEqual((len(sent), sent[0]), (len(before), FORMS[self.form].format(made=0, counted=1, index=0)))
                    self.assertFalse([call_id for call_id in sent if call_id.startswith("aelix-")])
                    await client.close()
                ids = [card[0] for calls in live.values() for card in calls]
                self.assertEqual((len(set(ids)), known & set(ids)), (12, set()))
                known.update(ids)
                self.client = await self.connect()
                self.client.permission = self.answer

    async def test_a_fork_has_its_own_ids_and_a_page_those_of_its_session(self):
        self.form = "session"
        parent = await self.new_session()
        live = [card for text in ("RUN_1", "RUN_2+3", "RUN_4") for card in await self.turn(parent, text)]
        forked = await self.client.request("session/fork", self.open_params(
            parent, **{"aelix/forkPoint": {"turn": "RUN_4"}}), timeout=120)
        await self.client.close()
        _, copied = await self.load(forked["sessionId"])
        self.assertEqual([card[1:] for card in copied], [card[1:] for card in live])
        self.assertFalse({card[0] for card in copied} & {card[0] for card in live})

        client, replayed = await self.load(parent, capabilities=PAGES)
        self.assertEqual(replayed, live)
        users = [update["_meta"][transcript.META]["entryId"] for update in self.updates(client, parent)
                 if update["sessionUpdate"] == "user_message_chunk"]
        page = await client.request(transcript.PAGE, {"sessionId": parent, "beforeEntryId": users[2]})
        self.assertEqual(cards(page["updates"]), live[:3])

    async def test_ids_after_a_stop_a_compaction_and_in_yolo(self):
        self.form = "answer"
        session_id = await self.new_session()
        live = await self.turn(session_id, "RUN_1")
        start = len(self.client.updates)
        slow = asyncio.create_task(self.prompt(session_id, "RUN_SLOW"))
        async with asyncio.timeout(30):
            while not any(update.get("status") == "in_progress" for update in self.updates(self.client, session_id, start)):
                await asyncio.sleep(0.05)
        await self.client.send({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": session_id}})
        self.assertEqual((await slow)["stopReason"], "cancelled")
        live += cards(self.updates(self.client, session_id, start))
        await self.prompt(session_id, "/compact")
        live += await self.turn(session_id, "RUN_2")
        asked = len(self.client.requests)
        await self.client.request("session/set_mode", {"sessionId": session_id, "modeId": "yolo"})
        live += await self.turn(session_id, "RUN_3NO RUN_4")
        self.assertEqual(len(self.client.requests), asked)
        self.assertEqual([(command, status) for _, command, status, _ in live], [
            ("echo OUT_1", "completed"), ("echo OUT_SLOW; sleep 60", "failed"), ("echo OUT_2", "completed"),
            ("echo OUT_3NO", "completed"), ("echo OUT_4", "completed")])
        await self.client.close()
        _, replayed = await self.load(session_id)
        self.assertEqual([card[:3] for card in replayed], [card[:3] for card in live])

    async def test_a_client_without_transcripts_gets_these_ids_too(self):
        self.form = "answer"
        await self.client.close()
        self.client = await self.connect(capabilities={})
        self.client.permission = self.answer
        session_id = await self.new_session()
        live = await self.turn(session_id, "RUN_1+2") + await self.turn(session_id, "RUN_3")
        await self.client.close()
        client, replayed = await self.load(session_id, capabilities={})
        self.assertEqual(replayed, live)
        await client.close()
        # Without a record, as for a session of the terminal client, the history of native is all there is.
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db, db:
            db.execute("DELETE FROM events WHERE session_id=?", (session_id,))
        loads = []
        for _ in range(2):
            client = await self.connect(capabilities={})
            await client.request("session/load", self.open_params(session_id), timeout=120)
            updates = [update for update in self.updates(client, session_id) if "toolCallId" in update]
            loads.append([(update["sessionUpdate"], update["toolCallId"]) for update in updates])
            await client.close()
        opened = [call_id for kind, call_id in loads[0] if kind == "tool_call"]
        self.assertEqual((len(set(opened)), loads[1]), (3, loads[0]))
        self.assertEqual([call_id for kind, call_id in loads[0] if kind == "tool_call_update"], opened)
        self.assertTrue(all(call_id.startswith("aelix-call-") for call_id in opened))

    async def test_records_of_an_earlier_adapter_still_find_their_calls(self):
        """They hold the model's own ids. What only they know of a call stays on its card."""
        self.form = "answer"
        session_id = await self.new_session()
        live = await self.turn(session_id, "RUN_1+2") + await self.turn(session_id, "RUN_3")
        await self.client.close()
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db, db:
            for (call_id, *_), raw in zip(live, ("tool_0_bash", "tool_1_bash", "tool_0_bash"), strict=True):
                db.execute("UPDATE events SET value=replace(value,?,?) WHERE session_id=?", (call_id, raw, session_id))
            for sequence, value in db.execute("SELECT sequence,value FROM events WHERE session_id=?", (session_id,)).fetchall():
                update = json.loads(value)
                if update.get("status") == "completed":
                    update["_meta"]["note"] = update["content"][0]["content"]["text"].strip()
                    db.execute("UPDATE events SET value=? WHERE sequence=?", (json.dumps(update), sequence))
        client, replayed = await self.load(session_id)
        self.assertEqual(replayed, live)
        noted = {update["toolCallId"]: update["_meta"].get("note") for update in self.updates(client, session_id)
                 if update["sessionUpdate"] == "tool_call"}
        self.assertEqual(noted, {call_id: text for call_id, _, _, text in live})


if __name__ == "__main__":
    unittest.main()
