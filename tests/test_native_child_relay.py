"""Studio S3 against a real Aelix worker and a local scripted model (ACP #66)."""
import asyncio
import unittest

import test_native_children as native

PREFIX = "_aelix/session/"
RELAY = "aelix/sessionRelay"
H2 = {"aelix/nestedToolCalls": True, "aelix/notices": True, "aelix/childApprovals": True,
      RELAY: {"version": 1, "notifications": True}}
BINDING = "native-binding"


@unittest.skipUnless(native.EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeChildRelayTests(native.NativeChildrenTests):
    """The scripted model and helpers of the direct children tests, with their tests left out."""

    vars().update({name: None for name in dir(native.NativeChildrenTests) if name.startswith("test_")})
    tasks = ("CHILD_HOLD", "CHILD_WRITE child.txt")

    async def parent_turn(self, request):
        """SPAWN_EACH: one background child per task, each from its own `agent` call."""
        messages = request["messages"]
        asked = max((n for n, message in enumerate(messages) if message.get("role") == "user"), default=0)
        if "SPAWN_EACH" not in native.text_of(messages[asked]):
            return await super().parent_turn(request)
        done = sum(message.get("role") == "tool" for message in messages[asked:])
        if done < len(self.tasks):
            return self.call("agent", {"profile": "worker", "action": "spawn", "task": self.tasks[done]})
        return {"role": "assistant", "content": "PARENT_DONE"}, "stop"

    async def open_bound(self, mode="default", **options):
        self.client = await native.AcpClient.start(
            self.root, native.EXECUTABLE, capabilities={"_meta": dict(H2)},
            adapter_args=["--enable-agents", "--permission-mode", mode], **options)
        self.clients.append(self.client)
        opened = await self.client.request("session/new", {
            "cwd": str(self.root), "mcpServers": [], "_meta": {RELAY: {"bindingId": BINDING}}}, timeout=120)
        self.session = opened["sessionId"]
        return opened["_meta"][RELAY]

    async def relay(self, name, payload=None, timeout=60):
        return await self.client.request(PREFIX + name, {"sessionId": self.session, "bindingId": BINDING,
                                                         "payload": {} if payload is None else payload}, timeout=timeout)

    def notified(self, name):
        return [event["params"]["payload"] for event in self.client.updates if event.get("method") == PREFIX + name]

    async def rows(self):
        listed = await self.relay("children/list")
        return listed["epoch"], {row["id"]: row for row in listed["children"]}

    async def every_event(self, epoch, child_id):
        events, after = [], None
        while True:
            page = await self.relay("children/events", {"epoch": epoch, "childId": child_id,
                                                        **({} if after is None else {"afterSeq": after})})
            events += page["events"]
            if not page["hasMore"]:
                return events, page
            after = page["events"][-1]["data"]["seq"]

    def hold_child_questions(self):
        """Allow the parent's own calls. A child's question waits for the returned future."""
        self.question = asyncio.get_running_loop().create_future()
        answer = asyncio.get_running_loop().create_future()

        async def permission(params):
            if "aelix/child" not in params["toolCall"].get("_meta", {}):
                return "allow-once"
            if not self.question.done():
                self.question.set_result(params)
            return await answer
        self.client.permission = permission
        return answer

    async def test_two_children_of_one_parent_are_listed_read_and_asked_for(self):
        echo = await self.open_bound()
        answer = self.hold_child_questions()
        self.assertEqual(echo["bindingId"], BINDING)
        self.assertLessEqual({PREFIX + "children/list", PREFIX + "children/events"}, set(echo["requests"]))
        self.assertIn(PREFIX + "children/activity", echo["notifications"])

        await self.prompt("SPAWN_EACH")
        question = await asyncio.wait_for(self.question, 60)
        epoch, rows = await self.rows()
        self.assertTrue((await self.relay("children/list"))["childApprovals"])
        self.assertEqual(len(rows), 2, rows)
        calls = {update["toolCallId"] for update in self.updates() if update.get("title") == "agent"
                 and update.get("sessionUpdate") == "tool_call"}
        self.assertEqual({row["parentToolCallId"] for row in rows.values()}, calls)
        self.assertEqual({row["state"] for row in rows.values()}, {"running"})

        # The question names the child that asked and the card it nests under.
        child = question["toolCall"]["_meta"]["aelix/child"]
        self.assertEqual((child["epoch"], question["toolCall"]["_meta"]["parentToolCallId"]),
                         (epoch, rows[child["id"]]["parentToolCallId"]))
        self.assertFalse((self.root / "child.txt").exists())
        answer.set_result("allow-once")
        await self.until(lambda: any(row["id"] == child["id"] and row["end"] == "completed"
                                     for payload in self.notified("children/activity")
                                     for row in payload.get("children", ())))
        self.assertEqual((self.root / "child.txt").read_text(), "child")

        events, page = await self.every_event(epoch, child["id"])
        kinds = [event["event"] for event in events]
        self.assertEqual([event["data"]["seq"] for event in events], list(range(1, page["nextSeq"])))
        self.assertEqual((kinds[0], events[0]["data"]["state"], events[-1]["data"]["end"]), ("state", "starting", "completed"))
        self.assertEqual([event["data"]["step"] for event in events if event["event"] == "approval"], ["asked", "allowed"])
        self.assertEqual((kinds.count("tool_start"), kinds.count("tool_end")), (1, 1))
        # The other child is still held, and its records are its own.
        (held,) = rows.keys() - {child["id"]}
        others, _ = await self.every_event(epoch, held)
        self.assertEqual({event["data"]["id"] for event in others}, {held})
        after = (await self.rows())[1]
        self.assertEqual((after[held]["end"], after[child["id"]]["end"]), (None, "completed"))
        ahead = await self.relay("children/events", {"epoch": epoch, "childId": held, "afterSeq": after[held]["seq"] + 50})
        self.assertEqual(ahead, {"accepted": False, "reason": "invalid-cursor"})
        self.assertEqual((await self.error_of(self.relay("children/events", {"epoch": epoch, "childId": "sub-000000000000"}
                                                         )))["code"], -33102)


if __name__ == "__main__":
    unittest.main()
