"""One id for each tool call, also when the model counts its calls (runtime/call_ids.py)."""
import asyncio
import json
from types import SimpleNamespace
import unittest

from aelix_acp.runtime import child_relay, transcript
from aelix_acp.runtime.call_ids import PREFIX, unique, wire_id
from aelix_acp.runtime.children import ChildRoutes
from aelix_acp.runtime.subagents import META_KEY
from child_replay import native_row
from test_children import EPOCH, Base, frame, state

NATIVE = "11111111-2222-4333-8444-555555555555"


class RuleTests(unittest.TestCase):
    def test_a_random_id_stays(self):
        for call_id in (
                "toolu_01A09q90qw90lq917835lq9", "toolu_vrtx_01A09q90qw90lq917835lq9", "tooluse_kZJMlvQm-J6e_yJE5GIl7Q",
                "call_abc123DEF456ghi789JKL012", "call_AbCdEfGhIjKlMnOpQrStUvWx", "call_0f3b2c1d4e5f60718293",
                "call_abc123DEF456ghi789JKL012|fc_0f3b2c1d4e5f60718293a4b5c6d7e8f9", "call_0|fc_0f3b2c1d4e5f60718293a4b5",
                "chatcmpl-tool-0f3b2c1d4e5f60718293a4b5c6d7e8f9", "call_0_e2b0a8c2-8e2b-4a3c-9d3e-1f2a3b4c5d6e",
                "aelix-compact-0f3b2c1d4e5f60718293a4b5c6d7e8f9"):
            with self.subTest(call_id):
                self.assertEqual(wire_id(call_id, "bash", (NATIVE, "entry", 0)), call_id)

    def test_a_counted_or_short_id_is_replaced(self):
        long = "mcp__browser__takeScreenshotOfTheWholePage2"
        for call_id, name in (
                ("functions.bash:0", "bash"), ("bash_1", "bash"), ("tool_0_bash", "bash"), ("call_0", "bash"), ("0", "bash"),
                ("call_0|fc_0", "bash"), (f"functions.{long}:0", long), (f"{long}_12", long), ("functioncalltoolbash1", "bash"),
                ("getCurrentWeatherForecast0", "getCurrentWeatherForecast"),
                ("turn_12_message_3_call_0", "bash"), ("call_00000000000000000001", "bash"),
                # Random, but short or a number.
                ("call_x7k2m9qa", "bash"), ("VvvODy9mT", "bash"), ("call_function_2831dl5slpwu_1", "bash")):
            with self.subTest(call_id):
                shown = wire_id(call_id, name, (NATIVE, "entry", 0))
                self.assertRegex(shown, f"^{PREFIX}[0-9a-f]{{32}}$")
                self.assertTrue(unique(shown, name))  # It is not replaced again.

    def test_the_place_of_a_call_makes_its_id(self):
        places = [(NATIVE, "entry", 0), (NATIVE, "entry", 1), (NATIVE, "other", 0), ("fork", "entry", 0)]
        ids = [wire_id("call_0", "bash", place) for place in places]
        self.assertEqual(len(set(ids)), 4)
        self.assertEqual(ids, [wire_id("call_0", "bash", place) for place in places])
        self.assertNotIn(wire_id("call_1", "bash", places[0]), ids)
        self.assertNotEqual(wire_id("call_0", "bash", None), wire_id("call_0", "bash", None))


class LiveTests(Base):
    capabilities = {"aelix/nestedToolCalls": True}

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.session.controls.capabilities = {"version": 1, "methods": [transcript.METHOD]}

    async def answered(self, entry_id):
        """Native has stored an answer of the model: its calls start after this."""
        await self.feed({"type": "message_start", "message": {"role": "assistant"}},
                        {"type": "message_end", "message": {"role": "assistant"}, "transcript": {
                            "nativeSessionId": NATIVE, "bindingId": "b", "streamId": entry_id, "status": "stored",
                            "entryId": entry_id, "parentEntryId": None, "sequence": 1}})

    async def tool(self, kind, call_id, stream, name="bash", **fields):
        await self.feed({"type": f"tool_execution_{kind}", "toolCallId": call_id, "toolName": name, **fields,
                         "transcript": {"nativeSessionId": NATIVE, "bindingId": "b", "streamId": stream}})

    def opened(self):
        return [update["toolCallId"] for update in self.updates() if update["sessionUpdate"] == "tool_call"]

    async def test_two_calls_of_one_answer_with_one_id_end_on_their_own_cards(self):
        await self.answered("entry")
        await self.tool("start", "call_0", "s1", args={"command": "one"})
        await self.tool("start", "call_0", "s2", args={"command": "two"})
        await self.tool("end", "call_0", "s2", result={"content": "two"})
        await self.tool("end", "call_0", "s1", result={"content": "one"})
        first, second = self.opened()
        self.assertEqual([first, second], [wire_id("call_0", "bash", (NATIVE, "entry", count)) for count in (0, 1)])
        ended = [(update["toolCallId"], update["content"][0]["content"]["text"])
                 for update in self.updates() if update.get("status") == "completed"]
        self.assertEqual(ended, [(second, "two"), (first, "one")])
        # A frame that was shortened has no stream. The newest call with the id is meant.
        await self.feed({"type": "tool_execution_end", "toolCallId": "call_0", "isError": True})
        self.assertEqual((self.updates()[-1]["toolCallId"], self.updates()[-1]["status"]), (second, "failed"))

    async def test_a_question_ahead_of_its_start_waits_for_its_own_call(self):
        """The hook's channel can be faster than stdout. An earlier call has the same id."""
        asked = []

        async def client_request(method, params, **options):
            asked.append((params["toolCall"]["toolCallId"], params["toolCall"]["rawInput"]["command"]))
            return {"outcome": {"outcome": "selected", "optionId": "allow-once"}}
        self.server.client_request = client_request
        listener = await asyncio.start_server(self.session.permission, host="127.0.0.1", port=0)

        async def ask(command):
            reader, writer = await asyncio.open_connection(*listener.sockets[0].getsockname()[:2])
            writer.write(json.dumps({"toolCallId": "call_0", "name": "bash", "args": {"command": command}}).encode() + b"\n")
            answer = json.loads(await asyncio.wait_for(reader.readline(), 5))
            writer.close()
            await writer.wait_closed()
            return answer
        try:
            await self.answered("first")
            await self.tool("start", "call_0", "s1", args={"command": "one"})
            self.assertEqual(await ask("one"), {"allow": True})
            second = asyncio.create_task(ask("two"))
            await asyncio.sleep(0.1)
            self.assertEqual(len(asked), 1)
            await self.answered("second")
            await self.tool("start", "call_0", "s2", args={"command": "two"})
            self.assertEqual(await second, {"allow": True})
            # A call that another hook refused ends without a question.
            await self.tool("start", "call_0", "s3", args={"command": "three"})
            await self.tool("end", "call_0", "s3", isError=True, result={"content": "refused"})
            fourth = asyncio.create_task(ask("four"))
            await asyncio.sleep(0.1)
            self.assertEqual(len(asked), 2)
            await self.tool("start", "call_0", "s4", args={"command": "four"})
            self.assertEqual(await fourth, {"allow": True})
        finally:
            listener.close()
            await asyncio.wait_for(listener.wait_closed(), 5)
        first, second, _, fourth = self.opened()
        self.assertEqual(asked, [(first, "one"), (second, "two"), (fourth, "four")])

    async def test_a_child_stays_on_the_card_it_started_on(self):
        await self.answered("first")
        await self.tool("start", "tool_0_agent", "s1", name="agent", args={})
        await self.feed(state(parent="tool_0_agent"))
        await self.tool("end", "tool_0_agent", "s1", name="agent", result={"content": "started"})
        await self.answered("second")
        await self.tool("start", "tool_0_agent", "s2", name="agent", args={})
        await self.feed(state(child="sub-2", parent="tool_0_agent"), frame("tool_start", seq=2, callId="c", name="read", args=""))
        first, second = self.opened()[:2]
        nested = next(update for update in self.updates() if update["toolCallId"] == "sub-1:c")
        self.assertEqual(nested["_meta"]["parentToolCallId"], first)
        row = SimpleNamespace(session=self.session)
        rows = [child_relay.ChildBinding.row(row, native_row(child, parentToolCallId="tool_0_agent"), EPOCH)
                for child in ("sub-1", "sub-2")]
        self.assertEqual([listed["parentToolCallId"] for listed in rows], [first, second])
        await self.feed(state(seq=3, parent="tool_0_agent", value="done", end="completed"))
        children = {update["toolCallId"]: [(child["id"], child.get("end")) for child in update["_meta"][META_KEY]["children"]]
                    for update in self.updates() if META_KEY in update.get("_meta", {})}
        self.assertEqual(children, {first: [("sub-1", "completed")], second: [("sub-2", None)]})
        # Native still lists the ended child.
        listed = child_relay.ChildBinding.row(row, native_row("sub-1", parentToolCallId="tool_0_agent"), EPOCH)
        self.assertEqual(listed["parentToolCallId"], first)

    async def test_a_call_that_native_did_not_store_has_a_random_id(self):
        for _ in range(2):
            await self.tool("start", "call_0", "s", args={})
            await self.tool("end", "call_0", "s", result={"content": "done"})
        self.assertEqual(len(set(self.opened())), 2)
        self.assertEqual([update["toolCallId"] for update in self.updates()][1::2], self.opened())


class RoutesTests(unittest.TestCase):
    def test_the_cards_of_children_are_bounded(self):
        routes = ChildRoutes()
        for index in range(200):
            routes.call_started("call_0", f"card-{index}")
            routes.accept("state", state(child=f"sub-{index}", parent="call_0")["data"])
        self.assertEqual(len(routes.cards), 128)
        self.assertEqual(routes.card_of("call_0", (EPOCH, "sub-150")), "card-150")


if __name__ == "__main__":
    unittest.main()
