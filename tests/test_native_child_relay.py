"""Studio S3 against a real Aelix worker and a local scripted model (ACP #66)."""
import asyncio
import itertools
import json
import os
from pathlib import Path
import unittest

import test_native_children as native

PREFIX = "_aelix/session/"
RELAY = "aelix/sessionRelay"
H2 = {"aelix/nestedToolCalls": True, "aelix/notices": True, "aelix/childApprovals": True,
      RELAY: {"version": 1, "notifications": True}}
BINDING = "native-binding"
CHANGING = {"accepted": False, "reason": "session-changing"}
STALE = {"accepted": False, "reason": "stale-epoch"}
# An extension whose command rebuilds the session from inside commands/run.
AGAIN = '''import asyncio
from pathlib import Path
def setup(api):
    async def again(args, ctx):
        Path(ctx.cwd, "again.started").touch()
        await asyncio.sleep(0.5)
        await ctx.reload()
    async def reload_later(ctx):
        while not Path(ctx_cwd[0], "later.go").exists():
            await asyncio.sleep(0.01)
        await ctx.reload()
        Path(ctx_cwd[0], "later.done").touch()
    ctx_cwd, kept = [None], []
    async def later(args, ctx):
        ctx_cwd[0] = ctx.cwd
        kept.append(asyncio.get_running_loop().create_task(reload_later(ctx)))
    api.register_command("again", description="Reload", handler=again)
    api.register_command("later", description="Reload after the command was answered", handler=later)
'''

# Every Python of a worker loads this, a delegated agent too. It hides the packages that only
# native's `tui` extra installs, so the worker is one with native's core packages alone.
CORE_ONLY = '''from importlib.machinery import PathFinder
find_spec = PathFinder.find_spec
PathFinder.find_spec = staticmethod(
    lambda name, *rest: None if name in ("prompt_toolkit", "rich", "wcwidth") else find_spec(name, *rest))
'''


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

    keys = itertools.count(1)

    async def open_bound(self, mode="default", **options):
        self.client = await native.AcpClient.start(
            self.root, native.EXECUTABLE, capabilities={"_meta": dict(H2)},
            adapter_args=["--enable-agents", "--permission-mode", mode], **options)
        self.clients.append(self.client)
        opened = await self.client.request("session/new", {
            "cwd": str(self.root), "mcpServers": [], "_meta": {RELAY: {"bindingId": BINDING}}}, timeout=120)
        self.session = opened["sessionId"]
        return opened["_meta"][RELAY]

    async def relay(self, name, payload=None, timeout=60, session=None, binding=BINDING):
        return await self.client.request(PREFIX + name, {"sessionId": session or self.session, "bindingId": binding,
                                                         "payload": {} if payload is None else payload}, timeout=timeout)

    def write(self, name, epoch, child_id, **options):
        """One individual write under a fresh key."""
        text = {"text": options.pop("text")} if "text" in options else {}
        return self.relay("children/" + name, {
            "epoch": epoch, "childId": child_id, "requestId": f"019aa111-0000-7000-8000-{next(self.keys):012x}", **text},
            **options)

    async def held(self, *tasks):
        """Background children that wait inside their first model call, by their task."""
        self.tasks, known = tasks, set((await self.rows())[1])
        await self.prompt("SPAWN_EACH")
        await self.until(lambda: len(self.started) >= len(tasks))
        epoch, rows = await self.rows()
        self.started.clear()
        return epoch, [child_id for child_id in rows if child_id not in known]

    async def child_turn(self, request):
        self.started.add(native.text_of(next(m for m in request["messages"] if m.get("role") == "user")))
        return await super().child_turn(request)

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.started = set()

    async def ended(self, child_id):
        """The end native published for `child_id`."""
        def end():
            return next((row["end"] for payload in self.notified("children/activity") for row in payload.get("children", ())
                         if row["id"] == child_id and row["end"] is not None), None)
        await self.until(end)
        return end()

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

    async def test_a_child_can_only_ask_with_the_packages_of_natives_tui_extra(self):
        """REQUIRED IN A BUNDLE: `prompt_toolkit`, `rich` and `wcwidth`. Without them no child can ask.

        v0.1.1 loads its terminal dialog on the way to a child's question. CI installs the extra, so
        the other tests have the packages. If the child does ask here one day, native needs them no
        longer: remove the requirement from docs/studio-integration.md and README.md too.
        """
        packages = self.root / "core-only"
        packages.mkdir()
        (packages / "sitecustomize.py").write_text(CORE_ONLY, encoding="utf-8")
        source = Path(__file__).resolve().parents[1] / "src"
        self.tasks = ("CHILD_WRITE child.txt",)
        await self.open_bound(extra_env={"PYTHONPATH": os.pathsep.join((str(packages), str(source)))})
        self.hold_child_questions()
        await self.prompt("SPAWN_EACH")
        epoch, (child,) = await self.rows()
        self.assertEqual(await self.ended(child), "failed")
        events, _ = await self.every_event(epoch, child)
        self.assertIn("No module named 'prompt_toolkit'", events[-1]["data"]["reason"])
        # The refusal is safe: the call that needed an answer did not run.
        self.assertFalse(self.question.done())
        self.assertFalse((self.root / "child.txt").exists())

    async def test_a_write_reaches_the_chosen_child_of_its_own_parent_alone(self):
        await self.open_bound("yolo")
        epoch, (first, second) = await self.held("CHILD_HOLD first", "CHILD_HOLD second")
        # Another parent in the same adapter has a child of its own.
        opened = await self.client.request("session/new", {
            "cwd": str(self.root), "mcpServers": [], "_meta": {RELAY: {"bindingId": "other-binding"}}}, timeout=120)
        self.session, parent = opened["sessionId"], self.session
        self.assertEqual((await self.relay("children/list", binding="other-binding"))["children"], [])
        self.session = parent
        for name, fields in (("steer", {"text": "NOT_YOURS"}), ("wrap-up", {}), ("stop", {})):
            self.assertEqual(await self.write(name, epoch, first, session=opened["sessionId"], binding="other-binding",
                                              **fields), STALE)

        # A parent turn holds the lock and the lease meanwhile.
        turn = asyncio.create_task(self.prompt("PARENT_HOLD"))
        await self.until(lambda: self.parent_requests)
        steer = await self.write("steer", epoch, first, text="STEER_FIRST")
        self.assertEqual(steer, {"outcome": "queued", "phase": "streaming", "verb": "steer", "ended": False, "reason": None})
        wrap = await self.write("wrap-up", epoch, first)
        self.assertEqual((wrap["outcome"], wrap["verb"]), ("queued", "wrap_up"))
        self.assertIn((await self.write("stop", epoch, second))["state"], ("running", "stopped"))
        self.assertEqual(await self.ended(second), "stopped")
        self.assertEqual((await self.rows())[1][first]["end"], None)
        self.child_gate.set()
        self.assertEqual(await self.ended(first), "wrapped_up")
        steered = [native.text_of(next(m for m in request["messages"] if m.get("role") == "user"))
                   for request in self.child_requests if "STEER_FIRST" in json.dumps(request["messages"])]
        self.assertEqual(set(steered), {"Task: CHILD_HOLD first"})
        self.assertNotIn("NOT_YOURS", json.dumps(self.child_requests))
        self.assertEqual(await self.write("stop", epoch, second), {"accepted": False, "reason": "ended"})
        self.parent_gate.set()
        self.assertEqual(await turn, {"stopReason": "end_turn"})

    async def test_an_id_never_reaches_the_hub_after_a_reload(self):
        await self.open_bound("yolo")
        old_epoch, (old,) = await self.held("CHILD_HOLD old")
        # Both orders of the two lines, back to back. The direct action has no fence, so it shows native's own.
        reload = asyncio.create_task(self.manage("resources/reload"))
        await asyncio.sleep(0)
        fenced = asyncio.create_task(self.write("stop", old_epoch, old))
        bare = await self.error_of(self.manage("children/stop", {"id": old}))
        self.assertEqual(await fenced, CHANGING)
        self.assertEqual(bare["code"], -32603)
        await reload
        self.assertEqual(await self.ended(old), "stopped")  # The reload ends the old build's children.
        self.assertIn(await self.write("stop", old_epoch, old), (CHANGING, STALE))
        await self.until(lambda: {"epoch": old_epoch, "resync": True} in self.notified("children/activity"))

        epoch, (new,) = await self.held("CHILD_HOLD new")
        self.assertNotEqual(epoch, old_epoch)
        self.assertNotEqual(new, old)
        for name, fields in (("steer", {"text": "TO_THE_OLD_ONE"}), ("wrap-up", {}), ("stop", {})):
            self.assertEqual(await self.write(name, old_epoch, old, **fields), STALE)
            self.assertEqual((await self.error_of(self.write(name, epoch, old, **fields)))["code"], -33102)
        bare = await self.error_of(self.manage("children/stop", {"id": old}))
        self.assertIn("no agent", bare["message"])  # The new hub does not hold the old id.
        self.assertEqual((await self.rows())[1][new]["state"], "running")

        # Stop first, then the reload: native admits the stop on the hub that has the child.
        stop = asyncio.create_task(self.write("stop", epoch, new))
        await asyncio.sleep(0)
        reload = asyncio.create_task(self.manage("resources/reload"))
        self.assertIn((await stop)["state"], ("running", "stopped"))
        await reload
        self.assertEqual(await self.ended(new), "stopped")
        self.assertNotIn("TO_THE_OLD_ONE", json.dumps(self.child_requests))

    async def test_a_command_that_reloads_admits_no_write_until_native_names_its_epoch(self):
        extension = self.root / "again.py"
        extension.write_text(AGAIN, encoding="utf-8")
        await self.open_bound("yolo", extensions=(extension,))
        epoch, (child,) = await self.held("CHILD_HOLD one")
        command = asyncio.create_task(self.prompt("/again"))
        await self.until((self.root / "again.started").exists)
        answers = []
        while not command.done():
            answers.append(await self.write("steer", epoch, child, text="DURING_THE_RELOAD"))
            await asyncio.sleep(0.02)  # A binding keeps 256 receipts, refusals included.
        self.assertEqual(await command, {"stopReason": "end_turn"})
        self.assertGreater(answers.count(CHANGING), 1)
        answers.append(await self.write("steer", epoch, child, text="DURING_THE_RELOAD"))
        self.assertTrue(all(answer in (CHANGING, STALE) for answer in answers), answers)
        self.assertNotIn("DURING_THE_RELOAD", json.dumps(self.child_requests))
        renewed, rows = await self.rows()
        self.assertNotEqual(renewed, epoch)
        self.assertNotIn(child, rows)
        self.assertEqual(await self.write("stop", epoch, child), STALE)

    async def test_a_reload_no_command_announces_still_reaches_no_other_child(self):
        """An extension may keep its command's context and reload once ACP has seen the command answered."""
        extension = self.root / "again.py"
        extension.write_text(AGAIN, encoding="utf-8")
        await self.open_bound("yolo", extensions=(extension,))
        epoch, (child,) = await self.held("CHILD_HOLD one")
        await self.prompt("/later")
        await self.rows()  # Native names its epoch again, so the fence is open.
        (self.root / "later.go").touch()
        answers = []
        while not (self.root / "later.done").exists():
            try:
                answers.append(await self.write("steer", epoch, child, text="DURING_THE_RELOAD"))
            except RuntimeError as failure:
                answers.append(json.loads(str(failure))["code"])
            await asyncio.sleep(0.02)
        ended = {"accepted": False, "reason": "ended"}
        self.assertIn(await self.write("steer", epoch, child, text="AFTER_THE_RELOAD"), (ended, STALE))
        known = [answer for answer in answers if isinstance(answer, dict) and "outcome" not in answer]
        self.assertTrue(all(answer in (ended, CHANGING, STALE) for answer in known), answers)
        self.assertLessEqual({answer for answer in answers if isinstance(answer, int)}, {-33100})
        renewed, (other,) = await self.held("CHILD_HOLD two")
        self.assertNotEqual((renewed, other), (epoch, child))
        self.assertEqual(await self.write("stop", epoch, child), STALE)
        self.assertEqual((await self.rows())[1][other]["state"], "running")
        self.child_gate.set()
        self.assertEqual(await self.ended(other), "completed")
        reached = [native.text_of(next(m for m in request["messages"] if m.get("role") == "user"))
                   for request in self.child_requests if "_THE_RELOAD" in json.dumps(request["messages"])]
        self.assertNotIn("Task: CHILD_HOLD two", reached)

    async def test_a_waiting_notice_gets_a_new_key_after_a_reload_no_command_announces(self):
        """Native tells the new build's listener what still waits. The key of the old hub ends with it."""
        extension = self.root / "again.py"
        extension.write_text(AGAIN, encoding="utf-8")
        await self.open_bound("yolo", extensions=(extension,))
        epoch, _ = await self.held("CHILD_HOLD one")
        await self.prompt("/later")
        await self.rows()
        self.child_gate.set()
        await self.until(lambda: self.notified("children/notice"))
        (self.root / "later.go").touch()
        await self.until((self.root / "later.done").exists)
        self.assertNotEqual((await self.rows())[0], epoch)
        await self.until(lambda: len(self.notified("children/notice")) == 2)
        old, renewed = ({"requestId": notice["requestId"]} for notice in self.notified("children/notice"))
        self.assertEqual((await self.relay("children/list"))["notice"], renewed)
        self.assertEqual(await self.relay("children/notices", old), {"accepted": False, "reason": "stale-wake"})
        drained = await self.relay("children/notices", renewed, timeout=120)
        self.assertEqual((drained["started"], drained["placed"], drained["remaining"]), (True, 1, 0))

    async def test_a_finished_background_child_wakes_its_parent_once(self):
        echo = await self.open_bound("yolo")
        self.assertIn(PREFIX + "children/notices", echo["requests"])
        self.assertIn(PREFIX + "children/notice", echo["notifications"])
        await self.held("CHILD_HOLD first")
        self.child_gate.set()
        await self.until(lambda: self.notified("children/notice"))
        (notice,) = self.notified("children/notice")
        self.assertEqual((notice["event"], notice["data"]), ("queued", {}))
        self.assertEqual((await self.relay("children/list"))["notice"], {"requestId": notice["requestId"]})

        # Two tabs, one key, one native turn. Its output names the request that started it.
        wake = {"requestId": notice["requestId"]}
        turns = len(self.parent_requests)
        first = asyncio.create_task(self.relay("children/notices", wake, timeout=120))
        await asyncio.sleep(0)
        origin = self.client.counter
        second = await self.relay("children/notices", wake, timeout=120)
        self.assertEqual(await first, second)
        self.assertEqual({key: second[key] for key in ("started", "reason", "remaining", "stopReason")},
                         {"started": True, "reason": None, "remaining": 0, "stopReason": "end_turn"})
        self.assertGreaterEqual(second["placedInTurn"], second["placed"])
        self.assertGreaterEqual(second["placed"], 1)
        self.assertEqual((self.root / "notice.txt").read_text(), "notice")
        self.assertEqual(len(self.parent_requests) - turns, 2)  # The tool call and the answer after it.
        marked = [event["params"]["update"] for event in self.client.updates if event.get("method") == "session/update"
                  and event["params"].get("_meta") == {"aelix/noticeTurn": {"requestId": origin}}]
        self.assertIn("PARENT_DONE", "".join(update.get("content", {}).get("text", "") for update in marked
                                             if update["sessionUpdate"] == "agent_message_chunk"))
        written = {update["toolCallId"] for update in self.updates() if update.get("title") == "write"}
        self.assertLessEqual(written, {update.get("toolCallId") for update in marked})
        self.assertEqual([event for event in self.client.updates if event.get("method") == "_aelix/notice"], [])
        self.assertEqual(await self.relay("requests/lookup", wake), {"status": "completed", "result": second})
        self.assertIsNone((await self.relay("children/list"))["notice"])

        # During a parent turn the wake is busy, keeps its key and works after that turn.
        self.child_gate.clear()
        await self.held("CHILD_HOLD second")
        turns = len(self.parent_requests)
        turn = asyncio.create_task(self.prompt("PARENT_HOLD"))
        await self.until(lambda: len(self.parent_requests) > turns)
        self.child_gate.set()
        await self.until(lambda: len(self.notified("children/notice")) == 2)
        wake = {"requestId": self.notified("children/notice")[-1]["requestId"]}
        self.assertEqual(await self.relay("children/notices", wake), {"accepted": False, "reason": "busy"})
        self.assertEqual(await self.relay("requests/lookup", wake), {"status": "unavailable"})
        self.parent_gate.set()
        self.assertEqual(await turn, {"stopReason": "end_turn"})
        after = await self.relay("children/notices", wake, timeout=120)
        self.assertTrue(after["started"] or after["reason"] == "nothing", after)
        self.assertEqual(after["remaining"], 0)


if __name__ == "__main__":
    unittest.main()
