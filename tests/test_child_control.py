"""The individual S3 writes and their target fence, replayed through the real server loop (ACP #66)."""
import asyncio
import contextlib
import json
import re
import unittest
from unittest.mock import patch

from aelix_acp.runtime import child_hub, child_relay, native_frames, session_relay
from aelix_acp.runtime.profile_refs import file_identity, preview
from aelix_acp.runtime.store import save_preferences, write_store
from child_replay import CASES, EPOCH, OTHER_EPOCH, PREFIX, SUB_A, SUB_B, ReplayCase, control, native_row
from test_profile_reselection import native_profile
from test_studio_93_s3_contract import manual_ask
from support import fake_ids_are_unique as setUpModule  # noqa: F401

STEER, WRAP_UP, STOP = (PREFIX + "children/" + name for name in ("steer", "wrap-up", "stop"))
LIST, EVENTS, LOOKUP = PREFIX + "children/list", PREFIX + "children/events", PREFIX + "requests/lookup"
WRITES = {"children/steer", "children/wrap_up", "children/stop"}


def request_id(number):
    return f"019aa111-0000-7000-8000-{number:012x}"


class ControlCase(ReplayCase):
    def written(self, rig):
        """Every individual write that reached a worker, as (worker, method, params)."""
        return [(peer, message["method"], message["params"]) for peer, message in rig.log
                if peer != "host" and control(message) in WRITES]

    def target(self, number=1, child_id="sub-a", epoch=EPOCH, **fields):
        return {"epoch": epoch, "childId": child_id, "requestId": request_id(number), **fields}

    @contextlib.asynccontextmanager
    async def turn(self, rig, kind):
        """A parent turn that is running while the block is: the turn lock and activity lease are held."""
        worker = rig.workers[0]
        if kind == "session/prompt":
            params = {"sessionId": rig.names["s-42"], "prompt": [{"type": "text", "text": "go"}]}
            running = asyncio.create_task(rig.request("session/prompt", params))
            await rig.until(lambda: worker.streaming, "the prompt")
        else:
            rig.held.add("agents/run")
            running = asyncio.create_task(rig.request("_aelix/manage", {
                "sessionId": rig.names["s-42"], "action": "agents/run", "arguments": {"name": "worker", "task": "t"}}))
            run = await rig.until(lambda: next((m for _, m in rig.log if control(m) == "agents/run"), None), "the run")
        self.assertTrue(rig.session().mutation_lock.locked())
        await rig.settle()
        yield
        self.assertTrue(rig.session().mutation_lock.locked())
        if kind == "session/prompt":
            worker.streaming = False
        else:
            worker.reply(run, {"result": {}})
        await running
        await rig.settle()

    async def reload(self, rig, *, epoch=None, answer=True):
        """A resources/reload ACP sends. Native's new hub publishes `epoch`, then the reply comes."""
        before = len(rig.controls("resources/reload"))
        running = asyncio.create_task(rig.request("_aelix/manage", {
            "sessionId": rig.names["s-42"], "action": "resources/reload"}))
        line = await rig.until(lambda: len(rig.controls("resources/reload")) > before and next(
            m for _, m in reversed(rig.log) if control(m) == "resources/reload"), "the reload")
        await rig.settle()

        async def finish(epoch=epoch):
            if epoch is not None:
                rig.workers[0].child("sub-a", epoch=epoch, state="starting", job="job-1")
            rig.workers[0].reply(line, {"cancelled": False})
            await running
            await rig.settle()
        if answer:
            await finish()
        return finish


class TraceTests(ControlCase):
    async def test_a_write_reaches_the_selected_child_during_a_parent_turn(self):
        for name in ("steer-selected-child", "stop-selected-child", "wrap-up-wire-only", "follow-up-mode"):
            with self.subTest(vector=name):
                rig = await self.opened(SUB_A, SUB_B)
                case = CASES[name]
                async with self.turn(rig, case["given"]["activeTurn"]):
                    await rig.replay(name)
                self.assertEqual([params["id"] for _, _, params in self.written(rig)], case["expect"]["nativeTargets"])

    async def test_natives_word_decides_between_not_sent_and_unknown(self):
        for name in ("native-not-sent", "native-wrap-refused", "native-failure-uncertain", "unknown-steer-lookup-only"):
            with self.subTest(vector=name):
                rig = await self.opened(SUB_A, SUB_B)
                await rig.replay(name)
                self.assertEqual(len(self.written(rig)), CASES[name]["expect"]["nativeCalls"])

    async def test_a_repeated_intent_reads_its_receipt(self):
        rig = await self.opened(SUB_A, SUB_B)
        await rig.replay("duplicate-and-lookup")
        self.assertEqual(len(self.written(rig)), 1)

    async def test_two_parents_with_the_same_child_id_stay_apart(self):
        rig = await self.opened(SUB_A)
        await rig.open("s-43", "b-22", "worker-2")
        rig.workers[1].child(**SUB_A, epoch=OTHER_EPOCH)
        await rig.settle()
        await rig.replay("same-id-two-parents")
        self.assertEqual([(rig.workers.index(worker), method) for worker, method, _ in self.written(rig)],
                         [(0, "children/steer"), (1, "children/stop")])

    async def test_a_target_outside_this_parent_or_epoch_is_never_written(self):
        for name, children in (("other-parent", [SUB_A]), ("unknown-child", [SUB_A]), ("stale-epoch", [SUB_A]),
                               ("foreign-binding-at-acp", [SUB_A]),
                               ("ended", [SUB_A, {**SUB_B, "state": "done", "end": "completed"}])):
            with self.subTest(vector=name):
                rig = await self.opened(*children)
                await rig.open("s-43", "b-22", "worker-2")
                rig.workers[1].child(**SUB_B)
                await rig.settle()
                await rig.replay(name)
                self.assertEqual(self.written(rig), [])

    async def test_a_method_the_worker_lost_is_not_written(self):
        rig = await self.opened(SUB_A)
        session = rig.session()
        session.controls.capabilities = {**session.controls.capabilities,
                                         "methods": CASES["method-withdrawn-at-dispatch"]["given"]["runtimeMethods"]}
        await rig.replay("method-withdrawn-at-dispatch")
        self.assertEqual(self.written(rig), [])

    async def test_a_reload_that_reuses_the_child_is_never_written_to(self):
        rig = await self.opened({**SUB_A, "seq": 4})
        finish = await self.reload(rig, answer=False)
        await rig.replay("reload-reuses-child-before-dispatch")
        await finish()
        self.assertEqual(self.written(rig), [])

    async def test_a_changing_session_refuses_before_the_hand_over(self):
        rig = await self.opened(SUB_A, SUB_B)
        finish = await self.reload(rig, answer=False)
        await rig.replay("session-changing")
        await finish()
        self.assertEqual(self.written(rig), [])

    async def test_a_full_ledger_admits_no_other_write(self):
        rig = await self.opened(SUB_A, SUB_B)
        relay = rig.session().input_relay
        for number in range(session_relay.MAX_RECEIPTS):
            receipt, _ = relay.reserve(f"{number:032x}", b"other")
            receipt.outcome.set_result({"status": "completed", "result": {}})
        await rig.replay("dedup-capacity")
        self.assertEqual(self.written(rig), [])

    async def test_one_key_names_one_intent(self):
        rig = await self.opened(SUB_A, SUB_B)
        reserved = CASES["request-id-conflict"]["given"]["reserved"]
        async with self.answering(rig, "children/stop", {"state": "running"}):
            self.assertEqual(await self.ask(rig, reserved["method"], reserved["payload"]), {"state": "running"})
        rig.skip()
        await rig.replay("request-id-conflict")
        self.assertEqual(len(self.written(rig)), 1)

    async def test_receipts_outlive_their_epoch_and_reach_no_new_child(self):
        rig = await self.opened(SUB_A, SUB_B)
        case = CASES["same-binding-epoch-receipts"]
        kept = case["given"]["unrelatedReceipt"]
        receipt, _ = rig.session().input_relay.reserve(session_relay.request_key(kept["requestId"]), b"steer")
        receipt.outcome.set_result({"status": "completed", "result": kept["result"]})
        # The traced wake is replayed with the notices.
        await rig.replay("same-binding-epoch-receipts", frames=[
            frame for frame in case["frames"] if frame.get("exchange") != "157"])
        self.assertEqual([params["id"] for _, _, params in self.written(rig)], ["sub-a", "sub-b"])

    async def test_a_private_native_failure_stays_native(self):
        rig = await self.opened(SUB_A)
        await rig.replay("owner-private-file-and-error", frames=[
            frame for frame in CASES["owner-private-file-and-error"]["frames"] if frame.get("exchange") == "124"])
        self.assertNotIn("S3_SYNTHETIC_SECRET", b"".join(rig.lines).decode())

    async def test_a_write_without_a_proven_fence_is_neither_granted_nor_served(self):
        for name, fenced in (("write-fence-unproven", frozenset()), ("write-fence-stop-only", frozenset({STOP}))):
            with self.subTest(vector=name), patch.object(child_relay, "FENCED", fenced):
                rig = await self.negotiate(name)
                rig.workers[0].child(**SUB_A)
                await rig.settle()
                for number, method in enumerate((STEER, WRAP_UP, STOP)):
                    if method not in fenced:
                        fields = {"text": "t"} if method == STEER else {}
                        self.assertEqual(await self.ask(rig, method, self.target(number, **fields)), -33102)
                self.assertEqual(self.written(rig), [])
        # A grant from a proven tier is refused as soon as the proof is withdrawn.
        rig = await self.opened(SUB_A)
        with patch.object(child_relay, "FENCED", frozenset()):
            self.assertEqual(await self.ask(rig, STOP, self.target()), -33102)
        self.assertEqual(self.written(rig), [])


class ComposedTests(ControlCase):
    async def test_a_manual_card_and_the_childs_questions_share_one_load(self):
        """The traced load restores a profile whose file changed: its card alone precedes the open reply."""
        rig = await self.rig()
        profiles = {}
        for scope, folder, tools in (("user", "agent/agents", "[]"), ("project", ".aelix/agents", "[read]")):
            path = rig.root / folder / "quiet.md"
            path.parent.mkdir(parents=True)
            path.write_text(f"---\nname: quiet\ndescription: Review only\ntools: {tools}\n---\nReview only.\n")
            profiles[scope] = native_profile(path.read_text(), path, scope)
        (old, *_), (new, *_) = (file_identity(profile) for profile in profiles.values())

        def save(db):
            db.execute("INSERT INTO sessions VALUES(?,?,?,?,?,?)", ("saved", str(rig.root), "coding", None, "Saved", 1))
            save_preferences(db, "saved", {"agent": "quiet", "agentRef": old, "backendMessageCount": 0,
                                           "agentPreview": preview(profiles["user"], old, "user:agents/quiet.md")})
        await write_store(rig.server.args.state_dir, save)

        def use(params):
            rig.capabilities = {**rig.capabilities, "activeAgent": params["name"]}
            return {"message": "ok"}
        rig.auto.update({"agents/show": {"profile": profiles["project"]}, "agents/use": use})
        rig.names["s-42"] = "saved"
        case = json.dumps(CASES["composed-load-stop-and-reuse"])
        traced = manual_ask(CASES["composed-load-stop-and-reuse"])["params"]["toolCall"]["rawInput"]
        for side, ref in (("recorded", old), ("candidate", new)):
            case = case.replace(traced[side]["revision"], ref["revision"])
        frames = json.loads(case)["frames"]

        opened = next(n for n, frame in enumerate(frames) if frame["wire"].get("id") == 120 and "result" in frame["wire"])
        await rig.replay("composed-load-stop-and-reuse", frames=frames[:opened + 1])
        self.assertEqual(rig.controls("ui/enable"), [{"enabled": True, "childApprovals": True}])
        for child_id, seq in (("sub-b", 5), ("sub-a", 4)):
            rig.workers[0].child(child_id, seq=seq)
        await rig.settle()
        await rig.replay("composed-load-stop-and-reuse", frames=frames[opened + 1:])
        expected = CASES["composed-load-stop-and-reuse"]["expect"]
        answers = [m for peer, m in rig.log if peer != "host" and m["type"] == "extension_ui_response"]
        self.assertEqual([answer["value"] for answer in answers if "value" in answer], expected["childSelections"])
        self.assertEqual([answer["id"] for answer in answers if "cancelled" in answer], expected["voidNativeDialogs"])
        self.assertEqual([params["id"] for _, _, params in self.written(rig)], ["sub-b"])


class FenceTests(ControlCase):
    async def test_native_must_name_its_epoch_again_after_a_line_that_may_replace_it(self):
        rig = await self.opened(SUB_A)
        refused = {"accepted": False, "reason": "session-changing"}
        await self.reload(rig)
        # Nothing was published since: ACP does not know which hub answers now.
        self.assertEqual(await self.ask(rig, STOP, self.target(1)), refused)
        self.assertEqual(rig.relayed("children/activity")[-1], {"epoch": EPOCH, "resync": True})
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": [native_row("sub-a")]}):
            await self.ask(rig, LIST, {})
        async with self.answering(rig, "children/stop", {"state": "stopped"}):
            self.assertEqual(await self.ask(rig, STOP, self.target(2)), {"state": "stopped"})

    async def test_a_frame_from_before_the_answer_names_nothing(self):
        rig = await self.opened(SUB_A)
        finish = await self.reload(rig, answer=False)
        rig.workers[0].say({"type": "aelix_child", "event": "text", "data": {
            "id": "sub-a", "seq": 5, "epoch": EPOCH, "text": "last words"}})
        await rig.settle()
        self.assertEqual((await self.ask(rig, STOP, self.target(1)))["reason"], "session-changing")
        await finish()
        self.assertEqual((await self.ask(rig, STOP, self.target(2)))["reason"], "session-changing")
        rig.workers[0].child("sub-a", epoch=OTHER_EPOCH)
        await rig.settle()
        self.assertEqual((await self.ask(rig, STOP, self.target(3)))["reason"], "stale-epoch")
        self.assertEqual(self.written(rig), [])
        async with self.answering(rig, "children/stop", {"state": "stopped"}):
            self.assertEqual(await self.ask(rig, STOP, self.target(4, epoch=OTHER_EPOCH)), {"state": "stopped"})

    async def test_a_reply_over_the_frame_limit_opens_the_fence_too(self):
        """ACP drops such a reply. It still answers its line, or no write would pass until the worker ends."""
        rig = await self.opened(SUB_A, offer=CASES["h2-with-image-grants"]["frames"][0]["wire"]["params"])
        with patch.object(native_frames, "FRAME_LIMIT", 8192):
            reload = asyncio.create_task(rig.request("_aelix/manage", {
                "sessionId": rig.names["s-42"], "action": "resources/reload"}))
            line = await rig.until(lambda: next((m for _, m in rig.log if control(m) == "resources/reload"), None), "the reload")
            self.assertEqual((await self.ask(rig, STOP, self.target(1)))["reason"], "session-changing")
            rig.workers[0].reply(line, {"cancelled": False, "padding": "x" * 9000})
            self.assertIn("error", await reload)
        rig.workers[0].say({"type": "aelix_child", "event": "text", "data": {
            "id": "sub-a", "seq": 5, "epoch": EPOCH, "text": "still here"}})
        await rig.settle()
        async with self.answering(rig, "children/stop", {"state": "stopped"}):
            self.assertEqual(await self.ask(rig, STOP, self.target(2)), {"state": "stopped"})

    async def test_an_extension_command_closes_the_fence_until_native_answers_it(self):
        """ACP stops waiting for a command at its deadline. Native may still be running it."""
        rig = await self.opened(SUB_A)
        rig.held.add("commands/run")
        rig.server.args.command_timeout = 0.05
        prompt = {"sessionId": rig.names["s-42"], "prompt": [{"type": "text", "text": "/extension-command"}]}
        reply = await rig.request("session/prompt", prompt)
        self.assertIn("error", reply)
        rig.workers[0].say({"type": "aelix_child", "event": "text", "data": {
            "id": "sub-a", "seq": 5, "epoch": EPOCH, "text": "still here"}})
        await rig.settle()
        self.assertEqual((await self.ask(rig, STOP, self.target(1)))["reason"], "session-changing")
        line = next(m for _, m in rig.log if control(m) == "commands/run")
        rig.workers[0].reply(line, {"outcome": "handled", "messages": []})
        rig.workers[0].say({"type": "aelix_child", "event": "text", "data": {
            "id": "sub-a", "seq": 6, "epoch": EPOCH, "text": "same hub"}})
        await rig.settle()
        async with self.answering(rig, "children/stop", {"state": "stopped"}):
            self.assertEqual(await self.ask(rig, STOP, self.target(2)), {"state": "stopped"})

    async def test_the_target_is_checked_in_the_step_that_writes_the_line(self):
        """Native replaces its hub between the request's admission and its line: nothing is written."""
        rig = await self.opened(SUB_A)
        session, rpc = rig.session(), rig.session().rpc

        async def late(command, **kwargs):
            if kwargs.get("method") in WRITES:
                await change()
            return await rpc(command, **kwargs)

        async def other_hub():
            rig.workers[0].child("sub-a", epoch=OTHER_EPOCH)
            await rig.until(lambda: session.child_hub.epoch == OTHER_EPOCH, "the epoch")

        async def ended():
            rig.workers[0].child("sub-b", seq=9, epoch=OTHER_EPOCH, state="stopped", end="stopped")
            await rig.until(lambda: session.child_hub.children.get("sub-b"), "the end")

        async def lost_method():
            session.controls.capabilities = {**session.controls.capabilities, "methods": ["children/list"]}

        async def retired():
            session.studio_resources.retired_binding = "b-21"

        session.rpc = late
        for number, change, target, expected in (
                (1, other_hub, {}, {"accepted": False, "reason": "stale-epoch"}),
                (2, ended, {"child_id": "sub-b", "epoch": OTHER_EPOCH}, {"accepted": False, "reason": "ended"}),
                (3, lost_method, {"epoch": OTHER_EPOCH}, -33102),
                (4, retired, {"epoch": OTHER_EPOCH}, -33102)):
            with self.subTest(change=change.__name__):
                capabilities = session.controls.capabilities
                self.assertEqual(await self.ask(rig, STOP, self.target(number, **target)), expected)
                session.controls.capabilities = capabilities
        self.assertEqual(self.written(rig), [])

    async def test_a_replaced_worker_starts_with_no_target(self):
        rig = await self.opened(SUB_A)
        reply = asyncio.create_task(rig.session().restart(agents_enabled=True))
        await rig.until(lambda: len(rig.workers) == 2, "the new worker")
        self.assertEqual((await self.ask(rig, STOP, self.target(1)))["reason"], "session-changing")
        await reply
        await rig.settle()
        self.assertEqual((await self.ask(rig, STOP, self.target(2)))["reason"], "stale-epoch")
        self.assertEqual(rig.relayed("children/activity")[-1], {"epoch": EPOCH, "resync": True})
        self.assertEqual(await self.ask(rig, LOOKUP, {"requestId": request_id(1)}), {
            "status": "completed", "result": {"accepted": False, "reason": "session-changing"}})
        self.assertEqual(self.written(rig), [])

    async def test_a_receipt_is_read_while_the_worker_is_replaced(self):
        """A client goes from -33100 to the lookup. The binding is alive, so -33102 would tell it the wrong thing."""
        rig = await self.opened(SUB_A)
        stop = asyncio.create_task(self.ask(rig, STOP, self.target(1)))
        await rig.until(lambda: self.written(rig), "the write")
        spawn, answers = rig.spawn, []

        async def spawned(*argv, **options):
            answers.append(await stop)
            for number, binding in ((1, "b-21"), (2, "b-21"), (1, "b-22")):
                answers.append(await self.ask(rig, LOOKUP, {"requestId": request_id(number)}, binding=binding))
            return await spawn(*argv, **options)
        with patch("asyncio.create_subprocess_exec", spawned):
            await rig.session().restart(agents_enabled=True)
        self.assertEqual(answers, [-33100, {"status": "unknown"}, {"status": "unavailable"}, -33102])

    async def test_a_worker_that_dies_after_the_hand_over_leaves_the_outcome_unknown(self):
        rig = await self.opened(SUB_A)
        stop = asyncio.create_task(self.ask(rig, STOP, self.target(1)))
        await rig.until(lambda: self.written(rig), "the write")
        relay = rig.session().input_relay
        rig.workers[0].exit(1)
        self.assertEqual(await stop, -33100)
        self.assertEqual([receipt.outcome.result() for receipt in relay.receipts.values()], [{"status": "unknown"}])

    async def test_a_pipe_that_breaks_after_the_hand_over_leaves_the_outcome_unknown(self):
        rig = await self.opened(SUB_A)
        with patch.object(rig.workers[0], "drain", side_effect=ConnectionResetError("/fixture/private")):
            self.assertEqual(await self.ask(rig, STOP, self.target(1)), -33100)
        self.assertEqual(await self.ask(rig, LOOKUP, {"requestId": request_id(1)}), {"status": "unknown"})
        self.assertEqual(await self.ask(rig, STOP, self.target(1)), -33100)
        self.assertEqual(len(self.written(rig)), 1)

    async def test_a_fence_raised_after_the_hand_over_leaves_the_outcome_unknown(self):
        rig = await self.opened(SUB_A)
        stop = asyncio.create_task(self.ask(rig, STOP, self.target(1)))
        await rig.until(lambda: self.written(rig), "the write")
        rig.session().raise_fence()
        self.assertEqual(await stop, -33100)
        rig.session().changing -= 1
        self.assertEqual(await self.ask(rig, STOP, self.target(1)), -33100)  # Its receipt, not a second write.
        self.assertEqual(len(self.written(rig)), 1)

    async def test_a_late_native_answer_does_not_settle_another_write(self):
        rig = await self.opened(SUB_A)
        with patch.object(child_relay, "WRITE_SECONDS", 0.05):
            self.assertEqual(await self.ask(rig, STOP, self.target(1)), -33100)
        late = rig.log[-2][1] if control(rig.log[-2][1]) else next(m for _, m in rig.log if control(m) == "children/stop")
        second = asyncio.create_task(self.ask(rig, STOP, self.target(2)))
        await rig.until(lambda: len(self.written(rig)) == 2, "the second write")
        rig.workers[0].reply(late, {"state": "stopped"})
        await rig.settle()
        self.assertFalse(second.done())
        self.assertEqual(await self.ask(rig, LOOKUP, {"requestId": request_id(1)}), {"status": "unknown"})
        self.assertEqual(await self.ask(rig, LOOKUP, {"requestId": request_id(2)}), {"status": "pending"})
        rig.workers[0].reply(rig.log[-1][1] if control(rig.log[-1][1]) else [
            m for _, m in rig.log if control(m) == "children/stop"][-1], {"state": "running"})
        self.assertEqual(await second, {"state": "running"})


class WriteShapeTests(ControlCase):
    async def test_a_malformed_write_reserves_nothing(self):
        rig = await self.opened(SUB_A)
        steer = self.target(text="go")
        for method, payload in (
                (STEER, {**steer, "text": "  "}), (STEER, {**steer, "text": "a\0b"}), (STEER, {**steer, "text": 5}),
                (STEER, {**steer, "text": "x" * (child_relay.MAX_STEER + 1)}), (STEER, {**steer, "mode": None}),
                (STEER, {**steer, "mode": "prompt"}), (STEER, {**steer, "mode": ["steer"]}), (STEER, self.target()),
                (STEER, {**steer, "extra": 1}), (STOP, {**self.target(), "text": "t"}), (WRAP_UP, {"epoch": EPOCH}),
                (STOP, self.target(child_id="")), (STOP, {**self.target(), "requestId": "1"}),
                (STOP, {**self.target(), "requestId": "8e5b23fe-1744-4506-84cb-b6921fd4d054"})):
            self.assertEqual(await self.ask(rig, method, payload), -32602, payload)
        self.assertEqual((self.written(rig), rig.session().input_relay.receipts), ([], {}))

    async def test_the_longest_steer_is_written_whole(self):
        rig = await self.opened(SUB_A)
        text = "별" * child_relay.MAX_STEER
        async with self.answering(rig, "children/steer", {"outcome": "queued", "phase": "idle", "verb": "steer",
                                                          "ended": False, "reason": None}):
            answer = await self.ask(rig, STEER, self.target(text=text))
        self.assertEqual(answer["phase"], "idle")
        self.assertEqual(self.written(rig)[0][2], {"id": "sub-a", "text": text})

    async def test_an_omitted_mode_is_the_same_intent_as_steer(self):
        rig = await self.opened(SUB_A)
        async with self.answering(rig, "children/steer", {"outcome": "queued", "phase": "streaming", "verb": "steer",
                                                          "ended": False, "reason": "/fixture/private"}):
            first = await self.ask(rig, STEER, self.target(text="go"))
            self.assertEqual(await self.ask(rig, STEER, self.target(text="go", mode="steer")), first)
            self.assertEqual(await self.ask(rig, STEER, self.target(text="go", mode="follow_up")), -32602)
        self.assertEqual((first["reason"], len(self.written(rig))), (None, 1))

    async def test_an_answer_outside_the_vocabulary_is_unknown(self):
        rig = await self.opened(SUB_A)
        for number, (method, native, answer) in enumerate((
                (STEER, "children/steer", {"outcome": "refused"}), (STEER, "children/steer", {}),
                (WRAP_UP, "children/wrap_up", {"outcome": None}), (STOP, "children/stop", {"state": "/fixture"}),
                (STOP, "children/stop", {"state": None}))):
            async with self.answering(rig, native, answer):
                fields = {"text": "t"} if method == STEER else {}
                self.assertEqual(await self.ask(rig, method, self.target(number, **fields)), -33100, answer)

    async def test_waiters_share_one_pending_write(self):
        rig = await self.opened(SUB_A)
        first, second = (asyncio.create_task(self.ask(rig, STOP, self.target())) for _ in range(2))
        await rig.until(lambda: self.written(rig), "the write")
        await rig.settle()
        self.assertEqual(await self.ask(rig, LOOKUP, {"requestId": request_id(1)}), {"status": "pending"})
        rig.workers[0].reply(next(m for _, m in rig.log if control(m) == "children/stop"), {"state": "stopped"})
        self.assertEqual([await first, await second], [{"state": "stopped"}] * 2)
        self.assertEqual(len(self.written(rig)), 1)


class NativeFactsTests(unittest.TestCase):
    """What the fence takes from the released native, held to the installed one."""

    def setUp(self):
        try:
            from aelix_coding_agent.rpc import control as plane, rpc_mode
            from aelix_agents import child_events, runtime
        except ImportError:
            self.skipTest("the native runtime is not installed")
        self.plane, self.mode, self.runtime, self.events = plane, rpc_mode, runtime, child_events

    def test_every_native_command_is_known_to_keep_or_to_replace_the_build(self):
        controls = {"commands/cancel"} | self.plane.READ_ONLY_METHODS | self.plane.MUTATING_METHODS | self.plane.CONCURRENT_METHODS
        self.assertEqual(controls - child_hub.KEEPS_BUILD, self.plane.LIFECYCLE_METHODS | {"commands/run"})
        self.assertEqual(self.mode.SUPPORTED_COMMANDS - child_hub.KEEPS_BUILD, self.plane.CLASSIC_SWAPS)
        self.assertEqual(child_hub.KEEPS_BUILD - controls - self.mode.SUPPORTED_COMMANDS, set())

    def test_every_run_mints_its_own_id(self):
        minted = {self.runtime._new_id() for _ in range(2000)}
        self.assertEqual(len(minted), 2000)
        self.assertTrue(all(re.fullmatch(r"sub-[0-9a-f]{12}", child_id) for child_id in minted))

    def test_the_mirrored_bounds_are_natives(self):
        self.assertEqual(child_hub.ENDED_KEPT, self.events.ENDED_KEPT)
        self.assertLessEqual(self.events.RING_MAX, child_relay.MAX_PAGE_ROWS)


if __name__ == "__main__":
    unittest.main()
