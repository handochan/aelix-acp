"""The parent's notice wake, replayed through the real server loop (ACP #66)."""
import asyncio
import json
from types import SimpleNamespace
import unittest
import uuid
from unittest.mock import patch

from aelix_acp.runtime import child_relay, session_relay
from aelix_acp.runtime.child_hub import ChildHub
from aelix_acp.runtime.child_wake import ChildWake, wake_key
from aelix_acp.runtime.leases import acquire
from aelix_acp.runtime.store import history
from aelix_acp.wire.errors import ProtocolError
from child_replay import (CASES, EPOCH, OFFER, OTHER_EPOCH, PREFIX, RELAY, SUB_A, WAKES, ReplayCase, control,
                          native_row)
from support import fake_ids_are_unique as setUpModule  # noqa: F401

LIST, STOP = PREFIX + "children/list", PREFIX + "children/stop"
NOTICES, NOTICE, LOOKUP = PREFIX + "children/notices", PREFIX + "children/notice", PREFIX + "requests/lookup"
QUEUED = {"type": "aelix_notice", "event": "queued", "data": {}}
FIRST_WAKE, NEXT_WAKE = sorted(WAKES)
RAN = {"started": True, "placed": 1, "placedInTurn": 1, "reason": None, "remaining": 0}
STALE, BUSY, CHANGING = ({"accepted": False, "reason": reason} for reason in ("stale-wake", "busy", "session-changing"))


class WakeCase(ReplayCase):
    async def queued(self, rig, worker=0):
        """Native queues a notice: the wake key ACP publishes for it."""
        before = len(rig.relayed("children/notice"))
        rig.workers[worker].say(QUEUED)
        await rig.until(lambda: len(rig.relayed("children/notice")) > before, "the wake")
        return rig.relayed("children/notice")[-1]["requestId"]

    async def armed(self, *children, name=FIRST_WAKE, **options):
        """A rig whose armed wake answers to the traced key `name`."""
        rig = await self.opened(*children, **options)
        rig.workers[0].child("sub-z", epoch=EPOCH)  # Native has named its epoch.
        await rig.settle()
        rig.names[name] = await self.queued(rig)
        await rig.settle()
        return rig

    async def play(self, rig, name):
        """Replay a notice trace. Its turn's output is native's: say what makes ACP write each update."""
        def prepare(frame):
            wire = frame["wire"]
            if wire.get("method") != "session/update":
                return frame
            update = wire["params"]["update"]
            rig.workers[0].say(self.cause(update))
            if update["sessionUpdate"] == "tool_call":
                # ACP opens a parent's call `pending`. The trace shows it already running.
                update = {key: value for key, value in update.items() if key != "status"}
            return {**frame, "wire": {**wire, "params": {**wire["params"], "update": update}}}
        await rig.replay(name, prepare=prepare)

    @staticmethod
    def cause(update):
        if update["sessionUpdate"] == "agent_message_chunk":
            return {"type": "message_update", "assistantMessageEvent": {
                "type": "text_delta", "delta": update["content"]["text"]}}
        call = {"toolCallId": update["toolCallId"], "toolName": "read"}
        if update["sessionUpdate"] == "tool_call":
            return {"type": "tool_execution_start", **call, "args": {}}
        return {"type": "tool_execution_end", **call, "result": {"content": []}}

    def turns(self, rig):
        return len(rig.controls("children/notices"))

    async def drain(self, rig, key, answer=RAN, *, during=None, session="s-42", worker=0):
        """Run one round to its end: the reply its caller gets."""
        before = self.turns(rig)
        call = asyncio.create_task(self.ask(rig, NOTICES, {"requestId": key}, session=session))
        await rig.until(lambda: self.turns(rig) > before, "the notice turn")
        line = [m for _, m in rig.log if control(m) == "children/notices"][-1]
        if during is not None:
            await during()
        rig.workers[worker].reply(line, answer) if isinstance(answer, dict) else rig.workers[worker].reply(line, error=answer)
        return await call


class TraceTests(WakeCase):
    async def test_tabs_share_one_round_and_the_next_key_follows_its_answers(self):
        rig = await self.armed()
        await self.play(rig, "busy-then-idle-shared-wake")
        self.assertEqual(self.turns(rig), CASES["busy-then-idle-shared-wake"]["expect"]["nativeNoticeCalls"])

    async def test_a_cancelled_or_lost_turn_retires_its_key(self):
        rig = await self.armed()
        await self.play(rig, "cancel-after-dispatch")
        rig = await self.armed()
        rig.server.args.turn_timeout = 0.05
        await self.play(rig, "unknown-after-dispatch")
        self.assertEqual(self.turns(rig), 1)

    async def test_a_native_that_does_not_start_retires_the_key(self):
        for name in ("native-wake-busy", "native-wake-classic-running", "native-wake-held", "native-wake-refused",
                     "native-wake-disposed"):
            with self.subTest(vector=name):
                rig = await self.armed()
                armed = len(rig.relayed("children/notice"))
                await self.play(rig, name)
                self.assertEqual((self.turns(rig), len(rig.relayed("children/notice"))), (1, armed))
                # A fresh signal after it is a new round.
                self.assertNotEqual(await self.queued(rig), rig.names[FIRST_WAKE])

    async def test_a_key_that_is_not_the_armed_one_buys_nothing(self):
        rig = await self.armed(name=NEXT_WAKE)
        await self.play(rig, "arbitrary-wake-key")
        self.assertEqual(self.turns(rig), 0)
        rig = await self.armed()
        relay, now = rig.session().input_relay, [1000.0]
        relay.clock = lambda: now[0]
        await self.drain(rig, rig.names[FIRST_WAKE])
        rig.names[NEXT_WAKE] = await self.queued(rig)
        now[0] += session_relay.RECEIPT_TTL
        rig.skip()
        await self.play(rig, "retired-wake-key")
        self.assertEqual(self.turns(rig), 1)

    async def test_the_turn_outlives_the_hosts_wait(self):
        rig = await self.armed()
        await self.play(rig, "notice-outlives-http")
        self.assertEqual(self.turns(rig), 1)

    async def test_signals_of_one_round_make_one_notice(self):
        rig = await self.opened(SUB_A)
        frames = CASES["ack-coalesce-single-delivery"]["frames"]
        await rig.replay("ack-coalesce-single-delivery", frames=frames[12:15])
        rig = await self.opened()
        await rig.replay("release-and-resubscribe")
        for name in ("revoked-queued-frame", "logout-after-enqueue"):
            with self.subTest(vector=name):
                rig = await self.opened()
                rig.workers[0].say(QUEUED)
                await rig.replay(name)

    async def test_a_direct_client_keeps_its_notice(self):
        capabilities = CASES["legacy-notice"]["given"]["clientCapabilities"]
        rig = await self.opened(offer={"protocolVersion": 1, "clientCapabilities": capabilities})
        await rig.replay("legacy-notice")

    async def test_an_epoch_change_tombstones_the_wake_and_keeps_the_receipts(self):
        rig = await self.armed(SUB_A, {**SUB_A, "child_id": "sub-b"})
        case = CASES["same-binding-epoch-receipts"]
        kept = case["given"]["unrelatedReceipt"]
        receipt, _ = rig.session().input_relay.reserve(session_relay.request_key(kept["requestId"]), b"steer")
        receipt.outcome.set_result({"status": "completed", "result": kept["result"]})
        await rig.replay("same-binding-epoch-receipts")
        self.assertEqual(self.turns(rig), 0)


class RoundTests(WakeCase):
    async def test_the_wake_runs_under_the_lock_of_every_turn(self):
        rig = await self.armed()
        session, key = rig.session(), rig.names[FIRST_WAKE]
        held = []

        async def during():
            held.append(session.mutation_lock.locked())
            with self.assertRaises(ProtocolError) as conflict:
                acquire(rig.server.args.state_dir, session.id, purpose="activity")
            held.append(conflict.exception.code)
            reply = await rig.request("session/prompt", {
                "sessionId": session.id, "prompt": [{"type": "text", "text": "meanwhile"}]})
            held.append(reply["error"]["code"])
        self.assertEqual(await self.drain(rig, key, during=during), {**RAN, "stopReason": "end_turn"})
        self.assertEqual(held, [True, -32000, -32000])

    async def test_the_direct_wake_runs_under_the_same_lock(self):
        rig = await self.armed()
        call = asyncio.create_task(rig.request("_aelix/manage", {
            "sessionId": rig.names["s-42"], "action": "children/notices"}))
        await rig.until(lambda: self.turns(rig) == 1, "the notice turn")
        self.assertTrue(rig.session().mutation_lock.locked())
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": rig.names[FIRST_WAKE]}), BUSY)
        rig.workers[0].reply(next(m for _, m in rig.log if control(m) == "children/notices"), RAN)
        self.assertEqual((await call)["result"]["started"], True)

    async def test_busy_reserves_nothing_and_keeps_the_key(self):
        rig = await self.armed()
        session, key = rig.session(), rig.names[FIRST_WAKE]
        async with session.mutation_lock:
            self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), BUSY)
        with acquire(rig.server.args.state_dir, session.id, purpose="activity"):
            self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), BUSY)
        self.assertEqual((session.input_relay.receipts, self.turns(rig), rig.binding().wake.key), ({}, 0, key))
        self.assertEqual(await self.ask(rig, LOOKUP, {"requestId": key}), {"status": "unavailable"})
        self.assertEqual((await self.drain(rig, key))["started"], True)

    async def test_what_the_reply_counted_needs_no_round_and_what_came_after_does(self):
        async def signal():
            rig.workers[0].say(QUEUED)
            await rig.settle()

        rig = await self.armed()
        sent = len(rig.relayed("children/notice"))
        await self.drain(rig, rig.names[FIRST_WAKE], during=signal)  # Placed inside the turn: remaining is 0.
        await rig.settle_quietly()
        self.assertEqual(len(rig.relayed("children/notice")), sent)

        key = await self.queued(rig)
        polled, get_state = asyncio.Event(), rig.answer

        def answer(worker, message):
            if message["type"] == "get_state" and not polled.is_set() and self.turns(rig) == 2:
                polled.set()
                worker.say(QUEUED)  # After the reply, while ACP still waits for the parent to be idle.
                worker.say({"type": "response", "success": False, "error": "Not an answer to any request"})
            get_state(worker, message)
        rig.answer = answer
        await self.drain(rig, key)
        await rig.until(lambda: len(rig.relayed("children/notice")) == sent + 2, "the next wake")
        self.assertTrue(polled.is_set())

    async def test_the_next_key_follows_every_answer_of_its_round(self):
        """Whether the turn left notices waiting or native announces one while the answers go out."""
        for remaining in (2, 0):
            with self.subTest(remaining=remaining):
                rig = await self.armed()
                send, wake, joined, key = rig.server.send, rig.binding().wake, [], rig.names[FIRST_WAKE]

                async def slow(message, **options):
                    if message.get("result", {}).get("started"):
                        if not remaining and not wake.waiting:
                            rig.workers[0].say(QUEUED)
                            await rig.until(lambda: wake.waiting or wake.key, "the signal")
                        await asyncio.sleep(0.05)
                    await send(message, **options)
                rig.server.send = slow

                async def join():
                    joined.append(asyncio.create_task(self.ask(rig, NOTICES, {"requestId": key})))
                    await rig.until(lambda: len(wake.round.callers) == 2, "the second caller")
                first = await self.drain(rig, key, {**RAN, "remaining": remaining}, during=join)
                self.assertEqual(await joined[0], first)
                await rig.until(lambda: len(rig.relayed("children/notice")) == 2, "the next wake")
                await rig.settle_quietly()
                order = ["answer" if "result" in message else "key" for peer, message in rig.log if peer == "host"
                         and (message.get("result", {}).get("started") or message.get("method") == NOTICE)]
                self.assertEqual(order, ["key", "answer", "answer", "key"])

    async def test_only_a_turn_that_ran_leaves_the_next_round_its_remainder(self):
        for answer, armed in (({**RAN, "remaining": 2}, True), ({**RAN, "started": False, "reason": "nothing"}, False),
                              ({**RAN, "started": False, "reason": "held", "remaining": 3}, False),
                              ({**RAN, "started": False, "reason": "busy", "remaining": 3}, False),
                              ("Fixture private failure", False)):
            with self.subTest(answer=answer):
                rig = await self.armed()
                sent = len(rig.relayed("children/notice"))
                await self.drain(rig, rig.names[FIRST_WAKE], answer)
                if armed:
                    await rig.until(lambda: len(rig.relayed("children/notice")) > sent, "the next wake")
                await rig.settle_quietly()
                self.assertEqual(len(rig.relayed("children/notice")) - sent, int(armed))
                self.assertEqual(rig.binding().wake.key is not None, armed)

    async def test_a_cancelled_turn_leaves_its_remainder_to_a_later_signal(self):
        rig = await self.armed()

        async def cancel():
            rig.send({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": rig.names["s-42"]}})
            await rig.until(lambda: rig.controls("commands/cancel"), "the cancel")
        answer = await self.drain(rig, rig.names[FIRST_WAKE], {**RAN, "remaining": 2}, during=cancel)
        self.assertEqual(answer, {**RAN, "remaining": 2, "stopReason": "cancelled"})
        await rig.settle_quietly()
        self.assertIsNone(rig.binding().wake.key)

    async def test_an_answer_outside_the_vocabulary_is_unknown(self):
        for change in ({"started": "yes"}, {"reason": "/fixture/private"}, {"remaining": "1"}, {"placed": -1}):
            rig = await self.armed()
            self.assertEqual(await self.drain(rig, rig.names[FIRST_WAKE], {**RAN, **change}), -33100, change)

    async def test_a_worker_that_dies_during_the_turn_leaves_it_unknown(self):
        rig = await self.armed()
        call = asyncio.create_task(self.ask(rig, NOTICES, {"requestId": rig.names[FIRST_WAKE]}))
        await rig.until(lambda: self.turns(rig) == 1, "the notice turn")
        rig.workers[0].exit(1)
        self.assertEqual(await call, -33100)

    async def test_a_turn_that_never_reached_native_keeps_the_notice_waiting(self):
        rig = await self.armed()
        key, session = rig.names[FIRST_WAKE], rig.session()
        with patch.object(session, "reset_cancellation", side_effect=OSError("/fixture/private")):
            self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), CHANGING)
        await rig.until(lambda: rig.binding().wake.key not in (None, key), "the next wake")
        self.assertEqual(self.turns(rig), 0)
        self.assertNotIn("/fixture/private", b"".join(rig.lines).decode())

    async def test_the_round_is_checked_in_the_step_that_writes_the_line(self):
        """The wake goes stale between the request's admission and its line: nothing is written."""
        async def other_hub(rig):
            rig.workers[0].child("sub-n", epoch=OTHER_EPOCH)
            await rig.until(lambda: rig.session().child_hub.epoch == OTHER_EPOCH, "the epoch")

        async def other_hub_with_a_notice(rig):
            await other_hub(rig)
            await self.queued(rig)

        async def lost_method(rig):
            session = rig.session()
            session.controls.capabilities = {**session.controls.capabilities, "methods": ["children/list"]}

        async def retired(rig):
            rig.session().studio_resources.retired_binding = "b-21"

        async def dead_worker(rig):
            wake = rig.binding().wake
            rig.workers[0].exit(1)
            await rig.until(lambda: wake.round is None, "the worker's end")

        for change, expected, signals in ((other_hub, STALE, 0), (other_hub_with_a_notice, STALE, 1),
                                          (lost_method, -33102, 0), (retired, -33102, 0), (dead_worker, CHANGING, 0)):
            with self.subTest(change=change.__name__):
                rig = await self.armed()
                rpc, wake, sent = rig.session().rpc, rig.binding().wake, len(rig.relayed("children/notice"))

                async def late(command, **kwargs):
                    if kwargs.get("method") == "children/notices":
                        await change(rig)
                    return await rpc(command, **kwargs)
                rig.session().rpc = late
                self.assertEqual(await self.ask(rig, NOTICES, {"requestId": rig.names[FIRST_WAKE]}), expected)
                await rig.settle_quietly()
                self.assertEqual(self.turns(rig), 0)
                # Only what the new hub announced is armed, and it stays so.
                later = [notice["requestId"] for notice in rig.relayed("children/notice")[sent:]]
                self.assertEqual((len(later), wake.key), (signals, later[0] if later else None))

    async def test_a_changed_or_uncertain_session_starts_no_turn(self):
        rig = await self.armed()
        key, session = rig.names[FIRST_WAKE], rig.session()
        session.changing += 1
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), CHANGING)
        session.changing -= 1
        session.studio_resources.uncertain = True
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), CHANGING)
        session.studio_resources.uncertain = False
        session.child_hub.replacing.add("late")
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), CHANGING)
        session.child_hub.replacing.clear()
        self.assertEqual((session.input_relay.receipts, self.turns(rig)), ({}, 0))

    async def test_a_key_is_one_intent_and_a_malformed_one_is_none(self):
        rig = await self.armed(SUB_A)
        key = rig.names[FIRST_WAKE]
        for payload in ({}, {"requestId": 5}, {"requestId": key, "extra": 1}, {"requestId": str(uuid.uuid4())}):
            self.assertEqual(await self.ask(rig, NOTICES, payload), -32602, payload)
        await self.drain(rig, key)
        self.assertEqual(await self.ask(rig, STOP, {"epoch": EPOCH, "childId": "sub-a", "requestId": key}), -32602)
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": key}), {**RAN, "stopReason": "end_turn"})
        self.assertEqual(self.turns(rig), 1)

    async def test_a_full_ledger_admits_no_round(self):
        rig = await self.armed()
        relay = rig.session().input_relay
        for number in range(session_relay.MAX_RECEIPTS):
            receipt, _ = relay.reserve(f"{number:032x}", b"other")
            receipt.outcome.set_result({"status": "completed", "result": {}})
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": rig.names[FIRST_WAKE]}),
                         {"accepted": False, "reason": "dedup-capacity"})
        self.assertEqual((self.turns(rig), rig.binding().wake.key), (0, rig.names[FIRST_WAKE]))

    async def test_a_minted_key_is_a_uuid7(self):
        keys = {wake_key() for _ in range(200)}
        self.assertEqual(len(keys), 200)
        self.assertEqual({(uuid.UUID(key).version, uuid.UUID(key).variant) for key in keys}, {(7, uuid.RFC_4122)})
        for key in keys:
            session_relay.request_key(key)


class LifetimeTests(WakeCase):
    async def test_a_notice_native_announced_during_the_open_is_the_bindings_first_wake(self):
        rig = await self.rig()
        await rig.initialize()
        spawn = rig.spawn

        async def primed(*argv, **options):
            worker = await spawn(*argv, **options)
            worker.say(QUEUED)
            return worker
        with patch("asyncio.create_subprocess_exec", primed):
            await rig.open()
        (notice,) = rig.relayed("children/notice")
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": []}):
            self.assertEqual((await self.ask(rig, LIST, {}))["notice"], {"requestId": notice["requestId"]})
        self.assertFalse([m for _, m in rig.log if m.get("method") == "_aelix/notice"])
        order = [m.get("method", "reply") for peer, m in rig.log if peer == "host"]
        self.assertLess(order.index("reply", 1), order.index(NOTICE))

    async def test_a_worker_with_jobs_alone_keeps_the_direct_notice(self):
        rig = await self.rig()
        rig.capabilities = CASES["delegation-off-jobs-only"]["frames"][4]["wire"]["data"]
        await rig.initialize()
        spawn = rig.spawn

        async def primed(*argv, **options):
            worker = await spawn(*argv, **options)
            worker.say(QUEUED)
            return worker
        with patch("asyncio.create_subprocess_exec", primed):
            await rig.open()
        rig.workers[0].say(QUEUED)

        def direct():
            return len([m for _, m in rig.log if m.get("method") == "_aelix/notice"])
        await rig.until(lambda: direct() == 2, "both notices")
        await rig.settle_quietly()
        self.assertEqual(direct(), 2)
        self.assertEqual((rig.relayed("children/notice"), await self.ask(rig, NOTICES, {"requestId": wake_key()})),
                         ([], -33102))

    async def test_a_wake_seen_while_native_reloads_belongs_to_the_new_hub(self):
        rig = await self.armed()
        old, worker = rig.names[FIRST_WAKE], rig.workers[0]
        reload = asyncio.create_task(rig.request("_aelix/manage", {
            "sessionId": rig.names["s-42"], "action": "resources/reload"}))
        line = await rig.until(lambda: next((m for _, m in rig.log if control(m) == "resources/reload"), None), "the reload")
        worker.say(QUEUED)  # Native tells a new build's listener what is still pending.
        await rig.settle()
        self.assertEqual(rig.binding().wake.key, old)
        worker.reply(line, {"cancelled": False})
        await reload
        await rig.until(lambda: rig.binding().wake.key not in (None, old), "the new wake")
        renewed = rig.binding().wake.key
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": old}), STALE)
        # The epoch native names next is the one it was seen on.
        async with self.answering(rig, "children/list", {"epoch": OTHER_EPOCH, "children": []}):
            self.assertEqual((await self.ask(rig, LIST, {}))["notice"], {"requestId": renewed})
        self.assertEqual((await self.drain(rig, renewed))["started"], True)

    async def reload(self, rig):
        async with self.answering(rig, "resources/reload", {"cancelled": False}):
            await rig.request("_aelix/manage", {"sessionId": rig.names["s-42"], "action": "resources/reload"})

    async def test_a_key_that_covers_every_signal_outlives_a_reload_that_announces_none(self):
        rig = await self.armed()
        rig.workers[0].say(QUEUED)  # The armed key answers for this one too.
        rig.workers[0].say({"type": "aelix_notice", "event": "other", "data": {}})
        await rig.settle()
        await self.reload(rig)
        await rig.settle_quietly()
        self.assertEqual([notice["requestId"] for notice in rig.relayed("children/notice")], [rig.names[FIRST_WAKE]])
        self.assertEqual(rig.binding().wake.key, rig.names[FIRST_WAKE])

    async def test_a_notice_the_next_hub_announced_gets_a_new_key_once_that_hub_is_named(self):
        """A signal has no epoch, and native may name the new one only later: by a list here."""
        async def announce(rig):
            rig.workers[0].say(QUEUED)
            await rig.settle()

        # An extension reloaded and nothing tells ACP; native announced it only after its
        # answer; or a command that announced nothing was answered after the extension.
        for steps in ((announce,), (self.reload, announce), (announce, self.reload)):
            with self.subTest(steps=[step.__name__ for step in steps]):
                rig = await self.armed()
                old = rig.names[FIRST_WAKE]
                for step in steps:
                    await step(rig)
                self.assertEqual(rig.binding().wake.key, old)
                async with self.answering(rig, "children/list", {"epoch": OTHER_EPOCH, "children": []}):
                    renewed = (await self.ask(rig, LIST, {}))["notice"]["requestId"]
                self.assertNotEqual(renewed, old)
                await rig.until(lambda: len(rig.relayed("children/notice")) == 2, "the new wake")
                self.assertEqual([notice["requestId"] for notice in rig.relayed("children/notice")], [old, renewed])
                self.assertEqual(await self.ask(rig, NOTICES, {"requestId": old}), STALE)
                self.assertEqual((await self.drain(rig, renewed))["started"], True)

    async def test_only_a_queued_notice_is_a_wake(self):
        rig = await self.opened()
        rig.workers[0].say({"type": "aelix_notice", "event": "other", "data": {}})
        await rig.settle_quietly()
        self.assertEqual((rig.relayed("children/notice"), rig.binding().wake.key), ([], None))

    async def test_a_new_workers_notice_is_the_only_one_left_after_a_restart(self):
        for primes, named in ((False, True), (True, True), (False, False)):
            with self.subTest(primes=primes, named=named):
                rig = await (self.armed() if named else self.opened())
                if not named:
                    # Native had named no epoch when the notice came, so none can retire the key.
                    rig.names[FIRST_WAKE] = await self.queued(rig)
                    self.assertIsNone(rig.binding().wake.round.epoch)
                old, spawn = rig.names[FIRST_WAKE], rig.spawn

                async def spawned(*argv, **options):
                    worker = await spawn(*argv, **options)
                    if primes:
                        worker.say(QUEUED)
                    return worker
                with patch("asyncio.create_subprocess_exec", spawned):
                    await rig.session().restart(agents_enabled=True)
                await rig.settle_quietly()
                self.assertEqual(await self.ask(rig, NOTICES, {"requestId": old}), STALE)
                self.assertEqual(rig.binding().wake.key is not None, primes)
                self.assertFalse([m for _, m in rig.log if m.get("method") == "_aelix/notice"])

    async def test_a_worker_takes_what_it_had_queued_with_it(self):
        wake, armed = self.lone_wake()
        wake.clear()
        wake.arm()
        self.assertEqual((armed, wake.key), ([], None))

    async def test_a_signal_during_a_turn_native_never_answered_opens_no_round(self):
        wake, armed = self.lone_wake()
        wake.arm()
        current = wake.round
        current.sent = True
        wake.queued()  # The turn may have placed what this announced.
        wake.finish(current)
        await wake.closing
        self.assertEqual((len(armed), wake.key), (1, None))
        wake.queued()
        self.assertEqual((len(armed), wake.key), (2, armed[-1]))

    @staticmethod
    def lone_wake():
        """A wake with one waiting signal and no session behind it, and the keys it publishes."""
        armed = []
        return ChildWake(SimpleNamespace(session=SimpleNamespace(child_hub=ChildHub()), offers_wake=lambda: True,
                                         wake_armed=armed.append), waiting=True), armed

    async def test_a_lost_job_service_hides_the_key(self):
        rig = await self.armed()
        session = rig.session()
        session.controls.capabilities = {**session.controls.capabilities, "methods": [
            method for method in session.controls.capabilities["methods"] if method != "children/notices"]}
        self.assertEqual(await self.ask(rig, NOTICES, {"requestId": rig.names[FIRST_WAKE]}), -33102)
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": []}):
            self.assertIsNone((await self.ask(rig, LIST, {}))["notice"])

    async def test_a_page_keeps_the_first_pages_wake(self):
        rig = await self.armed(SUB_A)
        rows = {"epoch": EPOCH, "children": [native_row("sub-a"), native_row("sub-b")]}
        async with self.answering(rig, "children/list", rows):
            with patch.object(child_relay, "MAX_PAGE_ROWS", 1):
                first = await self.ask(rig, LIST, {})
                await self.drain(rig, first["notice"]["requestId"])
                last = await self.ask(rig, LIST, {"epoch": EPOCH, "page": first["nextPage"]})
        self.assertEqual(last["notice"], first["notice"])
        self.assertEqual(await self.ask(rig, NOTICES, first["notice"]), {**RAN, "stopReason": "end_turn"})
        self.assertEqual(self.turns(rig), 1)


class AttributionTests(WakeCase):
    async def test_only_the_turns_own_output_names_its_request(self):
        rig = await self.armed(SUB_A)
        worker = rig.workers[0]
        worker.say({"type": "tool_execution_end", "toolCallId": "call-1", "toolName": "agent", "result": {"content": []}})
        await rig.settle()

        async def turn():
            worker.say({"type": "message_update", "assistantMessageEvent": {"type": "thinking_delta", "delta": "hm"}})
            worker.say({"type": "tool_execution_start", "toolCallId": "call-9", "toolName": "agent", "args": {}})
            worker.child("sub-n", seq=2, parent="call-9")
            worker.say({"type": "aelix_child", "event": "tool_start", "data": {
                "id": "sub-n", "seq": 3, "epoch": EPOCH, "callId": "t1", "name": "read", "args": ""}})
            worker.say({"type": "compaction_start", "reason": "threshold"})
            await rig.session().update({"sessionUpdate": "usage_update", "used": 1, "size": 2})
            # A child of an earlier turn goes on at the same time.
            worker.say({"type": "aelix_child", "event": "tool_start", "data": {
                "id": "sub-a", "seq": 9, "epoch": EPOCH, "callId": "t2", "name": "read", "args": ""}})
            worker.say({"type": "aelix_subagent", "event": "subagent_tool", "data": {
                "id": "sub-a", "profile": "worker", "state": "running", "current_tool": "read"}})
            await rig.settle()
        before = len(rig.log)
        await self.drain(rig, rig.names[FIRST_WAKE], during=turn)
        worker.say({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "later"}})
        await rig.settle()
        call = next(m["id"] for _, m in reversed(rig.log) if m.get("result", {}) == {**RAN, "stopReason": "end_turn"})
        seen = {}
        for _, message in rig.log[before:]:
            if message.get("method") == "session/update":
                update = message["params"]["update"]
                name = update.get("title") if update.get("title") == "/compact" else (
                    update.get("toolCallId") or update.get("content", {}).get("text") or update["sessionUpdate"])
                seen.setdefault(name, set()).add(json.dumps(message["params"].get("_meta")))
        marked, plain = {json.dumps({"aelix/noticeTurn": {"requestId": call}})}, {"null"}
        self.assertEqual({name: seen[name] for name in ("hm", "call-9", "sub-n:t1", "/compact")}, dict.fromkeys(
            ("hm", "call-9", "sub-n:t1", "/compact"), marked))
        self.assertEqual({name: seen[name] for name in ("call-1", "sub-a:t2", "usage_update", "later")}, dict.fromkeys(
            ("call-1", "sub-a:t2", "usage_update", "later"), plain))
        # The mark is the host's routing, not part of what the conversation recorded.
        session = rig.session()
        await session.live_history.flush()
        recorded = json.dumps(list(history(rig.server.db, session.id)))
        self.assertIn("sub-n:t1", recorded)
        self.assertNotIn("aelix/noticeTurn", recorded)


class InventoryTests(unittest.TestCase):
    def test_every_traced_name_is_served(self):
        echo = CASES["h2-full"]["frames"][7]["wire"]["result"]["_meta"][RELAY]
        self.assertEqual([name for name in echo["requests"] if "/children/" in name], list(child_relay.REQUESTS))
        self.assertEqual(echo["notifications"], list(child_relay.NOTIFICATIONS))
        self.assertEqual(set(child_relay.NATIVE), {*child_relay.REQUESTS, *child_relay.NOTIFICATIONS})
        self.assertEqual(child_relay.WRITES, child_relay.FENCED)
        capabilities = OFFER["clientCapabilities"]
        self.assertEqual(child_relay.advertise(session_relay.advertisement(capabilities), capabilities),
                         CASES["h2-full"]["frames"][1]["wire"]["result"]["agentCapabilities"]["_meta"][RELAY])

    def test_the_widest_advertisement_is_within_the_contracts_limits(self):
        capabilities = {"_meta": {**OFFER["clientCapabilities"]["_meta"], "aelix/hostBytes": {"version": 1}}}
        widest = child_relay.advertise(session_relay.advertisement(capabilities), capabilities)
        self.assertLessEqual(len(json.dumps(widest).encode()), 8 * 1024)
        for side in ("requests", "notifications"):
            self.assertLessEqual(len(widest[side]), 32)
            self.assertLessEqual(max(len(name.encode()) for name in widest[side]), 96)


if __name__ == "__main__":
    unittest.main()
