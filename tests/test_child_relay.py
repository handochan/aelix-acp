"""ACP's side of the Studio S3 contract, replayed through the real server loop (ACP #66)."""
import asyncio
import contextlib
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from aelix_acp.runtime import child_activity, child_hub, child_relay, session_relay
from aelix_acp.runtime.store import save_preferences, write_store
from aelix_acp.wire.transport import encode_frame
from child_replay import (CASES, EPOCH, OFFER, OTHER_EPOCH, PREFIX, RELAY, SUB_A, SUB_B, ReplayCase, control,
                          native_row)
from support import fake_ids_are_unique as setUpModule  # noqa: F401

LIST, EVENTS = PREFIX + "children/list", PREFIX + "children/events"


class NegotiationTests(ReplayCase):
    async def test_the_open_reply_lists_what_this_parents_worker_proves(self):
        for name in ("h2-full", "no-job-service", "delegation-off-jobs-only", "old-native-no-children",
                     "h2-with-image-grants", "approval-opt-out"):
            with self.subTest(vector=name):
                await self.negotiate(name)

    async def test_a_refused_approver_leaves_the_children_readable(self):
        """The trace's worker has no permission posture. ACP opens no such session, so it is given one here."""
        await self.negotiate("approval-bind-refused", methods=("permissions/get", "permissions/set"))
        rig = await self.rig()
        rig.capabilities = CASES["approval-bind-refused"]["frames"][4]["wire"]["data"]
        await rig.initialize()
        reply = await rig.request("session/new", {"cwd": str(rig.root), "_meta": {RELAY: {"bindingId": "b-21"}}})
        self.assertEqual(reply["error"]["data"]["methods"], ["permissions/set"])

    async def test_a_host_without_notifications_gets_the_nonce_alone(self):
        for name in ("h1-request-only", "relay-absent"):
            with self.subTest(vector=name):
                rig = await self.rig()
                await rig.replay(name)
                rig.skip()
                self.assertFalse([params for params in rig.controls("ui/enable") if params["childApprovals"]])
                reply = next(message for peer, message in rig.log if peer == "host" and message.get("id") == 2)
                self.assertEqual(reply["result"]["_meta"].get(RELAY),
                                 {"bindingId": "b-21"} if name == "h1-request-only" else None)
                self.assertEqual(await self.ask(rig, LIST, {}), -32601)
                self.assertEqual(rig.controls("children/list"), [])

    async def test_the_approval_opt_in_needs_a_host_that_takes_notifications(self):
        for notifications in (False, True):
            offer = json.loads(json.dumps(OFFER))
            offer["clientCapabilities"]["_meta"][RELAY]["notifications"] = notifications
            rig = await self.opened(offer=offer)
            self.assertEqual([params["childApprovals"] for params in rig.controls("ui/enable")], [notifications])

    async def test_a_new_worker_without_an_approver_has_no_approvals(self):
        rig = await self.opened(SUB_A)
        self.assertTrue(rig.session().child_approvals)
        rig.capabilities = {**rig.capabilities, "methods": [
            method for method in rig.capabilities["methods"] if method != "ui/enable"]}
        await rig.session().restart(agents_enabled=True)
        async with self.answering(rig, "children/list", {"epoch": OTHER_EPOCH, "children": []}):
            self.assertIs((await self.ask(rig, LIST, {}))["childApprovals"], False)

    async def test_a_binding_carries_children_without_queue_modes(self):
        rig = await self.rig()
        await rig.initialize()
        with patch.object(session_relay, "supports_running_input", lambda state: False):
            await rig.open()
        echo = next(message for peer, message in reversed(rig.log) if peer == "host" and "result" in message
                    )["result"]["_meta"][RELAY]
        self.assertEqual(set(echo["requests"]) - set(child_relay.REQUESTS), {session_relay.LOOKUP_METHOD})
        self.assertIn(LIST, echo["requests"])

    async def test_an_incomplete_control_reply_proves_no_method(self):
        for missing in child_hub.CONTROL_KEYS - {"version", "methods"}:
            capabilities = {**CASES["h2-full"]["frames"][4]["wire"]["data"], "futureKey": True}
            self.assertIn("children/list", child_hub.native_methods(capabilities))
            del capabilities[missing]
            self.assertEqual(child_hub.native_methods(capabilities), frozenset(), missing)

    async def test_a_fork_is_narrowed_to_its_own_worker(self):
        rig = await self.opened(SUB_A)
        parent = rig.session()
        source = rig.root / "native.jsonl"
        source.write_text("{}\n")

        def publish(db):
            db.execute("UPDATE sessions SET file=? WHERE id=?", (str(source), parent.id))
            save_preferences(db, parent.id, {"forkHead": {"id": "entry-7", "sha256": "0" * 64}})
        await write_store(rig.server.args.state_dir, publish)
        frames = CASES["fork-narrows-again"]["frames"]
        rig.capabilities = frames[2]["wire"]["data"]
        await rig.replay("fork-narrows-again")
        self.assertEqual(rig.server.sessions[rig.names["s-fork"]].child_hub.children, {})
        self.assertIn("sub-a", parent.child_hub.children)

    async def test_a_lost_method_is_gone_at_once_and_a_new_one_waits_for_the_next_open(self):
        rig = await self.opened(SUB_A)
        session = rig.session()
        full = session.controls.capabilities
        session.controls.capabilities = {**full, "methods": [m for m in full["methods"] if m != "children/events"]}
        self.assertEqual(await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-a"}), -33102)
        rig.workers[0].child(**{**SUB_A, "seq": 5})
        await rig.settle()
        self.assertEqual(rig.relayed("children/activity")[1:], [])
        self.assertEqual(rig.controls("children/events"), [])

        narrow = await self.rig()
        narrow.capabilities = session.controls.capabilities
        await narrow.initialize()
        await narrow.open()
        binding = narrow.binding()
        self.assertFalse({EVENTS, child_relay.ACTIVITY} & (binding.requests | binding.notifications))
        narrow.session().controls.capabilities = full
        narrow.workers[0].child(**SUB_A)
        await narrow.settle()
        self.assertEqual(await self.ask(narrow, EVENTS, {"epoch": EPOCH, "childId": "sub-a"}), -33102)
        self.assertEqual(narrow.relayed("children/activity"), [])
        narrow.capabilities = full
        await narrow.replay("expansion-requires-fresh-open")
        self.assertIn(EVENTS, narrow.binding().requests)

    async def test_a_standard_client_keeps_its_parent_card(self):
        rig = await self.opened({**SUB_A, "seq": 4}, offer=CASES["relay-absent"]["frames"][0]["wire"]["params"])
        await rig.replay("parent-card-without-s3")
        self.assertFalse([m for _, m in rig.log if str(m.get("method", "")).startswith(PREFIX)])
        self.assertFalse([m for _, m in rig.log if m.get("method") == "session/update"
                          and ":" in m["params"]["update"].get("toolCallId", "")])


class RecordTests(ReplayCase):
    async def test_two_children_register_under_their_own_cards(self):
        rig = await self.opened()
        await rig.replay("register-two-children")

    async def test_a_snapshot_pages_with_one_native_read(self):
        rig = await self.opened(SUB_A, SUB_B)
        with patch.object(child_relay, "MAX_PAGE_ROWS", 1):
            await rig.replay("immutable-list-pages")
        self.assertEqual(len(rig.controls("children/list")), CASES["immutable-list-pages"]["expect"]["nativeListReads"])

    async def test_a_page_is_replayed_and_kept_while_its_children_change(self):
        rig = await self.opened(SUB_A, SUB_B)
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": [
                native_row("sub-a"), native_row("sub-b", 6, parentToolCallId=None)]}):
            with patch.object(child_relay, "MAX_PAGE_ROWS", 1):
                first = await self.ask(rig, LIST, {})
                rig.workers[0].child(**{**SUB_B, "seq": 9})
                await rig.settle()
                more = {"epoch": EPOCH, "page": first["nextPage"]}
                last = await self.ask(rig, LIST, more)
                self.assertEqual(await self.ask(rig, LIST, more), last)
        self.assertEqual([row["seq"] for row in last["children"]], [6])
        self.assertEqual(len(rig.controls("children/list")), 1)

    async def test_reading_a_page_again_gives_the_same_continuation(self):
        rig = await self.opened(SUB_A)
        rows = [native_row(f"sub-{name}") for name in "abc"]
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": rows}):
            with patch.object(child_relay, "MAX_PAGE_ROWS", 1):
                middle = {"epoch": EPOCH, "page": (await self.ask(rig, LIST, {}))["nextPage"]}
                page = await self.ask(rig, LIST, middle)
                self.assertEqual(await self.ask(rig, LIST, middle), page)
        self.assertEqual(([row["id"] for row in page["children"]], page["nextPage"] is None), (["sub-b"], False))
        self.assertEqual(len(rig.session().input_relay.list_pages), 2)

    async def test_a_repeated_frame_and_one_after_the_end_change_nothing(self):
        rig = await self.opened(SUB_A)
        hub, before = rig.session().child_hub, len(rig.relayed("children/activity"))
        rig.workers[0].child(**SUB_A)
        rig.workers[0].child("sub-b", seq=7, state="done", end="completed")
        rig.workers[0].child("sub-b", seq=9)
        await rig.settle()
        self.assertEqual((hub.children["sub-a"].seq, hub.children["sub-b"].seq, hub.children["sub-b"].state),
                         (4, 7, "done"))
        self.assertEqual([row for payload in rig.relayed("children/activity")[before:] for row in payload["children"]],
                         [{"id": "sub-b", "state": "done", "end": "completed", "seq": 7}])

    async def test_events_page_by_whole_records(self):
        rig = await self.opened(SUB_A, SUB_B)
        await self.replay_pages(rig, "events-two-children")
        rig = await self.opened({**SUB_B, "seq": 10})
        await rig.replay("additional-event-kinds")

    async def test_a_page_ends_at_the_last_whole_record_the_frame_limit_holds(self):
        rig = await self.opened({**SUB_B, "seq": 3})
        records = [{"event": "text", "data": {"id": "sub-b", "seq": seq, "epoch": EPOCH, "text": "별" * 40}}
                   for seq in (1, 2, 3)]
        answer = {"epoch": EPOCH, "events": records, "nextSeq": 4, "lowSeq": 1, "gap": False}
        async with self.answering(rig, "children/events", answer):
            for count, more in ((3, False), (2, True), (1, True)):
                exact = len(encode_frame({"jsonrpc": "2.0", "id": "rig-9999", "result": {
                    **answer, "events": records[:count], "hasMore": more}})) - 1
                for limit, held in ((exact, count), (exact - 1, count - 1)):
                    rig.ids = iter([9999])
                    with patch.object(child_relay, "MAX_RELAY_FRAME", limit):
                        page = await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-b"})
                    rig.log.clear()
                    if held == 0:
                        self.assertEqual(page, {"accepted": False, "reason": "result-too-large"})
                        continue
                    self.assertEqual([record["data"]["seq"] for record in page["events"]], list(range(1, held + 1)))
                    self.assertEqual(page["hasMore"], held < 3)
            rig.ids = iter(range(20000, 21000))

    async def test_a_full_ring_of_long_records_pages_within_the_frame_limit(self):
        """256 records of 512 characters are more than one frame holds. Nothing is lost between pages."""
        rig = await self.opened({**SUB_B, "seq": 300})
        records = [{"event": "text", "data": {"id": "sub-b", "seq": seq, "epoch": EPOCH, "text": "별" * 512}}
                   for seq in range(45, 301)]

        def events(params):
            after = params.get("afterSeq", 0)
            return {"epoch": EPOCH, "events": [record for record in records if record["data"]["seq"] > after],
                    "nextSeq": 301, "lowSeq": 45, "gap": after < 44}
        seen, after, pages = [], 44, 0
        async with self.answering(rig, "children/events", events):
            while True:
                page = await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-b", "afterSeq": after})
                pages += 1
                seen += [record["data"]["seq"] for record in page["events"]]
                if not page["hasMore"]:
                    break
                after = seen[-1]
        self.assertEqual((seen, pages), (list(range(45, 301)), 2))
        sizes = [len(line) - 1 for line in rig.lines if b'"hasMore"' in line]
        self.assertLessEqual(max(sizes), session_relay.MAX_RELAY_FRAME)
        self.assertGreater(max(sizes) + len(encode_frame(records[0])) + 2, session_relay.MAX_RELAY_FRAME)

    async def test_a_childs_calls_and_late_end_stay_on_their_cards(self):
        rig = await self.opened({**SUB_B, "seq": 4})
        await rig.replay("nested-tool-lifetime")
        rig = await self.opened(SUB_A)
        rig.workers[0].say({"type": "tool_execution_end", "toolCallId": "call-1", "toolName": "agent",
                            "result": {"content": []}})
        rig.session().subagents.clear()
        await rig.settle()
        await rig.replay("late-original-parent")

    async def test_a_row_names_the_card_acp_sent_for_a_hashed_call(self):
        rig = await self.opened()
        raw = "x" * 129
        rig.workers[0].say({"type": "tool_execution_start", "toolCallId": raw, "toolName": "agent", "args": {}})
        await rig.settle()
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": [
                native_row("sub-a", parentToolCallId="h:0ec9eb33e74510bcdd1f2ea55206e82f")]}):
            listed = await self.ask(rig, LIST, {})
        self.assertEqual(listed["children"][0]["parentToolCallId"], raw)


class RecoveryTests(ReplayCase):
    async def test_a_ring_gap_resumes_at_the_retained_suffix(self):
        rig = await self.opened({**SUB_B, "seq": 259})
        await self.replay_pages(rig, "ring-gap")
        rig = await self.opened({**SUB_B, "seq": 260})
        await self.replay_pages(rig, "retention-moves-during-recovery")

    async def test_the_same_epoch_replays_after_a_lost_socket(self):
        rig = await self.opened({**SUB_B, "seq": 7})
        await rig.replay("same-epoch-replay", frames=CASES["same-epoch-replay"]["frames"][13:])

    async def test_snapshots_after_a_transport_loss_read_native_again(self):
        for name, child in (("relay-sequence-gap", {**SUB_B, "seq": 2}), ("post-ack-buffer-full", {**SUB_B, "seq": 4}),
                            ("overload-slow-socket", {**SUB_B, "seq": 4})):
            with self.subTest(vector=name):
                rig = await self.opened(child)
                frames = [frame for frame in CASES[name]["frames"] if "exchange" in frame]
                await rig.replay(name, frames=frames)

    async def test_a_new_worker_starts_from_saved_history(self):
        rig = await self.opened({**SUB_A, "seq": 5, "job": None})
        worker = rig.workers[0]
        worker.child("sub-b", seq=4, parent=None)
        for seq, event, data in ((5, "tool_start", {"name": "write", "args": ""}), (6, "tool_end", {"status": "ok"})):
            worker.say({"type": "aelix_child", "event": event, "data": {"id": "sub-b", "seq": seq, "epoch": EPOCH,
                                                                       "callId": "t9", **data}})
        await rig.settle()
        old = rig.binding()
        await rig.replay("new-worker-saved-history")
        self.assertIsNot(rig.binding(), old)
        self.assertEqual((rig.session().child_hub.epoch, list(rig.session().child_hub.children)), (OTHER_EPOCH, ["sub-a"]))
        # The old binding sends nothing more, and its records are nobody's.
        sent = len(rig.relayed("children/activity"))
        old.child_changed("sub-a", child_hub.Child("done", "completed", 9))
        await rig.settle()
        self.assertEqual(len(rig.relayed("children/activity")), sent)
        self.assertEqual(await self.ask(rig, LIST, {}), -33102)


class RefusalTests(ReplayCase):
    async def test_a_read_needs_a_child_native_still_lists(self):
        rig = await self.opened(SUB_A)
        # 64 later ends push sub-b out of what native keeps.
        rig.workers[0].child("sub-b", seq=9, state="done", end="completed")
        for index in range(child_hub.ENDED_KEPT):
            rig.workers[0].child(f"sub-{index}", seq=2, state="done", end="completed")
        await rig.settle()
        await rig.replay("evicted-tombstone")
        self.assertEqual(await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "never"}), -33102)
        self.assertEqual(rig.controls("children/events"), [])

    async def test_a_list_reply_that_is_overtaken_is_not_shown(self):
        """Native named another epoch, or its worker is being replaced, before the reply was used."""
        def other_epoch(rig):
            rig.workers[0].child("sub-n", epoch=OTHER_EPOCH)

        def replacing(rig):
            rig.session().changing += 1
        for overtake in (other_epoch, replacing):
            with self.subTest(overtake=overtake.__name__):
                rig = await self.opened(SUB_A)
                listing = asyncio.create_task(self.ask(rig, LIST, {}))
                await rig.until(lambda: rig.controls("children/list"), "the read")
                line = next(message for _, message in reversed(rig.log) if control(message) == "children/list")
                rig.workers[0].reply(line, {"epoch": EPOCH, "children": [native_row("sub-a")]})
                overtake(rig)
                self.assertEqual(await listing, {"accepted": False, "reason": "session-changing"})
                rig.session().changing = 0

    async def test_a_late_frame_of_an_older_epoch_is_no_child_of_this_one(self):
        rig = await self.opened(SUB_A)
        rig.workers[0].child("sub-b", epoch=OTHER_EPOCH)
        await rig.settle()
        before = len(rig.relayed("children/activity"))
        rig.workers[0].child("sub-a", seq=9)
        await rig.settle()
        self.assertEqual(list(rig.session().child_hub.children), ["sub-b"])
        self.assertEqual(rig.relayed("children/activity")[before:], [])
        self.assertEqual(await self.ask(rig, EVENTS, {"epoch": OTHER_EPOCH, "childId": "sub-a"}), -33102)

    async def test_a_list_reply_keeps_the_order_the_children_ended_in(self):
        """Native lists its children by their start and forgets the one that ended first."""
        rig = await self.opened()
        with patch.object(child_hub, "ENDED_KEPT", 2):
            for child_id in ("sub-b", "sub-a"):
                rig.workers[0].child(child_id, seq=2, state="done", end="completed")
            await rig.settle()
            rows = [native_row(child_id, 2, state="done", end="completed") for child_id in ("sub-a", "sub-b")]
            async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": rows}):
                await self.ask(rig, LIST, {})
            rig.workers[0].child("sub-c", seq=2, state="done", end="completed")
            await rig.settle()
        self.assertEqual(list(rig.session().child_hub.children), ["sub-a", "sub-c"])

    async def test_a_worker_that_ends_no_child_cannot_grow_the_mirror(self):
        rig = await self.opened()
        with patch.object(child_hub, "LIVE_KEPT", 3):
            rig.workers[0].child("sub-z", seq=1, state="done", end="completed")
            for index in range(5):
                rig.workers[0].child(f"sub-{index}", seq=1)
            await rig.settle()
        # The oldest live ones go. One that ended is counted by the other bound.
        self.assertEqual(list(rig.session().child_hub.children), ["sub-z", "sub-2", "sub-3", "sub-4"])
        self.assertEqual(await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-0"}), -33102)

    async def test_a_cursor_no_reply_gave_out_is_refused(self):
        rig = await self.opened({**SUB_B, "seq": 11})
        await rig.replay("negative-cursor")
        await rig.replay("future-cursor")
        self.assertEqual(rig.controls("children/events"), [])

    async def test_natives_refusal_is_named_only_when_the_cursor_explains_it(self):
        rig = await self.opened()
        rows = [native_row("sub-a", 5), native_row("sub-b", 5)]
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": rows}):
            await self.ask(rig, LIST, {})
        rig.skip()
        await rig.replay("confirmed-read-refusal")
        reading = asyncio.create_task(self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-b", "afterSeq": 5}))
        await rig.until(lambda: len(rig.controls("children/events")) == 2, "the read")
        rig.workers[0].reply(rig.log[-1][1], error="/fixture/private S3_SYNTHETIC_SECRET")
        self.assertEqual(await reading, -32603)
        self.assertNotIn("S3_SYNTHETIC_SECRET", b"".join(rig.lines).decode())

    async def test_a_page_token_is_bound_to_its_binding_epoch_and_minute(self):
        rig = await self.opened(SUB_A, SUB_B)
        await rig.open("s-43", "b-22", "worker-2")
        rows = {"epoch": EPOCH, "children": [native_row("sub-a"), native_row("sub-b", 6)]}
        rig.workers[1].child("sub-a")
        await rig.settle()
        with patch.object(child_relay, "MAX_PAGE_ROWS", 1):
            async with self.answering(rig, "children/list", rows):
                foreign = await self.ask(rig, LIST, {}, session="s-43", binding="b-22")
            rig.names["page-a1"] = foreign["nextPage"]
            rig.skip()
            await rig.replay("foreign-snapshot-token")
            relay, now = rig.session().input_relay, [1000.0]
            relay.clock = lambda: now[0]
            rig.workers.reverse()  # `answering` serves the latest worker.
            async with self.answering(rig, "children/list", rows):
                own = await self.ask(rig, LIST, {})
                self.assertEqual(await self.ask(rig, LIST, {"epoch": OTHER_EPOCH, "page": own["nextPage"]}),
                                 {"accepted": False, "reason": "stale-page"})
                now[0] += session_relay.LIST_CURSOR_TTL - 0.001
                self.assertEqual(len((await self.ask(rig, LIST, {"epoch": EPOCH, "page": own["nextPage"]}))["children"]), 1)
                now[0] += 0.001
                rig.names["page-a1"] = own["nextPage"]
                rig.skip()
                await rig.replay("expired-page")
                again = await self.ask(rig, LIST, {})
                rig.workers[-1].child("sub-a", epoch=OTHER_EPOCH)
                await rig.settle()
                self.assertEqual(await self.ask(rig, LIST, {"epoch": EPOCH, "page": again["nextPage"]}),
                                 {"accepted": False, "reason": "stale-page"})
        self.assertEqual(relay.list_snapshots, {})

    async def test_a_full_snapshot_cache_keeps_what_it_holds(self):
        rig = await self.opened(SUB_A, SUB_B)
        relay = rig.session().input_relay
        relay.list_snapshots = {str(n): (256 * 1024, relay.clock() + 60) for n in range(8)}
        with patch.object(child_relay, "MAX_PAGE_ROWS", 1):
            await rig.replay("snapshot-cache-full")
        self.assertEqual((len(relay.list_snapshots), relay.list_pages), (8, {}))

    async def test_one_record_past_the_frame_limit_is_refused_whole(self):
        rig = await self.opened(SUB_A)
        huge = native_row("sub-a", profile="x" * session_relay.MAX_RELAY_FRAME)
        async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": [huge, native_row("sub-b")]}):
            self.assertEqual(await self.ask(rig, LIST, {}), {"accepted": False, "reason": "result-too-large"})

    async def test_an_unknown_word_voids_the_snapshot(self):
        rig = await self.opened(SUB_A)
        for change in ({"state": "/fixture/private"}, {"end": "S3_SYNTHETIC_SECRET"}, {"seq": "4"}, {"lowSeq": -1},
                       {"profile": None}, {"parentToolCallId": 5}, {"id": ""}):
            async with self.answering(rig, "children/list", {"epoch": EPOCH, "children": [native_row("sub-a", **change)]
                                                             if "seq" not in change else
                                                             [{**native_row("sub-a"), **change}]}):
                self.assertEqual(await self.ask(rig, LIST, {}), -32603, change)
        self.assertIn("sub-a", rig.session().child_hub.children)

    async def test_an_answer_about_another_epoch_or_child_is_not_shown(self):
        rig = await self.opened(SUB_A)
        record = {"event": "text", "data": {"id": "sub-a", "seq": 1, "epoch": EPOCH, "text": "t"}}
        answer = {"epoch": EPOCH, "events": [record], "nextSeq": 5, "lowSeq": 1, "gap": False}

        def data(**change):
            return {**answer, "events": [{**record, "data": {**record["data"], **change}}]}

        for reply, expected in (
                (data(id="sub-b"), -32603), (data(epoch=OTHER_EPOCH), -32603), (data(seq=5), -32603),
                ({**answer, "events": [record, record]}, -32603), ({**answer, "gap": None}, -32603),
                ({**answer, "epoch": OTHER_EPOCH}, {"accepted": False, "reason": "stale-epoch"})):
            async with self.answering(rig, "children/events", reply):
                self.assertEqual(await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-a"}), expected)

    async def test_a_foreign_binding_or_epoch_reads_nothing(self):
        rig = await self.opened(SUB_A)
        payload = {"epoch": EPOCH, "childId": "sub-a"}
        self.assertEqual(await self.ask(rig, EVENTS, payload, binding="b-other"), -33102)
        self.assertEqual(await self.ask(rig, LIST, {}, binding="b-other"), -33102)
        self.assertEqual(await self.ask(rig, EVENTS, {**payload, "epoch": OTHER_EPOCH}),
                         {"accepted": False, "reason": "stale-epoch"})
        for malformed in ({**payload, "extra": 1}, {"epoch": EPOCH}, {**payload, "afterSeq": "1"},
                          {**payload, "afterSeq": True}, {**payload, "afterSeq": None}, {**payload, "childId": ""},
                          {**payload, "epoch": "x" * 129}):
            self.assertEqual(await self.ask(rig, EVENTS, malformed), -32602, malformed)
        for malformed in ({"epoch": EPOCH}, {"page": "p"}, {"limit": 1}, []):
            self.assertEqual(await self.ask(rig, LIST, malformed), -32602, malformed)
        self.assertEqual((rig.controls("children/events"), rig.controls("children/list")), ([], []))

    async def test_a_changing_worker_is_not_read(self):
        rig = await self.opened(SUB_A)
        session, refused = rig.session(), {"accepted": False, "reason": "session-changing"}
        session.changing += 1
        self.assertEqual(await self.ask(rig, LIST, {}), refused)
        self.assertEqual(await self.ask(rig, EVENTS, {"epoch": EPOCH, "childId": "sub-a"}), refused)
        session.changing -= 1
        reading = asyncio.create_task(self.ask(rig, LIST, {}))
        await rig.until(lambda: rig.controls("children/list"), "the read")
        session.raise_fence()
        self.assertEqual(await reading, refused)
        session.changing -= 1
        self.assertEqual(len(rig.controls("children/list")), 1)


class ActivityTests(ReplayCase):
    @contextlib.contextmanager
    def window(self):
        """Hold every frame back until the yielded event is set, however long the changes take."""
        closed = asyncio.Event()
        with patch.object(child_activity, "asyncio", SimpleNamespace(
                create_task=asyncio.create_task, sleep=lambda _interval: closed.wait())):
            yield closed

    async def test_changes_coalesce_into_one_frame(self):
        rig = await self.opened({**SUB_A, "seq": 3}, {**SUB_B, "seq": 3})
        frames = CASES["ack-coalesce-single-delivery"]["frames"]
        rig.names["b-21"] = "b-21"
        before, children = len(rig.relayed("children/activity")), rig.session().child_hub.children
        traced = frames[9]["wire"]["params"]["payload"]
        with self.window() as closed:
            await rig.replay("ack-coalesce-single-delivery", frames=frames[6:9])
            await rig.until(lambda: all(children[row["id"]].seq == row["seq"] for row in traced["children"]), "the changes")
            closed.set()
            await rig.until(lambda: len(rig.relayed("children/activity")) > before, "the activity")
        self.assertEqual(rig.relayed("children/activity")[before:], [traced])

    async def test_a_running_child_is_what_the_delivery_traces_start_from(self):
        for name in ("overload-slow-socket", "socket-close-on-pressure", "post-ack-buffer-full",
                     "validated-desktop-launch", "same-origin-authenticated-browser"):
            with self.subTest(vector=name):
                rig = await self.opened({**SUB_B, "seq": 3})
                before = len(rig.relayed("children/activity"))
                rig.workers[0].say({"type": "aelix_child", "event": "text", "data": {
                    "id": "sub-b", "seq": 4, "epoch": EPOCH, "text": "x"}})
                await rig.until(lambda: len(rig.relayed("children/activity")) > before, "the activity")
                traced = next(f["wire"] for f in CASES[name]["frames"] if f["wire"].get("method") == child_relay.ACTIVITY)
                self.assertEqual(rig.relayed("children/activity")[before:], [traced["params"]["payload"]])

    async def test_every_frame_waits_out_its_interval(self):
        """At most ten a second however fast changes come, also where a timer fires one tick early."""
        tick = 0.0157  # The clock tick of Windows.
        self.assertLessEqual(1 / (child_activity.INTERVAL - tick), 10)
        rig = await self.opened(SUB_A)
        children, waits, over = rig.session().child_hub.children, [], asyncio.Semaphore(0)
        before = len(rig.relayed("children/activity"))

        async def sleep(interval):
            waits.append(interval)
            await over.acquire()
        with patch.object(child_activity, "asyncio", SimpleNamespace(create_task=asyncio.create_task, sleep=sleep)):
            for frame, seqs in enumerate(((5, 6, 7), (8,), (9, 10))):
                for seq in seqs:
                    rig.workers[0].say({"type": "aelix_child", "event": "text", "data": {
                        "id": "sub-a", "seq": seq, "epoch": EPOCH, "text": str(seq)}})
                await rig.until(lambda: children["sub-a"].seq == seqs[-1] and len(waits) > frame, "the changes")
                self.assertEqual(len(rig.relayed("children/activity")), before + frame)
                over.release()
                await rig.until(lambda: len(rig.relayed("children/activity")) > before + frame, "the frame")
        self.assertEqual(waits, [child_activity.INTERVAL] * 3)
        self.assertEqual([payload["children"][0]["seq"] for payload in rig.relayed("children/activity")[before:]], [7, 8, 10])

    async def test_an_end_is_kept_until_it_is_sent(self):
        rig = await self.opened(SUB_A)
        sending, released, write = asyncio.Event(), asyncio.Event(), rig.pipe.write

        async def slow(raw, **options):
            if b"children/activity" in raw:
                sending.set()
                await released.wait()
            await write(raw, **options)
        rig.pipe.write = slow
        worker = rig.workers[0]
        worker.say({"type": "aelix_child", "event": "text", "data": {"id": "sub-a", "seq": 5, "epoch": EPOCH, "text": "x"}})
        await sending.wait()
        worker.child("sub-c", seq=2, state="done", end="completed")
        # A blocked stdout holds the reader back too: it has read the child and not yet its end.
        await rig.until(lambda: "sub-c" in rig.session().child_hub.children, "the child")
        released.set()

        def ended():
            return [row for payload in rig.relayed("children/activity") for row in payload["children"] if row["end"]]
        await rig.until(ended, "its end")
        self.assertEqual(ended(), [{"id": "sub-c", "state": "done", "end": "completed", "seq": 2}])

    async def test_an_end_is_told_before_its_snapshot_is_void(self):
        """Native lists an ended child of an old epoch no more, so the hint alone would lose its end."""
        def ended(child_id, seq=9):
            return {"id": child_id, "state": "stopped", "end": "stopped", "seq": seq}

        rig = await self.opened(SUB_A, SUB_B, {**SUB_A, "child_id": "sub-c"})
        worker, hub, before = rig.workers[0], rig.session().child_hub, len(rig.relayed("children/activity"))

        async def said(child_id, seq):
            worker.say({"type": "aelix_child", "event": "text", "data": {
                "id": child_id, "seq": seq, "epoch": EPOCH, "text": "x"}})
            await rig.until(lambda: hub.children[child_id].seq == seq, "the change")
        with self.window() as closed:
            worker.child("sub-a", seq=9, state="stopped", end="stopped")
            await said("sub-c", 9)
            rig.binding().replaced(EPOCH)
            worker.child("sub-b", seq=9, state="stopped", end="stopped")  # One that comes after it counts too.
            await said("sub-c", 10)  # The new list has this.
            closed.set()
            await rig.until(lambda: len(rig.relayed("children/activity")) == before + 2, "the ends and the hint")
        self.assertEqual(rig.relayed("children/activity")[before:], [
            {"epoch": EPOCH, "children": [ended("sub-a"), ended("sub-b")]}, {"epoch": EPOCH, "resync": True}])
        await said("sub-c", 11)
        await rig.settle()
        self.assertEqual(rig.relayed("children/activity")[-1]["children"],
                         [{"id": "sub-c", "state": "running", "end": None, "seq": 11}])

        # A worker that is replaced under the binding ends its children first.
        rig = await self.opened(SUB_A, SUB_B)
        before = len(rig.relayed("children/activity"))
        spawn = rig.spawn
        with self.window() as closed:
            async def spawned(*argv, **options):
                closed.set()  # The interval is over while there is no worker.
                await rig.settle_quietly()
                return await spawn(*argv, **options)
            rig.workers[0].child("sub-a", seq=9, state="stopped", end="stopped")
            with patch("asyncio.create_subprocess_exec", spawned):
                await rig.session().restart(agents_enabled=True)
            await rig.until(lambda: len(rig.relayed("children/activity")) == before + 2, "the end and the hint")
        self.assertEqual(rig.relayed("children/activity")[before:], [
            {"epoch": EPOCH, "children": [ended("sub-a")]}, {"epoch": EPOCH, "resync": True}])

    async def test_the_client_lists_again_also_when_the_worker_was_gone_before_its_replacement(self):
        hint = {"epoch": EPOCH, "resync": True}
        # A compaction that passed its deadline closed the worker. The next prompt starts another.
        rig = await self.opened(SUB_A)
        answer, prompt = rig.answer, {"sessionId": rig.names["s-42"], "prompt": [{"type": "text", "text": "/compact"}]}
        rig.answer = lambda worker, message: None if message["type"] == "compact" else answer(worker, message)
        rig.server.args.command_timeout = 0.05
        self.assertIn("error", await rig.request("session/prompt", prompt))
        self.assertNotIn(hint, rig.relayed("children/activity"))
        prompt["prompt"][0]["text"] = "go on"
        turn = asyncio.create_task(rig.request("session/prompt", prompt))
        await rig.until(lambda: len(rig.workers) == 2 and rig.workers[1].streaming, "the prompt at the new worker")
        rig.workers[1].streaming = False
        self.assertEqual((await turn)["result"]["stopReason"], "end_turn")
        await rig.until(lambda: hint in rig.relayed("children/activity"), "the hint after a compaction")

        # A replacement failed, and the recovery after it did not (`apply_extension_override`).
        rig = await self.opened(SUB_A)
        session, spawn, failures = rig.session(), rig.spawn, [OSError("/fixture/private")]

        async def spawned(*argv, **options):
            if failures:
                raise failures.pop()
            return await spawn(*argv, **options)
        with patch("asyncio.create_subprocess_exec", spawned):
            with self.assertRaises(OSError):
                await session.restart(preserve_history=True)
            self.assertNotIn(hint, rig.relayed("children/activity"))
            await session.restart(preserve_history=True)
        await rig.until(lambda: hint in rig.relayed("children/activity"), "the hint after a recovery")

    async def test_a_batch_that_cannot_fit_asks_for_a_snapshot(self):
        rig = await self.opened(SUB_A)
        before = len(rig.relayed("children/activity"))
        with patch.object(child_relay, "MAX_RELAY_FRAME", 200):
            rig.workers[0].child(**{**SUB_A, "seq": 5, "state": "done", "end": "completed"})
            await rig.settle()
        self.assertEqual(rig.relayed("children/activity")[before:],
                         [CASES["terminal-batch-overflow"]["frames"][0]["wire"]["params"]["payload"]])
        rig.skip()
        await rig.replay("terminal-batch-overflow", frames=CASES["terminal-batch-overflow"]["frames"][3:7])

    async def test_an_unknown_word_asks_for_a_snapshot(self):
        rig = await self.opened(SUB_A)
        before = len(rig.relayed("children/activity"))
        rig.workers[0].child("sub-c", state="/fixture/private")
        await rig.settle()
        self.assertEqual(rig.relayed("children/activity")[before:], [{"epoch": EPOCH, "resync": True}])

    async def test_the_frame_limit_counts_the_line_as_written(self):
        rig = await self.opened()
        binding = rig.binding()
        for size, fits in ((262143, True), (262144, True), (262145, False)):
            wire = next(f["wire"] for f in CASES[f"frame-bytes-{size}"]["frames"] if "jsonrpc" in f["wire"])
            binding.session.id, session_id = wire["params"]["sessionId"], binding.session.id
            self.assertEqual(binding.fits_notification(wire["method"], wire["params"]["payload"]), fits, size)
            binding.session.id = session_id

    async def test_nothing_is_sent_after_the_binding_is_retired(self):
        rig = await self.opened(interval=0.02)
        sent = len(rig.relayed("children/activity"))
        rig.workers[0].child(**SUB_A)
        await asyncio.sleep(0)
        rig.session().studio_resources.retired_binding = "b-21"
        await asyncio.sleep(0.05)
        self.assertEqual(len(rig.relayed("children/activity")), sent)
        self.assertEqual(await self.ask(rig, LIST, {}), -33102)

        # Also when the hint was already waiting for stdout.
        rig = await self.opened(interval=0.02)
        async with rig.server.output_lock:
            rig.workers[0].child(**SUB_A)
            await rig.until(lambda: rig.session().child_hub.children, "the child")
            await asyncio.sleep(0.05)
            rig.session().studio_resources.retired_binding = "b-21"
        await asyncio.sleep(0.05)
        self.assertEqual(rig.relayed("children/activity"), [])

    async def test_nothing_is_sent_or_served_before_the_open_reply(self):
        rig = await self.rig(interval=0.01)
        await rig.initialize()
        send, early = rig.server.send, []

        async def slow(message, **options):
            if "configOptions" in message.get("result", {}):
                # The binding exists, and its reply is still on the way to stdout.
                rig.workers[0].child(**SUB_A)
                await asyncio.sleep(0.05)
                early.extend(rig.relayed("children/activity"))
                session_id = message["result"]["sessionId"]
                early.append((await rig.request(LIST, {"sessionId": session_id, "bindingId": "b-21", "payload": {}}))["error"])
            await send(message, **options)
        rig.server.send = slow
        await rig.open()
        self.assertEqual(early, [{"code": -33102, "message": "Scope denied"}])
        self.assertEqual([payload["children"][0]["id"] for payload in rig.relayed("children/activity")], ["sub-a"])


class ApprovalTests(ReplayCase):
    def answers(self, rig):
        return [message for peer, message in rig.log if peer != "host" and message["type"] == "extension_ui_response"]

    def questions(self, rig):
        return [message for peer, message in rig.log if message.get("method") == "session/request_permission"]

    async def test_each_choice_reaches_the_child_that_asked(self):
        for name in ("allow-once", "allow-always", "reject-once", "recover-pending-after-disconnect"):
            with self.subTest(vector=name):
                rig = await self.opened(SUB_A, {**SUB_B, "parent": "call-1", "seq": 4})
                await rig.replay(name)
                self.assertEqual(len(self.answers(rig)), 1)

    async def test_a_withdrawn_question_leaves_the_parents_open(self):
        rig = await self.opened({**SUB_B, "parent": "call-1", "seq": 6, "job": "job-1"})
        parent = asyncio.create_task(rig.workers[0].ask_parent("parent-t4", "write", {}))
        await rig.replay("withdraw-only-original")
        self.assertFalse(parent.done())
        self.assertEqual(len(rig.session().permissions), 1)
        rig.send({"jsonrpc": "2.0", "id": rig.names["parent-q"],
                  "result": {"outcome": {"outcome": "selected", "optionId": "allow-once"}}})
        self.assertEqual(await asyncio.wait_for(parent, 5), {"allow": True})

    async def test_an_answer_after_the_question_was_taken_back_does_nothing(self):
        for retire in ("withdrawn", "end", "epoch"):
            with self.subTest(retire=retire):
                rig = await self.opened({**SUB_B, "parent": "call-1", "seq": 4})
                await rig.replay("allow-always", frames=CASES["allow-always"]["frames"][:2])
                worker = rig.workers[0]
                if retire == "withdrawn":
                    worker.say({"type": "aelix_child", "event": "approval", "data": {
                        "id": "sub-b", "seq": 5, "epoch": EPOCH, "callId": "t9", "toolName": "bash", "step": "withdrawn"}})
                else:
                    ending = {"end": "stopped", "state": "stopped"} if retire == "end" else {"epoch": OTHER_EPOCH}
                    worker.child("sub-b", seq=9, **ending)
                asked = rig.names["acp-q2"]
                await rig.until(lambda: any(m.get("method") == "$/cancel_request" and m["params"] == {"requestId": asked}
                                            for _, m in rig.log) and self.answers(rig), "the take-back")
                rig.send({"jsonrpc": "2.0", "id": asked,
                          "result": {"outcome": {"outcome": "selected", "optionId": "allow-always"}}})
                await rig.settle_quietly()
                self.assertEqual(self.answers(rig), [{"type": "extension_ui_response", "id": "q-2", "cancelled": True}])

    async def test_a_question_without_a_live_child_of_this_epoch_is_not_asked(self):
        rig = await self.opened({"child_id": "sub-a", "epoch": OTHER_EPOCH})
        await rig.replay("unverifiable-native-question")
        question = CASES["unverifiable-native-question"]["frames"][0]["wire"]
        for child_id, epoch in (("sub-b", OTHER_EPOCH), ("sub-c", OTHER_EPOCH), ("sub-a", None)):
            if child_id == "sub-c":
                rig.workers[0].child(child_id, seq=2, epoch=OTHER_EPOCH, state="done", end="completed")
            rig.workers[0].say({**question, "id": child_id, "child": {**question["child"], "id": child_id, "epoch": epoch}})
            await rig.until(lambda: self.answers(rig)[-1]["id"] == child_id, "the denial")
        self.assertEqual({answer.get("cancelled") for answer in self.answers(rig)}, {True})
        self.assertEqual(self.questions(rig), [])

    async def test_a_question_is_not_asked_unless_native_confirmed_the_approver(self):
        rig = await self.rig()
        rig.enabled = {"enabled": True, "childApprovals": False}
        await rig.initialize()
        worker = await rig.open()
        worker.child(**{**SUB_B, "parent": "call-1"})
        worker.say(CASES["allow-once"]["frames"][0]["wire"])
        await rig.until(lambda: self.answers(rig), "the denial")
        self.assertEqual((self.answers(rig)[0].get("cancelled"), self.questions(rig)), (True, []))

    async def test_a_question_during_the_open_waits_for_the_open_reply(self):
        rig = await self.opened()
        rig.aliases.clear()  # The trace's worker is the one its load starts.
        frames = CASES["child-question-before-echo"]["frames"]
        # The replay of history holds the open: the worker asks inside it.
        read, asked = rig.server.replay_history, asyncio.Event()

        async def replay_history(session):
            rig.workers[-1].child(**SUB_A)
            rig.workers[-1].say(frames[5]["wire"])
            await rig.until(lambda: session.questions, "the question")
            for _ in range(20):
                await asyncio.sleep(0)
            self.assertEqual(self.questions(rig), [])
            asked.set()
            return await read(session)
        with patch.object(rig.server, "replay_history", replay_history):
            await rig.replay("child-question-before-echo", frames=[*frames[:5], *frames[6:]])
        self.assertTrue(asked.is_set())
        self.assertEqual(rig.controls("ui/enable", rig.workers[-1]), [{"enabled": True, "childApprovals": True}])

    async def test_a_failed_open_answers_its_held_question(self):
        rig = await self.opened()
        question = CASES["child-question-before-echo"]["frames"][5]["wire"]

        async def replay_history(session):
            rig.workers[-1].child(**SUB_A)
            rig.workers[-1].say(question)
            await rig.until(lambda: session.questions, "the question")
            await asyncio.sleep(0.01)
            raise RuntimeError("history")
        with patch.object(rig.server, "replay_history", replay_history):
            reply = await rig.request("session/load", {"sessionId": rig.names["s-42"], "cwd": str(rig.root),
                                                       "_meta": {RELAY: {"bindingId": "b-22"}}})
        self.assertIn("error", reply)
        self.assertEqual((self.answers(rig), self.questions(rig)),
                         ([{"type": "extension_ui_response", "id": "q-25", "cancelled": True}], []))

    async def test_a_question_does_not_outlive_its_binding(self):
        rig = await self.opened({**SUB_B, "parent": "call-1", "seq": 4})
        await rig.replay("allow-once", frames=CASES["allow-once"]["frames"][:2])
        async with rig.session().mutation_lock:
            # The load is refused, but the host has already moved on from this binding.
            reply = await rig.request("session/load", {"sessionId": rig.names["s-42"], "cwd": str(rig.root),
                                                       "_meta": {RELAY: {"bindingId": "b-22"}}})
            self.assertIn("error", reply)
            await rig.until(lambda: self.answers(rig), "the denial")
            self.assertTrue([m for _, m in rig.log if m.get("method") == "$/cancel_request"])
            # Nor may the child ask a new one under it.
            asked, question = len(self.questions(rig)), CASES["allow-once"]["frames"][0]["wire"]
            rig.workers[0].say({**question, "id": "q-late", "tool": {**question["tool"], "callId": "t10"}})
            await rig.until(lambda: len(self.answers(rig)) == 2, "the second denial")
        self.assertEqual([answer.get("cancelled") for answer in self.answers(rig)], [True, True])
        self.assertEqual(len(self.questions(rig)), asked)

    async def test_a_childs_paths_reach_only_its_question(self):
        rig = await self.opened({**SUB_B, "parent": "call-1", "seq": 4})
        frames = CASES["owner-private-file-and-error"]["frames"]
        await rig.replay("owner-private-file-and-error", frames=[f for f in frames[:10] if "acp" in (f["from"], f["to"])])

    async def test_the_opt_in_opens_no_other_dialog(self):
        rig = await self.opened(SUB_A)
        rig.workers[0].say({"type": "extension_ui_request", "id": "d-1", "method": "input", "title": "Any"})
        await rig.until(lambda: self.answers(rig), "the denial")
        self.assertEqual(self.answers(rig), [{"type": "extension_ui_response", "id": "d-1", "cancelled": True}])
        self.assertFalse([m for _, m in rig.log if m.get("method") == "_aelix/client_action"])


if __name__ == "__main__":
    unittest.main()
