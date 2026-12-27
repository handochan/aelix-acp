"""Extension override vectors over the ACP relay (ACP #80), with a scripted worker behind the real store."""
import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from aelix_acp.runtime import extension_relay, manual_approval, profile_reselection, session_relay
from aelix_acp.runtime.managed_extensions import read_launch
from aelix_acp.runtime.store import load_preferences, save_preferences
from aelix_acp.runtime.studio_resources import TOO_LARGE
from aelix_acp.server import Server, Session
from aelix_acp.wire.errors import BackendError, ProtocolError
from aelix_acp.wire.transport import encode_frame
from test_studio_resources import load_cases

CASES = load_cases(Path(__file__).with_name("fixtures") / "studio-7-extension-overrides-v1.json")
MANUAL = json.loads((Path(__file__).parent / "fixtures/acp-manual-approval-v1.json").read_text(encoding="utf-8"))
NOTES, CALENDAR, RETIRED = "aelix-notes:notes", "aelix-calendar:calendar", "aelix-retired:retired"
OPERATION = CASES["set-off"]["acpRequest"]["params"]["_meta"]
ALLOW = CASES["set-off"]["permissionOutcome"]


class OverrideRelayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.outcome = ALLOW
        self.frames, self.cards = [], []
        self.card_sent = asyncio.Event()
        await self.adapter(CASES["snapshot"]["launch"], stored=CASES["snapshot"]["stored"])

    async def adapter(self, launch, *, stored=None, binding="b-21", offer=("sessionRelay", "manualApproval")):
        """A new adapter process on the same store: its own launcher snapshot, worker and binding."""
        self.managed = self.snapshot(launch) if launch is not None else None
        self.server = Server(SimpleNamespace(profile="coding", state_dir=str(self.root), managed_extensions=self.managed))
        self.addCleanup(self.server.db.close)
        self.server.send = self.send
        meta = {session_relay.META_KEY: {"version": 1, "notifications": False}, manual_approval.META_KEY: MANUAL["offer"]}
        self.initialized = await self.server.dispatch("initialize", {"protocolVersion": 1, "clientCapabilities": {
            "_meta": {key: value for key, value in meta.items() if key.removeprefix("aelix/") in offer}}})
        if stored is not None:
            with self.server.db:
                save_preferences(self.server.db, "s-42", {"extensionOverrides": stored})
        self.session = Session(self.server, "s-42", str(self.root))
        self.server.sessions[self.session.id] = self.session
        self.session.socket_dir = str(self.root)
        self.session.lease = SimpleNamespace(closed=False)
        self.session.controls.capabilities = {"methods": ["resources/list", "agents/show"]}
        self.session.rpc = AsyncMock(side_effect=self.native)
        self.session.restart = self.restart
        self.now = 100.0
        self.relay = session_relay.SessionRelay(self.session, binding, clock=lambda: self.now)
        self.relay.manual_ready = True
        self.session.input_relay = self.relay
        self.restarts, self.starting = [], asyncio.Event()
        self.broken, self.hold, self.recovery_error, self.exits_after_commit = set(), None, None, False
        self.worker(self.session.extension_overrides)

    def snapshot(self, launch):
        path = self.root / (launch["generation"] + ".json")
        path.write_text(json.dumps({**launch, "sitePackages": str(self.root)}), encoding="utf-8")
        return read_launch(str(path))

    def worker(self, overrides):
        self.loaded = dict(overrides)
        self.session.proc = SimpleNamespace(returncode=None)

    async def native(self, command, *, method=None, **kwargs):
        if command == "abort":
            return {}
        self.assertEqual((command, method), ("aelix_control", "resources/list"))
        rows = [(item.id, item.worker_reference(self.session.socket_dir, index))
                for index, item in enumerate(self.managed.entries) if item.enabled(self.loaded)]
        return {"extensions": [{"name": path, "source": path} for name, path in rows if name not in self.broken],
                "extensionErrors": [{"source": path} for name, path in rows if name in self.broken]}

    async def restart(self, *, preserve_history):
        """Session.restart as the change drives it: the candidate worker, its verification, then the commit."""
        session, server = self.session, self.server
        planned, session._pending_extension_change = session._pending_extension_change, None
        self.assertTrue(preserve_history)
        self.restarts.append(planned)
        server.starting_ids.add(session.id)
        server.restarting[session.id] = session
        session.changing += 1
        session.studio_resources.retire_approval(keep_recovery=True)
        session.studio_resources.invalidate_pages()
        server.sessions.pop(session.id, None)
        session.proc = None
        session.reset_cancellation()
        server.pending_stop_sessions[session.id] = session
        try:
            self.starting.set()
            if planned is None and self.recovery_error is not None:
                raise self.recovery_error
            if planned is not None and self.hold is not None:
                await self.hold.wait()
            saved = load_preferences(server.db, session.id)
            session.studio_resources.reset(saved)
            session.restore_launch_preferences(saved)
            if planned is not None:
                session.extension_overrides = planned.overrides
            self.worker(session.extension_overrides)
            status = await self.managed.verify_start(session, known_failures=session._known_failures)
            with server.db:
                save_preferences(server.db, session.id, {**saved, "extensionOverrides": session.extension_overrides})
            if planned is not None and self.exits_after_commit:
                session.proc = None
                raise ProtocolError("closed", -32603, {"kind": "session_worker_closed_after_commit"})
            server.sessions[session.id] = session
            return status
        finally:
            server.pending_stop_sessions.pop(session.id, None)
            server.restarting.pop(session.id, None)
            server.starting_ids.discard(session.id)
            session.changing -= 1

    async def send(self, frame, *, before_send=None):
        if before_send is not None:
            before_send()
        self.frames.append(frame)
        if frame.get("method") != "session/request_permission":
            return
        self.cards.append(frame)
        self.card_sent.set()
        if self.outcome is not None:
            self.answer(frame, self.outcome)

    def answer(self, card, outcome):
        nonce = card["params"]["_meta"][manual_approval.META_KEY]["nonce"]
        self.server.pending[card["id"]].set_result({
            "outcome": outcome, "_meta": {manual_approval.META_KEY: {"nonce": nonce}}})

    def post(self, case):
        case = CASES[case]
        return case["post"] if "post" in case else self.post(case["on"])

    async def call(self, case, *, payload=None, binding=None, wire=False, meta=OPERATION):
        post = self.post(case)
        params = {"sessionId": self.session.id, "bindingId": binding or post["bindingId"],
                  "payload": post["payload"] if payload is None else payload}
        if meta is not None and post["method"] == extension_relay.SET:
            params["_meta"] = meta
        if wire:
            await self.server.handle({"jsonrpc": "2.0", "id": 7, "method": post["method"], "params": params})
            return self.frames[-1]
        return await self.server.dispatch(post["method"], params)

    async def assert_result(self, case, **kwargs):
        self.assertEqual(await self.call(case, **kwargs), CASES[case]["result"])

    def overrides(self):
        return load_preferences(self.server.db, "s-42")["extensionOverrides"]

    async def assert_untouched(self, case, *, cards=0, **kwargs):
        """The vector's refusal, with the saved overrides and the worker as they were."""
        before, worker = self.overrides(), self.session.proc
        await self.assert_result(case, **kwargs)
        self.assertEqual((self.overrides(), self.restarts, len(self.cards)), (before, [], cards))
        self.assertIs(self.session.proc, worker)

    # === what a connection is offered ===

    async def test_only_a_connection_with_a_snapshot_is_offered_and_served_the_methods(self):
        def offered():
            return self.initialized["agentCapabilities"]["_meta"][session_relay.META_KEY]["requests"]

        self.assertEqual(offered(), CASES["discovery"]["withSnapshot"])
        await self.adapter(None)
        self.assertEqual(offered(), CASES["discovery"]["withoutSnapshot"])
        for case in ("rpc-no-snapshot", "list"):
            with self.subTest(case=case):
                self.assertEqual(await self.call(case, wire=True), CASES["rpc-no-snapshot"]["acpError"])

    async def test_a_client_without_the_relay_is_offered_nothing(self):
        await self.adapter(CASES["snapshot"]["launch"], offer=())
        self.assertNotIn(session_relay.META_KEY, self.initialized["agentCapabilities"]["_meta"])
        with self.assertRaises(ProtocolError) as refused:
            await self.call("list")
        self.assertEqual(refused.exception.code, -32601)

    # === list ===

    async def test_list_vectors_and_pages(self):
        await self.assert_result("list")
        first = await self.call("list-first")
        self.assertEqual({**first, "nextCursor": "o-1"}, CASES["list-first"]["result"])
        self.assertEqual(await self.call("list-next", payload={"cursor": first["nextCursor"]}),
                         CASES["list-next"]["result"])

    async def test_a_change_retires_the_open_pages(self):
        cursor = (await self.call("list-first"))["nextCursor"]
        await self.assert_result("set-off")
        await self.assert_result("cursor-stale", payload={"cursor": cursor})

    async def test_list_is_served_during_a_turn_and_refused_while_the_worker_changes(self):
        self.session.turn_active = True
        await self.assert_result("list")
        self.session.turn_active = False
        for attribute, value in (("changing", 1), ("rpc_closed", True), ("_close_task", object()), ("direct_cancels", 1)):
            with self.subTest(attribute=attribute), patch.object(self.session, attribute, value):
                await self.assert_result("unreadable")
        self.session.rpc.side_effect = BackendError("private native text", "aelix_control")
        await self.assert_result("unreadable")

    # === set ===

    async def test_set_vectors_ask_once_with_the_exact_card_and_read_back(self):
        for case in ("set-off", "set-inherit", "set-on", "clear-not-installed"):
            with self.subTest(case=case):
                self.cards.clear()
                await self.assert_result(case)
                (card,) = self.cards
                expected = {**CASES["set-off"]["card"], **CASES[case]["card"]}
                call, tag = card["params"]["toolCall"], card["params"]["_meta"][manual_approval.META_KEY]
                self.assertEqual((call["title"], call["kind"]), (expected["title"], expected["kind"]))
                self.assertEqual(call["rawInput"]["description"].split("\n"), expected["description"])
                self.assertEqual(call["rawInput"]["consent"], expected["consent"])
                self.assertEqual(card["params"]["options"], expected["options"])
                self.assertRegex(tag.pop("nonce"), "^[0-9a-f]{64}$")
                self.assertEqual(tag, {"bindingId": "b-21", "purpose": expected["purpose"],
                                       **OPERATION[manual_approval.META_KEY]})
        self.assertEqual(self.overrides(), {CALENDAR: "on"})
        self.assertEqual(len(self.restarts), 4)

    async def test_the_card_reports_a_yolo_session_as_it_is(self):
        self.session.controls.permission_mode = "yolo"
        await self.assert_result("set-off")
        raw = self.cards[0]["params"]["toolCall"]["rawInput"]
        self.assertIn("Permission mode: Yolo (unchanged). Writes need approval: no (unchanged).", raw["description"])
        self.assertEqual(raw["consent"]["writesNeedApproval"], {"before": False, "after": False})

    async def test_an_unchanged_override_neither_asks_nor_restarts(self):
        await self.assert_untouched("set-unchanged")

    async def test_inherit_uses_the_default_of_the_snapshot_a_new_adapter_was_launched_with(self):
        await self.assert_result("set-off")
        await self.adapter(CASES["new-adapter"]["launch"], binding="b-22")
        await self.assert_result("new-adapter")
        reply = await self.call("set-inherit", binding="b-22")
        self.assertEqual((reply["extension"]["override"], reply["extension"]["defaultEnabled"],
                          reply["extension"]["state"]), ("inherit", False, "disabled"))
        self.assertNotIn(NOTES, self.overrides())

    async def test_a_stale_binding_and_invalid_input_change_nothing(self):
        for case in ("rpc-binding", "rpc-params"):
            with self.subTest(case=case):
                self.assertEqual(await self.call(case, binding=CASES[case]["post"]["bindingId"], wire=True),
                                 CASES[case]["acpError"])
        self.assertEqual(await self.call("list", binding="b-retired", wire=True), CASES["rpc-binding"]["acpError"])
        with patch.object(self.session.studio_resources, "retired_binding", "b-21"):
            self.assertEqual(await self.call("set-off", wire=True), CASES["rpc-binding"]["acpError"])
        payload = CASES["set-off"]["post"]["payload"]
        for change in ({"extensionId": "../notes"}, {"extensionId": 7}, {"value": None}, {"value": ["on"]},
                       {"requestId": "1"}, {"reference": "aelix_notes:setup"}):
            with self.subTest(change=change), self.assertRaises(ProtocolError) as refused:
                await self.call("set-off", payload={**payload, **change})
            self.assertEqual(refused.exception.code, -32602)
        self.assertEqual((self.cards, self.restarts, self.overrides()), ([], [], CASES["snapshot"]["stored"]))
        self.assertEqual(self.relay.receipts, {})

    async def test_only_a_known_extension_can_be_named(self):
        await self.assert_untouched("extension-unavailable")
        self.assertEqual(await self.call("extension-unavailable", payload={
            "extensionId": RETIRED, "value": "off", "requestId": "019aa123-0001-7000-8000-000000000199"}),
            CASES["extension-unavailable"]["result"])

    async def test_a_running_turn_write_or_worker_change_refuses(self):
        for attribute, value in (("turn_active", True), ("changing", 1), ("rpc_closed", True), ("direct_cancels", 1)):
            with self.subTest(attribute=attribute), patch.object(self.session, attribute, value):
                await self.assert_untouched("busy")
            self.relay.receipts.clear()
        async with self.session.mutation_lock:
            await self.assert_untouched("busy")

    async def test_running_children_refuse_the_restart_that_would_end_them(self):
        frame = {"id": "sub-a", "epoch": "e-1", "seq": 1, "parentToolCallId": "call-1"}
        self.session.children.accept("state", frame)
        await self.assert_untouched("children-running")
        self.session.children.ended(("e-1", "sub-a"))
        self.relay.receipts.clear()
        await self.assert_result("set-off")

    async def test_a_profile_that_a_restart_could_not_restore_refuses_first(self):
        resources = self.session.studio_resources
        resources.recorded = {"ref": {"name": "quiet", "scope": "user", "revision": "sha256:" + "a" * 64}}
        for current in ({"ref": {**resources.recorded["ref"], "revision": "sha256:" + "b" * 64}}, None):
            with self.subTest(current=current):
                resources.inspect = AsyncMock(return_value=current)
                await self.assert_untouched("profile-changed")
                self.relay.receipts.clear()
        resources.inspect = AsyncMock(return_value=dict(resources.recorded))
        await self.assert_result("set-off")

    async def test_the_profile_is_checked_again_once_the_card_was_allowed(self):
        """The card can stay open for 45 seconds. A Stop during the second look ends the change as well."""
        resources = self.session.studio_resources
        resources.recorded = {"ref": {"name": "quiet", "scope": "user", "revision": "sha256:" + "a" * 64}}
        resources.inspect = AsyncMock(side_effect=[dict(resources.recorded), None])
        await self.assert_untouched("profile-changed", cards=1)

        async def stopped(*_args, **_options):
            if len(self.cards) == 2:
                await self.server.dispatch("session/cancel", {"sessionId": self.session.id})
            return dict(resources.recorded)
        self.relay.receipts.clear()
        resources.inspect = stopped
        await self.assert_untouched("cancelled", cards=2)

    async def test_a_profile_saved_by_name_only_has_to_exist(self):
        self.session.controls.capabilities["activeAgent"] = "quiet"
        resources = self.session.studio_resources
        resources.inspect = AsyncMock(return_value=None)
        await self.assert_untouched("profile-changed")
        resources.inspect.assert_awaited_once_with("quiet", revision_bound=False)
        # A restart selects it by name, whatever its file holds now.
        for current in ({"ref": {"name": "quiet"}}, TOO_LARGE):
            with self.subTest(current=current):
                self.relay.receipts.clear()
                resources.inspect = AsyncMock(return_value=current)
                self.assertTrue((await self.call("set-off" if current is not TOO_LARGE else "set-inherit"))["accepted"])

    # === approval ===

    async def test_every_answer_but_allow_once_leaves_the_worker_alone(self):
        for case in ("declined", "cancelled"):
            with self.subTest(case=case):
                self.cards.clear()
                self.outcome = CASES[case]["permissionOutcome"]
                await self.assert_untouched(case, cards=1)
                self.relay.receipts.clear()
        self.cards.clear()
        self.outcome = CASES["unanswered"]["permissionOutcome"]
        with patch.object(profile_reselection, "APPROVAL_SECONDS", 0.05):
            await self.assert_untouched("unanswered", cards=1)

    async def test_the_list_stays_readable_while_a_card_is_open(self):
        self.outcome = None
        change = asyncio.create_task(self.call("cancelled"))
        await self.card_sent.wait()
        await self.assert_result("list")
        await self.server.dispatch("session/cancel", {"sessionId": self.session.id})
        await change

    async def test_a_reply_without_the_cards_nonce_is_no_answer(self):
        self.outcome = None
        change = asyncio.create_task(self.call("unanswered"))
        await self.card_sent.wait()
        self.server.pending[self.cards[0]["id"]].set_result({"outcome": ALLOW})
        self.assertEqual(await change, CASES["unanswered"]["result"])
        self.assertEqual(self.restarts, [])

    async def test_a_change_needs_the_negotiated_capability_and_a_live_operation(self):
        await self.assert_untouched("unanswered", meta=None)
        self.relay.receipts.clear()
        self.relay.manual_ready = False
        await self.assert_untouched("unanswered")
        await self.adapter(CASES["snapshot"]["launch"], offer=("sessionRelay",))
        await self.assert_untouched("unanswered")

    async def test_stop_takes_the_open_card_back(self):
        self.outcome = None
        change = asyncio.create_task(self.call("cancelled"))
        await self.card_sent.wait()
        await self.server.dispatch("session/cancel", {"sessionId": self.session.id})
        self.assertEqual(await change, CASES["cancelled"]["result"])
        await asyncio.gather(*self.server.withdrawals)
        self.assertIn({**MANUAL["withdraw"], "params": {"requestId": self.cards[0]["id"]}}, self.frames)
        self.assertEqual((self.restarts, self.overrides()), ([], CASES["snapshot"]["stored"]))
        # A Stop that has ended does not refuse the next change.
        self.outcome = ALLOW
        self.relay.receipts.clear()
        await self.assert_result("set-off")

    # === how a change ends ===

    @asynccontextmanager
    async def changing(self, case):
        self.hold = asyncio.Event()
        change = asyncio.create_task(self.call(case))
        await self.starting.wait()
        try:
            yield change
        finally:
            self.hold.set()
            await asyncio.gather(change, return_exceptions=True)

    async def test_an_extension_that_does_not_load_restores_the_previous_worker(self):
        self.broken = {CALENDAR}
        await self.assert_result("apply-failed")
        self.assertEqual(self.overrides(), CASES["snapshot"]["stored"])
        self.assertEqual([planned is None for planned in self.restarts], [False, True])
        await self.assert_result("list")

    async def test_an_extension_that_did_not_load_before_the_change_does_not_fail_it(self):
        self.broken = {NOTES}
        await self.assert_result("set-on")
        self.assertEqual([planned is None for planned in self.restarts], [False])
        states = {row["extensionId"]: (row["state"], row["reason"]) for row in (await self.call("list"))["extensions"]}
        self.assertEqual((states[CALENDAR], states[NOTES]), (("active", None), ("error", "load_failed")))

    async def test_failing_extensions_can_be_turned_off_one_after_the_other(self):
        await self.assert_result("set-on")
        self.broken = {NOTES, CALENDAR}
        self.restarts.clear()
        await self.assert_result("set-off")
        payload = {**CASES["set-on"]["post"]["payload"], "value": "off", "requestId": "019aa123-0001-7000-8000-000000000198"}
        self.assertEqual((await self.call("set-on", payload=payload))["extension"]["state"], "disabled")
        self.assertEqual([planned is None for planned in self.restarts], [False, False])

    async def test_a_worker_that_cannot_be_read_refuses_the_change_before_it_asks(self):
        for failure in (BackendError("private native text", "aelix_control"), KeyError("extensions")):
            with self.subTest(failure=type(failure).__name__):
                self.relay.receipts.clear()
                before = self.overrides()
                self.session.rpc.side_effect = failure
                reply = await self.call("set-off", wire=True)
                self.assertEqual(reply["error"]["code"], -32603)
                self.assertNotIn("private native text", json.dumps(reply))
                self.assertEqual((self.overrides(), self.restarts, self.cards), (before, [], []))
                # Nothing was started, so the next change is not held back by an unknown outcome.
                self.assertFalse(self.session.studio_resources.uncertain)
                self.session.rpc.side_effect = self.native
        await self.assert_result("set-on")

    async def test_nothing_is_asked_of_the_old_worker_after_the_approval(self):
        self.outcome = None
        change = asyncio.create_task(self.call("set-off"))
        await self.card_sent.wait()
        self.session.rpc.side_effect = lambda *args, **kwargs: self.fail("read after the approval")
        restart = self.session.restart

        async def replaced(**kwargs):
            self.session.rpc.side_effect = self.native
            return await restart(**kwargs)

        self.session.restart = replaced
        self.answer(self.cards[0], ALLOW)
        self.assertEqual(await change, CASES["set-off"]["result"])

    async def test_an_ordinary_start_tolerates_a_failing_extension_but_never_one_that_is_off(self):
        self.broken = {NOTES}
        rows = {row["extensionId"]: row["state"] for row in (await self.managed.verify_start(self.session))["extensions"]}
        self.assertEqual(rows[NOTES], "error")
        self.broken, self.loaded = set(), {CALENDAR: "on"}
        for known in (None, frozenset({CALENDAR})):
            with self.subTest(known=known), self.assertRaises(ProtocolError) as refused:
                await self.managed.verify_start(self.session, known_failures=known)
            self.assertEqual((refused.exception.data["extensionId"], refused.exception.data["reason"]),
                             (CALENDAR, "unexpectedly_loaded"))

    async def test_choosing_on_for_a_failing_extension_has_to_load_it(self):
        self.broken = {NOTES}
        await self.assert_result("retry-failed")
        self.assertEqual([planned is None for planned in self.restarts], [False, True])
        self.assertIs(self.server.sessions[self.session.id], self.session)
        self.assertIsNone(self.session._known_failures)

    async def test_another_extension_that_fails_only_now_still_fails_the_change(self):
        change = CASES["set-on"]["post"]["payload"]
        self.hold = asyncio.Event()
        task = asyncio.create_task(self.call("set-on", payload=change))
        await self.starting.wait()
        self.broken = {NOTES}
        self.hold.set()
        result = await task
        self.assertEqual((result["reason"], result["failedExtensionId"], result["recovered"]), ("apply-failed", NOTES, False))

    async def test_stop_during_the_restart_restores_the_previous_worker(self):
        async with self.changing("apply-stopped") as change:
            await self.server.dispatch("session/cancel", {"sessionId": self.session.id})
            self.assertEqual(await change, CASES["apply-stopped"]["result"])
        self.assertEqual(self.overrides(), CASES["snapshot"]["stored"])
        await self.assert_result("list")

    async def test_a_failed_recovery_says_so_and_ends_the_binding(self):
        self.broken = {CALENDAR}
        self.recovery_error = ProtocolError("private native text", -32603)
        result = await self.call("set-on")
        self.assertEqual(result, {**CASES["apply-failed"]["result"], "recovered": False})
        self.assertEqual(self.overrides(), CASES["snapshot"]["stored"])
        self.assertEqual(await self.call("list", wire=True), CASES["rpc-binding"]["acpError"])

    async def test_a_failure_without_a_known_reason_is_named_generically(self):
        self.recovery_error = ProtocolError("private native text", -32603)
        for reason in (None, "Traceback: private native text", 7, "profile_unavailable"):
            with self.subTest(reason=reason):
                self.server.sessions[self.session.id] = self.session
                self.worker(self.session.extension_overrides)
                self.relay.receipts.clear()
                failure = ProtocolError("private native text", -32004, {"reason": reason, "recovered": False})
                with patch.object(self.session, "apply_extension_override", AsyncMock(side_effect=failure)):
                    self.session.lease = SimpleNamespace(closed=True)
                    self.assertEqual(await self.call("apply-closed"), CASES["apply-closed"]["result"])
                    self.session.lease = SimpleNamespace(closed=False)

    async def test_a_worker_that_exits_after_the_commit_is_recovered_with_the_new_override(self):
        self.exits_after_commit = True
        await self.assert_result("set-off")
        self.assertEqual(self.overrides()[NOTES], "off")
        self.assertEqual([planned is None for planned in self.restarts], [False, True])

    async def test_the_binding_answers_for_itself_while_its_worker_is_replaced(self):
        async with self.changing("set-off") as change:
            self.assertEqual(await self.call("lookup-done"), {"status": "pending"})
            await self.assert_result("busy", payload=CASES["set-on"]["post"]["payload"])
            await self.assert_result("unreadable")
            # A stale binding is still refused, and so is everything that needs the worker.
            self.assertEqual(await self.call("rpc-binding", binding="b-retired", wire=True),
                             CASES["rpc-binding"]["acpError"])
            with self.assertRaises(ProtocolError) as refused:
                await self.server.dispatch("_aelix/session/input/state", {
                    "sessionId": self.session.id, "bindingId": "b-21", "payload": {}})
            self.assertEqual(refused.exception.code, session_relay.SCOPE_DENIED)
            self.hold.set()
            self.assertEqual(await change, CASES["set-off"]["result"])

    async def test_one_request_id_is_one_change_and_can_be_looked_up_after_the_restart(self):
        async with self.changing("set-off") as change:
            duplicate = asyncio.create_task(self.call("set-off"))
            await asyncio.sleep(0)
            self.assertFalse(duplicate.done())
            self.hold.set()
            self.assertEqual(await asyncio.gather(change, duplicate), [CASES["set-off"]["result"]] * 2)
        self.assertEqual((len(self.cards), len(self.restarts)), (1, 1))
        await self.assert_result("lookup-done")
        with self.assertRaises(ProtocolError) as conflict:
            await self.call("set-off", payload={**CASES["set-off"]["post"]["payload"], "value": "on"})
        self.assertEqual(conflict.exception.code, -32602)
        with patch.object(session_relay, "MAX_RECEIPTS", 0):
            await self.assert_result("dedup-capacity", payload=CASES["set-inherit"]["post"]["payload"])

    async def test_errors_on_the_wire_carry_no_native_text(self):
        self.session.rpc.side_effect = BackendError("/private/native text", "aelix_control")
        reply = await self.call("set-unchanged", wire=True)
        self.assertEqual(reply["error"], {"code": -32603, "message": "Request refused."})
        self.assertNotIn(b"private", encode_frame(self.frames))


if __name__ == "__main__":
    unittest.main()
