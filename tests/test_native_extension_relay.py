"""Per-conversation extension overrides over the relay, against the pinned native worker (ACP #80)."""
import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

from support import AcpClient
from test_session_relay import META, initialize_offer, request_id

EXECUTABLE = os.environ.get("AELIX_ACP_TEST_AELIX")
LIST, SET = "extensions/overrides/list", "extensions/overrides/set"
NOTES, CALENDAR, BROKEN = "notes:notes", "calendar:calendar", "broken:broken"
# A `hold` file keeps a starting worker inside its setup until the test removes it.
MODULE = """
from pathlib import Path
import time

def setup(api):
    {setup}
    Path({loaded!r}).touch()
    while Path({hold!r}).exists():
        time.sleep(0.01)
    api.register_command({name!r}, description="Fixture", handler=lambda args, ctx: {name!r} + " answers")
"""


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to the pinned native executable")
class NativeExtensionRelayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="acp-override-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "home").mkdir()
        self.site = self.root / "site"
        self.site.mkdir()
        for name in ("notes", "calendar", "broken"):
            # Not the bare name: a module of the standard library would shadow it.
            (self.site / ("fixture_" + name + ".py")).write_text(MODULE.format(
                setup="raise RuntimeError('fixture')" if name == "broken" else "pass", name=name,
                loaded=str(self.root / (name + ".loaded")), hold=str(self.root / (name + ".hold"))), encoding="utf-8")
        # The Studio launcher gives the worker the leased generation's import path in the same way.
        self.launcher = self.root / "launch.py"
        self.launcher.write_text(f"import sys\nsys.path.append({str(self.site)!r})\n"
                                 "from aelix_coding_agent.cli.entry import main_sync\nmain_sync()\n", encoding="utf-8")
        self.session_id = self.client = None

    async def adapter(self, generation, defaults):
        """A new adapter process with the launcher snapshot of `generation`, and a new binding on the conversation."""
        if self.client is not None:
            await self.client.close()
        snapshot = self.root / (generation + ".json")
        snapshot.write_text(json.dumps({
            "version": 1, "generation": generation, "sitePackages": str(self.site),
            "extensions": [{"id": name, "defaultEnabled": enabled, "reference": "fixture_" + name.partition(":")[0] + ":setup"}
                           for name, enabled in defaults.items()]}), encoding="utf-8")
        capabilities = initialize_offer()["clientCapabilities"]
        capabilities["_meta"]["aelix/manualApproval"] = {"version": 1}
        self.client = await AcpClient.start(self.root, sys.executable, prefix=(str(self.launcher),),
                                            capabilities=capabilities,
                                            adapter_args=("--managed-extensions", str(snapshot)))
        self.addAsyncCleanup(self.client.close)
        self.binding = "binding-" + generation
        if self.session_id is None:
            self.session_id = (await self.client.request("session/new", self.opening(), timeout=120))["sessionId"]
        else:
            await self.client.request("session/load", {**self.opening(), "sessionId": self.session_id}, timeout=120)

    def opening(self):
        return {"cwd": str(self.root), "mcpServers": [], "_meta": {META: {"bindingId": self.binding}}}

    async def relay(self, suffix, payload, *, binding=None):
        params = {"sessionId": self.session_id, "bindingId": binding or self.binding, "payload": payload}
        if suffix in (SET, "profiles/use"):
            params["_meta"] = {"aelix/manualApproval": {"operation": str(uuid.uuid4())}}
        return await self.client.request("_aelix/session/" + suffix, params, timeout=120)

    async def change(self, extension_id, value, number, **kwargs):
        return await self.relay(SET, {"extensionId": extension_id, "value": value, "requestId": request_id(number)}, **kwargs)

    async def rows(self):
        return {row["extensionId"]: (row["override"], row["defaultEnabled"], row["state"])
                for row in (await self.relay(LIST, {}))["extensions"]}

    def cards(self):
        return [request["params"] for request in self.client.requests if request["method"] == "session/request_permission"]

    def forget(self):
        for marker in self.root.glob("*.loaded"):
            marker.unlink()

    def loaded(self):
        return {path.stem for path in self.root.glob("*.loaded")}

    @asynccontextmanager
    async def held(self, name, change):
        """`change` while the worker it starts is still loading `name`."""
        hold = self.root / (name + ".hold")
        hold.touch()
        task = asyncio.create_task(change)
        try:
            async with asyncio.timeout(60):
                while name not in self.loaded():
                    self.assertFalse(task.done())
                    await asyncio.sleep(0.01)
            yield task
        finally:
            hold.unlink()
            await asyncio.gather(task, return_exceptions=True)

    async def test_an_override_survives_a_new_adapter_and_inherit_follows_the_latest_app_default(self):
        await self.adapter("g1", {NOTES: True, CALENDAR: False})
        self.assertEqual(await self.rows(), {NOTES: ("inherit", True, "active"), CALENDAR: ("inherit", False, "disabled")})
        self.forget()
        off = await self.change(NOTES, "off", 1)
        self.assertTrue(off["accepted"], off)
        self.assertEqual((off["extension"]["state"], self.loaded()), ("disabled", set()))
        async with self.held("calendar", self.change(CALENDAR, "on", 2)) as change:
            # The worker is being replaced, and its binding still answers for the request.
            self.assertEqual(await self.relay("requests/lookup", {"requestId": request_id(2)}), {"status": "pending"})
            self.assertEqual(await self.relay(LIST, {}), {"accepted": False, "reason": "unreadable"})
        on = change.result()
        self.assertTrue(on["accepted"], on)
        self.assertEqual((on["extension"]["state"], self.loaded()), ("active", {"calendar"}))
        self.assertEqual(await self.relay("requests/lookup", {"requestId": request_id(2)}),
                         {"status": "completed", "result": on})
        self.assertEqual([card["_meta"]["aelix/manualApproval"]["purpose"] for card in self.cards()],
                         ["extension-override"] * 2)

        # Opening the conversation again in the same process gives it a new binding.
        first, self.binding = self.binding, "binding-reopened"
        await self.client.request("session/load", {**self.opening(), "sessionId": self.session_id}, timeout=120)
        self.assertEqual((await self.rows())[CALENDAR], ("on", False, "active"))
        with self.assertRaisesRegex(RuntimeError, "-33102"):
            await self.relay(LIST, {}, binding=first)

        # A new process with the same app defaults keeps both overrides, and refuses the old binding.
        self.forget()
        await self.adapter("g2", {NOTES: True, CALENDAR: False})
        overridden = {NOTES: ("off", True, "disabled"), CALENDAR: ("on", False, "active")}
        self.assertEqual((await self.rows(), self.loaded()), (overridden, {"calendar"}))
        for request in (self.change(NOTES, "on", 3, binding="binding-g1"), self.relay(LIST, {}, binding="binding-g1")):
            with self.assertRaisesRegex(RuntimeError, "-33102"):
                await request
        self.assertEqual((await self.rows(), self.cards()), (overridden, []))

        # Both app defaults were switched since. Inheriting follows the new ones, not those of g1.
        await self.adapter("g3", {NOTES: False, CALENDAR: True})
        self.assertEqual(await self.rows(), {NOTES: ("off", False, "disabled"), CALENDAR: ("on", True, "active")})
        self.forget()
        for number, name in enumerate((NOTES, CALENDAR), 4):
            self.assertTrue((await self.change(name, "inherit", number))["accepted"])
        self.assertEqual(await self.rows(), {NOTES: ("inherit", False, "disabled"), CALENDAR: ("inherit", True, "active")})
        self.assertEqual(self.loaded(), {"calendar"})
        await self.adapter("g4", {NOTES: True, CALENDAR: False})
        self.assertEqual(await self.rows(), {NOTES: ("inherit", True, "active"), CALENDAR: ("inherit", False, "disabled")})

    async def test_a_refused_failed_or_stopped_change_keeps_the_previous_extensions(self):
        await self.adapter("g1", {NOTES: True, CALENDAR: False, BROKEN: False})
        before = await self.rows()
        self.forget()
        self.client.permission = "reject-once"
        self.assertEqual(await self.change(NOTES, "off", 1),
                         {"accepted": False, "reason": "consent-required", "cause": "declined"})
        self.assertEqual((await self.rows(), self.loaded()), (before, set()))

        self.client.permission = "allow-once"
        self.assertEqual(await self.change(BROKEN, "on", 2), {
            "accepted": False, "reason": "apply-failed", "code": "load_failed", "override": "inherit",
            "recovered": True, "failedExtensionId": BROKEN})
        self.assertEqual((await self.rows(), self.loaded()), (before, {"notes"}))

        # An extension that already fails is no reason to refuse the others, or to close the conversation.
        await self.adapter("g2", {NOTES: True, CALENDAR: False, BROKEN: True})
        failing = {**before, BROKEN: ("inherit", True, "error")}
        self.assertEqual(await self.rows(), failing)
        self.assertTrue((await self.change(NOTES, "off", 3))["accepted"])
        self.assertEqual(await self.change(BROKEN, "on", 4), {
            "accepted": False, "reason": "apply-failed", "code": "load_failed", "override": "inherit",
            "recovered": True, "failedExtensionId": BROKEN})
        self.assertEqual(await self.rows(), {**failing, NOTES: ("off", True, "disabled")})
        self.assertTrue((await self.change(BROKEN, "off", 5))["accepted"])
        self.assertTrue((await self.change(NOTES, "inherit", 6))["accepted"])
        before = await self.rows()

        self.forget()
        async with self.held("calendar", self.change(CALENDAR, "on", 7)) as change:
            self.assertEqual(await self.client.request("session/cancel", {"sessionId": self.session_id}), {})
        self.assertEqual(change.result(), {
            "accepted": False, "reason": "apply-failed", "code": "cancelled", "override": "inherit",
            "recovered": True, "failedExtensionId": None})
        self.assertEqual(await self.rows(), before)
        await self.client.request("session/prompt", {"sessionId": self.session_id,
                                                     "prompt": [{"type": "text", "text": "/notes"}]})
        self.assertIn("notes answers", self.client.text())

    async def test_a_changed_profile_is_reported_before_the_restart_that_it_would_fail(self):
        profile = self.root / "agent/agents/quiet.md"
        profile.parent.mkdir(parents=True)
        text = "---\nname: quiet\ndescription: Review only\ntools: []\n---\nReview only.\n"
        profile.write_text(text, encoding="utf-8")
        await self.adapter("g1", {NOTES: True})

        async def use(number):
            ref = (await self.relay("profiles/show", {"name": "quiet"}))["profile"]["ref"]
            return await self.relay("profiles/use", {"profile": ref, "requestId": request_id(number)})

        self.assertTrue((await use(1))["accepted"])
        profile.write_text(text + "Changed.\n", encoding="utf-8")
        self.assertEqual(await self.change(NOTES, "off", 2), {"accepted": False, "reason": "profile-changed"})
        self.assertEqual((await self.rows(), self.cards()), ({NOTES: ("inherit", True, "active")}, []))
        self.assertTrue((await use(3))["accepted"])
        self.assertTrue((await self.change(NOTES, "off", 4))["accepted"])
        self.assertEqual(await self.rows(), {NOTES: ("off", True, "disabled")})

        # `/agents use` saves the name alone. It has to exist when the worker starts again.
        await self.client.request("session/prompt", {"sessionId": self.session_id,
                                                     "prompt": [{"type": "text", "text": "/agents use quiet"}]})
        profile.unlink()
        self.assertEqual(await self.change(NOTES, "on", 5), {"accepted": False, "reason": "profile-changed"})
        self.assertEqual(await self.rows(), {NOTES: ("off", True, "disabled")})


if __name__ == "__main__":
    unittest.main()
