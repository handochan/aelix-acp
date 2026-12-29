"""Real Aelix + ACP + local model endpoint: delegated children over ACP (aelix-ai #612).

A scripted chat-completions server plays the parent (its requests offer the
`agent` tool) and each child (theirs do not; children run `--no-agents`). No
provider credentials or internet.
"""
import asyncio
import contextlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from support import AcpClient
from aelix_acp.session import REABORT_SECONDS
from aelix_acp.wire.errors import TURN_FAILED_AFTER_DISPATCH

EXECUTABLE = os.environ.get("AELIX_ACP_TEST_AELIX")
PROFILE = "---\nname: worker\ndescription: Work\ntools: [read, write]\n---\nDo the task.\n"
NESTING = {"aelix/clientActions": True, "aelix/nestedToolCalls": True, "aelix/notices": True}
# Counts native aborts and keeps a cancelled turn streaming for a while after
# one, as a slow `turn_end` listener would (aelix-ai #800 K5).
SLOW_ABORT = '''import asyncio
import time
from pathlib import Path
async def aborted(event, ctx):
    with open(Path(ctx.cwd, "aborts.txt"), "a") as log:
        log.write(f"abort {time.monotonic()}\\n")
async def slow(event, ctx):
    if Path(ctx.cwd, "aborts.txt").exists():
        await asyncio.sleep(1.0)
def setup(api):
    api.on("abort", aborted)
    api.on("turn_end", slow)
'''


def text_of(message):
    content = message.get("content")
    if isinstance(content, str):
        return content
    return json.dumps(content)


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeChildrenTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="acp-children-", dir="/tmp" if os.name != "nt" else None)
        self.root = Path(self.temp.name).resolve()
        for directory in ("home", "agent/agents"):
            (self.root / directory).mkdir(parents=True)
        (self.root / "agent/agents/worker.md").write_text(PROFILE, encoding="utf-8")
        self.parent_requests, self.child_requests = [], []
        self.child_gate, self.parent_gate = asyncio.Event(), asyncio.Event()
        self.child_waiting = asyncio.Event()
        self.calls = 0
        self.agent_call_id = None
        self.parent_write_call_id = None
        self.listener = await asyncio.start_server(self.model, "127.0.0.1", 0)
        port = self.listener.sockets[0].getsockname()[1]
        (self.root / "agent/models.json").write_text(json.dumps({"providers": {"fixture": {
            "baseUrl": f"http://127.0.0.1:{port}/v1", "api": "openai-completions", "apiKey": "synthetic-fixture-key",
            "models": [{"id": "one", "name": "Fixture One", "reasoning": False, "input": ["text"],
                        "contextWindow": 32768, "maxTokens": 2048}]}}}))
        (self.root / "agent/settings.json").write_text(json.dumps({"defaultProvider": "fixture", "defaultModel": "one"}))
        self.client = None
        self.clients = []

    async def asyncTearDown(self):
        self.child_gate.set()
        self.parent_gate.set()
        for client in self.clients:
            await client.close()
        self.listener.close()
        await self.listener.wait_closed()
        self.temp.cleanup()

    async def open(self, mode="yolo", capabilities=NESTING, extensions=()):
        self.client = await AcpClient.start(self.root, EXECUTABLE, extensions=extensions,
                                            capabilities={"_meta": dict(capabilities)},
                                            adapter_args=["--enable-agents", "--permission-mode", mode])
        self.clients.append(self.client)
        opened = await self.client.request("session/new", {"cwd": str(self.root), "mcpServers": []}, timeout=120)
        self.session = opened["sessionId"]
        return opened

    # === the scripted model ===

    def call(self, name, arguments, *, call_id=None):
        self.calls += 1
        if call_id is None and name == "agent":
            call_id = self.agent_call_id
        call_id = call_id or f"call_{name}_{self.calls}"
        return {"role": "assistant", "tool_calls": [{"index": 0, "id": call_id, "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)}}]}, "tool_calls"

    async def parent_turn(self, request):
        self.parent_requests.append(request)
        last = request["messages"][-1]
        text = text_of(last)
        if last.get("role") == "tool":
            return {"role": "assistant", "content": "PARENT_DONE"}, "stop"
        for marker, arguments in (
                ("SPAWN_HOLD", {"profile": "worker", "action": "spawn", "task": "CHILD_HOLD"}),
                ("SPAWN_WRITE", {"profile": "worker", "action": "spawn", "task": "CHILD_WRITE child.txt"}),
                ("DELEGATE_HOLD", {"profile": "worker", "task": "CHILD_HOLD"}),
                ("DELEGATE_WRITE", {"profile": "worker", "task": "CHILD_WRITE child.txt"})):
            if marker in text:
                return self.call("agent", arguments)
        if "PARENT_WRITE" in text:
            return self.call("write", {"path": str(self.root / "parent.txt"), "content": "parent"},
                             call_id=self.parent_write_call_id)
        if "PARENT_HOLD" in text:
            await self.parent_gate.wait()
        if "CHILD_DONE" in text:  # A job notice placed by a notice turn.
            return self.call("write", {"path": str(self.root / "notice.txt"), "content": "notice"})
        return {"role": "assistant", "content": "PARENT_OK"}, "stop"

    async def child_turn(self, request):
        self.child_requests.append(request)
        messages = request["messages"]
        task = next((text_of(m) for m in messages if m.get("role") == "user"), "")
        if "CHILD_REPEAT_WRITE" in task:
            results = sum(message.get("role") == "tool" for message in messages)
            if results < 2:
                delta, stop = self.call("write", {"path": f"child-{results}.txt", "content": "child"})
                delta["tool_calls"][0]["id"] = "reused-child-call"
                return delta, stop
        if messages[-1].get("role") == "tool":
            return {"role": "assistant", "content": "CHILD_DONE wrote"}, "stop"
        if "CHILD_WRITE" in task:
            return self.call("write", {"path": "child.txt", "content": "child"})
        if "CHILD_HOLD" in task and not any(m.get("role") == "assistant" for m in messages):
            self.child_waiting.set()
            await self.child_gate.wait()
            return {"role": "assistant", "content": "CHILD_DONE first"}, "stop"
        return {"role": "assistant", "content": "CHILD_DONE again"}, "stop"

    async def model(self, reader, writer):
        try:
            header = (await reader.readuntil(b"\r\n\r\n")).decode()
            length = int(next(line.split(":", 1)[1] for line in header.split("\r\n")
                              if line.lower().startswith("content-length:")))
            request = json.loads(await reader.readexactly(length))
            tools = {tool.get("function", {}).get("name") for tool in request.get("tools") or []}
            delta, stop = await (self.parent_turn(request) if "agent" in tools else self.child_turn(request))

            def event(delta, finish):
                return "data: " + json.dumps({"id": "fixture", "object": "chat.completion.chunk", "created": 0,
                    "model": "one", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                    **({"usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}} if finish else {})}) + "\n\n"
            body = (event(delta, None) + event({}, stop) + "data: [DONE]\n\n").encode()
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: "
                         + str(len(body)).encode() + b"\r\n\r\n" + body)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()

    # === helpers ===

    async def prompt(self, text):
        return await self.client.request("session/prompt", {"sessionId": self.session,
                                                             "prompt": [{"type": "text", "text": text}]}, timeout=120)

    async def manage(self, action, arguments=None, timeout=60):
        return await self.client.request("_aelix/manage", {"sessionId": self.session, "action": action,
                                                           "arguments": arguments or {}}, timeout=timeout)

    async def error_of(self, awaitable):
        try:
            await awaitable
        except RuntimeError as failure:
            return json.loads(str(failure))
        self.fail("No error")

    async def held_child(self):
        await asyncio.wait_for(self.child_waiting.wait(), 60)
        rows = (await self.manage("children/list"))["children"]
        return next(row["id"] for row in rows if row["state"] in ("starting", "running"))

    def updates(self, client=None):
        return [event["params"]["update"] for event in (client or self.client).updates
                if event.get("method") == "session/update"]

    def card(self, call_id, client=None):
        return [update for update in self.updates(client) if update.get("toolCallId") == call_id]

    def agent_call(self):
        return next(update["toolCallId"] for update in self.updates()
                    if update.get("sessionUpdate") == "tool_call" and update.get("title") == "agent")

    async def until(self, predicate, timeout=60):
        async with asyncio.timeout(timeout):
            while not predicate():
                await asyncio.sleep(0.02)

    def child_ended(self, card):
        return any("end" in (u.get("_meta") or {}).get("aelix/child", {}) for u in self.card(card))

    def last_child(self, card):
        frames = [u for u in self.card(card) if "aelix/subagents" in (u.get("_meta") or {})]
        return frames[-1]["_meta"]["aelix/subagents"]["children"][-1]

    # === during a turn ===

    async def test_steer_and_wrap_up_reach_a_child_during_session_prompt(self):
        await self.open()
        prompt = asyncio.create_task(self.prompt("DELEGATE_HOLD"))
        child = await self.held_child()
        steer = await self.manage("children/steer", {"id": child, "text": "STEER_ONE"})
        self.assertEqual((steer["verb"], steer["outcome"]), ("steer", "queued"), steer)
        wrap = await self.manage("children/wrap_up", {"id": child})
        self.assertEqual((wrap["verb"], wrap["outcome"]), ("wrap_up", "queued"), wrap)
        self.child_gate.set()
        self.assertEqual(await prompt, {"stopReason": "end_turn"})
        self.assertIn("STEER_ONE", json.dumps(self.child_requests[-1]["messages"]))
        entry = self.last_child(self.agent_call())
        self.assertEqual((entry["id"], entry["wrappingUp"], entry["end"]), (child, True, "wrapped_up"))

    async def test_steer_wrap_up_and_stop_during_agents_run_on_a_top_level_card(self):
        await self.open()
        run = asyncio.create_task(self.manage("agents/run", {"name": "worker", "task": "CHILD_HOLD"}, timeout=120))
        child = await self.held_child()
        steer = await self.manage("children/steer", {"id": child, "text": "STEER_TWO"})
        self.assertEqual(steer["outcome"], "queued", steer)
        wrap = await self.manage("children/wrap_up", {"id": child})
        self.assertEqual((wrap["verb"], wrap["outcome"]), ("wrap_up", "queued"), wrap)
        stopped = await self.manage("children/stop", {"id": child})
        self.assertIn(stopped["state"], ("stopped", "running"), stopped)
        result = await run
        self.assertFalse(result["result"]["ok"], result)
        card = self.card(f"aelix-child:{child}")
        self.assertEqual((card[0]["sessionUpdate"], card[0]["title"], card[0]["kind"]),
                         ("tool_call", "agent worker", "other"))
        self.assertEqual((card[-1]["status"], card[-1]["_meta"]["aelix/child"]["end"]), ("failed", "stopped"))

    # === the fence ===

    async def test_a_restart_refuses_children_actions_before_anything_is_written(self):
        extension = self.root / "plain.py"
        extension.write_text("def setup(api):\n    pass\n", encoding="utf-8")
        await self.open()
        await self.manage("extensions/action", {"action": "enable", "target": str(extension)})
        restarts = (("workspace/trust", {"trusted": True}), ("extensions/action", {"action": "disable", "target": str(extension)}),
                    ("/trust on", None))
        for action, arguments in restarts:
            answers = []
            change = asyncio.create_task(self.prompt(action) if arguments is None else self.manage(action, arguments))
            while not change.done():
                try:
                    answers.append(await self.manage("children/steer", {"id": "sub-none", "text": "x"}))
                except RuntimeError as failure:
                    answers.append(json.loads(str(failure)))
                await asyncio.sleep(0.01)
            await change
            changing = [a for a in answers if a.get("message") == "the session is changing"]
            self.assertTrue(changing, (action, answers[-3:]))
            self.assertEqual({(a["code"], a["data"]["kind"]) for a in changing}, {(-32000, "session_changing")})

    @unittest.skipIf(sys.platform == "win32", "SIGSTOP holds the child's inbox acknowledgement")
    async def test_a_steer_in_flight_when_a_restart_begins_answers_delivery_unknown(self):
        await self.open()
        self.assertEqual(await self.prompt("SPAWN_HOLD"), {"stopReason": "end_turn"})
        child = await self.held_child()
        pids = [int(line.split(None, 1)[0]) for line in subprocess.run(
            ["ps", "-eo", "pid=,command="], capture_output=True, encoding="utf-8", errors="replace").stdout.splitlines()
            if "--command-inbox" in line and str(self.root) in line]
        self.assertEqual(len(pids), 1, pids)
        os.kill(pids[0], signal.SIGSTOP)
        try:
            steer = asyncio.create_task(self.manage("children/steer", {"id": child, "text": "LATE"}))
            await asyncio.sleep(0.5)
            self.assertFalse(steer.done())
            trust = asyncio.create_task(self.manage("workspace/trust", {"trusted": True}, timeout=120))
            error = await self.error_of(asyncio.wait_for(steer, 30))
            self.assertEqual((error["message"], error["code"], error["data"]["cause"]),
                             ("the session changed while this request ran; its delivery is unknown",
                              TURN_FAILED_AFTER_DISPATCH, {"kind": "session_changed", "command": "children/steer"}))
        finally:
            os.kill(pids[0], signal.SIGCONT)
        self.assertEqual(await trust, {"trusted": True})

    # === events ===

    async def test_a_spawned_childs_calls_nest_under_its_call_after_that_call_ended(self):
        await self.open()
        self.assertEqual(await self.prompt("SPAWN_WRITE"), {"stopReason": "end_turn"})
        spawn = self.agent_call()
        self.assertEqual(self.card(spawn)[-1].get("status"), "completed")
        await self.until(lambda: self.child_ended(spawn))
        nested = [u for u in self.updates() if (u.get("_meta") or {}).get("parentToolCallId") == spawn]
        self.assertEqual([(u["sessionUpdate"], u["status"]) for u in nested],
                         [("tool_call", "in_progress"), ("tool_call_update", "completed")])
        child = nested[0]["_meta"]["aelix/child"]["id"]
        self.assertTrue(nested[0]["toolCallId"].startswith(child + ":"))
        self.assertEqual(nested[0]["title"], "write")
        entry = self.last_child(spawn)
        self.assertEqual((entry["id"], entry["state"], entry["end"], entry["lastText"]),
                         (child, "done", "completed", "CHILD_DONE wrote"))
        self.assertEqual((self.root / "child.txt").read_text(), "child")

    async def test_a_spawned_childs_card_keeps_its_profile_and_state_after_the_next_prompt(self):
        """Fix round 1, V-F1: the frames after the next prompt fold onto the entry the card showed."""
        await self.open(capabilities={"aelix/clientActions": True})
        self.assertEqual(await self.prompt("SPAWN_HOLD"), {"stopReason": "end_turn"})
        await asyncio.wait_for(self.child_waiting.wait(), 60)
        spawn = self.agent_call()
        self.assertEqual(await self.prompt("hello"), {"stopReason": "end_turn"})
        mark = len(self.card(spawn))
        self.child_gate.set()
        await self.until(lambda: self.child_ended(spawn))
        after = [u["_meta"]["aelix/subagents"]["children"][-1] for u in self.card(spawn)[mark:]
                 if "aelix/subagents" in (u.get("_meta") or {})]
        self.assertGreaterEqual(len(after), 2, after)  # the child's text, then its end
        self.assertEqual({(entry["profile"], entry["state"] in ("running", "done")) for entry in after},
                         {("worker", True)}, after)
        self.assertEqual((after[-1]["state"], after[-1]["end"], after[-1]["lastText"]),
                         ("done", "completed", "CHILD_DONE first"))

    async def test_a_client_that_did_not_ask_gets_the_card_meta_only(self):
        await self.open(capabilities={"aelix/clientActions": True})
        self.assertEqual(await self.prompt("SPAWN_WRITE"), {"stopReason": "end_turn"})
        spawn = self.agent_call()
        await self.until(lambda: self.child_ended(spawn))
        await asyncio.sleep(0.5)  # A notice would follow the child's end.
        self.assertFalse([u for u in self.updates() if ":" in u.get("toolCallId", "") or
                          "parentToolCallId" in (u.get("_meta") or {})])
        self.assertEqual(self.last_child(spawn)["end"], "completed")
        self.assertFalse([e for e in self.client.updates if e.get("method") == "_aelix/notice"])

    # === notices ===

    async def test_children_notices_after_a_session_cancel_runs_its_tools(self):
        await self.open()
        self.assertEqual(await self.prompt("SPAWN_HOLD"), {"stopReason": "end_turn"})
        await asyncio.wait_for(self.child_waiting.wait(), 60)
        held = asyncio.create_task(self.prompt("PARENT_HOLD"))
        await self.until(lambda: "PARENT_HOLD" in json.dumps(self.parent_requests[-1]["messages"][-1]))
        await self.client.request("session/cancel", {"sessionId": self.session})
        self.assertEqual(await held, {"stopReason": "cancelled"})
        self.child_gate.set()
        await self.until(lambda: any(e.get("method") == "_aelix/notice" for e in self.client.updates))
        notice = next(e for e in self.client.updates if e.get("method") == "_aelix/notice")
        self.assertEqual(notice["params"], {"sessionId": self.session, "event": "queued", "data": {}})
        result = await self.manage("children/notices", timeout=120)
        self.assertEqual((result["started"], result["stopReason"], result["remaining"]), (True, "end_turn", 0), result)
        self.assertEqual((self.root / "notice.txt").read_text(), "notice")

    async def test_a_fork_at_a_reply_leaves_out_the_notice_turn_after_it(self):
        await self.open(capabilities={**NESTING, "aelix/transcript": {"version": 1}})
        parent = self.session
        self.assertEqual(await self.prompt("SPAWN_HOLD"), {"stopReason": "end_turn"})
        await asyncio.wait_for(self.child_waiting.wait(), 60)
        reply = next(event["params"] for event in reversed(self.client.updates)
                     if event.get("method") == "_aelix/transcript/settled" and event["params"]["role"] == "assistant")
        self.child_gate.set()
        await self.until(lambda: any(e.get("method") == "_aelix/notice" for e in self.client.updates))
        self.assertTrue((await self.manage("children/notices", timeout=120))["started"])
        self.assertIn("CHILD_DONE", json.dumps(self.parent_requests[-1]["messages"]))

        async def last_request(session, metadata):
            forked = await self.client.request("session/fork", {
                "sessionId": session, "cwd": str(self.root), "mcpServers": [], "_meta": {"aelix/forkPoint": metadata}}, timeout=120)
            self.session = forked["sessionId"]
            self.assertEqual(await self.prompt("QUESTION"), {"stopReason": "end_turn"})
            return self.parent_requests[-1]["messages"]

        messages = await last_request(parent, {key: reply[key] for key in ("nativeSessionId", "entryId")})
        self.assertIn("PARENT_DONE", text_of(messages[-2]))
        self.assertNotIn("CHILD_DONE", json.dumps(messages))

    # === approvals ===

    async def test_a_childs_change_is_asked_under_its_nested_id_allow_once_then_reject_once(self):
        await self.open(mode="default")
        asked, answers = [], ["allow-once", "reject-once"]

        def decide(params):
            call = params["toolCall"]
            asked.append(params)
            return answers.pop(0) if ":" in call["toolCallId"] else "allow-once"
        self.client.permission = decide
        self.assertEqual(await self.prompt("DELEGATE_WRITE"), {"stopReason": "end_turn"})
        self.assertEqual((self.root / "child.txt").read_text(), "child")
        agent = self.agent_call()
        request = next(p for p in asked if ":" in p["toolCall"]["toolCallId"])
        call = request["toolCall"]
        child = call["_meta"]["aelix/child"]["id"]
        self.assertTrue(call["toolCallId"].startswith(child + ":"))
        self.assertEqual((call["_meta"]["parentToolCallId"], call["kind"], call["status"], call["rawInput"]["path"]),
                         (agent, "edit", "pending", "child.txt"))
        self.assertEqual([o["optionId"] for o in request["options"]], ["allow-once", "allow-always", "reject-once"])
        nested = [u for u in self.updates() if u.get("toolCallId") == call["toolCallId"]]
        self.assertEqual([u["status"] for u in nested], ["in_progress", "pending", "in_progress", "completed"])
        (self.root / "child.txt").unlink()
        self.assertEqual(await self.prompt("DELEGATE_WRITE"), {"stopReason": "end_turn"})
        self.assertFalse((self.root / "child.txt").exists())
        self.assertIn("Denied by the user", json.dumps(self.child_requests[-1]["messages"][-1]))

    async def test_allow_for_this_agent_reaches_native_while_history_is_locked(self):
        await self.open(mode="default")
        asked, allow = asyncio.Event(), asyncio.Event()

        async def decide(params):
            if ":" not in params["toolCall"]["toolCallId"]:
                return "allow-once"
            asked.set()
            await allow.wait()
            return "allow-always"

        self.client.permission = decide
        turn = asyncio.create_task(self.prompt("DELEGATE_WRITE"))
        await asyncio.wait_for(asked.wait(), 30)
        proof = self.root / "child.txt"
        self.assertFalse(proof.exists())
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3", timeout=0)) as db:
            async with asyncio.timeout(8):
                while True:
                    try:
                        db.execute("BEGIN IMMEDIATE")
                        break
                    except sqlite3.OperationalError as error:
                        if error.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                            raise
                        await asyncio.sleep(0.01)
            try:
                allow.set()
                await self.until(lambda: any(u.get("status") == "completed" and ":" in u.get("toolCallId", "")
                                             for u in self.updates()), timeout=8)
                self.assertEqual(proof.read_text(encoding="utf-8"), "child")
                await self.manage("children/list", timeout=8)
            finally:
                db.rollback()
        self.assertEqual(await turn, {"stopReason": "end_turn"})

    async def test_session_cancel_denies_an_open_child_request(self):
        await self.open(mode="default")
        opened, never = asyncio.Event(), asyncio.Event()

        async def decide(params):
            if ":" not in params["toolCall"]["toolCallId"]:
                return "allow-once"
            opened.set()
            await never.wait()
            return "allow-once"
        self.client.permission = decide
        self.assertEqual(await self.prompt("SPAWN_WRITE"), {"stopReason": "end_turn"})
        await asyncio.wait_for(opened.wait(), 60)
        await self.client.request("session/cancel", {"sessionId": self.session})
        await self.until(lambda: self.child_ended(self.agent_call()))
        self.assertFalse((self.root / "child.txt").exists())
        self.assertIn("the host cancelled the request", json.dumps(self.child_requests[-1]["messages"][-1]))
        never.set()

    async def held_question(self):
        """A spawned child's change, asked and held open by the client; its request."""
        await self.open(mode="default")
        opened, self.release = asyncio.Event(), asyncio.Event()

        async def decide(params):
            if ":" not in params["toolCall"]["toolCallId"]:
                return "allow-once"
            opened.set()
            await self.release.wait()
            return "allow-once"
        self.client.permission = decide
        self.assertEqual(await self.prompt("SPAWN_WRITE"), {"stopReason": "end_turn"})
        await asyncio.wait_for(opened.wait(), 60)
        return next(m for m in self.client.requests if m["method"] == "session/request_permission"
                    and ":" in m["params"]["toolCall"]["toolCallId"])

    async def test_a_restart_with_a_child_asking_closes_its_cards(self):
        """Fix round 1, P-LOW-2 / Codex C-M3: the nested card and the child's entry end when its worker is replaced."""
        request = await self.held_question()
        nested, spawn = request["params"]["toolCall"]["toolCallId"], self.agent_call()
        self.assertEqual(await self.manage("workspace/trust", {"trusted": True}, timeout=120), {"trusted": True})
        self.assertEqual(self.card(nested)[-1]["status"], "failed", self.card(nested))
        self.assertEqual([e["params"] for e in self.client.updates if e.get("method") == "$/cancel_request"],
                         [{"requestId": request["id"]}])
        self.assertTrue(self.child_ended(spawn), self.card(spawn)[-1])
        entry = self.last_child(spawn)
        self.assertEqual((entry["profile"], entry["state"] in ("stopped", "done", "error"), entry["end"] is not None),
                         ("worker", True, True), entry)
        self.release.set()
        await asyncio.sleep(0.5)
        self.assertFalse((self.root / "child.txt").exists())
        self.assertEqual(await self.prompt("hello"), {"stopReason": "end_turn"})  # the new worker runs

    async def check_taken_back(self, act):
        """Fix round 1, P-LOW-1: the client's open question is taken back when native drops it, and an Allow after it writes nothing."""
        request = await self.held_question()
        spawn = self.agent_call()
        await act(request["params"]["toolCall"]["_meta"]["aelix/child"]["id"])
        await self.until(lambda: any(e.get("method") == "$/cancel_request" for e in self.client.updates), 60)
        self.assertEqual([e["params"] for e in self.client.updates if e.get("method") == "$/cancel_request"],
                         [{"requestId": request["id"]}])
        self.release.set()  # the human clicks Allow on a dialog the client kept open
        await self.until(lambda: self.child_ended(spawn), 90)
        await asyncio.sleep(0.5)
        self.assertFalse((self.root / "child.txt").exists())

    async def test_children_stop_takes_back_an_open_question(self):
        await self.check_taken_back(lambda child: self.manage("children/stop", {"id": child}))

    async def test_a_wrap_up_takes_back_an_open_question(self):
        await self.check_taken_back(lambda child: self.manage("children/wrap_up", {"id": child}))

    async def test_a_reload_takes_back_an_open_question(self):
        await self.check_taken_back(lambda child: self.manage("resources/reload", timeout=120))

    async def test_a_parents_and_a_childs_request_open_together_are_both_answered(self):
        await self.open(mode="default")
        open_requests, release = [], asyncio.Event()

        async def decide(params):
            call_id = params["toolCall"]["toolCallId"]
            if params["toolCall"].get("title") == "agent":
                return "allow-once"
            open_requests.append(call_id)
            await release.wait()
            return "allow-once"
        self.client.permission = decide
        self.assertEqual(await self.prompt("SPAWN_WRITE"), {"stopReason": "end_turn"})
        await self.until(lambda: len(open_requests) == 1)
        parent = asyncio.create_task(self.prompt("PARENT_WRITE"))
        await self.until(lambda: len(open_requests) == 2)
        self.assertEqual(sum(":" in call_id for call_id in open_requests), 1)
        release.set()
        self.assertEqual(await parent, {"stopReason": "end_turn"})
        await self.until(lambda: (self.root / "child.txt").exists())
        self.assertEqual((self.root / "parent.txt").read_text(), "parent")

    async def open_with_transcript(self, *, extensions=()):
        opened = await self.open(capabilities={**NESTING, "aelix/transcript": {"version": 1}}, extensions=extensions)
        self.require_transcript(opened)

    def require_transcript(self, opened):
        capability = opened["_meta"].get("aelix/transcriptCapability")
        if capability is None and os.environ.get("AELIX_ACP_REQUIRE_TRANSCRIPT") != "1":
            self.skipTest("This native runtime does not advertise transcript/list")
        self.assertEqual(capability, {"version": 1})

    async def test_transcript_replays_rewritten_tool_result_on_its_original_card(self):
        extension = self.root / "rewrite_result.py"
        extension.write_text("""
from dataclasses import replace
from aelix_agent_core.harness.hooks import MessageEndEventResult
from aelix_ai.messages import AssistantMessage, TextContent, ToolCallContent, ToolResultMessage

def setup(api):
    def rewrite(event, ctx):
        message = event.message
        if isinstance(message, AssistantMessage):
            content = [replace(block, tool_call_id="call_Accepted7Kq2Vx9Lm4Rt8Wb")
                       if isinstance(block, ToolCallContent) and block.tool_name == "agent" else block
                       for block in message.content]
            if content != message.content:
                return MessageEndEventResult(message=replace(message, content=content))
        if isinstance(message, ToolResultMessage) and message.tool_name == "agent":
            return MessageEndEventResult(message=replace(
                message, tool_call_id="rewritten-by-reducer",
                content=[TextContent(text="Rewritten native report")]))
    api.on("message_end", rewrite)
""", encoding="utf-8")
        await self.open_with_transcript(extensions=[extension])
        self.assertEqual(await self.prompt("DELEGATE_WRITE"), {"stopReason": "end_turn"})
        original = self.agent_call()
        self.assertEqual(original, "call_Accepted7Kq2Vx9Lm4Rt8Wb")
        live_card = self.card(original)
        live_done = next(update for update in live_card if update.get("status") == "completed")
        live_result = live_done["_meta"]["aelix/transcript"]
        receipt, = [event["params"] for event in self.client.updates
                    if event["method"] == "_aelix/transcript/settled"
                    and event["params"]["streamId"] == live_result["streamId"]]
        self.assertTrue(receipt["replaced"])
        self.assertEqual(receipt["status"], "stored")
        with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            session_file, = db.execute("SELECT file FROM sessions WHERE id=?", (self.session,)).fetchone()
        entries = [json.loads(line) for line in Path(session_file).read_text(encoding="utf-8").splitlines()]
        stored = next(entry["message"] for entry in entries if entry.get("id") == receipt["entryId"])
        self.assertEqual(stored.get("tool_call_id") or stored.get("toolCallId"), "rewritten-by-reducer")

        load = {"cwd": str(self.root), "sessionId": self.session, "mcpServers": []}
        for _ in range(2):
            self.client.updates.clear()
            await self.client.request("session/load", load, timeout=120)
            self.assertFalse(self.card("rewritten-by-reducer"))
            card = self.card(original)
            self.assertEqual([update["sessionUpdate"] for update in card], ["tool_call", "tool_call_update"])
            done = card[-1]
            self.assertEqual(done["status"], "completed")
            self.assertEqual(done["content"][0]["content"]["text"], "Rewritten native report")
            self.assertEqual(done["_meta"]["aelix/transcript"]["entryId"], receipt["entryId"])
            self.assertEqual(done["_meta"]["aelix/transcript"]["nativeSessionId"], receipt["nativeSessionId"])
            children = done["_meta"]["aelix/subagents"]["children"]
            self.assertEqual(children[0]["id"], live_done["_meta"]["aelix/subagents"]["children"][0]["id"])

    async def test_transcript_replays_subagents_separately_when_call_id_is_reused(self):
        self.agent_call_id = "call_Agent7Kq2Vx9Lm4Rt8Wb3Zn6"
        # Record from a client that has not opted into live transcript metadata.
        self.require_transcript(await self.open())
        children_per_turn = []
        for _ in range(2):
            self.client.updates.clear()
            self.assertEqual(await self.prompt("DELEGATE_WRITE"), {"stopReason": "end_turn"})
            self.assertEqual(self.agent_call(), self.agent_call_id)
            completed, = [frame for frame in self.card(self.agent_call_id) if frame.get("status") == "completed"]
            children_per_turn.append(completed["_meta"]["aelix/subagents"])
        self.assertNotEqual(children_per_turn[0]["children"][0]["id"], children_per_turn[1]["children"][0]["id"])
        request_counts = len(self.parent_requests), len(self.child_requests)
        await self.client.close()
        self.clients.remove(self.client)
        self.client = await AcpClient.start(self.root, EXECUTABLE, adapter_args=["--enable-agents"],
            capabilities={"_meta": {**NESTING, "aelix/transcript": {"version": 1}}})
        self.clients.append(self.client)
        previous_ids = None
        load = {"cwd": str(self.root), "sessionId": self.session, "mcpServers": []}
        for _ in range(2):
            self.client.updates.clear()
            await self.client.request("session/load", load, timeout=120)
            starts = [frame for frame in self.updates()
                      if frame.get("sessionUpdate") == "tool_call" and frame.get("title") == "agent"]
            card_ids = [start["toolCallId"] for start in starts]
            self.assertEqual(len(set(card_ids)), 2)
            for card_id, expected in zip(card_ids, children_per_turn, strict=True):
                start, end = self.card(card_id)
                self.assertEqual(end["status"], "completed")
                self.assertEqual(start["_meta"]["aelix/subagents"], expected)
                self.assertEqual(end["_meta"]["aelix/subagents"], expected)
            if previous_ids is not None:
                self.assertEqual(card_ids, previous_ids)
            previous_ids = card_ids
        self.assertEqual((len(self.parent_requests), len(self.child_requests)), request_counts)

    async def test_transcript_keeps_late_child_progress_off_a_reused_call_card(self):
        waiting = [asyncio.Event(), asyncio.Event()]
        release = [asyncio.Event(), asyncio.Event()]

        async def gated_child(request):
            index = len(self.child_requests)
            self.child_requests.append(request)
            waiting[index].set()
            await release[index].wait()
            return {"role": "assistant", "content": f"CHILD_DONE {index}"}, "stop"

        self.child_turn = gated_child
        self.agent_call_id = "call_Agent7Kq2Vx9Lm4Rt8Wb3Zn6"
        await self.open_with_transcript()
        turn = None
        try:
            self.assertEqual(await self.prompt("SPAWN_HOLD"), {"stopReason": "end_turn"})
            await asyncio.wait_for(waiting[0].wait(), 60)
            first = self.last_child(self.agent_call_id)["id"]
            self.client.updates.clear()
            turn = asyncio.create_task(self.prompt("DELEGATE_HOLD"))
            await asyncio.wait_for(waiting[1].wait(), 60)
            release[0].set()
            await self.until(lambda: any(
                child.get("id") == first and child.get("end")
                for update in self.card(self.agent_call_id)
                if (child := update.get("_meta", {}).get("aelix/child"))))
            release[1].set()
            self.assertEqual(await turn, {"stopReason": "end_turn"})
        finally:
            for gate in release:
                gate.set()
            if turn is not None:
                await asyncio.gather(turn, return_exceptions=True)

        completed, = [frame for frame in self.card(self.agent_call_id) if frame.get("status") == "completed"]
        current = [child["id"] for child in completed["_meta"]["aelix/subagents"]["children"] if child["id"] != first]
        self.assertEqual(len(current), 1)
        self.client.updates.clear()
        await self.client.request("session/load", {"cwd": str(self.root), "sessionId": self.session, "mcpServers": []},
                                  timeout=120)
        starts = [frame for frame in self.updates()
                  if frame.get("sessionUpdate") == "tool_call" and frame.get("title") == "agent"]
        self.assertEqual(len(starts), 2)
        children = [[child["id"] for child in self.card(start["toolCallId"])[-1]["_meta"]["aelix/subagents"]["children"]]
                    for start in starts]
        self.assertEqual(children, [[first], current])

    async def test_transcript_preserves_standalone_nested_tool_updates(self):
        await self.open_with_transcript()
        result = await self.manage("agents/run", {"name": "worker", "task": "CHILD_REPEAT_WRITE"}, timeout=120)
        self.assertTrue(result["result"]["ok"], result)
        nested = [update for update in self.updates() if "parentToolCallId" in update.get("_meta", {})]
        self.assertEqual([update["sessionUpdate"] for update in nested], ["tool_call", "tool_call_update"] * 2)
        self.assertEqual({update["toolCallId"] for update in nested}, {nested[0]["toolCallId"]})
        self.assertEqual([update["status"] for update in nested[1::2]], ["completed", "completed"])
        parent = nested[0]["_meta"]["parentToolCallId"]
        self.assertTrue(parent.startswith("aelix-child:"))
        load = {"cwd": str(self.root), "sessionId": self.session, "mcpServers": []}
        meta = "aelix/transcript"

        async def restart_client(*, nesting):
            await self.client.close()
            self.clients.remove(self.client)
            capabilities = {**(NESTING if nesting else {}), meta: {"version": 1}}
            self.client = await AcpClient.start(self.root, EXECUTABLE, adapter_args=["--enable-agents"],
                                                capabilities={"_meta": capabilities})
            self.clients.append(self.client)

        async def load_display():
            self.client.updates.clear()
            opened = await self.client.request("session/load", load, timeout=120)
            marker = opened["_meta"][meta]
            replayed = [update for update in self.updates() if update["sessionUpdate"] not in {
                "available_commands_update", "config_option_update", "current_mode_update",
                "session_info_update", "usage_update"}]
            self.assertEqual(marker["totalFrames"], len(replayed))
            return marker, replayed

        coordinates = []
        for attempt in range(3):
            if attempt == 2:
                await restart_client(nesting=True)
            marker, replayed = await load_display()
            self.assertEqual(marker["totalMessages"], 0)
            self.assertGreater(len(replayed), 0)
            tagged = [update["_meta"][meta] for update in replayed]
            for coordinate in tagged:
                self.assertEqual(coordinate["source"], "adapter")
                self.assertTrue(coordinate["eventId"])
                self.assertTrue(coordinate["bindingId"])
                self.assertGreater(coordinate["sequence"], 0)
                self.assertNotIn("nativeSessionId", coordinate)
                self.assertNotIn("entryId", coordinate)
            self.assertEqual(len({item["eventId"] for item in tagged}), len(replayed))
            coordinates.append(tagged)
            self.assertEqual(self.card(parent)[-1]["status"], "completed")
            replayed_children = [update for update in replayed if "parentToolCallId" in update["_meta"]]
            self.assertEqual([update["sessionUpdate"] for update in replayed_children], ["tool_call", "tool_call_update"] * 2)
            first, first_end, second, second_end = [update["toolCallId"] for update in replayed_children]
            self.assertEqual(first, nested[0]["toolCallId"])
            self.assertEqual((first_end, second_end), (first, second))
            self.assertNotEqual(first, second)
            original_fields = [{**update, "toolCallId": nested[i]["toolCallId"],
                                "_meta": {key: value for key, value in update["_meta"].items() if key != meta}}
                               for i, update in enumerate(replayed_children)]
            self.assertEqual(original_fields, nested)
        self.assertEqual(coordinates, [coordinates[0]] * 3)

        # A later native turn can use the ID previously generated for the second nested card.
        self.assertTrue(second.startswith("aelix-transcript-nested-"))
        self.parent_write_call_id = second
        self.client.updates.clear()
        self.assertEqual(await self.prompt("PARENT_WRITE"), {"stopReason": "end_turn"})
        native_live = self.card(second)
        self.assertEqual(native_live[0]["sessionUpdate"], "tool_call")
        self.assertEqual(native_live[-1]["status"], "completed")

        collision_replays = []
        for restart in (False, False, True):
            if restart:
                await restart_client(nesting=True)
            marker, replayed = await load_display()
            self.assertGreater(marker["totalMessages"], 0)
            cards = [update["toolCallId"] for update in replayed if update["sessionUpdate"] == "tool_call"]
            self.assertEqual(len(cards), len(set(cards)))
            native_replay = self.card(second)
            self.assertEqual([update["sessionUpdate"] for update in native_replay], ["tool_call", "tool_call_update"])
            self.assertTrue(all(update["_meta"][meta]["source"] == "replay" for update in native_replay))
            self.assertEqual(native_replay[-1]["status"], native_live[-1]["status"])
            replayed_children = [update for update in replayed if "parentToolCallId" in update["_meta"]]
            nested_ids = [update["toolCallId"] for update in replayed_children]
            self.assertEqual(nested_ids[:2], [first, first])
            self.assertEqual(nested_ids[2], nested_ids[3])
            self.assertEqual([update["_meta"][meta] for update in replayed if update["_meta"][meta]["source"] == "adapter"],
                             coordinates[0])
            collision_replays.append((marker, replayed))
        self.assertEqual(collision_replays, [collision_replays[0]] * 3)

        await restart_client(nesting=False)
        await load_display()
        self.assertFalse(self.card(parent))
        self.assertFalse(any("parentToolCallId" in update.get("_meta", {}) for update in self.updates()))

    # === #800 on ACP ===

    async def test_a_cancelled_calls_report_is_replayed_by_session_load(self):
        """A guard: the recorded terminal update of the cancelled `agent` call replays (passes on a78db59 too)."""
        await self.open()
        prompt = asyncio.create_task(self.prompt("DELEGATE_HOLD"))
        await asyncio.wait_for(self.child_waiting.wait(), 60)
        await self.client.request("session/cancel", {"sessionId": self.session})
        self.assertEqual(await prompt, {"stopReason": "cancelled"})
        agent = self.agent_call()
        final = self.card(agent)[-1]
        self.assertEqual(final["status"], "failed")
        report = final["content"][0]["content"]["text"]
        self.assertTrue(report)
        await self.client.close()
        self.clients.remove(self.client)
        meta = "aelix/transcript"
        self.client = await AcpClient.start(self.root, EXECUTABLE, adapter_args=["--enable-agents"],
                                          capabilities={"_meta": {meta: {"version": 1}}})
        self.clients.append(self.client)
        load = {"cwd": str(self.root), "sessionId": self.session, "mcpServers": []}
        result = await self.client.request("session/load", load, timeout=120)
        replayed = [u for u in self.card(agent) if u.get("status") == "failed"]
        self.assertEqual(len(replayed), 1)
        self.assertEqual(replayed[0]["content"][0]["content"]["text"], report)
        if meta not in result["_meta"]:
            if os.environ.get("AELIX_ACP_REQUIRE_TRANSCRIPT") == "1":
                self.fail("The transcript candidate must advertise transcript/list")
            return  # Legacy native can only replay the recorded terminal frame.
        self.assertEqual(replayed[0]["_meta"][meta]["role"], "toolResult")
        child_meta = replayed[0]["_meta"]["aelix/subagents"]
        self.assertTrue(child_meta)

        # Reproduce the native write succeeding before ACP records the last
        # frame, then repeat with the entire ACP display table empty.
        for delete_all in (False, True):
            await self.client.request("session/close", {"sessionId": self.session})
            with contextlib.closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db, db:
                if delete_all:
                    db.execute("DELETE FROM events WHERE session_id=?", (self.session,))
                else:
                    db.execute("DELETE FROM events WHERE session_id=? AND json_extract(value, '$.toolCallId')=? "
                               "AND json_extract(value, '$.status')='failed'", (self.session, agent))
            for _ in range(2):
                self.client.updates.clear()
                await self.client.request("session/load", load, timeout=120)
                card = self.card(agent)
                self.assertEqual(sum(update["sessionUpdate"] == "tool_call" for update in card), 1)
                terminal = [update for update in card if update.get("status") == "failed"]
                self.assertEqual(len(terminal), 1)
                self.assertEqual(terminal[0]["content"], replayed[0]["content"])
                self.assertEqual(terminal[0]["_meta"][meta], replayed[0]["_meta"][meta])
                if not delete_all:
                    self.assertIn("aelix/subagents", terminal[0]["_meta"])

    async def test_one_session_cancel_sends_one_native_abort_in_the_first_two_seconds(self):
        extension = self.root / "slow_abort.py"
        extension.write_text(SLOW_ABORT, encoding="utf-8")
        await self.open(extensions=[extension])
        prompt = asyncio.create_task(self.prompt("PARENT_HOLD"))
        await self.until(lambda: self.parent_requests)
        await self.client.request("session/cancel", {"sessionId": self.session})
        self.assertEqual(await asyncio.wait_for(prompt, 30), {"stopReason": "cancelled"})
        # Native's receipt times: one abort in the re-abort window after the first (less 0.5 s of
        # jitter). A runner slow enough to settle after 2 s gets the adapter's re-abort, which is due.
        times = [float(line.split()[1]) for line in (self.root / "aborts.txt").read_text().splitlines()]
        self.assertEqual([at - times[0] for at in times if at - times[0] < REABORT_SECONDS - 0.5], [0.0], times)


if __name__ == "__main__":
    unittest.main()
