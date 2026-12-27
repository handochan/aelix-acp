"""Replay the Studio S3 contract traces through the real server loop (ACP #66).

`Rig` runs `Server.run()` with both peers in this process. The host is the far end of the
adapter's stdio and native is one process double per worker. Everything between them is
the adapter's own code, from frame decoding to frame encoding. `Rig.replay` walks one
trace of fixtures/studio-93-s3-v1.json: it plays the host and native frames and requires
each ACP frame, in order, with nothing else on the S3 wire.
"""
import asyncio
from collections import Counter
import contextlib
import itertools
import json
from pathlib import Path
import re
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from aelix_acp.runtime import child_relay, session_relay
from aelix_acp.server import Server
from aelix_acp.wire.transport import encode_frame
from test_studio_93_s3_contract import load_cases

CASES = load_cases()
PREFIX = "_aelix/session/"
RELAY = "aelix/sessionRelay"
EPOCH = CASES["register-two-children"]["frames"][0]["wire"]["data"]["epoch"]
OTHER_EPOCH = CASES["reload-reuses-child-before-dispatch"]["expect"]["newEpoch"]
OFFER = CASES["h2-full"]["frames"][0]["wire"]["params"]
CAPABILITIES = CASES["h2-full"]["frames"][4]["wire"]["data"]
# Names ACP or native mint at run time. The trace's stand-in is bound to the first value seen.
SYMBOL = re.compile(r"s-\d+|s-fork|page-\w+|acp-q\w+|parent-q|manual-q|profile-change-1{32}|(?:a7){32}")
WAKES = {f"019aa111-0000-7000-8000-0000000000{n}" for n in (40, 41)}
OPENS = {"initialize", "session/new", "session/load", "session/fork"}
# The native traffic a trace speaks about. The rig answers everything else by itself.
TRACED = {"children/list", "children/events", "children/steer", "children/wrap_up", "children/stop",
          "children/notices", "children/resume", "resources/reload"}
WAIT = 10
SUB_A = {"child_id": "sub-a", "seq": 4, "job": "job-1", "text": "Fixture progress A"}
SUB_B = {"child_id": "sub-b", "seq": 6, "parent": None, "text": "Fixture progress B"}


class Mismatch(AssertionError):
    pass


def control(message):
    return message.get("method") if message.get("type") == "aelix_control" else None


class Worker:
    """One native process: the adapter's stdin writes are read here and its stdout is fed here."""

    pids = itertools.count(4_000_000)

    def __init__(self, rig, env):
        self.rig = rig
        self.pid = next(self.pids)
        self.returncode = None
        self.stdin = self
        self.stdout, self.stderr = asyncio.StreamReader(), asyncio.StreamReader()
        self.exited = asyncio.Event()
        self.streaming = False
        self.env = env
        self.session_file = None
        Path(env["AELIX_ACP_READY_FILE"]).write_text(env["AELIX_ACP_NONCE"])

    def write(self, raw):
        for line in raw.split(b"\n"):
            if line.strip(b"\0"):
                self.rig.from_adapter(self, json.loads(line))

    async def drain(self):
        pass

    def say(self, message):
        self.stdout.feed_data((json.dumps(message) + "\n").encode())

    def reply(self, request, data=None, *, error=None):
        self.say({"type": "response", "command": request["type"], "success": error is None, "id": request["id"],
                  **({"data": {} if data is None else data} if error is None else {"error": error})})

    def exit(self, code=0):
        if self.returncode is None:
            self.returncode = code
            self.stdout.feed_eof()
            self.stderr.feed_eof()
            self.exited.set()

    kill = terminate = lambda self: self.exit(-9)

    async def wait(self):
        await self.exited.wait()
        return self.returncode

    async def ask_parent(self, call_id, name, args):
        """The approval bridge's question about the parent's own tool, on its private channel: the answer."""
        self.say({"type": "tool_execution_start", "toolCallId": call_id, "toolName": name, "args": args})
        if endpoint := self.env.get("AELIX_ACP_ENDPOINT"):
            reader, writer = await asyncio.open_connection("127.0.0.1", int(endpoint.rpartition(":")[2]))
            writer.write((json.dumps({"token": self.env["AELIX_ACP_PERMISSION_TOKEN"]}) + "\n").encode())
        else:
            reader, writer = await asyncio.open_unix_connection(self.env["AELIX_ACP_SOCKET"])
        writer.write((json.dumps({"toolCallId": call_id, "name": name, "args": args}) + "\n").encode())
        try:
            return json.loads(await reader.readline() or b"null")
        finally:
            writer.close()

    def fork(self):
        """Publish the draft a HEAD fork asks this worker for."""
        source = json.loads(self.env["AELIX_ACP_FORK_SOURCE"])
        Path(source["target"]).write_text("{}\n")
        Path(source["projection"]).write_text("")
        self.session_file = source["target"]
        return {"outcome": "handled", "messages": [{"type": "text", "text": json.dumps({"file": source["target"]})}]}

    # === native events a trace takes as given ===

    def child(self, child_id, *, seq=1, epoch=EPOCH, parent="call-1", state="running", end=None, job=None, text="t"):
        """Publish `child_id` so that its latest frame has `seq`."""
        def emit(event, at, **data):
            self.say({"type": "aelix_child", "event": event, "data": {"id": child_id, "seq": at, "epoch": epoch, **data}})

        identity = {"profile": "worker", "sessionId": None, "jobId": job, "parentToolCallId": parent,
                    "background": job is not None, "wrappingUp": False}
        first = seq == 1 and end is None
        emit("state", 1, state=state if first or end is None else "running", **identity)
        if end is not None:
            emit("state", max(seq, 2), state=state, end=end, outcome="ok", reason=None, note=None, **identity)
        elif not first:
            emit("text", seq, text=text)


class Job:
    """The Windows job object that owns a worker: closing it ends the worker."""

    def __init__(self, rig):
        self.rig = rig
        self.worker = None

    def assign(self, pid):
        self.worker = next(worker for worker in self.rig.workers if worker.pid == pid)

    def close(self):
        if self.worker is not None:
            self.worker.exit()


class Pipe:
    """The host's side of the adapter's stdio."""

    def __init__(self, rig):
        self.rig = rig
        self.lines = asyncio.Queue()
        self.pending = set()
        self.closed = False

    # StdinReader
    async def readline(self):
        return await self.lines.get()

    # StdoutWriter
    async def write(self, raw, *, before_queue=None, after_queue=None):
        if before_queue is not None:
            before_queue()
        self.rig.lines.append(raw)
        self.rig.from_adapter("host", json.loads(raw))
        if after_queue is not None:
            after_queue()

    async def drain(self, timeout):
        pass

    def close(self):
        self.closed = True


class Rig:
    def __init__(self, test, root):
        self.test = test
        self.root = Path(root).resolve()
        self.capabilities = dict(CAPABILITIES)
        self.enabled = None  # A scripted ui/enable reply. None echoes the request.
        self.auto = {}  # native method -> reply data, or a function of its params
        self.held = set()  # native methods the test answers itself
        self.names = {}
        self.workers = []
        self.aliases = {}  # A trace's worker name -> Worker
        self.log = []  # Every adapter frame: (peer, message), peer a Worker or "host"
        self.lines = []  # Every stdout line as it was written
        self.cursor = Counter()
        self.asked = {}  # A trace's native request id -> (Worker, actual request)
        self.prompts = {}  # A trace's prompt id -> session id
        self.opened = None  # The trace's latest handshake or open request
        self.moved = asyncio.Event()
        self.ids = itertools.count(1)

    # === lifetime ===

    async def start(self, interval=0.01):
        args = SimpleNamespace(state_dir=str(self.root / "state"), profile="coding", aelix="aelix", aelix_arg=[],
                               extension=[], provider=None, model=None, turn_timeout=60, command_timeout=60,
                               max_sessions=16, permission_mode="default", enable_agents=True)
        self.pipe = Pipe(self)
        patches = [patch("aelix_acp.server.StdinReader", lambda on_eof: self.pipe),
                   patch("aelix_acp.server.StdoutWriter", lambda on_failure: self.pipe),
                   patch("asyncio.create_subprocess_exec", self.spawn),
                   patch("aelix_acp.session.terminate_owned", self.terminate),
                   patch("aelix_acp.runtime.child_activity.INTERVAL", interval)]
        if sys.platform == "win32":
            patches.append(patch("aelix_acp.windows.WorkerJob", lambda: Job(self)))
        for active in patches:
            active.start()
            self.test.addCleanup(active.stop)
        self.server = Server(args)
        self.running = asyncio.create_task(self.server.run())
        self.test.addAsyncCleanup(self.stop)
        return self

    async def stop(self):
        for worker in self.workers:
            worker.streaming = False
        if not self.running.done():
            self.pipe.lines.put_nowait(b"")
        await asyncio.wait_for(asyncio.gather(self.running, return_exceptions=True), WAIT)
        for worker in self.workers:
            worker.exit()  # One a failed test left behind would hold its session's close.

    async def spawn(self, *argv, cwd, env, **options):
        worker = Worker(self, env)
        self.workers.append(worker)
        return worker

    async def terminate(self, process, *, grace=5):
        process.exit()

    # === peers ===

    def from_adapter(self, peer, message):
        self.log.append((peer, message))
        if peer != "host":
            self.answer(peer, message)
        self.moved.set()

    def answer(self, worker, message):
        kind, method = message["type"], control(message)
        if kind == "extension_ui_response" or method in self.held or (method in TRACED and method not in self.auto):
            return
        if kind == "prompt":
            worker.streaming = True
        if method == "commands/cancel" or kind == "abort":
            worker.streaming = False
        if method == "ui/enable":
            data = self.enabled or message["params"]
        elif method == "capabilities":
            data = self.capabilities
        elif method == "permissions/get":
            data = {"mode": "default"}
        elif method == "permissions/set":
            data = {"mode": message["params"]["mode"]}
        elif method in self.auto:
            data = self.auto[method](message["params"]) if callable(self.auto[method]) else self.auto[method]
        elif method == "commands/run" and message["params"]["text"].startswith("/aelix-acp-fork-head "):
            data = worker.fork()
        else:
            data = {"get_state": {"steeringMode": "one-at-a-time", "followUpMode": "one-at-a-time", "messageCount": 0,
                                  "isStreaming": worker.streaming, "isCompacting": False,
                                  "sessionFile": worker.session_file},
                    "get_available_models": {"models": []}, "get_commands": {"commands": []},
                    "get_messages": {"messages": []}}.get(kind, {})
        worker.reply(message, data)

    def send(self, message):
        self.pipe.lines.put_nowait((json.dumps(message) + "\n").encode())

    async def until(self, found, what):
        """The first true value of `found()`, looked at again after every adapter frame and every 5 ms."""
        try:
            async with asyncio.timeout(WAIT):
                while not (value := found()):
                    self.moved.clear()
                    poll = asyncio.get_running_loop().call_later(0.005, self.moved.set)
                    await self.moved.wait()
                    poll.cancel()
                return value
        except TimeoutError:
            raise Mismatch(f"Timed out: {what}\n" + "\n".join(
                f"  {peer if peer == 'host' else 'native'} {json.dumps(message)[:300]}"
                for peer, message in self.log[-12:])) from None

    async def request(self, method, params):
        """One host request outside a trace, and its response."""
        request_id = f"rig-{next(self.ids)}"
        self.send({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        return await self.until(lambda: next((message for peer, message in self.log if peer == "host"
                                              and message.get("id") == request_id and "method" not in message), None),
                                f"the reply to {method}")

    # === a session before a trace begins ===

    async def initialize(self, offer=None):
        return await self.request("initialize", offer or OFFER)

    async def open(self, name="s-42", binding="b-21", worker="worker-1"):
        """A new session under `binding`, answering to the trace's session and worker names."""
        reply = await self.request("session/new", {"cwd": str(self.root), "mcpServers": [],
                                                   "_meta": {RELAY: {"bindingId": binding}}})
        self.names[name] = reply["result"]["sessionId"]
        self.aliases[worker] = self.workers[-1]
        await self.settle()
        return self.workers[-1]

    def session(self, name="s-42"):
        return self.server.sessions[self.names[name]]

    def binding(self, name="s-42"):
        return self.session(name).child_binding()

    async def settle(self):
        """Let the adapter read what native said and send what it owes, then start the trace afresh."""
        quiet = 0
        for _ in range(1000):
            before = len(self.log)
            await asyncio.sleep(0)
            busy = any(worker.stdout._buffer for worker in self.workers if worker.returncode is None)
            pumping = any(session.child_binding() is not None and session.child_binding().activity.task is not None
                          for session in self.server.sessions.values())
            quiet = 0 if busy or pumping or len(self.log) != before else quiet + 1
            if quiet == 5:
                break
            if not quiet:
                await asyncio.sleep(0.001)
        self.skip()

    def skip(self):
        for peer in ("host", *self.workers):
            self.cursor[peer] = len(self.log)

    # === replay ===

    def is_symbol(self, value):
        return isinstance(value, str) and (value in WAKES or SYMBOL.fullmatch(value) is not None)

    def resolved(self, value):
        if isinstance(value, dict):
            return {key: self.resolved(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.resolved(item) for item in value]
        return self.names.get(value, value) if self.is_symbol(value) else value

    def matches(self, expected, actual, *, loose, bound):
        """Whether `actual` is the traced frame.

        A loose match, for open replies and standard updates, allows members the trace
        leaves out, and takes a traced null for a member the adapter omits.
        """
        if isinstance(expected, dict):
            if not isinstance(actual, dict) or not (loose or expected.keys() == actual.keys()):
                return False
            if loose and expected.keys() >= {"requests", "notifications"}:
                return self.same_grant(expected, actual)
            return all(self.matches(expected[key], actual[key], loose=loose, bound=bound) if key in actual
                       else expected[key] is None for key in expected)
        if isinstance(expected, list):
            return (isinstance(actual, list) and len(expected) == len(actual)
                    and all(self.matches(one, other, loose=loose, bound=bound) for one, other in zip(expected, actual)))
        if self.is_symbol(expected):
            if (known := bound.get(expected, self.names.get(expected))) is not None:
                return known == actual
            if not isinstance(actual, str) or actual in self.names.values():
                return False
            bound[expected] = actual
            return True
        return type(expected) is type(actual) and expected == actual

    @staticmethod
    def same_grant(expected, actual):
        """The traced relay lists: S3 names exactly, in order. Another feature may add names of its own."""
        def children(names):
            return [name for name in names if name.startswith(PREFIX + "children/")]
        return ({key: expected[key] for key in ("version", "bindingId") if key in expected}
                == {key: actual[key] for key in ("version", "bindingId") if key in actual}
                and all(children(expected[side]) == children(actual[side]) and set(expected[side]) <= set(actual[side])
                        and len(actual[side]) == len(set(actual[side])) for side in ("requests", "notifications")))

    def implemented(self, wire):
        """The traced frame as this branch writes it here.

        Its lists leave out S3 names the branch does not serve yet. The traced workspace is
        a POSIX one, and ACP names a tool's locations in the form of its own platform.
        """
        served = {*child_relay.REQUESTS, *child_relay.NOTIFICATIONS}

        def written(key, value):
            if key in ("requests", "notifications"):
                return [name for name in value if not name.startswith(PREFIX + "children/") or name in served]
            if key == "locations":
                return [{**place, "path": str(Path(place["path"]))} for place in value]
            if isinstance(value, dict):
                return {name: written(name, item) for name, item in value.items()}
            return value
        return written(None, wire)

    def ambient(self, peer, message):
        """Traffic the contract lets a trace leave out."""
        if peer != "host":
            return control(message) not in TRACED and message["type"] != "extension_ui_response"
        method = message.get("method")
        if method is None:
            return str(message.get("id", "")).startswith("rig-")
        return "id" not in message and method not in (PREFIX + "children/notice", "_aelix/notice", "$/cancel_request")

    async def expect(self, peer, wire, *, loose=False):
        """The next S3 frame to `peer` is `wire`."""
        def scan():
            for index in range(self.cursor[peer], len(self.log)):
                at, message = self.log[index]
                if at is not peer and at != peer:
                    continue
                bound = {}
                if self.matches(wire, message, loose=loose, bound=bound):
                    self.names.update(bound)
                    self.cursor[peer] = index + 1
                    return message
                if not self.ambient(peer, message):
                    raise Mismatch(f"expected {json.dumps(wire)[:1500]}\n     got {json.dumps(message)[:1500]}")
            return None
        return await self.until(scan, f"waiting for {json.dumps(wire)[:600]}")

    def quiet(self, *peers):
        """Nothing but ambient traffic reached `peers` since the last expected frame."""
        for peer in peers or ("host", *self.workers):
            for at, message in self.log[self.cursor[peer]:]:
                if (at is peer or at == peer) and not self.ambient(peer, message):
                    raise Mismatch(f"unexpected {json.dumps(message)[:1500]}")

    async def replay(self, name, *, frames=None, prepare=None):
        """Play one trace from the state the test prepared. `prepare` sees each frame before its turn."""
        case = CASES[name]
        for frame in case["frames"] if frames is None else frames:
            if prepare is not None:
                frame = prepare(frame)
            hop, wire = (frame["from"], frame["to"]), frame["wire"]
            if hop == ("host", "acp"):
                await self.from_host(wire)
            elif hop == ("acp", "host"):
                await self.to_host(wire)
            elif hop == ("acp", "native"):
                await self.to_native(frame["worker"], wire)
            elif hop == ("native", "acp"):
                self.from_native(self.aliases.get(frame["worker"]), wire)
        await self.settle_quietly()
        self.quiet()
        return case

    async def settle_quietly(self):
        for _ in range(20):
            await asyncio.sleep(0)
        await asyncio.sleep(0.02)

    async def from_host(self, wire):
        params = wire.get("params", {})
        if wire.get("method") in OPENS and "cwd" in params:
            wire = {**wire, "params": {**params, "cwd": str(self.root)}}
        if wire.get("method") == "session/prompt":
            self.prompts[wire["id"]] = params["sessionId"]
        if wire.get("method") in OPENS:
            self.opened = wire["id"]
        self.send(self.resolved(wire))
        if wire.get("method") == "session/cancel":
            worker = self.session(params["sessionId"]).proc
            await self.until(lambda: self.controls("commands/cancel", worker), "the cancel reaching native")

    async def to_host(self, wire):
        if "method" not in wire and wire.get("id") in self.prompts:
            worker = self.session(self.prompts[wire["id"]]).proc
            await self.until(lambda: worker.streaming, "the prompt reaching native")
            worker.streaming = False
        opening = "method" not in wire and wire.get("id") == self.opened
        await self.expect("host", self.implemented(wire), loose=opening or wire.get("method") == "session/update")

    async def to_native(self, name, wire):
        if wire["type"] != "extension_ui_response" and control(wire) not in TRACED:
            return  # The rig answers these at once, and the test checks them as a whole.
        worker = self.aliases.setdefault(name, self.workers[-1])
        expected = {key: value for key, value in wire.items() if key != "id" or wire["type"] == "extension_ui_response"}
        message = await self.expect(worker, expected, loose=True)
        self.test.assertEqual({**message, "id": None}, {**expected, "id": None})
        self.asked[wire["id"]] = worker, message

    def from_native(self, worker, wire):
        if wire["type"] != "response":
            worker.say(wire)
        elif wire["id"] in self.asked:
            worker, request = self.asked[wire["id"]]
            worker.reply(request, wire.get("data"), error=wire.get("error"))

    def controls(self, method, worker=None):
        """Every `method` this rig's workers were sent, as their params."""
        return [message["params"] for peer, message in self.log
                if peer != "host" and (worker is None or peer is worker) and control(message) == method]

    def relayed(self, method):
        """Every payload the adapter sent as the S3 notification `method`."""
        return [message["params"]["payload"] for peer, message in self.log
                if peer == "host" and message.get("method") == PREFIX + method]


def native_row(child_id, seq=4, **changes):
    return {"id": child_id, "parentToolCallId": "call-1", "profile": "worker", "state": "running", "end": None,
            "seq": seq, "lowSeq": 1, "currentTool": None, "elapsedMs": 1, "tokens": 0, "cost": 0, "model": None,
            "provider": None, "activity": [], "lastText": None, "stuck": None, "wrappingUp": False, "approval": None,
            "sessionId": None, "jobId": None, "background": False, **changes}


class ReplayCase(unittest.IsolatedAsyncioTestCase):
    async def rig(self, **options):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return await Rig(self, temp.name).start(**options)

    async def opened(self, *children, offer=None, **options):
        """A rig whose session s-42 holds these children, given as `Worker.child` arguments."""
        rig = await self.rig(**options)
        await rig.initialize(offer)
        worker = await rig.open()
        worker.say({"type": "tool_execution_start", "toolCallId": "call-1", "toolName": "agent", "args": {}})
        for child in children:
            worker.child(**child)
        await rig.settle()
        return rig

    async def ask(self, rig, method, payload, *, session="s-42", binding="b-21"):
        """One S3 request outside a trace: its result, or its error's code."""
        reply = await rig.request(method, {"sessionId": rig.names[session], "bindingId": binding, "payload": payload})
        return reply["result"] if "result" in reply else reply["error"]["code"]

    @contextlib.asynccontextmanager
    async def answering(self, rig, method, data):
        """Answer `method` with `data`, a value or a function of its params, while this is open."""
        previous, worker = rig.from_adapter, rig.workers[-1]

        def from_adapter(peer, message):
            previous(peer, message)
            if peer is worker and message.get("method") == method:
                worker.reply(message, data(message["params"]) if callable(data) else data)

        rig.from_adapter = from_adapter
        try:
            yield
        finally:
            rig.from_adapter = previous

    async def negotiate(self, name, *, methods=()):
        """Play a trace's handshake, open and later frames against the worker it describes."""
        rig, case = await self.rig(), CASES[name]
        said = [frame["wire"]["data"] for frame in case["frames"] if frame["wire"].get("type") == "response"]
        rig.capabilities = next(data for data in said if "methods" in data)
        rig.capabilities = {**rig.capabilities, "methods": [*rig.capabilities["methods"], *methods]}
        rig.enabled = next((data for data in said if "enabled" in data), None)
        await rig.replay(name)
        self.assertEqual(rig.controls("ui/enable"), [
            frame["wire"]["params"] for frame in case["frames"] if frame["wire"].get("method") == "ui/enable"])
        return rig

    async def replay_pages(self, rig, name, frames=None):
        """Replay a trace whose replies were cut by a test budget: allow each its own size."""
        frames = CASES[name]["frames"] if frames is None else frames
        for at, frame in enumerate(frames):
            if (frame["from"], frame["to"]) != ("host", "acp"):
                continue
            until = next((n for n in range(at + 1, len(frames)) if (frames[n]["from"], frames[n]["to"]) == ("host", "acp")),
                         len(frames))
            reply = next(f["wire"] for f in frames[at:until] if (f["from"], f["to"]) == ("acp", "host") and "id" in f["wire"])
            limit = (len(encode_frame(reply)) - 1 if reply.get("result", {}).get("hasMore")
                     else session_relay.MAX_RELAY_FRAME)
            with patch.object(child_relay, "MAX_RELAY_FRAME", limit):
                await rig.replay(name, frames=frames[at:until])
