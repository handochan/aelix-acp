"""Validate the shared S3 examples. These tests consume data, never launch a peer."""
from base64 import urlsafe_b64decode
from collections import Counter, defaultdict
from copy import deepcopy
from pathlib import Path
import json
import re
import unittest
import uuid

from aelix_acp.runtime.session_relay import MAX_RELAY_FRAME
from aelix_acp.wire.transport import encode_frame


FIXTURE = Path(__file__).with_name("fixtures") / "studio-93-s3-v1.json"
# ACP PR #78's merged card, consent, description and reply fragments.
MANUAL_VECTORS = json.loads(FIXTURE.with_name("acp-manual-approval-v1.json").read_text(encoding="utf-8"))
PREFIX = "_aelix/session/"
RELAY = "aelix/sessionRelay"
CHILD = "aelix/child"
MANUAL = "aelix/manualApproval"
HOPS = {("studio", "host"), ("host", "acp"), ("acp", "native")}
OPEN_METHODS = {"session/new", "session/load", "session/fork"}
# Released v0.1.1 control-v1 keys. The Studio-managed launch adds sessionLockErrors; A3 ignores any other key.
CAPABILITY_KEYS = {"version", "methods", "permissionModes", "thinkingLevels", "activeAgent", "subagentsEnabled",
                   "selectionKinds"}
# One frame and one children/list row come from the same native _Row (child_events.state_fields and _row).
IDENTITY = ("state", "profile", "sessionId", "jobId", "parentToolCallId", "background")
# v0.1.1's mutation gate refuses children/notices on a non-idle parent before prompt_notices can answer busy.
NATIVE_GATE_ERRORS = {"IDLE_ONLY": "Runtime mutations require an idle session",
                      "CLASSIC_RUNNING": "A classic RPC command is still running; retry when it has answered"}
REQUESTS = {PREFIX + "children/" + name for name in
            ("list", "events", "steer", "wrap-up", "stop", "notices")}
NOTIFICATIONS = {PREFIX + "children/activity", PREFIX + "children/notice"}
CHILD_STATES = {"starting", "running", "done", "error", "stopped"}
CHILD_ENDS = {None, "completed", "wrapped_up", "stopped", "cancelled", "failed"}
LIST_FIELDS = {"id", "parentToolCallId", "profile", "state", "end", "seq", "lowSeq"}
NATIVE_ROW_FIELDS = LIST_FIELDS | {"currentTool", "elapsedMs", "tokens", "cost", "model", "provider", "activity",
                                   "lastText", "stuck", "wrappingUp", "approval", "sessionId", "jobId", "background"}
AREAS = {
    "negotiation": {"h2-full", "h1-request-only", "h2-legacy-acp", "missing-effective-echo",
                    "no-job-service", "delegation-off-jobs-only", "approval-bind-refused",
                    "old-native-no-children", "approval-opt-out", "relay-absent", "fork-narrows-again",
                    "parent-card-without-s3"},
    "records": {"register-two-children", "immutable-list-pages", "events-two-children",
                "nested-tool-lifetime", "late-original-parent", "additional-event-kinds"},
    "approvals": {"allow-once", "allow-always", "reject-once", "withdraw-only-original",
                  "recover-pending-after-disconnect", "unverifiable-native-question"},
    "control": {"steer-selected-child", "stop-selected-child", "follow-up-mode", "wrap-up-wire-only",
                "same-id-two-parents", "native-not-sent", "duplicate-and-lookup"},
    "notices": {"busy-then-idle-shared-wake", "cancel-after-dispatch", "unknown-after-dispatch"},
    "delivery": {"ack-coalesce-single-delivery", "release-and-resubscribe", "overload-slow-socket", "opaque-advertised-notification",
                 "revoked-queued-frame", "relay-sequence-gap", "legacy-notice"},
    "reconnect": {"same-epoch-replay", "new-worker-saved-history", "ring-gap", "late-http-page"},
    "negative": {"other-parent", "unknown-child", "evicted-tombstone", "stale-epoch", "stale-binding",
                 "foreign-binding-at-acp", "method-outside-runtime", "method-withdrawn-at-dispatch",
                 "session-changing", "ended", "dedup-capacity", "foreign-owner", "missing-conversation", "request-id-conflict",
                 "unknown-steer-lookup-only", "negative-cursor", "future-cursor", "expired-page"},
}


AREAS["approvals"].update({"composed-load-stop-and-reuse", "owner-private-file-and-error", "child-question-before-echo"})
AREAS["control"].update({"native-wrap-refused", "native-failure-uncertain", "same-binding-epoch-receipts"})
AREAS["delivery"].update({"terminal-batch-overflow", "socket-close-on-pressure", "validated-desktop-launch",
                          "same-origin-authenticated-browser", *(f"frame-bytes-{n}" for n in (262143, 262144, 262145))})
AREAS["negative"].update({"reload-reuses-child-before-dispatch", "wrong-method-direction", "foreign-snapshot-token",
                          "snapshot-cache-full", "confirmed-read-refusal", "logout-after-enqueue", "expired-browser",
                          "wrong-websocket-host", "wrong-websocket-origin", "helper-on-listener", "forged-desktop-launch",
                          "missing-confirm-csrf", "untagged-permission-before-echo"})
AREAS["negotiation"].update({"write-fence-unproven", "write-fence-stop-only", "mismatched-open-nonce",
                             "malformed-initialize-list", "overlapping-directions", "h2-with-image-grants",
                             "expansion-requires-fresh-open"})
AREAS["notices"].update({"native-wake-busy", "native-wake-classic-running", "native-wake-held", "native-wake-refused",
                         "native-wake-disposed", "arbitrary-wake-key", "retired-wake-key", "notice-outlives-http"})
AREAS["reconnect"].update({"retention-moves-during-recovery", "typed-refusal-during-recovery",
                           "no-progress-page", "post-ack-buffer-full"})


def unique_pairs(pairs):
    mapping = dict(pairs)
    if len(mapping) != len(pairs):
        raise ValueError("duplicate JSON key")
    return mapping


def load_cases():
    """Same prior-vector #/JSON/pointer convention as studio-7-d16-v1.json."""
    cases = {}

    def expand(value):
        if isinstance(value, list):
            return [expand(item) for item in value]
        if isinstance(value, dict):
            if set(value) == {"$utf8Fill"}:
                fill = value["$utf8Fill"]
                if fill["unit"] != "별" or not 0 <= fill["count"] <= 87382 or fill["asciiTail"] not in ("", "x", "xx"):
                    raise ValueError("invalid UTF-8 boundary operand")
                return fill["unit"] * fill["count"] + fill["asciiTail"]
            if set(value) == {"$textRun"}:
                run = value["$textRun"]
                if not 1 <= run["count"] <= 256 or run["first"] < 1:
                    raise ValueError("invalid retained event run")
                return [{"event": "text", "data": {"id": run["id"], "seq": seq, "epoch": run["epoch"],
                        "text": run["odd" if seq % 2 else "even"]}}
                        for seq in range(run["first"], run["first"] + run["count"])]
            if "$fixture" in value:
                if set(value) != {"$fixture"}:
                    raise ValueError("unexpected fields next to $fixture")
                name, pointer = value["$fixture"].split("#/", 1)
                target = cases[name]
                for piece in pointer.split("/"):
                    key = piece.replace("~1", "/").replace("~0", "~")
                    target = target[int(key) if isinstance(target, list) else key]
                return deepcopy(target)
            return {key: expand(item) for key, item in value.items()}
        return value

    for case in json.loads(FIXTURE.read_bytes(), object_pairs_hook=unique_pairs):
        if case["id"] in cases:
            raise ValueError(f"duplicate vector {case['id']}")
        cases[case["id"]] = expand(case)
    return cases


def wires(case, **fields):
    return [f["wire"] for f in case["frames"] if all(f["wire"].get(k) == v for k, v in fields.items())]


def manual_ask(case):
    return next(f["wire"] for f in case["frames"] if f["wire"].get("method") == "session/request_permission"
                and MANUAL in f["wire"]["params"].get("_meta", {}))


def projected_card(tool_call):
    """Host's snake_case presentation of an ACP permission tool call."""
    return {{"toolCallId": "tool_call_id", "rawInput": "raw_input"}.get(k, k): v for k, v in tool_call.items()}


def rpc_pairs(case):
    pending = {}
    for frame in case["frames"]:
        msg = frame["wire"]
        if "jsonrpc" not in msg or "id" not in msg:
            continue
        if "method" in msg:
            key = (frame["from"], msg["id"])
            if key in pending:
                raise ValueError("duplicate active RPC id")
            pending[key] = msg
        else:
            yield pending.pop((frame["to"], msg["id"])), msg
    # The parent permission remains outstanding across withdrawal of its child.
    if pending and not (case["id"] == "withdraw-only-original" and set(pending) == {("acp", "parent-q")}):
        raise ValueError(f"unanswered RPC in {case['id']}: {list(pending)}")


class S3Examples(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = load_cases()

    def test_inventory_and_envelopes(self):
        for area, required in AREAS.items():
            self.assertEqual(required, {key for key, c in self.cases.items() if c["area"] == area})
        for key, case in self.cases.items():
            with self.subTest(vector=key):
                self.assertIn(case["area"], AREAS)
                self.assertTrue(case["given"] and case["expect"])
                if not case["frames"]:
                    self.assertTrue(case["given"]["revoked"])
                    self.assertEqual(case["expect"]["socketDeliveries"], 0)
                native_pending = {}
                for f in case["frames"]:
                    hop = (f["from"], f["to"])
                    self.assertTrue(hop in HOPS or hop[::-1] in HOPS)
                    w = f["wire"]
                    if "native" in hop:
                        self.assertIn(w["type"], {"aelix_control", "response", "aelix_child", "aelix_notice",
                                                  "extension_ui_request", "extension_ui_response"})
                        if w["type"] == "aelix_control":
                            self.assertEqual(hop, ("acp", "native"))
                            self.assertNotIn((f["worker"], w["id"]), native_pending)
                            native_pending[f["worker"], w["id"]] = w
                        if w["type"] == "response":
                            self.assertEqual(hop, ("native", "acp"))
                            self.assertEqual(native_pending.pop((f["worker"], w["id"]))["type"], w["command"])
                            self.assertIn("data" if w["success"] else "error", w)
                    elif "acp" in hop:
                        self.assertEqual(w["jsonrpc"], "2.0")
                        if "method" in w:
                            self.assertIsInstance(w["params"], dict)
                            if w["method"].startswith(PREFIX):
                                p = w["params"]
                                self.assertEqual(set(p), {"sessionId", "bindingId", "payload"})
                                self.assertTrue(p["sessionId"] and p["bindingId"])
                                if "id" in w:
                                    self.assertEqual(hop, ("host", "acp"))
                                    self.assertIn(w["method"], REQUESTS | {PREFIX + "requests/lookup"})
                                    if "requestId" in p["payload"]:
                                        self.assertEqual(uuid.UUID(p["payload"]["requestId"]).version, 7)
                                else:
                                    self.assertEqual(hop, ("acp", "host"))
                                    self.assertIn(w["method"], set(case["given"].get("effectiveNotifications", NOTIFICATIONS)))
                        else:
                            self.assertIn("id", w)
                            self.assertNotEqual("result" in w, "error" in w)
                    elif "name" in w:
                        self.assertTrue(f["socket"])
                        self.assertIsInstance(w["data"], dict)
                    elif f["from"] == "studio":
                        self.assertTrue(w["path"].startswith("/api/conversations/"))
                        self.assertIn(w["http"], ("GET", "POST"))
                    else:
                        self.assertEqual(w["status"] < 400, w["body"]["success"])
                self.assertEqual(len(native_pending), int(key == "unknown-after-dispatch"))
                list(rpc_pairs(case))

    def test_relay_transparency_and_typed_errors(self):
        for case in self.cases.values():
            with self.subTest(vector=case["id"]):
                self.check_exchanges(case)

    def check_exchanges(self, case):
        groups = defaultdict(list)
        for frame in case["frames"]:
            if "exchange" in frame:
                groups[frame["exchange"]].append(frame)
            elif frame["wire"].get("method", "").startswith(PREFIX) and "id" in frame["wire"]:
                self.fail("relay call lacks exchange")
        for label, frames in groups.items():
            with self.subTest(exchange=label):
                self.assertEqual(len({f["generation"] for f in frames}), 1)
                generation = frames[0]["generation"]
                post = [f["wire"] for f in frames if "http" in f["wire"]]
                replies = [f["wire"] for f in frames if "status" in f["wire"]]
                self.assertLessEqual(len(post), 1)
                self.assertEqual(len(post), len(replies))
                requests = [f["wire"] for f in frames if f["wire"].get("method", "").startswith(PREFIX)
                            and "id" in f["wire"]]
                if not requests:
                    if post and post[0]["path"].endswith("/acp-extensions"):
                        body = replies[0]["body"]
                        if post[0]["http"] == "GET" and body.get("success"):
                            self.assertEqual(body["data"]["bindingId"], generation)
                    continue  # Host refusal or an exchange presented at the HTTP boundary only.
                request, = requests
                rpc_reply, = [f["wire"] for f in frames if "jsonrpc" in f["wire"] and "method" not in f["wire"]]
                self.assertEqual(rpc_reply["id"], request["id"])
                params = request["params"]
                self.assertEqual(params["bindingId"], generation)
                if not post:
                    self.assertEqual(case["id"], "foreign-binding-at-acp")
                    continue
                scope = case["given"].get("bindings", {}).get(generation, case["given"]["scope"])
                self.assertEqual(params["sessionId"], scope["sessionId"])
                self.assertEqual(post[0]["path"], f"/api/conversations/{scope['conversationId']}/acp-extensions")
                self.assertEqual(post[0]["body"], {"method": request["method"], "bindingId": generation,
                                                  "payload": params["payload"]})
                for f in frames:
                    if "native" in (f["from"], f["to"]):
                        self.assertEqual(f["worker"], scope["worker"])
                reply, = replies
                if reply["status"] == 504:
                    self.assertEqual(case["given"]["httpTimedOut"], request["id"])
                    self.assertEqual(reply["body"]["details"], {"retryable": False})
                elif "result" in rpc_reply:
                    self.assertEqual(reply["body"], {"success": True, "data": {"result": rpc_reply["result"]}})
                elif rpc_reply["error"]["code"] == -33100:
                    self.assertEqual((reply["status"], reply["body"]["code"], reply["body"]["details"]),
                                     (502, "EXT_OUTCOME_UNKNOWN", {"retryable": False}))
                else:
                    self.assertEqual((reply["status"], reply["body"]["code"], reply["body"]["details"]),
                                     (422, "EXT_AGENT_ERROR", {"rpcCode": rpc_reply["error"]["code"]}))

    def test_effective_registry(self):
        for case in self.cases.values():
            if not wires(case, method="initialize") or case["id"] == "composed-load-stop-and-reuse":
                continue
            with self.subTest(vector=case["id"]):
                pairs = dict((q["method"], r["result"]) for q, r in rpc_pairs(case)
                             if q["method"] in {"initialize", "session/new"})
                ad = pairs["initialize"]["agentCapabilities"]["_meta"].get(RELAY, {})
                if fault := case["given"].get("invalidRegistry"):
                    self.assertEqual(wires(case, status=409)[0]["body"]["code"], "EXT_UNAVAILABLE")
                    self.assertFalse(wires(case, status=200))
                    if fault == "nonce":
                        opened = pairs["session/new"]["_meta"][RELAY]["bindingId"]
                        self.assertNotEqual(opened, wires(case, method="session/new")[0]["params"]["_meta"][RELAY]["bindingId"])
                    elif fault == "overlap":
                        self.assertTrue(set(ad["requests"]) & set(ad["notifications"]))
                    else:
                        self.assertFalse(all(re.fullmatch(r"_aelix/session/[a-z][a-z0-9/-]*", m) for m in ad["requests"]))
                    continue
                effective = pairs["session/new"]["_meta"].get(RELAY, {})
                methods = next(w["data"]["methods"] for w in wires(case, type="response") if "methods" in w["data"])
                for direction in ("requests", "notifications"):
                    advertised = ad.get(direction, [])
                    self.assertEqual(len(advertised), len(set(advertised)))
                    self.assertLessEqual(set(effective.get(direction, [])), set(advertised))
                found = [w["body"]["data"] for w in wires(case, status=200)
                         if isinstance(w["body"].get("data"), dict) and "requests" in w["body"]["data"]]
                d = found[0] if found else {}
                reqs, notes = set(d.get("requests", [])), set(d.get("notifications", []))
                self.assertEqual(reqs & REQUESTS, set(case["expect"]["s3Requests"]))
                self.assertEqual(notes, set(case["expect"]["s3Notifications"]))
                self.assertFalse(reqs & notes)
                self.assertNotIn(PREFIX + "children/resume", reqs)
                if reqs & REQUESTS:
                    if "fencedMethods" in case["given"]:
                        writes = {PREFIX + "children/" + v for v in ("stop", "steer", "wrap-up")}
                        self.assertEqual(reqs & writes, {PREFIX + v for v in case["given"]["fencedMethods"]})
                    self.assertEqual(effective["requests"], d["requests"])
                    self.assertEqual(effective["notifications"], d["notifications"])
                for method in reqs & REQUESTS:
                    self.assertIn(method.removeprefix(PREFIX).replace("wrap-up", "wrap_up"), methods)
                self.assertEqual(PREFIX + "children/notice" in notes, PREFIX + "children/notices" in reqs)
                if notes:
                    self.assertIn("children/list", methods)
                self.assertEqual(any(w["data"].get("childApprovals") is True for w in wires(case, type="response")),
                                 case["expect"]["childApprovals"])

    def test_controls_and_zero_dispatch(self):
        for case in self.cases.values():
            with self.subTest(vector=case["id"]):
                calls = wires(case, type="aelix_control")
                expected = case["expect"].get("nativeCalls")
                if expected is not None:
                    self.assertEqual(len(calls), expected)
                if case["expect"].get("acpCalls") == 0:
                    self.assertFalse(any(f["to"] == "acp" for f in case["frames"]))
                writes = [w for w in calls if w["method"] in ("children/steer", "children/wrap_up", "children/stop")]
                for w in writes:
                    # The outer and inner ids are independent correlation domains.
                    linked = next(f for f in case["frames"] if f["wire"] is w)
                    exchange = linked.get("exchange")
                    preceding = case["frames"][:case["frames"].index(linked)]
                    q = next(f["wire"] for f in reversed(preceding) if f["to"] == "acp"
                             and f.get("exchange") == exchange and f["wire"].get("method", "").startswith(PREFIX))
                    payload = q["params"]["payload"]
                    self.assertEqual(q["method"].removeprefix(PREFIX).replace("wrap-up", "wrap_up"), w["method"])
                    self.assertEqual(w["params"], {"id": payload["childId"],
                                     **{k: payload[k] for k in ("text", "mode") if k in payload}})
                    if "liveParents" in case["given"]:
                        parent = next(p for p in case["given"]["liveParents"] if p["worker"] == linked["worker"])
                        self.assertEqual((q["params"]["sessionId"], q["params"]["bindingId"], payload["epoch"]),
                                         (parent["sessionId"], parent["bindingId"], parent["epoch"]))
                        self.assertIn(w["params"]["id"], parent["children"])
                        frames = [f for f in case["frames"] if f.get("exchange") == exchange]
                        post, = [f["wire"] for f in frames if f["wire"].get("http") == "POST"]
                        self.assertEqual(post["path"], f"/api/conversations/{parent['conversationId']}/acp-extensions")
                        self.assertEqual(post["body"]["bindingId"], parent["bindingId"])
                        response, = [f for f in frames if f["from"] == "native"]
                        self.assertEqual(response["worker"], linked["worker"])
                        self.assertEqual(response["wire"]["id"], w["id"])
                        reply, = [f["wire"] for f in frames if f["wire"].get("status") == 200]
                        self.assertEqual(reply["body"]["data"]["result"], response["wire"]["data"])
        self.assertEqual(wires(self.cases["other-parent"], jsonrpc="2.0")[-1]["error"],
                         wires(self.cases["unknown-child"], jsonrpc="2.0")[-1]["error"])

    def test_pages_events_and_recovery(self):
        pages = list(rpc_pairs(self.cases["immutable-list-pages"]))
        (_, first), (continuation, last) = pages
        self.assertEqual(continuation["params"]["payload"], {"epoch": first["result"]["epoch"],
                                                              "page": first["result"]["nextPage"]})
        self.assertIsNone(last["result"]["nextPage"])
        self.assertNotEqual(first["result"]["children"][0]["id"], last["result"]["children"][0]["id"])
        for case in self.cases.values():
            prev = {}
            for req, reply in rpc_pairs(case):
                r = reply.get("result", {})
                if req["method"] != PREFIX + "children/events" or "events" not in r:
                    continue
                p = req["params"]["payload"]
                with self.subTest(vector=case["id"]):
                    seqs = []
                    for e in r["events"]:
                        d = e["data"]
                        self.assertEqual((d["epoch"], d["id"]), (p["epoch"], p["childId"]))
                        seqs.append(d["seq"])
                    self.assertEqual(r["epoch"], p["epoch"])
                    self.assertEqual(seqs, sorted(set(seqs)))
                    if seqs:
                        self.assertEqual(seqs[0], max(r["lowSeq"], p.get("afterSeq", 0) + 1))
                        self.assertEqual(seqs, list(range(seqs[0], seqs[-1] + 1)))
                        self.assertLess(seqs[-1], r["nextSeq"])
                        self.assertEqual(r["hasMore"], seqs[-1] < r["nextSeq"] - 1)
                    if p["childId"] in prev:
                        self.assertEqual(p["afterSeq"], prev[p["childId"]])
                    if r["hasMore"] and seqs and not r["gap"]:
                        prev[p["childId"]] = seqs[-1]
                    else:
                        prev.pop(p["childId"], None)
        gap = self.cases["ring-gap"]
        results = [w["body"]["data"]["result"] for w in wires(gap, status=200)]
        self.assertTrue(results[0]["gap"])
        self.assertEqual(wires(gap, http="POST")[2]["body"]["payload"]["afterSeq"], results[1]["children"][0]["lowSeq"] - 1)
        recovered = self.cases["same-epoch-replay"]
        observed = [e["data"] for _, r in rpc_pairs(recovered) for e in r["result"].get("events", [])]
        keys = [[d["epoch"], d["id"], d["seq"]] for d in observed]
        self.assertEqual([list(k) for k in dict.fromkeys(map(tuple, keys))], recovered["expect"]["appendKeys"])
        self.assertGreater(len(keys), len(set(map(tuple, keys))))
        fallback = self.cases["new-worker-saved-history"]
        self.assertFalse(wires(fallback, method="children/events"))
        updates = wires(fallback, method="session/update")
        self.assertEqual(updates[-1]["params"]["update"]["_meta"][CHILD]["closedBy"], "adapter")
        self.assertNotEqual(updates[-1]["params"]["update"]["_meta"][CHILD]["epoch"],
                            wires(fallback, type="response")[0]["data"]["epoch"])

    def test_approval_ownership_and_outcomes(self):
        for name, value in (("allow-once", "yes"), ("allow-always", "yes_session"), ("reject-once", "no")):
            with self.subTest(option=name):
                c = self.cases[name]
                na, = wires(c, type="extension_ui_request")
                (ask, reply), = rpc_pairs(c)
                live, = wires(c, name="message.stream")
                rec = next(w["body"]["data"][0] for w in wires(c, status=200) if isinstance(w["body"].get("data"), list))
                p = ask["params"]
                self.assertEqual(rec["id"], live["data"]["msg_id"])
                self.assertEqual(rec["tool_call"], live["data"]["data"]["tool_call"])
                self.assertEqual(rec["call_id"], na["child"]["id"] + ":" + na["tool"]["callId"])
                self.assertEqual(rec["call_id"], p["toolCall"]["toolCallId"])
                self.assertEqual(rec["tool_call"]["_meta"], p["toolCall"]["_meta"])
                choices = {o["kind"]: o["id"] for o in na["choices"]}
                mapped = {o["optionId"]: choices[o["kind"]] for o in p["options"]}
                self.assertEqual(set(mapped), {o["value"] for o in rec["options"]})
                self.assertEqual(reply["result"]["outcome"], {"outcome": "selected", "optionId": name})
                self.assertEqual(mapped[name], value)
                self.assertEqual(wires(c, type="extension_ui_response"), [
                    {"type": "extension_ui_response", "id": na["id"], "value": value}])
                for w in wires(c, http="POST"):
                    self.assertEqual(w["body"], {"msg_id": rec["id"], "data": name})
                self.assertTrue(wires(c, status=400))
        revoked = self.cases["withdraw-only-original"]
        cancel, = wires(revoked, method="$/cancel_request")
        self.assertEqual(cancel["params"]["requestId"], wires(revoked, method="session/request_permission")[-1]["id"])
        self.assertTrue(wires(revoked, type="extension_ui_response")[0]["cancelled"])
        self.assertEqual([r["id"] for r in wires(revoked, status=200)[-1]["body"]["data"]], ["p-parent"])

    def test_notices_and_socket_delivery(self):
        case = self.cases["ack-coalesce-single-delivery"]
        seen = {}
        notifications = {w["method"]: w["params"] for w in wires(case, jsonrpc="2.0")}
        counts = Counter()
        for f in case["frames"]:
            w = f["wire"]
            if w.get("name") == "conversation.acpExtensionsSubscribed":
                seen[f["socket"]] = w["data"]["relaySeq"]
            elif w.get("name") == "conversation.acpExtension":
                d = w["data"]
                self.assertEqual(d["relaySeq"], seen[f["socket"]] + 1)
                seen[f["socket"]] = d["relaySeq"]
                counts[f["socket"]] += 1
                self.assertEqual(d["bindingId"], notifications[d["method"]]["bindingId"])
                self.assertEqual(d["payload"], notifications[d["method"]]["payload"])
        self.assertEqual(counts, Counter(case["expect"]["deliveries"]))
        for case in self.cases.values():
            with self.subTest(vector=case["id"]):
                for w in wires(case, method=PREFIX + "children/notice"):
                    p = w["params"]["payload"]
                    self.assertEqual(p, {"event": "queued", "data": {}, "requestId": p["requestId"]})
                    self.assertEqual(uuid.UUID(p["requestId"]).version, 7)
                for w in wires(case, method=PREFIX + "children/activity"):
                    p = w["params"]["payload"]
                    if "children" in p:
                        self.assertEqual(set(p), {"epoch", "children"})
                        self.assertTrue(all(set(r) == {"id", "seq", "state", "end"} for r in p["children"]))
                    else:
                        self.assertEqual(p, {"epoch": p["epoch"], "resync": True})
                if "nativeNoticeCalls" in case["expect"]:
                    self.assertEqual(len(wires(case, method="children/notices")), case["expect"]["nativeNoticeCalls"])
        extension = self.cases["opaque-advertised-notification"]
        msg, = wires(extension, jsonrpc="2.0")
        forwarded, = wires(extension, name="conversation.acpExtension")
        self.assertEqual(forwarded["data"]["payload"], msg["params"]["payload"])
        wake = self.cases["busy-then-idle-shared-wake"]
        drains = [(q["params"]["payload"]["requestId"], r["result"]) for q, r in rpc_pairs(wake)
                  if q["method"] == PREFIX + "children/notices"]
        self.assertEqual([key for key, _ in drains[:3]], [drains[0][0]] * 3)
        self.assertEqual(drains[0][1], {"accepted": False, "reason": "busy"})
        self.assertEqual(drains[1][1], drains[2][1])
        self.assertGreater(drains[1][1]["remaining"], 0)
        self.assertNotEqual(drains[2][0], drains[3][0])
        self.assertEqual(drains[3][1]["remaining"], 0)

    def check_native(self, case):
        """Exact v0.1.1 fields for the samples, including nested results and retained events."""
        pairs = {}
        order = (
            "commands/run commands/cancel resources/list resources/reload tools/set_active ui/enable "
            "mcp/configure mcp/status extensions/list sessions/branch settings/get settings/set "
            "permissions/get permissions/set permissions/evaluate auth/status auth/set_api_key auth/logout "
            "auth/login agents/list agents/show agents/use agents/run selections/list selections/set "
            "children/list children/events children/steer children/wrap_up children/stop children/notices "
            "children/resume transcript/list"
        ).split()
        event_fields = {
            "text": {"text"}, "approval": {"callId", "toolName", "step"}, "tool_start": {"callId", "name", "args"},
            "tool_end": {"callId", "status"}, "stuck": {"stuck"}, "wrap_up": {"requested"},
            "state": {"state", "profile", "sessionId", "jobId", "parentToolCallId", "background", "wrappingUp"},
        }

        def event(name, data):
            fields = {"seq", "epoch", "id"} | event_fields[name]
            if name == "state":
                self.assertEqual(data["background"], data["jobId"] is not None)
                if "end" in data:
                    fields.update(("end", "outcome", "reason", "note"))
                if data["seq"] == 1:  # Examples register fresh launches; direct resume is excluded.
                    self.assertEqual((data["state"], data["sessionId"]), ("starting", None))
            self.assertEqual(set(data), fields)
            self.assertGreater(data["seq"], 0)

        for f in case["frames"]:
            if "native" not in (f["from"], f["to"]):
                continue
            w = f["wire"]
            if w["type"] == "aelix_control":
                self.assertEqual(set(w), {"id", "type", "method", "params"})
                if w["method"] == "ui/enable":
                    # One effective call: v0.1.1 reads an omitted childApprovals as false and revokes the approver.
                    self.assertEqual(set(w["params"]), {"enabled", "childApprovals"})
                pairs[f["worker"], w["id"]] = (w, f.get("generation"))
            elif w["type"] == "aelix_child":
                self.assertEqual(set(w), {"type", "event", "data"})
                event(w["event"], w["data"])
            elif w["type"] == "aelix_notice":
                self.assertEqual(w, {"type": "aelix_notice", "event": "queued", "data": {}})
            elif w["type"] == "extension_ui_request":
                self.assertEqual(set(w), {"type", "id", "method", "title", "child", "tool", "choices"})
                self.assertEqual(set(w["child"]), {"id", "profile", "sessionId", "jobId", "parentToolCallId",
                                                   "background", "cwd", "epoch"})
                self.assertEqual(set(w["tool"]), {"callId", "name", "kind", "args"})
                self.assertEqual([o["kind"] for o in w["choices"]], ["allow_once", "allow_always", "reject_once"])
            elif w["type"] == "response":
                request, generation = pairs.pop((f["worker"], w["id"]))
                self.assertEqual(f.get("generation"), generation)
                self.assertEqual(set(w), {"type", "command", "id", "success", "data" if w["success"] else "error"})
                if not w["success"]:
                    self.assertIsInstance(w["error"], str)
                    continue
                method, data = request["method"], w["data"]
                if method == "capabilities":
                    # Required keys only: a conforming A3 tolerates additional released keys.
                    self.assertLessEqual(CAPABILITY_KEYS, set(data))
                    # Every sample is the Studio-managed launch, so native was started with --rpc-session-lock-errors.
                    lock_errors = data.get("sessionLockErrors")
                    self.assertTrue(type(lock_errors) is int and lock_errors == 1)  # session_lock.supported()
                    self.assertEqual(data["methods"], [m for m in order if m in data["methods"]])
                elif method == "ui/enable":
                    self.assertEqual(set(data), set(request["params"]))
                    self.assertTrue(all(type(v) is bool for v in data.values()))
                elif method == "children/stop":
                    self.assertEqual(set(data), {"state"})
                    self.assertIn(data["state"], CHILD_STATES)
                elif method in ("children/steer", "children/wrap_up"):
                    self.assertEqual(set(data), {"outcome", "verb", "phase", "ended", "reason"})
                    self.assertIn(data["outcome"], ("queued", "unknown", "not_sent"))
                    self.assertEqual(data["verb"], "wrap_up" if method.endswith("wrap_up")
                                     else request["params"].get("mode", "steer"))
                    if data["outcome"] in {"unknown", "not_sent"}:
                        self.assertTrue(isinstance(data["reason"], str) and data["reason"])
                elif method == "children/notices":
                    self.assertEqual(set(data), {"started", "placed", "placedInTurn", "reason", "remaining"})
                    self.assertGreaterEqual(data["placedInTurn"], data["placed"])
                    # "busy" is unreachable here on v0.1.1: the mutation gate answers a non-idle parent first.
                    self.assertIn(data["reason"], {None, "nothing", "held", "disposed", "refused"})
                    self.assertEqual(data["started"], data["reason"] is None)
                elif method == "children/list":
                    self.assertEqual(set(data), {"epoch", "children"})
                    for row in data["children"]:
                        self.assertEqual(set(row), NATIVE_ROW_FIELDS)
                elif method == "children/events":
                    self.assertEqual(set(data), {"epoch", "events", "nextSeq", "lowSeq", "gap"})
                    after = request["params"].get("afterSeq", 0)
                    expected = range(max(data["lowSeq"], after + 1), data["nextSeq"])
                    self.assertEqual([e["data"]["seq"] for e in data["events"]], list(expected))
                    self.assertEqual(data["gap"], after < data["lowSeq"] - 1)
                    for e in data["events"]:
                        self.assertEqual(set(e), {"event", "data"})
                        self.assertEqual((e["data"]["id"], e["data"]["epoch"]), (request["params"]["id"], data["epoch"]))
                        event(e["event"], e["data"])
                else:
                    self.fail(f"unvalidated native method {method}")

    def check_sockets(self, case):
        g = case["given"]
        scope = g["scope"]
        active = {(name, scope["conversationId"], scope["bindingId"]) for name in g.get("acknowledgedSockets", [])}
        subscriptions = set()
        ingress = {}
        seen = set()
        last_seq = {}
        delivered = Counter()
        # One relaySeq counter per binding: every ACK snapshots it, every subscriber sees a frame under one value.
        counter = {scope["bindingId"]: g["relaySeq"]} if "relaySeq" in g else {}
        relayed = {}
        manual = defaultdict(list)
        for f in case["frames"]:
            w = f["wire"]
            if f.get("transition") == "close-tab-1":
                active = {s for s in active if s[0] != "tab-1"}
            if w.get("jsonrpc") and w.get("method", "").startswith(PREFIX) and "id" not in w:
                p = w["params"]
                ingress[p["bindingId"]] = (w["method"], p["payload"])
                relayed[p["bindingId"]] = None
                if w["method"] == PREFIX + "children/activity":
                    payload = p["payload"]
                    if "children" in payload:
                        self.assertTrue(payload["children"])
                        for row in payload["children"]:
                            self.assertEqual(set(row), {"id", "seq", "state", "end"})
                            self.assertIs(type(row["seq"]), int)
                            self.assertGreater(row["seq"], 0)
                            self.assertIn(row["state"], CHILD_STATES)
                            self.assertIn(row["end"], CHILD_ENDS)
                            self.assertRegex(row["id"], r"^sub-(?:[ab]|[a-f0-9]{12})$")
                        self.assertRegex(payload["epoch"], r"^[a-f0-9]{32}$")
                continue
            if "name" not in w:
                continue
            data = w["data"]
            name = w["name"]
            socket = f["socket"]
            cid = data.get("conversationId", data.get("conversation_id"))
            if f.get("operation") == "load":
                # A #76 manual card and its removal go to the owner's authenticated connections, outside S3.
                card = data["msg_id"] if name == "message.stream" else data["id"]
                self.assertTrue(card.startswith("studio-manual-"))
                self.assertEqual((data["user_id"], cid), (g["owner"], scope["conversationId"]))
                self.assertFalse({"bindingId", "relaySeq"} & set(data))
                if name == "message.stream":
                    self.assertEqual((data["type"], data["turn_id"]), ("permission", ""))
                else:
                    self.assertEqual(set(data), {"user_id", "conversation_id", "id"})
                    self.assertEqual(name, "confirmation.remove")
                manual[name, card].append(socket)
                continue
            key = (socket, cid, data["bindingId"])
            if name == "conversation.subscribeAcpExtensions":
                subscriptions.add(key)
            elif name == "conversation.acpExtensionsSubscribed":
                self.assertIn(key, subscriptions)
                self.assertFalse(g.get("revoked", False))
                subscriptions.remove(key)
                self.assertIn(data["bindingId"], set(g.get("bindings", {})) | {scope["bindingId"]})
                self.assertEqual(cid, scope["conversationId"])
                active.add(key)
                last_seq[key] = data["relaySeq"]
                self.assertEqual(data["relaySeq"], counter.setdefault(key[2], data["relaySeq"]))
            elif name == "conversation.unsubscribeAcpExtensions":
                active.discard(key)
                subscriptions.discard(key)
            elif name == "conversation.acpExtensionError":
                active.discard(key)
                subscriptions.discard(key)
            else:
                self.assertFalse(g.get("revoked", False))
                self.assertIn(key, active)
                if name == "conversation.acpExtension":
                    seq = data["relaySeq"]
                    self.assertNotIn((key, seq), seen)
                    seen.add((key, seq))
                    if case["id"] != "relay-sequence-gap":
                        self.assertEqual((data["method"], data["payload"]), ingress[key[2]])
                        if key in last_seq:
                            self.assertEqual(seq, last_seq[key] + 1)
                        if relayed[key[2]] is None:  # The first copy takes the binding's next value.
                            if key[2] in counter:
                                self.assertEqual(seq, counter[key[2]] + 1)
                            relayed[key[2]] = counter[key[2]] = seq
                        self.assertEqual(seq, relayed[key[2]])
                    last_seq[key] = seq
                    delivered[socket] += 1
        if "deliveries" in case["expect"]:
            self.assertEqual(delivered, Counter(case["expect"]["deliveries"]))
        for (name, card), sockets in manual.items():
            self.assertEqual(sorted(sockets), sorted(g["ownerConnections"]))
        self.assertEqual({card for name, card in manual if name == "message.stream"},
                         {card for name, card in manual if name == "confirmation.remove"})

    def check_pages(self, case):
        snapshots = {}
        for request, reply in rpc_pairs(case):
            if request["method"] != PREFIX + "children/list":
                continue
            r = reply.get("result", {})
            if "children" not in r:
                continue
            p = request["params"]
            payload = p["payload"]
            if "page" in payload:
                token = payload["page"]
                remaining, side = snapshots.pop((p["bindingId"], payload["epoch"], token))
                self.assertEqual((r["epoch"], r["childApprovals"], r["notice"]), side)
            else:
                label = next(f["exchange"] for f in case["frames"] if f["wire"] is request)
                reads = [f["wire"]["data"] for f in case["frames"] if f.get("exchange") == label
                         and f["wire"].get("type") == "response"]
                if not reads:  # An already materialized list is allowed in the ACK-buffer race sample.
                    self.assertEqual(case["id"], "same-epoch-replay")
                    continue
                snapshot, = reads
                self.assertEqual(snapshot["epoch"], r["epoch"])
                remaining = [{k: row[k] for k in LIST_FIELDS} for row in snapshot["children"]]
                side = (r["epoch"], r["childApprovals"], r["notice"])
            self.assertEqual(r["children"], remaining[:len(r["children"])])
            remaining = remaining[len(r["children"]):]
            self.assertEqual(bool(remaining), r["nextPage"] is not None)
            if remaining:
                self.assertTrue(r["children"])
                snapshots[p["bindingId"], r["epoch"], r["nextPage"]] = remaining, side
        self.assertFalse(snapshots)

    def check_identity(self, case):
        """One (epoch, id, seq) is one frame, and a row or hint at seq S carries the identity published by S."""
        events = defaultdict(dict)
        rows = []

        def record(event):
            d = event["data"]
            prior = events[d["epoch"], d["id"]].setdefault(d["seq"], (event["event"], d))
            self.assertEqual(prior, (event["event"], d))

        for f in case["frames"]:
            w = f["wire"]
            if w.get("type") == "aelix_child":
                record(w)
            elif w.get("type") == "response" and w["success"] and isinstance(w["data"], dict):
                for e in w["data"].get("events", []):
                    record(e)
                if "children" in w["data"]:
                    rows += [(w["data"]["epoch"], row) for row in w["data"]["children"]]
            elif w.get("jsonrpc") and isinstance(w.get("result"), dict):
                for e in w["result"].get("events", []):
                    record(e)
                if "children" in w["result"] and "epoch" in w["result"]:
                    rows += [(w["result"]["epoch"], row) for row in w["result"]["children"]]
            elif w.get("method") == PREFIX + "children/activity":
                payload = w["params"]["payload"]
                rows += [(payload["epoch"], row) for row in payload.get("children", [])]
        for epoch, row in rows:
            seen = events[epoch, row["id"]]
            states = [seq for seq, (name, _) in seen.items() if name == "state" and seq <= row["seq"]]
            # Compare only when every frame between the last identity frame and the row's seq is observed.
            if not states or any(seq not in seen for seq in range(max(states), row["seq"] + 1)):
                continue
            last = seen[max(states)][1]
            for field in IDENTITY:
                if field in row:
                    self.assertEqual(row[field], last[field], (row["id"], row["seq"], field))
            if "end" in row:
                self.assertEqual(row["end"], last.get("end"))
            if "wrappingUp" in row:  # A wrap_up frame changes the mark without a state frame.
                marks = [seen[seq][1]["requested"] for seq in range(max(states) + 1, row["seq"] + 1)
                         if seen[seq][0] == "wrap_up"]
                self.assertEqual(row["wrappingUp"], (marks or [last["wrappingUp"]])[-1])

    def test_native_shapes_socket_lifetimes_and_snapshots(self):
        for case in self.cases.values():
            with self.subTest(vector=case["id"]):
                self.check_native(case)
                self.check_sockets(case)
                self.check_pages(case)
                self.check_identity(case)

    def test_registration_and_records_match_emission(self):
        regs = self.cases["register-two-children"]
        emitted = defaultdict(list)
        for w in wires(regs, type="aelix_child"):
            d = w["data"]
            emitted[d["id"]].append(d)
        for stages in emitted.values():
            self.assertEqual([d["seq"] for d in stages], [1, 2, 3])
            self.assertEqual([d["state"] for d in stages], ["starting", "starting", "running"])
            self.assertIsNone(stages[0]["sessionId"])
            self.assertTrue(stages[1]["sessionId"])
            self.assertEqual(stages[1]["sessionId"], stages[2]["sessionId"])
        open_tools = set()
        registered = defaultdict(list)
        for req, reply in rpc_pairs(self.cases["events-two-children"]):
            for e in reply["result"]["events"]:
                d = e["data"]
                if e["event"] == "state":
                    registered[d["id"]].append(d)
                if e["event"] in {"tool_start", "tool_end"}:
                    key = (d["epoch"], d["id"], d["callId"])
                    if e["event"] == "tool_start":
                        self.assertNotIn(key, open_tools)
                        open_tools.add(key)
                    else:
                        self.assertIn(key, open_tools)
                        open_tools.remove(key)
        self.assertFalse(open_tools)
        self.assertEqual(registered, emitted)
        late, = wires(self.cases["late-original-parent"], type="aelix_child")
        self.assertTrue(late["data"]["background"] and late["data"]["jobId"])
        wrapping = False
        for _, reply in rpc_pairs(self.cases["additional-event-kinds"]):
            for e in reply["result"]["events"]:
                if e["event"] == "wrap_up":
                    wrapping = e["data"]["requested"]
                elif e["event"] == "approval" and e["data"]["step"] == "asked":
                    self.assertFalse(wrapping)

    def test_review_mutations_are_rejected(self):
        revoked = deepcopy(self.cases["revoked-queued-frame"])
        other = self.cases["ack-coalesce-single-delivery"]
        leaked = deepcopy(next(f for f in other["frames"] if f["wire"].get("name") == "conversation.acpExtension"))
        leaked["socket"] = "new-tab"
        leaked["wire"]["data"]["bindingId"] = revoked["given"]["newBinding"]
        revoked["frames"].append(leaked)
        with self.assertRaises(AssertionError):
            self.check_sockets(revoked)

        pages = deepcopy(self.cases["immutable-list-pages"])
        list(rpc_pairs(pages))[-1][1]["result"]["epoch"] = "foreign"
        with self.assertRaises(AssertionError):
            self.check_pages(pages)

        control = deepcopy(self.cases["stop-selected-child"])
        wires(control, type="response")[0]["data"]["invented"] = True
        with self.assertRaises(AssertionError):
            self.check_native(control)

        hints = deepcopy(other)
        ws = wires(hints, method=PREFIX + "children/activity")[0]["params"]["payload"]
        ws["children"][0]["state"] = "/fixture/private"
        with self.assertRaises(AssertionError):
            self.check_sockets(hints)

    def check_manual_card(self, case):
        """The copied card is ACP's example card byte for byte; Host shows its title, description and choices."""
        ask = manual_ask(case)
        params = ask["params"]
        consent = MANUAL_VECTORS["profileCardConsent"]
        lines = MANUAL_VECTORS["profileCardDescription"]
        recorded = MANUAL_VECTORS["undisplayableLoad"]["data"]["recovery"]["original"]
        before, after = lines[1].removeprefix("Revision: ").split(" → ")
        self.assertEqual((lines[0], before, consent["scope"]["before"]),
                         (f"Profile: {json.dumps(recorded['name'])}", recorded["revision"], recorded["scope"]))
        candidate = {"name": recorded["name"], "scope": consent["scope"]["after"], "revision": after}
        names = {"allow-once": "Use this profile once", "reject-once": "Restore the original profile"}
        options = [{"optionId": c["optionId"], "name": names[c["optionId"]], "kind": c["kind"]}
                   for c in MANUAL_VECTORS["choices"]]
        meta = params["_meta"][MANUAL]
        self.assertRegex(meta["nonce"], r"^[0-9a-f]{64}$")
        self.assertRegex(params["toolCall"]["toolCallId"], r"^profile-change-[0-9a-f]{32}$")
        self.assertEqual(consent["permissionMode"]["before"], case["given"]["posture"])
        expected = {"jsonrpc": "2.0", "id": ask["id"], "method": "session/request_permission", "params": {
            "sessionId": params["sessionId"],
            "toolCall": {"toolCallId": params["toolCall"]["toolCallId"], "title": "Use the changed profile?",
                         "kind": "read", "status": "pending",
                         "rawInput": {"description": "\n".join(lines), "recorded": recorded,
                                      "candidate": candidate, "consent": consent}},
            "options": options,
            "_meta": {MANUAL: {"bindingId": case["given"]["scope"]["bindingId"], "operation": "load",
                               "purpose": "profile-reselection", "nonce": meta["nonce"]}}}}
        self.assertEqual(encode_frame(ask), encode_frame(expected))
        tool = params["toolCall"]
        shown = [f["wire"]["data"] for f in case["frames"]
                 if f.get("operation") == "load" and f["wire"]["name"] == "message.stream"]
        self.assertEqual(len(shown), len(case["given"]["ownerConnections"]))
        for data in shown:
            card = data["msg_id"]
            self.assertEqual(data["data"], {
                "id": card, "call_id": card, "title": tool["title"], "action": None,
                "description": tool["rawInput"]["description"], "command_type": tool["kind"],
                "options": [{"label": o["name"], "value": o["optionId"], "params": None} for o in params["options"]]})
        reply = next(f["wire"]["result"] for f in case["frames"] if f["wire"].get("id") == ask["id"]
                     and "result" in f["wire"])
        self.assertEqual(reply, {**MANUAL_VECTORS["reply"], "_meta": {MANUAL: {"nonce": meta["nonce"]}}})

    def test_manual_card_copies_the_merged_acp_card(self):
        composed = self.cases["composed-load-stop-and-reuse"]
        self.check_manual_card(composed)
        self.assertEqual(self.cases["h2-full"]["frames"][0]["wire"]["params"]["clientCapabilities"]["_meta"][MANUAL],
                         MANUAL_VECTORS["offer"])
        self.assertEqual(self.cases["h2-full"]["frames"][1]["wire"]["result"]["agentCapabilities"]["_meta"][MANUAL],
                         MANUAL_VECTORS["ack"])
        # The superseded card's differences, its params order and a Host copy that drifts from ACP all fail.
        old = deepcopy(composed)
        raw = manual_ask(old)["params"]["toolCall"]["rawInput"]
        raw["differences"] = [{"field": "revision", "before": raw["recorded"]["revision"],
                               "after": raw["candidate"]["revision"]}]
        moved = deepcopy(composed)
        ask = manual_ask(moved)
        ask["params"] = {"_meta": ask["params"]["_meta"], **{k: v for k, v in ask["params"].items() if k != "_meta"}}
        drift = deepcopy(composed)
        next(f for f in drift["frames"] if f.get("operation"))["wire"]["data"]["data"]["description"] += "\n"
        for mutated in (old, moved, drift):
            with self.assertRaises(AssertionError):
                self.check_manual_card(mutated)

    def test_delta_review_mutations_are_rejected(self):
        # A children/list row whose identity differs from the state frame at the same (epoch, id, seq).
        for field, value in (("jobId", None), ("background", False), ("sessionId", "child-sub-a"), ("state", "running")):
            with self.subTest(field=field):
                reload = deepcopy(self.cases["reload-reuses-child-before-dispatch"])
                wires(reload, type="response")[-1]["data"]["children"][0][field] = value
                with self.assertRaises(AssertionError):
                    self.check_identity(reload)
        # Two subscribers that see one relayed frame under different relaySeq values.
        split = deepcopy(self.cases["ack-coalesce-single-delivery"])
        tab2 = [f["wire"]["data"] for f in split["frames"] if f.get("socket") == "tab-2" and "relaySeq" in f["wire"]["data"]]
        for data, seq in zip(tab2, (1, 2, 3)):
            data["relaySeq"] = seq
        with self.assertRaises(AssertionError):
            self.check_sockets(split)
        # A boundary filled for compact JSON is 11 bytes over under ACP's encoder.
        compact = deepcopy(self.cases["frame-bytes-262144"])
        for w in wires(compact, jsonrpc="2.0") + wires(compact, name="conversation.acpExtension"):
            (w["params"] if "params" in w else w["data"])["payload"]["value"] = "별" * 87337 + "xx"
        with self.assertRaises(AssertionError):
            self.check_frame_bytes(compact)
        # Capability samples: the Studio-launch key is required, an unknown additional key is tolerated.
        caps = deepcopy(self.cases["h2-full"])
        sample = next(w["data"] for w in wires(caps, type="response") if "methods" in w["data"])
        sample["futureKey"] = True
        self.check_native(caps)
        del sample["sessionLockErrors"]
        with self.assertRaises(AssertionError):
            self.check_native(caps)
        # A selection-only ui/enable that omits childApprovals would revoke child approvals.
        enable = deepcopy(self.cases["h2-full"])
        del next(w for w in wires(enable, type="aelix_control") if w["method"] == "ui/enable")["params"]["childApprovals"]
        with self.assertRaises(AssertionError):
            self.check_native(enable)
        # v0.1.1 cannot answer children/notices with busy.
        busy = deepcopy(self.cases["native-wake-held"])
        wires(busy, type="response")[0]["data"]["reason"] = "busy"
        with self.assertRaises(AssertionError):
            self.check_native(busy)
        # The provisional manual card reaches every owner connection, without S3 binding fields.
        for mutate in ("one-socket", "binding"):
            with self.subTest(manual=mutate):
                composed = deepcopy(self.cases["composed-load-stop-and-reuse"])
                if mutate == "one-socket":
                    composed["frames"] = [f for f in composed["frames"]
                                          if not (f.get("operation") and f.get("socket") == "tab-2")]
                else:
                    next(f for f in composed["frames"] if f.get("operation"))["wire"]["data"]["bindingId"] = "b-21"
                with self.assertRaises(AssertionError):
                    self.check_sockets(composed)

    def test_permissions_across_hops(self):
        for case in self.cases.values():
            asks = {}
            pending = {}
            native = {}
            answered = set()
            retired = set()
            cancelled = set()
            for f in case["frames"]:
                w = f["wire"]
                with self.subTest(vector=case["id"], frame=w.get("id")):
                    if w.get("type") == "extension_ui_request":
                        native[w["child"]["id"] + ":" + w["tool"]["callId"]] = w
                    elif w.get("method") == "session/request_permission":
                        params = w["params"]
                        card = params["toolCall"]
                        if CHILD not in card.get("_meta", {}):
                            continue
                        n = native[card["toolCallId"]]
                        child = n["child"]
                        self.assertEqual(card["_meta"][CHILD], {k: child[k] for k in
                                         ("id", "epoch", "profile", "jobId", "background")})
                        self.assertEqual(card["_meta"]["parentToolCallId"], child["parentToolCallId"])
                        self.assertEqual(card["rawInput"], n["tool"]["args"])
                        self.assertEqual([o["kind"] for o in params["options"]], [o["kind"] for o in n["choices"]])
                        asks[w["id"]] = (n, params)
                    elif w.get("name") == "message.stream" and w["data"]["type"] == "acp_permission":
                        d = w["data"]
                        live = d["data"]
                        card = live["tool_call"]
                        child = card.get("_meta", {}).get(CHILD)
                        # A foreground child asks inside the running parent prompt; a background one asks idle.
                        running = case["given"].get("turn") == "active" and not (child or {}).get("background")
                        self.assertEqual(d["turn_id"], "turn-1" if running else "")
                        if child is None:
                            continue
                        rpc, (n, params) = next((i, v) for i, v in reversed(asks.items())
                                                if v[1]["toolCall"]["toolCallId"] == card["tool_call_id"])
                        self.assertEqual(live["session_id"], params["sessionId"])
                        self.assertEqual(card, projected_card(params["toolCall"]))
                        self.assertEqual(live["options"], [{"option_id": o["optionId"], "kind": o["kind"],
                                                            "name": o["name"]} for o in params["options"]])
                        self.assertNotIn(d["msg_id"], pending)
                        pending[d["msg_id"]] = (rpc, card, params["options"])
                    elif w.get("method") == "$/cancel_request":
                        cancelled.add(w["params"]["requestId"])
                    elif w.get("name") == "confirmation.remove":
                        retired.add(w["data"]["id"])
                    elif w.get("http") == "POST" and w.get("body", {}).get("msg_id") in retired:
                        replies = [h["wire"] for h in case["frames"] if h.get("exchange") == f["exchange"]
                                   and "status" in h["wire"]]
                        self.assertEqual([r["status"] for r in replies], [400])
                    elif "status" in w and isinstance(w["body"].get("data"), list):
                        for row in w["body"]["data"]:
                            if CHILD not in row.get("tool_call", {}).get("_meta", {}):
                                continue
                            if row["id"] not in pending:  # Asked while no socket had an ACK: GET presents it.
                                rpc, (_, params) = next((i, v) for i, v in reversed(asks.items())
                                                        if v[1]["toolCall"]["toolCallId"] == row["call_id"])
                                self.assertNotIn(rpc, [i for i, _, _ in pending.values()])
                                pending[row["id"]] = (rpc, projected_card(params["toolCall"]), params["options"])
                            rpc, card, options = pending[row["id"]]
                            self.assertNotIn(row["id"], retired)
                            self.assertEqual(row["bindingId"], f["generation"])
                            self.assertEqual((row["tool_call"], row["call_id"]), (card, card["tool_call_id"]))
                            self.assertEqual(row["options"], [{"label": o["name"], "value": o["optionId"],
                                                               "params": None} for o in options])
                    elif w.get("jsonrpc") and "result" in w and w["id"] in asks:
                        n, params = asks[w["id"]]
                        self.assertNotIn(w["id"], answered)
                        answered.add(w["id"])
                        outcome = w["result"]["outcome"]
                        if outcome["outcome"] == "selected":
                            p_id, = [p for p, (i, _, _) in pending.items() if i == w["id"]]
                            post = [v["wire"] for v in case["frames"][:case["frames"].index(f)]
                                    if v["wire"].get("http") == "POST" and
                                    v["wire"].get("body", {}).get("msg_id") == p_id][-1]
                            self.assertNotIn(p_id, retired)
                            self.assertNotIn(w["id"], cancelled)
                            self.assertEqual(post["body"]["data"], outcome["optionId"])
                            self.assertTrue(post["path"].endswith("/" + params["toolCall"]["toolCallId"].replace(":", "%3A") + "/confirm"))
                            kind, = [o["kind"] for o in params["options"] if o["optionId"] == outcome["optionId"]]
                            selection, = [o["id"] for o in n["choices"] if o["kind"] == kind]
                            self.assertEqual(wires(case, id=n["id"], type="extension_ui_response"),
                                             [{"type": "extension_ui_response", "id": n["id"], "value": selection}])
                        else:
                            self.assertEqual(wires(case, id=n["id"], type="extension_ui_response"),
                                             [{"type": "extension_ui_response", "id": n["id"], "cancelled": True}])
            self.assertEqual(set(asks), answered)

    def test_permissions_before_the_open_reply(self):
        for case in self.cases.values():
            frames = case["frames"]
            for start, f in enumerate(frames):
                w = f["wire"]
                if w.get("method") not in OPEN_METHODS or RELAY not in w["params"].get("_meta", {}):
                    continue
                end = next((i for i in range(start, len(frames)) if frames[i]["to"] == "host"
                            and frames[i]["wire"].get("id") == w["id"] and "method" not in frames[i]["wire"]),
                           len(frames))
                for i in range(start, end):
                    ask = frames[i]["wire"]
                    if ask.get("method") != "session/request_permission" or MANUAL in ask["params"].get("_meta", {}):
                        continue
                    with self.subTest(vector=case["id"], ask=ask["id"]):
                        # Only a nonconforming peer sends one; H2 cancels it at once and presents nothing.
                        self.assertTrue(case["given"]["peer"].startswith("nonconforming"))
                        reply, = [g["wire"] for g in frames[i:] if g["to"] == "acp" and g["wire"].get("id") == ask["id"]]
                        self.assertEqual(reply["result"], {"outcome": {"outcome": "cancelled"}})
                        self.assertFalse([g for g in frames if "socket" in g or "http" in g["wire"]])
        held = self.cases["child-question-before-echo"]
        order = {key: next(i for i, f in enumerate(held["frames"]) if match(f["wire"])) for key, match in (
            ("native", lambda w: w.get("type") == "extension_ui_request"),
            ("echo", lambda w: w.get("id") == 120 and "result" in w),
            ("ask", lambda w: w.get("method") == "session/request_permission"))}
        # A3 holds the native question until it has written the open reply.
        self.assertLess(order["native"], order["echo"])
        self.assertLess(order["echo"], order["ask"])
        self.assertFalse(wires(held, name="message.stream"))  # No ACK yet: the confirmations GET presents it.

    def test_native_wake_gate_and_busy_retry(self):
        for name, gate in (("native-wake-busy", "IDLE_ONLY"), ("native-wake-classic-running", "CLASSIC_RUNNING")):
            with self.subTest(vector=name):
                c = self.cases[name]
                self.assertEqual(c["given"]["nativeGate"], gate)
                refusal, = [w for w in wires(c, type="response") if not w["success"]]
                self.assertEqual(refusal["error"], NATIVE_GATE_ERRORS[gate])
                (wake, unknown), (_, listed), (lookup, status) = rpc_pairs(c)
                self.assertEqual(wake["params"]["payload"]["requestId"], c["expect"]["retiredWake"])
                self.assertEqual(unknown["error"]["code"], -33100)  # Untyped text after handoff proves no stage.
                self.assertIsNone(listed["result"]["notice"])
                self.assertEqual(lookup["params"]["payload"]["requestId"], c["expect"]["retiredWake"])
                self.assertEqual(status["result"], {"status": c["expect"]["lookup"]})
        frames = self.cases["busy-then-idle-shared-wake"]["frames"]
        at = {f["transition"]: i for i, f in enumerate(frames) if "transition" in f}
        notices = [(i, f["wire"]) for i, f in enumerate(frames) if f["to"] == "acp"
                   and f["wire"].get("method") == PREFIX + "children/notices"]
        (busy_at, busy), (retry_at, retry) = notices[:2]
        # A3's own turn lock answers busy; Studio keeps the key and retries it once the parent turn has ended.
        self.assertLess(at["parent-turn-active"], busy_at)
        self.assertLess(busy_at, at["parent-turn-ended"])
        self.assertLess(at["parent-turn-ended"], retry_at)
        self.assertEqual(busy["params"]["payload"], retry["params"]["payload"])
        self.assertFalse([f for f in frames[busy_at:retry_at] if f["wire"].get("method") == PREFIX + "children/notice"])

    def check_frame_bytes(self, case):
        """The relay limit counts the stdout line exactly as ACP writes it, without its LF."""
        raw, = wires(case, jsonrpc="2.0")
        line = encode_frame(raw)  # Host H1/H2 read the same bytes and compare line.len() after LinesCodec drops LF.
        self.assertEqual(line, (json.dumps(raw, ensure_ascii=False, allow_nan=False) + "\n").encode())
        size = len(line) - 1
        self.assertEqual(size, case["expect"]["lineBytes"])
        accepted = size <= MAX_RELAY_FRAME
        self.assertEqual(len(wires(case, name="conversation.acpExtension")), int(accepted))
        self.assertEqual(len(wires(case, name="conversation.acpExtensionError")), int(not accepted))
        return size

    def test_limits_admission_privacy_and_notice_attribution(self):
        self.assertEqual(MAX_RELAY_FRAME, 256 * 1024)
        self.assertEqual([self.check_frame_bytes(self.cases[f"frame-bytes-{n}"]) for n in (262143, 262144, 262145)],
                         [MAX_RELAY_FRAME - 1, MAX_RELAY_FRAME, MAX_RELAY_FRAME + 1])
        for name in ("logout-after-enqueue", "expired-browser", "wrong-websocket-host", "wrong-websocket-origin",
                     "helper-on-listener", "forged-desktop-launch", "missing-confirm-csrf"):
            frames = self.cases[name]["frames"]
            self.assertFalse(any(f["to"] in {"acp", "native"} or "socket" in f for f in frames))
        private = self.cases["owner-private-file-and-error"]
        g = private["given"]
        ask, = wires(private, method="session/request_permission")
        self.assertEqual(ask["params"]["toolCall"]["locations"], [{"path": g["pathSentinel"]}])
        self.assertEqual(g["pathSentinel"], g["childCwd"] + "/" + ask["params"]["toolCall"]["rawInput"]["path"])
        for f in private["frames"]:
            w = f["wire"]
            if "socket" in f:
                self.assertEqual(f["socket"], g["authorizedSocket"])
            if "error" in w or "status" in w and w["status"] >= 400:
                if f["from"] != "native":
                    for token in (g["secretSentinel"], g["pathSentinel"]):
                        self.assertNotIn(token, json.dumps(w))
        for name in ("busy-then-idle-shared-wake", "notice-outlives-http"):
            c = self.cases[name]
            claim_ids = {q["id"] for q, _ in rpc_pairs(c) if q["method"] == PREFIX + "children/notices"}
            output = wires(c, method="session/update")
            origin_ids = {w["params"]["_meta"]["aelix/noticeTurn"]["requestId"] for w in output}
            self.assertEqual(len(origin_ids), 1)
            self.assertLessEqual(origin_ids, claim_ids)
            live = [w["data"] for w in wires(c, name="message.stream")]
            self.assertEqual(len(live), len(output))
            self.assertEqual(len({d["turn_id"] for d in live}), 1)
            self.assertTrue(live[0]["turn_id"])
            saved = next(w["body"]["data"]["items"] for w in wires(c, status=200)
                         if isinstance(w["body"].get("data"), dict) and "items" in w["body"]["data"])
            self.assertEqual({r["id"] for r in saved}, {d["msg_id"] for d in live})
            self.assertEqual(len(saved), len({r["id"] for r in saved}))
            self.assertTrue(all(r["position"] == "left" and r["conversation_id"] == c["given"]["scope"]["conversationId"]
                                for r in saved))
        c = self.cases["busy-then-idle-shared-wake"]
        frames = c["frames"]
        owner = next(i for i, f in enumerate(frames) if f["wire"].get("id") == "n53" and f["to"] == "native")
        joined = next(i for i, f in enumerate(frames) if f["wire"].get("method") == PREFIX + "children/notices"
                      and f["wire"]["id"] == 54)
        completed = next(i for i, f in enumerate(frames) if f["wire"].get("id") == "n53" and f["from"] == "native")
        self.assertLess(owner, joined)
        self.assertLess(joined, completed)
        self.assertTrue(any(f["wire"].get("type") == "aelix_notice" for f in frames[owner:completed]))

    def test_fence_receipts_and_history(self):
        for name in ("write-fence-unproven", "write-fence-stop-only"):
            c = self.cases[name]
            denied = {w["body"]["method"] for w in wires(c, http="POST") if w["body"]["method"] != PREFIX + "children/list"}
            allowed = {PREFIX + m for m in c["given"]["fencedMethods"]}
            self.assertEqual(denied | allowed, {PREFIX + "children/" + m for m in ("steer", "wrap-up", "stop")})
            self.assertFalse(denied & allowed)
            self.assertEqual(len(wires(c, status=403)), len(denied))
            self.assertEqual([w["method"] for w in wires(c, type="aelix_control") if w["method"].startswith("children/")],
                             ["children/list"])
        reload = self.cases["reload-reuses-child-before-dispatch"]
        (request, reply), _ = rpc_pairs(reload)
        old = request["params"]["payload"]
        event, = wires(reload, type="aelix_child")
        self.assertEqual(event["data"]["id"], old["childId"])
        self.assertNotEqual(event["data"]["epoch"], old["epoch"])
        self.assertEqual(reply["result"], {"accepted": False, "reason": "session-changing"})
        self.assertEqual([w["method"] for w in wires(reload, type="aelix_control")], ["children/list"])

        roll = self.cases["same-binding-epoch-receipts"]
        original, uncertain, _, completed, unknown, duplicate, conflict, retired, unrelated = rpc_pairs(roll)
        self.assertEqual(original[0]["params"], duplicate[0]["params"])
        self.assertEqual(original[1]["result"], duplicate[1]["result"])
        self.assertEqual(completed[1]["result"], {"status": "completed", "result": original[1]["result"]})
        self.assertEqual(uncertain[1]["error"]["code"], -33100)
        self.assertEqual(unknown[1]["result"], {"status": "unknown"})
        self.assertEqual(conflict[1]["error"]["code"], -32602)
        self.assertEqual(retired[1]["result"]["reason"], "stale-wake")
        self.assertEqual(unrelated[1]["result"]["result"], roll["given"]["unrelatedReceipt"]["result"])
        frames = roll["frames"]
        i = next(i for i, f in enumerate(frames) if f.get("transition") == "same-worker-epoch-changed")
        self.assertEqual([f["wire"]["method"] for f in frames[i:] if f["to"] == "native"], ["children/list"])

        case = self.cases["new-worker-saved-history"]
        first = next(r["result"] for q, r in rpc_pairs(case) if q["method"] == PREFIX + "children/list")
        self.assertEqual([first["epoch"], first["children"][0]["id"]], case["expect"]["currentChild"])
        late = case["frames"][-1]
        self.assertFalse(late["apply"])
        self.assertNotEqual(late["generation"], late["receivedOn"])
        for c in self.cases.values():
            for w in wires(c, status=200):
                data = w["body"].get("data")
                if not isinstance(data, dict) or "items" not in data:
                    continue
                for side, idx in (("oldest_cursor", 0), ("newest_cursor", -1)):
                    version, token = data[side].split(".")
                    self.assertEqual(version, "v1")
                    key = json.loads(urlsafe_b64decode(token + "=" * (-len(token) % 4)))
                    self.assertEqual(key, {k: data["items"][idx][k] for k in ("created_at", "id")})
