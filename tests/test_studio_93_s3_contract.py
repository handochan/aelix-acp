"""Validate the shared S3 examples. These tests consume data, never launch a peer."""
from collections import Counter
from pathlib import Path
import json
import unittest
import uuid


FIXTURE = Path(__file__).with_name("fixtures") / "studio-93-s3-v1.json"
PREFIX = "_aelix/session/"
RELAY = "aelix/sessionRelay"
CHILD = "aelix/child"
HOPS = {("studio", "host"), ("host", "acp"), ("acp", "native")}
REQUESTS = {PREFIX + "children/" + name for name in
            ("list", "events", "steer", "wrap-up", "stop", "notices")}
NOTIFICATIONS = {PREFIX + "children/activity", PREFIX + "children/notice"}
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
            if "$fixture" in value:
                if set(value) != {"$fixture"}:
                    raise ValueError("unexpected fields next to $fixture")
                name, pointer = value["$fixture"].split("#/", 1)
                target = cases[name]
                for piece in pointer.split("/"):
                    key = piece.replace("~1", "/").replace("~0", "~")
                    target = target[int(key) if isinstance(target, list) else key]
                return target
            return {key: expand(item) for key, item in value.items()}
        return value

    for case in json.loads(FIXTURE.read_bytes(), object_pairs_hook=unique_pairs):
        if case["id"] in cases:
            raise ValueError(f"duplicate vector {case['id']}")
        cases[case["id"]] = expand(case)
    return cases


def wires(case, **fields):
    return [f["wire"] for f in case["frames"] if all(f["wire"].get(k) == v for k, v in fields.items())]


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
            self.assertLessEqual(required, {key for key, c in self.cases.items() if c["area"] == area})
        for key, case in self.cases.items():
            with self.subTest(vector=key):
                self.assertIn(case["area"], AREAS)
                self.assertTrue(case["frames"] and case["given"] and case["expect"])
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
                            self.assertNotIn(w["id"], native_pending)
                            native_pending[w["id"]] = w
                        if w["type"] == "response":
                            self.assertEqual(hop, ("native", "acp"))
                            self.assertEqual(native_pending.pop(w["id"])["type"], w["command"])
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
                posts = [w["body"] for w in wires(case, http="POST") if w["path"].endswith("/acp-extensions")]
                replies = [f["wire"]["body"] for f in case["frames"] if "status" in f["wire"]]
                for request, reply in rpc_pairs(case):
                    m = request["method"]
                    if not m.startswith(PREFIX):
                        continue
                    p = request["params"]
                    if posts:
                        self.assertIn({"method": m, "payload": p["payload"], "bindingId": p["bindingId"]}, posts)
                    if not replies:
                        continue
                    if "result" in reply:
                        self.assertIn({"success": True, "data": {"result": reply["result"]}}, replies)
                    elif reply["error"]["code"] == -33100:
                        self.assertTrue(any(r.get("code") == "EXT_OUTCOME_UNKNOWN" and
                                            r["details"] == {"retryable": False} for r in replies))
                    else:
                        self.assertTrue(any(r.get("code") == "EXT_AGENT_ERROR" and
                                            r["details"] == {"rpcCode": reply["error"]["code"]} for r in replies))

    def test_effective_registry(self):
        for case in self.cases.values():
            if not wires(case, method="initialize"):
                continue
            with self.subTest(vector=case["id"]):
                pairs = dict((q["method"], r["result"]) for q, r in rpc_pairs(case)
                             if q["method"] in {"initialize", "session/new"})
                ad = pairs["initialize"]["agentCapabilities"]["_meta"].get(RELAY, {})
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
                        self.assertGreaterEqual(seqs[0], max(r["lowSeq"], p.get("afterSeq", 0) + 1))
                        self.assertEqual(seqs, list(range(seqs[0], seqs[-1] + 1)))
                        self.assertLess(seqs[-1], r["nextSeq"])
                        self.assertEqual(r["hasMore"], seqs[-1] < r["nextSeq"] - 1)
                    if p["childId"] in prev:
                        self.assertEqual(p["afterSeq"], prev[p["childId"]])
                    if r["hasMore"]:
                        prev[p["childId"]] = seqs[-1]
        gap = self.cases["ring-gap"]
        results = [w["body"]["data"]["result"] for w in wires(gap, status=200)]
        self.assertTrue(results[0]["gap"])
        self.assertEqual(wires(gap, http="POST")[-1]["body"]["payload"]["afterSeq"], results[1]["children"][0]["lowSeq"] - 1)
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
