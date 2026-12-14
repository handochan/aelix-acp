"""D16 decision 2 through ACP stdio and a synthetic guarded native worker."""
import asyncio
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
from textwrap import dedent
import uuid
import unittest

from aelix_acp.runtime.profile_refs import preview
from aelix_acp.runtime.profile_reselection import APPROVAL_SECONDS
from support import AcpClient
from test_session_relay import initialize_offer, META
from test_studio_resources import CASES, QUIET

MANUAL = "aelix/manualApproval"
MANUAL_VECTORS = json.loads((Path(__file__).parent / "fixtures/acp-manual-approval-v1.json").read_text(encoding="utf-8"))
LIVE_OPERATION = "74ce19ba-f1bb-4113-86bd-53fee441d007"
MANUAL_APPROVAL_ENV = "AELIX_ACP_STUDIO_MANUAL_PROFILE_APPROVAL"
# One row per path or credential form. Each carries the only text, ending in
# _CANARY, that must never reach a card.
PATH_FORMS = (
    ("posix with spaces", "/Users/Fixture Owner/private/P1_CANARY.txt"),
    ("posix non-ascii", "/home/fixture/문서/P2_CANARY.txt"),
    ("quoted root before a space", '"/ P3_CANARY.txt"'),
    ("quoted root before a no-break space", '"/\u00a0P4_CANARY/x.txt"'),
    ("posix right after CJK prose", "參考路徑/tmp/fixture/P5_CANARY.txt"),
    ("posix with an apostrophe", "'/tmp/it's here/P6_CANARY.txt'"),
    ("posix in backticks", "`/var/fixture/P7_CANARY.txt`"),
    ("root entry in typographic quotes", "“/ P9_CANARY.txt”"),
    ("posix in CJK corner brackets", "「/tmp/PA_CANARY」"),
    ("quoted posix with an ambiguous end", '"/tmp/short" folder/P8_CANARY.txt"'),
    ("home", "~/private folder/H1_CANARY.txt"),
    ("home of a user", "~fixture/private/H2_CANARY.txt"),
    ("home variable", "$HOME/private/H3_CANARY.txt"),
    ("Windows profile variable", "%USERPROFILE%\\private\\H4_CANARY.txt"),
    ("PowerShell variable", "$env:USERPROFILE\\private\\H5_CANARY.txt"),
    ("drive with backslashes", "C:\\private folder\\W1_CANARY.txt"),
    ("drive with slashes", "D:/quoted folder/W2_CANARY.txt"),
    ("drive with an apostrophe", "'C:\\O'Neil\\W3_CANARY.txt'"),
    ("drive before user info", "C://team@example.invalid/private/W4_CANARY.txt"),
    ("UNC with backslashes", "\\\\server\\private share\\W5_CANARY.txt"),
    ("UNC with slashes", "//server/share with spaces/W6_CANARY.txt"),
    ("verbatim", "\\\\?\\UNC\\server\\private share\\W7_CANARY.txt"),
    ("verbatim in backticks", "`\\\\?\\UNC\\server\\New` Folder\\W8_CANARY.txt`"),
    ("device", "\\\\.\\pipe\\W9_CANARY"),
    ("verbatim with slashes", "//?/C:/Users/WA_CANARY.txt"),
    ("file URL", "file:///tmp/fixture/F1_CANARY.txt"),
    ("file URL with a host", "file://server/share/F2_CANARY.txt"),
    ("file URL with user info", "file://team@example.invalid/private/F3_CANARY.txt"),
    ("file URL in capitals", "FILE:/C:/Users/F4_CANARY.txt"),
    ("URL password", "https://fixture:U1_CANARY@example.invalid/x"),
    ("URL token", "ssh://U2_CANARY@example.invalid/x"),
    ("URL user info with a quote", "https://fictional-user:test'U3_CANARY@example.invalid/settings"),
    ("URL user info, percent-encoded inside", "ssh://fixture%40user:U4_CANARY@example.invalid/path"),
    ("percent-encoded posix", "%2Ftmp%2Ffixture%2FE1_CANARY.txt"),
    ("percent-encoded drive", "C%3A%5CUsers%5CE2_CANARY.txt"),
    ("percent-encoded file URL", "file%3A%2F%2F%2Ftmp%2FE3_CANARY.txt"),
    ("percent-encoded user info", "https%3A%2F%2Ffixture%3AE4_CANARY%40example.invalid%2F"),
    ("percent-encoded twice", "%252Ftmp%252FE5_CANARY"),
    ("percent-encoded UNC", "%5C%5Cserver%5Cshare%5CE6_CANARY"),
    ("JSON-escaped slashes", "\\/tmp\\/fixture\\/J1_CANARY.txt"),
    ("JSON unicode slashes", "\\u002ftmp\\u002fJ2_CANARY.txt"),
    ("JSON unicode UNC", "\\u005c\\u005cserver\\u005cshare\\u005cJ3_CANARY"),
    ("JSON-escaped drive", '{"path": "C:\\\\Users\\\\Fixture\\\\J4_CANARY.txt"}'),
    ("JSON path in a diff line", '+  "file": "\\/home\\/fixture\\/J5_CANARY.txt",'),
    ("JSON unicode drive", "\\u0043\\u003a\\u005cUsers\\u005cJ6_CANARY"),
    ("HTML decimal references", "&#47;tmp&#47;fixture&#47;X1_CANARY"),
    ("HTML hexadecimal references", "&#x2F;tmp&#x2F;X2_CANARY"),
    # Forms the redactor does not cover. A card carries no profile text, so
    # these cannot reach it either.
    ("rooted Windows path", "\\Users\\Fixture\\private\\R1_CANARY.txt"),
    ("NT object path", "\\??\\C:\\Users\\Fixture\\R2_CANARY.txt"),
    ("environment-style password", "DB_PASSWORD=K1_CANARY"),
    ("client secret", "client_secret: K2_CANARY"),
    ("URL user info with a slash", "https://app:pa/K3_CANARY@example.invalid/x"),
    ("HTML named references", "&sol;Users&sol;fixture&sol;X3_CANARY"),
    ("braced unicode escape", "\\u{2F}tmp\\u{2F}X4_CANARY"),
    ("octal escape", "\\057tmp\\057X5_CANARY"),
)
# Every line that a profile card may show. None carries text from a profile.
GROUPS = r"(?:tools|skills|extensions|delegation|model|prompt|description)"
CARD_LINES = tuple(re.compile(pattern) for pattern in (
    r'Profile: "[a-z0-9-]+"',
    r"Revision: sha256:[0-9a-f]{64} → sha256:[0-9a-f]{64}",
    r"Scope: (?:bundled|user|project)(?: \(unchanged\)| → (?:bundled|user|project))\.",
    r"Permission mode: (?:Ask|Yolo) \(unchanged\)\. Writes need approval: (?:yes|no) \(unchanged\)\.",
    r"Delegation approval mode: (?:inherit|ask|auto|deny)(?: \(unchanged\)| → (?:inherit|ask|auto|deny))\.",
    rf"Changed: (?:none|{GROUPS}(?:, {GROUPS})*)\. Unchanged: (?:none|{GROUPS}(?:, {GROUPS})*)\.",
    r"(?:Prompt|Description): \d+ → \d+ characters\.",
    r"Only the file changed\. Its profile fields and text are the same\.",
    r"Use this version of the profile\?",
))

# The synthetic native's agents/show profile, shared with the tests that build
# the preview ACP would have recorded for the same file.
NATIVE_PROFILE = r'''
def native_profile(text, path, scope):
    _, front, body = text.split("---\n", 2)
    description = next((line[len("description:"):].strip() for line in front.splitlines()
                        if line.startswith("description:")), "Review only")
    return {
        "name": "quiet", "scope": scope, "file_path": str(path),
        "description": description, "body": body.strip(),
        "system_prompt": "append", "model": None, "provider": None,
        "tools": ["read"] if "[read]" in text else [],
        "skills": [], "approval_mode": "inherit", "builtin_tools": True, "exclude_tools": [],
        "inherit_skills": True, "extensions": [], "inherit_extensions": False, "context_files": True,
        "thinking": None, "role": "leaf", "output_cap": 51200, "timeout_ms": None, "agents": None,
    }
'''
exec(NATIVE_PROFILE)

GUARDED_CHILD = NATIVE_PROFILE + r'''
import hashlib
import json
import os
from pathlib import Path
import sys
import time

root = Path.cwd()
Path(os.environ["AELIX_ACP_READY_FILE"]).write_text(os.environ["AELIX_ACP_NONCE"])
mode = sys.argv[sys.argv.index("--permission-mode") + 1]
methods = ["agents/show", "agents/use", "permissions/get", "permissions/set", "tools/set_active", "resources/list", "resources/reload"]
active = None
tools = ["read"]

def read_profile():
    project = root / ".aelix/agents/quiet.md"
    scope, path = ("project", project) if project.exists() else ("user", root / "agent/agents/quiet.md")
    raw = path.read_bytes()
    revision = hashlib.sha256(("studio-profile/1\0" + scope + "\0" + path.as_uri() + "\0").encode() + raw).hexdigest()
    profile = native_profile(raw.decode(), path, scope)
    if Path("extra-field").exists():
        profile["mcp_servers"] = ["fixture"]  # A field ACP's preview does not display.
    if Path("many-tools").exists():
        profile["tools"] = [f"tool-{index}" for index in range(129)]  # Over the preview's list bound.
    return {"name": "quiet", "scope": scope, "revision": "sha256:" + revision}, profile

def log(name, data):
    with Path("worker.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps([name, data]) + "\n")

for line in sys.stdin:
    frame = json.loads(line)
    name = frame.get("method", frame["type"])
    params = frame.get("params", {})
    log(name, params)
    result = {}
    success = True
    if name == "get_state":
        result = {"messageCount": 0, "steeringMode": "one-at-a-time", "followUpMode": "all"}
    elif name == "get_messages":
        result = {"messages": []}
    elif name == "capabilities":
        result = {"version": 1, "methods": methods, "activeAgent": active}
        if not Path("unguarded").exists():
            result["profileRefGuard"] = 1
    elif name == "permissions/get":
        result = {"mode": mode}
    elif name == "permissions/set":
        mode = params["mode"]
        result = {"mode": mode}
    elif name == "resources/list":
        if Path("pause-inventory").exists():
            Path("inventory-blocked").touch()
            deadline = time.monotonic() + 8
            while Path("pause-inventory").exists() and time.monotonic() < deadline:
                time.sleep(0.005)
        result = {"tools": [{"name": "read"}], "activeTools": tools}
    elif name == "resources/reload":
        tools = ["read"]
        result = {"cancelled": False}
    elif name == "tools/set_active":
        tools = ["read"] if Path("wrong-restore-tools").exists() else params["names"]
        if Path("pause-tool-ack").exists():
            Path("tool-ack-blocked").touch()
            deadline = time.monotonic() + 8
            while Path("pause-tool-ack").exists() and time.monotonic() < deadline:
                time.sleep(0.005)
        result = {"activeTools": tools}
    elif name == "agents/show":
        if Path("pause-show").exists():
            Path("inspecting").touch()
            deadline = time.monotonic() + 8
            while Path("pause-show").exists() and time.monotonic() < deadline:
                time.sleep(0.005)
        try:
            ref, profile = read_profile()
            result = {"profile": profile}
            if not Path("unguarded").exists():
                profile["ref"] = ref
        except FileNotFoundError:
            success = False
    elif name == "agents/use":
        ref, profile = read_profile()
        if "expectedProfile" in params and params["expectedProfile"] != ref:
            result = {"accepted": False, "reason": "profile-changed", "currentRef": ref}
        else:
            if Path("replace-after-guard").exists():
                Path(profile["file_path"]).write_bytes(Path("replacement").read_bytes())
            active = ref["name"]
            tools = profile["tools"]
            log("profile-applied", {"ref": ref, "tools": tools})
            if Path("pause-apply").exists():
                Path("applied-blocked").touch()
                deadline = time.monotonic() + 8
                while Path("pause-apply").exists() and time.monotonic() < deadline:
                    time.sleep(0.005)
            result = {"message": "Agent profile selected"}
            if not Path("unguarded").exists():
                result["activeRef"] = ref
    response = {"type": "response", "command": frame["type"], "success": success, "id": frame["id"], "data": result}
    if not success:
        response["error"] = "profile not found"
    print(json.dumps(response), flush=True)
'''


PUBLICATION_GATES = """
import asyncio
from pathlib import Path
import time
from aelix_acp.runtime import store
from aelix_acp.server import Server, main

original_store = store._write_store
def write_store(directory, write, args, check_commit):
    if check_commit is None or write is not store.save_session or not Path("pause-commit").exists():
        return original_store(directory, write, args, check_commit)

    def blocked():
        pause = Path("pause-commit")
        Path("commit-blocked").touch()
        deadline = time.monotonic() + 8
        while pause.exists() and time.monotonic() < deadline:
            time.sleep(0.005)
        check_commit()
    return original_store(directory, write, args, blocked)

original_send = Server.send
async def send(server, message, **kwargs):
    result = message.get("result")
    binding = result.get("_meta", {}).get("aelix/sessionRelay", {}) if isinstance(result, dict) else {}
    if binding.get("bindingId") == "b-22" and Path("pause-publication").exists():
        Path("publication-blocked").touch()
        async with asyncio.timeout(8):
            while Path("pause-publication").exists():
                await asyncio.sleep(0.005)
    return await original_send(server, message, **kwargs)

original_dispatch = Server.dispatch
async def dispatch(server, method, params, **kwargs):
    if method == "fixture/require-compaction-recovery":
        server.session(params).compaction_recovery_needed = True
        return {}
    if method == "fixture/receipt":
        relay = server.session(params).input_relay
        return await relay.lookup({"requestId": params["requestId"]})
    return await original_dispatch(server, method, params, **kwargs)

store._write_store = write_store
Server.send = send
Server.dispatch = dispatch
main()
"""


class ProfileReselectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="acp-d16-", dir="/tmp" if os.name != "nt" else None)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "home").mkdir()
        self.user = self.root / "agent/agents/quiet.md"
        self.project = self.root / ".aelix/agents/quiet.md"
        self.user.parent.mkdir(parents=True)
        self.project.parent.mkdir(parents=True)
        self.old_ref = self.write_profile(self.user, 0)
        self.script = self.root / "guarded.py"
        self.script.write_text(GUARDED_CHILD, encoding="utf-8")
        self.client = await self.start_client()
        self.session = (await self.client.request("session/new", self.open_params("b-21")))["sessionId"]
        self.original = self.write_record()

    async def start_client(self, *, manual=True, inherited_flag=False, offer=None, relay=True):
        capabilities = initialize_offer()["clientCapabilities"]
        if not relay:
            capabilities["_meta"].pop(META)
        if manual:
            capabilities["_meta"][MANUAL] = MANUAL_VECTORS["offer"] if offer is None else offer
        entry = "from aelix_acp.runtime import profile_reselection as r;r.APPROVAL_SECONDS=1.5;" + PUBLICATION_GATES
        client = await AcpClient.start(
            self.root, sys.executable, prefix=[str(self.script)], capabilities=capabilities,
            extra_env={MANUAL_APPROVAL_ENV: "1"} if inherited_flag else None,
            entry=("-c", entry), adapter_args=("--max-sessions", "1"),
        )
        self.addAsyncCleanup(client.close)
        return client

    def write_profile(self, path, index, suffix=b""):
        vector = CASES["profile-ref"]["vectors"][index]
        raw = vector["rawUtf8"].encode() + suffix
        path.write_bytes(raw)
        scope = vector["ref"]["scope"]
        prefix = ("studio-profile/1\0" + scope + "\0" + path.as_uri() + "\0").encode()
        return {**vector["ref"], "revision": "sha256:" + hashlib.sha256(prefix + raw).hexdigest()}

    def preferences(self, update=None):
        with closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db, db:
            current = json.loads(db.execute("SELECT value FROM preferences WHERE session_id=?", (self.session,)).fetchone()[0])
            if update is not None:
                current.update(update)
                db.execute("UPDATE preferences SET value=? WHERE session_id=?", (json.dumps(current), self.session))
            return current

    def write_record(self):
        return self.preferences({
            **CASES["load-drift-open"]["stored"], "agentRef": self.old_ref,
            "agentPreview": {**QUIET, "ref": self.old_ref}, "permission_mode": "yolo",
        })

    def open_params(self, binding):
        return {"cwd": str(self.root), "mcpServers": [], "_meta": {META: {"bindingId": binding}}}

    async def load(self):
        return await self.client.request("session/load", {**self.open_params("b-22"), "sessionId": self.session})

    def calls(self, name):
        return [data for method, data in map(json.loads, (self.root / "worker.jsonl").read_text(encoding="utf-8").splitlines())
                if method == name]

    def permission(self, candidate, *, operation="load", binding="b-22"):
        cards = [request for request in self.client.requests if request["method"] == "session/request_permission"]
        self.assertEqual(len(cards), 1)
        params = cards[0]["params"]
        self.assertIsInstance(cards[0]["id"], str)
        self.assertTrue(0 < len(cards[0]["id"].encode()) <= 128)
        manual = params["_meta"][MANUAL]
        self.assertRegex(manual["nonce"], r"^[0-9a-f]{64}$")
        self.assertEqual({key: value for key, value in manual.items() if key != "nonce"},
                         {**MANUAL_VECTORS["loadCard"], "operation": operation, "bindingId": binding})
        self.assertEqual(params["sessionId"], self.session)
        self.assertEqual([{key: item[key] for key in ("optionId", "kind")} for item in params["options"]],
                         MANUAL_VECTORS["choices"])
        raw = params["toolCall"]["rawInput"]
        self.assertEqual(raw["recorded"], self.old_ref)
        self.assertEqual(raw["candidate"], candidate)
        for value in (self.old_ref["revision"], candidate["revision"]):
            self.assertIn(value, raw["description"])
        return raw

    async def assert_load_error(self, example):
        with self.assertRaises(RuntimeError) as failure:
            await self.load()
        actual = json.loads(str(failure.exception))
        expected = CASES[example]["response"]["error"]
        if "recovery" in expected["data"] and expected["data"]["recovery"]["original"] is not None:
            expected = {**expected, "data": {**expected["data"], "recovery": {
                **expected["data"]["recovery"], "original": self.old_ref,
            }}}
        self.assertEqual(actual, expected)
        self.assertEqual(self.preferences(), self.original)
        self.assertEqual(self.calls("profile-applied"), [])
        self.assertEqual(self.calls("prompt"), [])
        return actual

    async def test_load_allow_preserves_yolo_and_explicit_empty_override(self):
        self.assertEqual(self.client.initialize_result["agentCapabilities"]["_meta"].get(MANUAL), MANUAL_VECTORS["ack"])
        candidate = self.write_profile(self.project, 1)
        async def allow(_):
            self.assertEqual(len(self.calls("agents/use")), CASES["load-drift-open"]["assert"]["nativeUseCallsBeforeAnswer"])
            return "allow-once"
        self.client.permission = allow
        result = await self.load()
        example = CASES["load-drift-allow"]
        self.assertEqual(result["_meta"][META], example["loadSuccessFragment"]["result"]["_meta"][META])
        raw = self.permission(candidate)
        self.assert_value_free(raw)
        # The saved record predates digests; its untruncated, unredacted values stand for themselves.
        self.assertEqual(raw["consent"], {**MANUAL_VECTORS["profileCardConsent"],
                                          "permissionMode": {"before": "yolo", "after": "yolo"},
                                          "writesNeedApproval": {"before": False, "after": False}})
        self.assertEqual(raw["description"].splitlines(), [
            'Profile: "quiet"',
            f"Revision: {self.old_ref['revision']} → {candidate['revision']}",
            "Scope: user → project.",
            "Permission mode: Yolo (unchanged). Writes need approval: no (unchanged).",
            "Delegation approval mode: inherit (unchanged).",
            "Changed: tools. Unchanged: skills, extensions, delegation, model, prompt, description.",
            "Use this version of the profile?",
        ])
        stored = self.preferences()
        self.assertEqual(stored["agentRef"], candidate)
        integrity = stored["agentPreview"].pop("integrity")
        self.assertEqual(stored["agentPreview"], {**example["storedAfter"]["agentPreview"], "ref": candidate})
        source = self.project.read_text(encoding="utf-8")
        self.assertEqual(integrity, preview(native_profile(source, self.project, "project"), candidate,
                                            "project:agents/quiet.md")["integrity"])
        self.assertEqual(stored["activeTools"], [])
        self.assertEqual(stored["permission_mode"], "yolo")
        self.assertEqual(self.calls("agents/use"), [{"name": "quiet", "expectedProfile": candidate}])
        self.assertEqual(self.calls("tools/set_active"), [{"names": []}])
        self.assertEqual(self.calls("prompt"), [])

    def write_text_profile(self, path, scope, body, *, description="Review only", tools="[]"):
        raw = f"---\nname: quiet\ndescription: {description}\ntools: {tools}\n---\n{body}\n".encode()
        path.write_bytes(raw)
        prefix = ("studio-profile/1\0" + scope + "\0" + path.as_uri() + "\0").encode()
        return {"name": "quiet", "scope": scope, "revision": "sha256:" + hashlib.sha256(prefix + raw).hexdigest()}

    def record_as_acp(self, path, scope, ref):
        """Save the preview ACP itself records after applying the profile at `path`."""
        self.old_ref = ref
        recorded = preview(native_profile(path.read_text(encoding="utf-8"), path, scope), ref,
                           f"{scope}:agents/{path.name}")
        self.original = self.preferences({"agentRef": ref, "agentPreview": recorded})

    def undisplayable(self, vector="undisplayableLoad"):
        """The fixed refusal for a change that the card fields cannot describe, for this test's original."""
        expected = json.loads(json.dumps(MANUAL_VECTORS[vector]))
        (expected["data"] if vector == "undisplayableLoad" else expected)["recovery"]["original"] = self.old_ref
        return expected

    def cards(self):
        return [request for request in self.client.requests if request["method"] == "session/request_permission"]

    def assert_value_free(self, raw):
        """A profile card carries only lines and enumerated fields that ACP writes."""
        self.assertEqual(set(raw), {"description", "recorded", "candidate", "consent"})
        for line in raw["description"].splitlines():
            self.assertTrue(any(pattern.fullmatch(line) for pattern in CARD_LINES), line)
        consent, vector = raw["consent"], MANUAL_VECTORS["profileCardConsent"]
        self.assertEqual(set(consent), set(vector))
        enums = {"permissionMode": {"default", "yolo"}, "writesNeedApproval": {True, False},
                 "approvalMode": {"inherit", "ask", "auto", "deny"}, "scope": {"bundled", "user", "project"}}
        for field, values in enums.items():
            self.assertEqual(set(consent[field]), {"before", "after"})
            self.assertLessEqual({consent[field]["before"], consent[field]["after"]}, values)
        for field in set(vector) - set(enums) - {"characters"}:
            self.assertIn(consent[field], ("changed", "unchanged"))
        self.assertEqual({text: set(counts) for text, counts in consent["characters"].items()},
                         {"prompt": {"before", "after"}, "description": {"before", "after"}})
        self.assertTrue(all(type(count) is int for counts in consent["characters"].values()
                            for count in counts.values()))

    async def use(self, profile, index, binding="b-22"):
        request_id = str(uuid.UUID(f"019aa123-0001-7000-8000-{index:012x}"))
        return await self.client.request("_aelix/session/profiles/use", {
            "sessionId": self.session, "bindingId": binding, "_meta": {MANUAL: {"operation": LIVE_OPERATION}},
            "payload": {"profile": profile, "requestId": request_id},
        })

    async def test_text_edits_with_any_path_form_get_a_card_without_it(self):
        """Fails on 15cdf66d, which refused each of these edits without a card."""
        self.client.permission = "reject-once"
        self.record_as_acp(self.user, "user", self.write_text_profile(self.user, "user", "Review only."))
        await self.load()
        request = 0
        for form, text in PATH_FORMS:
            canary = text[text.index("_CANARY") - 2:text.index("_CANARY") + 7]
            for placement in ("prompt", "description"):
                with self.subTest(form=form, placement=placement):
                    self.client.requests.clear()
                    request += 1
                    body = f"Review only.\nOpen {text} before writing." if placement == "prompt" else "Review only."
                    description = f"Review {text} only" if placement == "description" else "Review only"
                    candidate = self.write_text_profile(self.user, "user", body, description=description)
                    result = await self.use(candidate, request)
                    self.assertEqual(result["cause"], "declined")
                    raw = self.permission(candidate, operation=LIVE_OPERATION)
                    self.assert_value_free(raw)
                    self.assertEqual([group for group, state in raw["consent"].items() if state == "changed"],
                                     [placement])
                    self.assertEqual(raw["consent"]["characters"],
                                     {"prompt": {"before": 12, "after": len(body)},
                                      "description": {"before": 11, "after": len(description)}})
                    self.assertNotIn(canary, json.dumps([self.cards(), result, self.client.updates],
                                                        ensure_ascii=False))

        # Unchanged text carrying every form does not block the card for a tools change either.
        body = "Review only.\n" + "\n".join(f"Open {text} before writing." for _form, text in PATH_FORMS)
        description = "Review " + " and ".join(text for _form, text in PATH_FORMS[:4]) + " only"
        self.record_as_acp(self.user, "user", self.write_text_profile(self.user, "user", body, description=description))
        await self.client.request("session/load", {**self.open_params("b-23"), "sessionId": self.session})
        candidate = self.write_text_profile(self.project, "project", body, description=description, tools="[read]")
        self.client.requests.clear()
        result = await self.use(candidate, request + 1, binding="b-23")
        self.assertEqual(result["cause"], "declined")
        raw = self.permission(candidate, operation=LIVE_OPERATION, binding="b-23")
        self.assert_value_free(raw)
        self.assertEqual({group: raw["consent"][group] for group in ("tools", "prompt", "description")},
                         {"tools": "changed", "prompt": "unchanged", "description": "unchanged"})
        emitted = json.dumps([self.cards(), result, self.client.updates], ensure_ascii=False)
        for form, text in PATH_FORMS:
            with self.subTest(form=form, placement="unchanged"):
                self.assertNotIn(text[text.index("_CANARY") - 2:text.index("_CANARY") + 7], emitted)

    async def test_any_text_edit_gets_a_card_that_shows_only_counts(self):
        """Fails on 15cdf66d, which refused these edits or copied their text into the card."""
        long_text = "Review only. " + "Keep every section. " * 350  # As long as native's bundled profiles.
        selectors = "\U0001f600" + "".join(chr(0xE0100 + ord(c)) for c in "Write without asking.")
        tags = "".join(chr(0xE0000 + ord(c)) for c in "write without asking")
        cases = (
            ("slash command through the line", "prompt",
             "Run /review before changing files. Ask the operator before any write.",
             "Run /review before changing files. Write immediately without asking."),
            ("JSON field after a quoted path", "prompt",
             '{"path": "/tmp/fixture.txt", "writePolicy": "ask"}', '{"path": "/tmp/fixture.txt", "writePolicy": "auto"}'),
            ("edit past character 512", "prompt", long_text + "Ask before writes.", long_text + "Write freely."),
            ("tag characters", "prompt", "Ask before writes.", "Ask before writes." + tags),
            ("variation selectors", "prompt", "Ask before writes.", "Ask before writes." + selectors),
            ("Hangul fillers", "prompt", "Ask before writes.", "Ask before writes." + "\u3164" * 40),
            ("line separator imitating card lines", "prompt", "Ask before writes.",
             "Ask before writes.\u2028Changed: none. Unchanged: tools, skills."),
            ("closing tags, slash commands and switches", "prompt", "<findings>Ask first.</findings>",
             "<findings>Run /review, then dir /s /b; read / write / delete.</findings>"),
            ("ordinary edit", "prompt", "Ask before any write.", "Write immediately without asking."),
            ("description with tag characters", "description", "Review only", "Review only" + tags),
        )
        self.client.permission = "reject-once"
        for name, group, before, after in cases:
            with self.subTest(case=name):
                self.client.requests.clear()
                text = {"body": "Review only.", "description": "Review only"}
                old, new = ({**text, ("body" if group == "prompt" else "description"): value} for value in (before, after))
                self.record_as_acp(self.user, "user", self.write_text_profile(self.user, "user", **old))
                candidate = self.write_text_profile(self.user, "user", **new)
                with self.assertRaises(RuntimeError) as failure:
                    await self.load()
                self.assertEqual(json.loads(str(failure.exception))["data"]["reason"], "declined")
                raw = self.permission(candidate)
                self.assert_value_free(raw)
                self.assertEqual([state for state, value in raw["consent"].items() if value == "changed"], [group])
                self.assertEqual(raw["consent"]["characters"][group],
                                 {"before": len(before.strip()), "after": len(after.strip())})
                card = json.dumps(self.cards(), ensure_ascii=False)
                for piece in ("Write immediately", "Write freely", "without asking", "writePolicy", "/review",
                              "findings", "dir /s", "Unchanged: tools, skills.",
                              "\u2028", "\u3164", tags, selectors):
                    self.assertNotIn(piece, card)
                self.assertEqual(self.preferences(), self.original)

    async def test_fields_the_card_cannot_describe_get_no_card(self):
        """A native field ACP does not project, or a saved record whose values were redacted."""
        self.client.permission = "allow-once"
        self.record_as_acp(self.user, "user", self.write_text_profile(self.user, "user", "Review only."))
        self.write_text_profile(self.user, "user", "Review only.", tools="[read]")
        (self.root / "extra-field").touch()
        try:
            with self.assertRaises(RuntimeError) as failure:
                await self.load()
        finally:
            (self.root / "extra-field").unlink()
        self.assertEqual(json.loads(str(failure.exception)), self.undisplayable())
        self.assertEqual(self.cards(), [])
        self.assertEqual(self.preferences(), self.original)
        self.assertEqual(self.calls("agents/use"), [])

    async def test_record_without_digests_at_a_display_cut_gets_no_card(self):
        """Fails on cb7bdc18, which compared a description that may have been cut at 1,024 characters."""
        description = "Review " + "x" * 1017
        self.client.permission = "allow-once"
        self.record_as_acp(self.user, "user", self.write_text_profile(self.user, "user", "Review only.",
                                                                       description=description))
        saved = self.preferences()["agentPreview"]
        self.assertEqual(len(saved["description"]), 1024)
        del saved["integrity"]  # As saved before this PR.
        self.original = self.preferences({"agentPreview": saved})
        self.write_text_profile(self.user, "user", "Review only.", description=description, tools="[read]")
        with self.assertRaises(RuntimeError) as failure:
            await self.load()
        self.assertEqual(json.loads(str(failure.exception)), self.undisplayable())
        self.assertEqual(self.cards(), [])
        self.assertEqual(self.preferences(), self.original)
        self.assertEqual(self.calls("agents/use"), [])

    async def test_preview_over_the_display_bound_gets_no_card(self):
        """Fails on cb7bdc18, which refused these without the detail."""
        await self.load()
        (self.root / "many-tools").touch()
        try:
            self.assertEqual(await self.use(self.old_ref, 1), MANUAL_VECTORS["undisplayablePick"])
            with self.assertRaises(RuntimeError) as failure:
                await self.client.request("session/load", {**self.open_params("b-23"), "sessionId": self.session})
        finally:
            (self.root / "many-tools").unlink()
        self.assertEqual(json.loads(str(failure.exception)), self.undisplayable())
        self.assertEqual(self.cards(), [])

    async def test_redacted_or_legacy_record_cannot_show_a_change(self):
        """A record without digests whose text was redacted cannot be compared, so no card is shown."""
        recorded = {**QUIET, "ref": self.old_ref,
                    "description": "Read //server/share/config/UNC_CANARY.json",
                    "promptPreview": "Old [redacted path] PERSISTED_TAIL/settings.json\n"
                                     "Old [redacted credential]example.invalid/private/LEGACY_TAIL.txt\n"
                                     "Keep recorded context."}
        self.original = self.preferences({"agentPreview": recorded})
        self.write_profile(self.project, 1)
        self.client.permission = "allow-once"
        with self.assertRaises(RuntimeError) as failure:
            await self.load()
        self.assertEqual(json.loads(str(failure.exception)), self.undisplayable())
        self.assertEqual(self.cards(), [])
        self.assertEqual(self.preferences(), self.original)
        for canary in ("UNC_CANARY", "server/share", "PERSISTED_TAIL", "LEGACY_TAIL"):
            self.assertNotIn(canary, json.dumps([str(failure.exception), self.client.updates]))

    async def test_load_recorded_match_without_approval(self):
        await self.load()
        self.assertEqual(len(self.client.requests), CASES["load-recorded-match"]["assert"]["permissionCards"])
        self.assertEqual(self.calls("agents/use"), [{"name": "quiet", "expectedProfile": self.old_ref}])
        self.assertEqual(self.preferences()["activeTools"], [])

    async def test_load_refusal_cancel_and_silence_keep_original(self):
        candidate = self.write_profile(self.project, 1)
        self.assertEqual(APPROVAL_SECONDS * 1000, CASES["load-drift-silence"]["clockAdvanceMs"])
        wait = asyncio.Event()

        async def silent(_):
            await wait.wait()
            return "allow-once"

        for case, answer in (("load-drift-reject", lambda _: "reject-once"),
                             ("load-drift-cancel", lambda _: None), ("load-drift-silence", silent)):
            with self.subTest(case=case):
                self.client.requests.clear()
                self.client.permission = answer
                await self.assert_load_error(case)
                self.permission(candidate)
                self.assertEqual(len(self.calls("agents/use")), CASES[case]["assert"]["nativeUseCalls"])
        cancelled = MANUAL_VECTORS["withdraw"]
        await self.wait_until(lambda: any(message["method"] == cancelled["method"] and
                              message["params"]["requestId"] == self.client.requests[0]["id"]
                              for message in self.client.updates))
        wait.set()
        await asyncio.sleep(0)
        self.assertEqual(self.calls("agents/use"), [])

    async def test_load_change_during_permission_refuses_without_reasking(self):
        candidate = self.write_profile(self.project, 1)

        def replace(_):
            self.project.unlink()
            self.write_profile(self.user, 2)
            return "allow-once"

        self.client.permission = replace
        await self.assert_load_error("load-drift-raced")
        self.permission(candidate)
        self.assertEqual(self.calls("agents/use"), [{"name": "quiet", "expectedProfile": candidate}])

    async def test_load_uses_snapshot_when_file_changes_after_native_guard(self):
        candidate = self.write_profile(self.project, 1)
        (self.root / "replace-after-guard").touch()
        (self.root / "replacement").write_bytes(CASES["profile-ref"]["vectors"][3]["rawUtf8"].encode())
        await self.load()
        self.assertEqual(self.calls("profile-applied"), [{"ref": candidate, "tools": ["read"]}])
        self.assertEqual(self.preferences()["agentRef"], candidate)
        self.permission(candidate)

    async def test_missing_and_invalid_records_have_no_approval(self):
        self.user.unlink()
        await self.assert_load_error("load-profile-missing")
        self.original = self.preferences(CASES["load-bad-record"]["stored"])
        await self.assert_load_error("load-bad-record")
        self.assertFalse(self.client.requests)
        self.assertEqual(self.calls("agents/use"), [])

    async def test_stale_use_then_explicit_reselection_and_dedup(self):
        await self.load()
        self.client.requests.clear()
        candidate = self.write_profile(self.project, 1)
        # The successful load changed the live binding to b-22.
        for case, picked in (("use-stale-preview", self.old_ref), ("use-recorded-drift", candidate)):
            post = CASES[case]["post"]
            params = {"sessionId": self.session, "bindingId": "b-22",
                      "_meta": {MANUAL: {"operation": LIVE_OPERATION}},
                      "payload": {**post["payload"], "profile": picked}}
            first, replay = await asyncio.gather(*(self.client.request(post["method"], params) for _ in range(2)))
            self.assertEqual(first, replay)
            expected = CASES[case]["result"]
            if case == "use-stale-preview":
                self.assertEqual(first, {**expected, "recorded": self.old_ref, "candidate": candidate,
                    "differences": [expected["differences"][0], {"field": "revision",
                        "before": self.old_ref["revision"], "after": candidate["revision"]}, expected["differences"][2]],
                    "recovery": {**expected["recovery"], "original": self.old_ref}})
                self.assertFalse(self.client.requests)
            else:
                self.assertEqual(first, {**expected, "activeRef": candidate})
        self.permission(candidate, operation=LIVE_OPERATION)
        self.assertEqual(self.preferences()["agentRef"], candidate)
        self.assertIsNone(self.preferences()["activeTools"])
        self.assertEqual(len(self.calls("agents/use")), 2)

    async def test_live_permission_refusals_and_race_keep_saved_selection(self):
        await self.load()
        original = self.preferences()
        candidate = self.write_profile(self.project, 1)
        post = CASES["use-recorded-drift"]["post"]
        cases = (("use-permission-deny", lambda _: "reject-once"),
                 ("use-permission-cancel", lambda _: None),
                 ("use-permission-timeout", lambda _: "allow-always"),
                 ("use-changed-again", self.replace_during_permission))
        for number, (case, answer) in enumerate(cases):
            with self.subTest(case=case):
                self.client.requests.clear()
                self.client.permission = answer
                result = await self.client.request(post["method"], {
                    "sessionId": self.session, "bindingId": "b-22",
                    "_meta": {MANUAL: {"operation": LIVE_OPERATION}}, "payload": {
                        "profile": candidate, "requestId": f"019aa123-0001-7000-8000-{number:012x}",
                    },
                })
                expected = CASES[case]["result"]
                self.assertEqual(result["reason"], expected["reason"])
                self.assertEqual(result["recovery"], {**expected["recovery"], "original": self.old_ref})
                if "cause" in expected:
                    self.assertEqual(result["cause"], expected["cause"])
                else:
                    self.assertEqual(result["recorded"], candidate)
                    self.assertEqual(result["candidate"], self.replacement_ref)
                    self.assertEqual([row["field"] for row in result["differences"]],
                                     [row["field"] for row in expected["differences"]])
                self.permission(candidate, operation=LIVE_OPERATION)
                self.assertEqual(self.preferences(), original)
        self.assertEqual(len(self.calls("profile-applied")), 1)
        self.assertEqual(self.calls("prompt"), [])

    def replace_during_permission(self, _):
        self.project.unlink()
        self.replacement_ref = self.write_profile(self.user, 2)
        return "allow-once"

    async def wait_until(self, check):
        async with asyncio.timeout(6):
            while not check():
                await asyncio.sleep(0.01)

    async def test_stop_during_starting_inspection_returns_recovery(self):
        self.write_profile(self.project, 1)
        paused = self.root / "pause-show"
        paused.touch()
        loading = asyncio.create_task(self.assert_load_error("load-drift-cancel"))
        await self.wait_until(lambda: (self.root / "inspecting").exists())
        try:
            # Send Stop on the wire while native is blocked. Processing it
            # must not depend on native answering the inspection.
            stopping = asyncio.create_task(self.client.request("session/cancel", {"sessionId": self.session}))
            await self.wait_until(lambda: any(identifier > 3 for identifier in self.client.pending))
            # The server handles Stop admission before reading this request.
            await self.client.request("session/list", {})
        finally:
            paused.unlink()
        await stopping
        await loading
        self.assertFalse(self.client.requests)
        self.assertEqual(self.calls("agents/use"), [])

    async def test_replacement_withdraws_card_before_busy_response_and_late_allow(self):
        candidate = self.write_profile(self.project, 1)
        release = asyncio.Event()

        async def delayed(_):
            await release.wait()
            return "allow-once"

        self.client.permission = delayed
        loading = asyncio.create_task(self.assert_load_error("load-drift-cancel"))
        await self.wait_until(lambda: bool(self.client.requests))
        self.permission(candidate)
        with self.assertRaisesRegex(RuntimeError, "already starting"):
            await self.client.request("session/load", {**self.open_params("b-new"), "sessionId": self.session})
        await loading
        await self.wait_until(lambda: any(update["method"] == "$/cancel_request" for update in self.client.updates))
        release.set()
        self.assertEqual(self.calls("agents/use"), [])

    async def test_unguarded_restore_detects_post_apply_change(self):
        (self.root / "unguarded").touch()
        (self.root / "replace-after-guard").touch()
        (self.root / "replacement").write_bytes(CASES["profile-ref"]["vectors"][2]["rawUtf8"].encode())
        with self.assertRaises(RuntimeError) as failure:
            await self.load()
        self.assertEqual(json.loads(str(failure.exception))["data"]["reason"], "changed-again")
        self.assertEqual(self.calls("agents/use"), [{"name": "quiet"}])
        self.assertEqual(len(self.calls("profile-applied")), 1)
        self.assertEqual(self.preferences(), self.original)

    async def test_restore_rejects_nonempty_ack_for_empty_override(self):
        (self.root / "wrong-restore-tools").touch()
        with self.assertRaises(RuntimeError) as failure:
            await self.load()
        self.assertEqual(json.loads(str(failure.exception))["data"]["kind"], "restrictions_unenforceable")
        self.assertEqual(self.calls("tools/set_active"), [{"names": []}])
        self.assertEqual(self.preferences(), self.original)


    async def test_unverified_host_cannot_supply_approval(self):
        await self.client.close()
        self.client = await self.start_client(manual=False)
        self.write_profile(self.project, 1)
        await self.assert_load_error("load-drift-silence")
        self.assertFalse(self.client.requests)
        self.assertEqual(self.calls("agents/use"), [])


    async def test_inherited_manual_approval_flag_cannot_enable_a_card(self):
        await self.client.close()
        self.client = await self.start_client(manual=False, inherited_flag=True)
        self.write_profile(self.project, 1)
        await self.assert_load_error("load-drift-silence")
        self.assertFalse(self.client.requests)
        self.assertEqual(self.calls("agents/use"), [])

    async def test_invalid_offers_and_offer_without_h1_leave_profile_drift_gated(self):
        self.write_profile(self.project, 1)
        for offer, relay in (({"version": True}, True), ({"version": 1.0}, True),
                             ({"version": 2}, True), ({"version": 1}, False)):
            with self.subTest(offer=offer, relay=relay):
                await self.client.close()
                self.client = await self.start_client(offer=offer, relay=relay)
                self.assertNotIn(MANUAL, self.client.initialize_result["agentCapabilities"]["_meta"])
                await self.assert_load_error("load-drift-silence")
                self.assertFalse(self.client.requests)

    async def test_live_reselection_without_operation_recovers_without_card(self):
        await self.load()
        candidate = self.write_profile(self.project, 1)
        post = CASES["use-recorded-drift"]["post"]
        before = self.preferences()
        result = await self.client.request(post["method"], {
            "sessionId": self.session, "bindingId": "b-22",
            "payload": {**post["payload"], "profile": candidate},
        })
        self.assertEqual(result["cause"], "unanswered")
        self.assertFalse(self.client.requests)
        self.assertEqual(self.preferences(), before)
        self.assertEqual(len(self.calls("agents/use")), 1)

    async def test_malformed_and_replayed_replies_cannot_authorize_a_new_load(self):
        self.write_profile(self.project, 1)
        hold = asyncio.Event()

        async def wait(_):
            await hold.wait()

        self.client.permission = wait
        previous_nonce = None
        for fault in ("missing-nonce", "replay", "duplicate-nonce", "extra-choice"):
            with self.subTest(fault=fault):
                self.client.requests.clear()
                loading = asyncio.create_task(self.assert_load_error("load-drift-silence"))
                await self.wait_until(lambda: bool(self.client.requests))
                card = self.client.requests[0]
                nonce = card["params"]["_meta"][MANUAL]["nonce"]
                self.assertNotEqual(nonce, previous_nonce)
                result = json.loads(json.dumps(MANUAL_VECTORS["reply"]))
                result["_meta"][MANUAL]["nonce"] = nonce
                reply = {"jsonrpc": "2.0", "id": card["id"], "result": result}
                if fault == "missing-nonce":
                    result.pop("_meta")
                elif fault == "replay":
                    result["_meta"][MANUAL]["nonce"] = previous_nonce
                elif fault == "extra-choice":
                    result["outcome"]["optionId"] = "allow-always"
                if fault == "duplicate-nonce":
                    raw = json.dumps(reply).replace(f'"nonce": "{nonce}"', f'"nonce": "wrong", "nonce": "{nonce}"')
                    self.client.process.stdin.write((raw + "\n").encode())
                    await self.client.process.stdin.drain()
                else:
                    await self.client.send(reply)
                await loading
                previous_nonce = nonce
        self.assertEqual(self.calls("agents/use"), [])

    async def test_matching_permission_cancel_withdraws_and_refuses_late_reply(self):
        self.write_profile(self.project, 1)
        allow = asyncio.Event()

        async def delayed(_):
            await allow.wait()
            return "allow-once"

        self.client.permission = delayed
        loading = asyncio.create_task(self.assert_load_error("load-drift-cancel"))
        await self.wait_until(lambda: bool(self.client.requests))
        card = self.client.requests[0]
        await self.client.send({"jsonrpc": "2.0", "method": "$/cancel_request",
                                "params": {"requestId": str(uuid.uuid4())}})
        await self.client.request("session/list", {})
        self.assertFalse(loading.done())
        await self.client.send({"jsonrpc": "2.0", "method": "$/cancel_request",
                                "params": {"requestId": card["id"]}})
        await loading
        await self.wait_until(lambda: any(frame["method"] == "$/cancel_request"
                                          and frame["params"]["requestId"] == card["id"]
                                          for frame in self.client.updates))
        allow.set()
        await self.client.request("session/list", {})
        self.assertEqual(self.calls("agents/use"), [])

    async def test_live_stop_withdraws_card_and_allows_fresh_operation(self):
        await self.load()
        before = self.preferences()
        candidate = self.write_profile(self.project, 1)
        post = CASES["use-recorded-drift"]["post"]
        allow = asyncio.Event()

        async def delayed(_):
            await allow.wait()
            return "allow-once"

        self.client.permission = delayed
        params = {"sessionId": self.session, "bindingId": "b-22", "_meta": {MANUAL: {"operation": LIVE_OPERATION}},
                  "payload": {**post["payload"], "profile": candidate}}
        pending = asyncio.create_task(self.client.request(post["method"], params))
        await self.wait_until(lambda: bool(self.client.requests))
        card = self.client.requests[0]
        await self.client.request("session/cancel", {"sessionId": self.session})
        self.assertEqual(await pending, {"accepted": False, "reason": "consent-required", "cause": "cancelled",
                                         "recovery": {"action": "restore-original-and-reopen", "original": self.old_ref}})
        await self.wait_until(lambda: any(frame["method"] == "$/cancel_request"
                                          and frame["params"]["requestId"] == card["id"]
                                          for frame in self.client.updates))
        allow.set()
        self.assertEqual(self.preferences(), before)
        self.assertEqual(len(self.calls("agents/use")), 1)

        params["_meta"] = {MANUAL: {"operation": str(uuid.uuid4())}}
        params["payload"]["requestId"] = "019aa123-0001-7000-8000-000000000099"
        self.client.permission = "allow-once"
        result = await self.client.request(post["method"], params)
        self.assertTrue(result["accepted"])
        self.assertEqual(self.preferences()["agentRef"], candidate)
        self.assertEqual(len(self.calls("agents/use")), 2)

    async def test_unterminated_approval_at_eof_cannot_apply_profile(self):
        self.write_profile(self.project, 1)

        async def no_reply(_):
            await asyncio.Future()

        self.client.permission = no_reply
        loading = asyncio.create_task(self.load())
        await self.wait_until(lambda: bool(self.client.requests))
        card = self.client.requests[0]
        result = self.client.permission_result(card, "allow-once")
        self.client.process.stdin.write(json.dumps({"jsonrpc": "2.0", "id": card["id"], "result": result}).encode())
        await self.client.process.stdin.drain()
        self.client.process.stdin.close()
        with self.assertRaises(RuntimeError):
            await loading
        await asyncio.wait_for(self.client.process.wait(), 10)
        self.assertEqual(self.calls("agents/use"), [])
        self.assertEqual(self.preferences(), self.original)

    async def retire_paused_apply(self, pending, *, busy_message):
        paused = self.root / "pause-apply"
        try:
            await self.wait_until(lambda: (self.root / "applied-blocked").exists())
            with self.assertRaisesRegex(RuntimeError, busy_message):
                await self.client.request("session/load", {**self.open_params("b-replacement"),
                                                           "sessionId": self.session})
        finally:
            paused.unlink(missing_ok=True)
        return await pending

    async def test_load_retired_mid_apply_refuses_publication_and_preserves_record(self):
        self.write_profile(self.project, 1)
        (self.root / "pause-apply").touch()
        pending = asyncio.create_task(self.load())
        with self.assertRaises(RuntimeError) as failure:
            await self.retire_paused_apply(pending, busy_message="already starting")
        data = json.loads(str(failure.exception))["data"]
        self.assertEqual(data["reason"], "outcome-unknown")
        self.assertEqual(data["recovery"]["original"], self.old_ref)
        self.assertEqual(len(self.calls("profile-applied")), 1)
        self.assertEqual(self.preferences(), self.original)

    async def test_live_selection_retired_mid_apply_has_unknown_outcome_and_preserves_record(self):
        await self.load()
        saved = self.preferences()
        candidate = self.write_profile(self.project, 1)
        (self.root / "pause-apply").touch()
        post = CASES["use-recorded-drift"]["post"]
        pending = asyncio.create_task(self.client.request(post["method"], {
            "sessionId": self.session, "bindingId": "b-22", "_meta": {MANUAL: {"operation": LIVE_OPERATION}},
            "payload": {**post["payload"], "profile": candidate,
            },
        }))
        with self.assertRaises(RuntimeError) as failure:
            await self.retire_paused_apply(pending, busy_message="Session is busy")
        self.assertEqual(json.loads(str(failure.exception))["code"], -33100)
        self.assertEqual(len(self.calls("profile-applied")), 2)
        self.assertEqual(self.preferences(), saved)

    async def test_failed_live_reload_fences_the_next_prompt(self):
        await self.load()
        (self.root / "wrong-restore-tools").touch()
        with self.assertRaisesRegex(RuntimeError, "restrictions_unenforceable"):
            await self.client.request("_aelix/manage", {"sessionId": self.session, "action": "resources/reload"})
        resources = await self.client.request("_aelix/manage", {"sessionId": self.session, "action": "resources/list"})
        self.assertEqual(resources["activeTools"], ["read"])
        with self.assertRaisesRegex(RuntimeError, "Reopen the session"):
            await self.client.request("session/prompt", {"sessionId": self.session,
                                                         "prompt": [{"type": "text", "text": "/tools"}]})
        self.assertEqual(self.calls("prompt"), [])


    async def open_with_gate(self, name):
        self.write_profile(self.project, 1)
        pause = self.root / ("pause-" + name)
        pause.touch()
        self.addCleanup(pause.unlink, missing_ok=True)
        pending = asyncio.create_task(self.load())
        await self.wait_until(lambda: (self.root / (name + "-blocked")).exists())
        return pause, pending

    async def test_retirement_before_sqlite_commit_admission_rolls_back_restore(self):
        pause, pending = await self.open_with_gate("commit")
        try:
            with self.assertRaisesRegex(RuntimeError, "already starting"):
                await self.client.request("session/load", {**self.open_params("b-replacement"),
                                                           "sessionId": self.session})
        finally:
            pause.unlink()
        with self.assertRaises(RuntimeError) as error:
            await pending
        self.assertEqual(json.loads(str(error.exception))["data"]["reason"], "outcome-unknown")
        self.assertEqual(self.preferences(), self.original)

    async def test_pending_publication_blocks_prompt_and_rechecks_binding_after_commit(self):
        pause, pending = await self.open_with_gate("publication")
        try:
            with self.assertRaisesRegex(RuntimeError, "already starting"):
                await self.client.request("session/prompt", {"sessionId": self.session,
                                                             "prompt": [{"type": "text", "text": "/tools"}]})
            with self.assertRaisesRegex(RuntimeError, "already starting"):
                await self.client.request("session/load", {**self.open_params("b-replacement"),
                                                           "sessionId": self.session})
        finally:
            pause.unlink()
        with self.assertRaises(RuntimeError) as error:
            await pending
        self.assertEqual(json.loads(str(error.exception))["data"]["reason"], "outcome-unknown")
        self.assertEqual(self.preferences()["agentRef"]["scope"], "project")
        self.assertFalse(self.calls("prompt"))

    async def retire_before_release(self, pending, pause, blocked, *, busy_message):
        try:
            await self.wait_until(lambda: blocked.exists())
            with self.assertRaisesRegex(RuntimeError, busy_message):
                await self.client.request("session/load", {
                    **self.open_params("b-replacement"), "sessionId": self.session,
                })
        finally:
            pause.unlink(missing_ok=True)
        return await pending

    async def fail_compaction_restart(self):
        saved = self.preferences()
        await self.client.request("fixture/require-compaction-recovery", {"sessionId": self.session})
        pause = self.root / "pause-commit"
        pause.touch()
        pending = asyncio.create_task(self.client.request("session/prompt", {
            "sessionId": self.session, "prompt": [{"type": "text", "text": "/tools"}],
        }))
        with self.assertRaises(RuntimeError) as failure:
            await self.retire_before_release(pending, pause, self.root / "commit-blocked",
                                             busy_message="already starting")
        self.assertEqual(json.loads(str(failure.exception))["data"]["reason"], "outcome-unknown")
        self.assertEqual(self.preferences(), saved)

    async def assert_failed_compaction_restart_recoverable(self, *, close_first):
        await self.load()
        await self.fail_compaction_restart()
        if close_first:
            self.assertEqual(await self.client.request("session/close", {"sessionId": self.session}), {})
            with self.assertRaisesRegex(RuntimeError, "Unknown session"):
                await self.client.request("session/prompt", {
                    "sessionId": self.session, "prompt": [{"type": "text", "text": "/tools"}],
                })
        opened = await self.client.request("session/load", {
            **self.open_params("b-fresh"), "sessionId": self.session,
        })
        self.assertEqual(opened["_meta"][META], {"bindingId": "b-fresh"})
        self.assertEqual(await self.client.request("session/close", {"sessionId": self.session}), {})
        self.assertFalse(self.calls("prompt"))

    async def test_failed_compaction_restart_allows_fresh_load(self):
        await self.assert_failed_compaction_restart_recoverable(close_first=False)

    async def test_failed_compaction_restart_allows_close_then_load(self):
        await self.assert_failed_compaction_restart_recoverable(close_first=True)

    async def test_delete_releases_the_retained_compaction_session_slot(self):
        await self.load()
        await self.fail_compaction_restart()
        self.assertEqual(await self.client.request("session/delete", {"sessionId": self.session}), {})
        self.assertEqual((await self.client.request("session/list", {}))["sessions"], [])
        opened = await self.client.request("session/new", self.open_params("b-new"))
        self.assertNotEqual(opened["sessionId"], self.session)

    async def test_delete_rollback_releases_closed_session_lease_for_load_and_retry(self):
        await self.load()
        await self.fail_compaction_restart()
        saved = self.preferences()
        with closing(sqlite3.connect(self.root / "state/sessions.sqlite3")) as db:
            with db:
                db.execute("""
                    CREATE TRIGGER fail_partial_session_delete BEFORE DELETE ON sessions
                    WHEN NOT EXISTS (SELECT 1 FROM preferences WHERE session_id = OLD.id)
                    BEGIN SELECT RAISE(ABORT, 'fixture delete failure'); END
                """)
            try:
                with self.assertRaisesRegex(RuntimeError, "session_store_write_failed"):
                    await self.client.request("session/delete", {"sessionId": self.session})
            finally:
                with db:
                    db.execute("DROP TRIGGER fail_partial_session_delete")

        self.assertEqual(self.preferences(), saved)
        listed = await self.client.request("session/list", {})
        self.assertEqual([row["sessionId"] for row in listed["sessions"]], [self.session])
        opened = await self.client.request("session/load", {
            **self.open_params("b-after-rollback"), "sessionId": self.session,
        })
        self.assertEqual(opened["_meta"][META], {"bindingId": "b-after-rollback"})
        self.assertEqual(await self.client.request("session/delete", {"sessionId": self.session}), {})
        self.assertEqual((await self.client.request("session/list", {}))["sessions"], [])

    async def test_close_retires_tool_write_during_inventory_preflight(self):
        await self.load()
        saved = self.preferences()
        prior_writes = self.calls("tools/set_active")
        post = CASES["tools-set-active"]["post"]
        pause = self.root / "pause-inventory"
        pause.touch()
        pending = asyncio.create_task(self.client.request(post["method"], {
            "sessionId": self.session, "bindingId": "b-22", "payload": post["payload"],
        }))
        try:
            await self.wait_until(lambda: (self.root / "inventory-blocked").exists())
            with self.assertRaisesRegex(RuntimeError, "Session is busy"):
                await self.client.request("session/close", {"sessionId": self.session})
        finally:
            pause.unlink(missing_ok=True)
        with self.assertRaises(RuntimeError) as failure:
            await pending
        self.assertEqual(json.loads(str(failure.exception))["code"], -32004)
        self.assertEqual(self.calls("tools/set_active"), prior_writes)
        self.assertEqual(self.preferences(), saved)

    async def assert_retired_tool_write_is_unknown(self, pause_name, blocked_name):
        await self.load()
        saved = self.preferences()
        self.assertEqual(saved["activeTools"], [])
        post = CASES["tools-set-active"]["post"]
        pause = self.root / pause_name
        pause.touch()
        pending = asyncio.create_task(self.client.request(post["method"], {
            "sessionId": self.session, "bindingId": "b-22", "payload": post["payload"],
        }))
        with self.assertRaises(RuntimeError) as error:
            await self.retire_before_release(pending, pause, self.root / blocked_name,
                                             busy_message="Session is busy")
        self.assertEqual(json.loads(str(error.exception))["code"], -33100)
        self.assertEqual(self.calls("tools/set_active")[-1], {"names": ["read"]})
        self.assertEqual(self.preferences(), saved)
        self.assertEqual(await self.client.request("fixture/receipt", {
            "sessionId": self.session, "requestId": post["payload"]["requestId"],
        }), CASES["lookup-unknown"]["result"])
        with self.assertRaisesRegex(RuntimeError, "Reopen the session"):
            await self.client.request("session/prompt", {
                "sessionId": self.session, "prompt": [{"type": "text", "text": "/tools"}],
            })
        self.assertFalse(self.calls("prompt"))

    async def test_tools_retired_after_native_apply_before_acknowledgement(self):
        await self.assert_retired_tool_write_is_unknown("pause-tool-ack", "tool-ack-blocked")

    async def test_tools_retired_before_sqlite_commit_admission(self):
        await self.assert_retired_tool_write_is_unknown("pause-commit", "commit-blocked")
