"""The children the bound worker published, as Studio S3 may name them (ACP #66).

`ChildRoutes` (children.py) finds a frame's card and forgets a child at its end. S3
also lists and reads ended children, so this mirrors what native still holds for the
current epoch: every live child and the latest 64 that ended. A child native reduced to
a tombstone, another parent's child and one never published are all absent here.

Both sources are the worker's own stdout and are folded in the order it was read, so
the latest `seq` here is never behind an answer a client already has.

THE TARGET FENCE. Native's child controls take a bare id and act on the hub its harness
build has when it admits the line. Three facts make that the hub the client chose:

* `refusal` runs in the step that writes the line, to the worker whose stdout is
  folded here, so nothing can move between the check and the pipe;
* a hub is replaced only with its harness build, and that only by a command ACP sent
  (`may_replace_build`). From such a line until native has answered it and then named
  an epoch again, `refusal` admits nothing. Native starts its stdin lines in order and
  captures its hub in the step that admits one (`rpc_mode.py` `_on_line`, `control.py`
  `_concurrent`), so a line ACP sends later cannot come before an admitted write;
* an id is minted for one run (`runtime.py` `_new_id`, 48 random bits) and never
  stored, so a hub ACP has not heard of yet cannot hold it.

The last one also covers an extension that keeps its command's context and reloads after
ACP saw the command answered. Native ends the old build's children first, so their last
frames close them here; a line that crosses them finds no such child in the new hub.

`tests/test_native_child_relay.py` shows each against the released worker.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

from .children import frame_key

# The control-v1 keys every S3 parent must report. Additional ones are ignored.
CONTROL_KEYS = frozenset({"version", "methods", "permissionModes", "thinkingLevels", "activeAgent",
                          "subagentsEnabled", "selectionKinds"})
STATES = frozenset({"starting", "running", "done", "error", "stopped"})
ENDS = frozenset({"completed", "wrapped_up", "stopped", "cancelled", "failed"})
# Native keeps this many ended children (aelix_agents/child_events.py ENDED_KEPT).
ENDED_KEPT = 64
# Longer than any epoch or child id native mints (32 and 16 characters).
MAX_NAME = 128
# The adapter's own bound on live children, against a worker that never ends one.
LIVE_KEPT = 1024
# What aelix-ai v0.1.1 runs on the harness build it has. The rest can replace the build:
# `resources/reload`, `sessions/branch`, the four classic session swaps, and whatever an
# extension's handler does under `commands/run`. A name missing here counts as one of them.
KEEPS_BUILD = frozenset({
    "abort", "abort_bash", "abort_retry", "bash", "compact", "cycle_model", "cycle_thinking_level", "export_html",
    "follow_up", "get_available_models", "get_commands", "get_fork_messages", "get_last_assistant_text",
    "get_messages", "get_session_stats", "get_state", "prompt", "set_auto_compaction", "set_auto_retry",
    "set_follow_up_mode", "set_model", "set_session_name", "set_steering_mode", "set_thinking_level", "steer",
    "agents/list", "agents/run", "agents/show", "agents/use", "auth/login", "auth/logout", "auth/set_api_key",
    "auth/status", "capabilities", "children/events", "children/list", "children/notices", "children/resume",
    "children/steer", "children/stop", "children/wrap_up", "commands/cancel", "extensions/list", "mcp/configure",
    "mcp/status", "permissions/evaluate", "permissions/get", "permissions/set", "resources/list", "selections/list",
    "selections/set", "settings/get", "settings/set", "tools/set_active", "transcript/list", "ui/enable",
})
UNKNOWN_CHILD = "unknown"


def may_replace_build(command, method=None) -> bool:
    """Whether native may serve this line by building its harness, and so its hub, anew."""
    return (method if command == "aelix_control" else command) not in KEEPS_BUILD


def native_methods(capabilities) -> frozenset:
    """The live worker's method names, or none when its control-v1 reply is incomplete."""
    methods = capabilities.get("methods")
    if not isinstance(methods, list) or not CONTROL_KEYS <= capabilities.keys():
        return frozenset()
    return frozenset(name for name in methods if isinstance(name, str))


def vocabulary(state, end) -> bool:
    """Whether a state and its end are words the S3 contract allows on the wire."""
    return (isinstance(state, str) and state in STATES
            and (end is None or (isinstance(end, str) and end in ENDS)))


def sequence(value) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Invalid sequence")
    return value


def valid_row(row) -> bool:
    """Whether a `children/list` row carries what S3 projects from it."""
    try:
        sequence(row["seq"]), sequence(row["lowSeq"])
        child_id, parent = row["id"], row["parentToolCallId"]
        return (isinstance(child_id, str) and 0 < len(child_id) <= MAX_NAME and isinstance(row["profile"], str)
                and (parent is None or (isinstance(parent, str) and bool(parent)))
                and vocabulary(row["state"], row["end"]))
    except (KeyError, TypeError, ValueError):
        return False


@dataclass
class Child:
    state: str | None = None
    end: str | None = None
    seq: int = 0
    # A frame of it was read here, so no client holds a cursor past `seq`.
    streamed: bool = False
    ended: bool = False


class ChildHub:
    """The current epoch's children, by the id native gave them."""

    def __init__(self):
        self.epoch = None
        self.last = None  # The latest epoch native named, also after its worker ended.
        self.children: OrderedDict[str, Child] = OrderedDict()
        self.ended: OrderedDict[str, None] = OrderedDict()
        self.replacing = set()  # Lines that may replace the build and that native has not answered.
        self.named = False  # Native named `epoch` after it answered the last of them.

    def follow(self, epoch):
        """Native's epoch is `epoch` (None: its worker ended). Another epoch's children are gone."""
        if epoch is None:
            self.replacing.clear()
        else:
            self.last = epoch
        if epoch != self.epoch:
            self.epoch, self.named = epoch, False
            self.children.clear()
            self.ended.clear()

    # === the target fence ===

    def written(self, request_id, command, method=None):
        """This line is next on native's stdin."""
        if may_replace_build(command, method):
            self.replacing.add(request_id)

    def answered(self, request_id) -> bool:
        """Native answered `request_id`, read in order. True when its epoch has to be named again."""
        if request_id not in self.replacing:
            return False
        self.replacing.discard(request_id)
        self.named = False
        return True

    def refusal(self, epoch, child_id) -> str | None:
        """Why no write may name this child now, or None. Call it in the step that writes the line."""
        if self.replacing:
            return "session-changing"
        if self.epoch is None or epoch != self.epoch:
            return "stale-epoch"
        if not self.named:
            return "session-changing"
        child = self.children.get(child_id)
        if child is None:
            return UNKNOWN_CHILD
        return "ended" if child.ended else None

    # === what the worker published ===

    def frame(self, event, data):
        """Fold one `aelix_child` frame of the current epoch: the child it changed, or None."""
        parsed = frame_key(event, data)
        if parsed is None or parsed[0][0] != self.epoch:
            return None
        self.named = True
        (_, child_id), seq = parsed
        child = self.children.get(child_id)
        if child is None:
            child = self._add(child_id, Child())
        elif child.ended or seq <= child.seq:
            return None
        child.seq, child.streamed = seq, True
        if event == "state":
            child.state, child.end = data.get("state"), data.get("end")
            if child.end is not None:
                self._end(child_id, child)
        return child

    def listed(self, rows):
        """Fold one complete `children/list` reply of the current epoch: exactly what native holds now.

        A reply with one row S3 cannot project changes nothing.
        """
        if not all(map(valid_row, rows)):
            return
        self.named = True
        children = OrderedDict()
        for row in rows:
            known = self.children.get(row["id"])
            children[row["id"]] = Child(row["state"], row["end"], row["seq"], ended=row["end"] is not None,
                                        streamed=known is not None and known.streamed)
        # The list is in start order. Keep the order of the ends that were read.
        order = [child_id for child_id in self.ended if child_id in children and children[child_id].ended]
        self.ended = OrderedDict.fromkeys(order + [child_id for child_id, child in children.items() if child.ended])
        self.children = children

    def live(self, epoch, child_id) -> bool:
        """Whether `child_id` is a child of the current epoch that has not ended."""
        child = self.children.get(child_id) if epoch is not None and epoch == self.epoch else None
        return child is not None and not child.ended

    def _add(self, child_id, child):
        self.children[child_id] = child
        if len(self.children) - len(self.ended) > LIVE_KEPT:
            del self.children[next(name for name, known in self.children.items() if not known.ended)]
        return child

    def _end(self, child_id, child):
        child.ended = True
        self.ended[child_id] = None
        while len(self.ended) > ENDED_KEPT:
            self.children.pop(self.ended.popitem(last=False)[0], None)
