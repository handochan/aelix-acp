"""The children the bound worker published, as Studio S3 may name them (ACP #66).

`ChildRoutes` (children.py) finds a frame's card and forgets a child at its end. S3
also lists and reads ended children, so this mirrors what native still holds for the
current epoch: every live child and the latest 64 that ended. A child native reduced to
a tombstone, another parent's child and one never published are all absent here.

Both sources are the worker's own stdout and are folded in the order it was read, so
the latest `seq` here is never behind an answer a client already has.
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

    def follow(self, epoch):
        """Native's epoch is `epoch` (None: its worker ended). Another epoch's children are gone."""
        if epoch is not None:
            self.last = epoch
        if epoch != self.epoch:
            self.epoch = epoch
            self.children.clear()
            self.ended.clear()

    def frame(self, event, data):
        """Fold one `aelix_child` frame of the current epoch: the child it changed, or None."""
        parsed = frame_key(event, data)
        if parsed is None or parsed[0][0] != self.epoch:
            return None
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
