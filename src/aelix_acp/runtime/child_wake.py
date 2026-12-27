"""The parent's notice wake: one key per round, shared by every tab of a binding (ACP #66).

Native says only that something was queued for the parent. ACP gives that a key, and
the key buys at most one notice turn. A round is armed when a queued signal is seen that
no round answers for yet. It ends with its turn, whatever that turn did.

What a turn answers for is read off native's stdout in order. Its reply counts what was
still waiting (`remaining`), so a signal read before the reply needs no round of its own,
and one read after it does.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import secrets
import time
import uuid


def wake_key() -> str:
    """A new UUIDv7 (RFC 9562): the time in milliseconds, then random bits."""
    value = (time.time_ns() // 1_000_000) << 80 | secrets.randbits(80)
    value = value & ~(0xF << 76) | 0x7 << 76
    return str(uuid.UUID(int=value & ~(0x3 << 62) | 0x2 << 62))


@dataclass
class Round:
    key: str
    epoch: str | None  # The hub it was observed on. None until native names one.
    callers: set = field(default_factory=set)  # The requests that wait for its turn.
    sent: bool = False  # Its line is on native's stdin.
    answered: bool = False  # Native's reply was read.
    again: bool = False  # Another signal came while it was armed, maybe from a later hub.


class ChildWake:
    def __init__(self, binding, *, waiting=False):
        self.binding = binding
        self.round = None
        self.waiting = waiting  # A queued signal that no round answers for.
        self.closing = None  # The task that waits until a finished round's callers have their answers.

    @property
    def key(self):
        """The key a snapshot shows, or None."""
        return self.round.key if self.round is not None else None

    # === native's side ===

    def queued(self):
        """Native queued a notice for the parent."""
        if self.round is None or self.round.sent or self.binding.session.child_hub.replacing:
            self.waiting = True
            self.arm()
        else:
            self.round.again = True  # The armed key answers for it as long as its hub lasts.

    def replied(self):
        """Native answered the round's turn: its `remaining` covers every signal read so far."""
        if self.round is not None and self.round.sent:
            self.round.answered = True
            self.waiting = False

    def epoch_changed(self):
        """A hub's wake ends with it. One seen before native named its epoch belongs to the first named.

        A signal carries no epoch. One that came after the key was armed may be the new
        hub's: an extension can reload on its own, and native then tells again what waits.
        It gets a new key, which at worst finds nothing.
        """
        epoch, current = self.binding.session.child_hub.epoch, self.round
        if current is None or current.sent:
            return
        if current.epoch is None:
            current.epoch = epoch
        elif current.epoch != epoch:
            self.round = None
            self.waiting = self.waiting or current.again
            self.arm()

    def replaced(self):
        """Native may have another inbox now. A signal it gave meanwhile is about that one."""
        if self.waiting and self.round is not None and not self.round.sent:
            self.round = None
        self.arm()

    def clear(self):
        """The worker ended, and what it had queued with it."""
        self.waiting = False
        if self.round is not None and not self.round.sent:
            self.round = None

    # === a round ===

    def arm(self):
        """Open one round for what is waiting, once the binding can offer it."""
        hub = self.binding.session.child_hub
        if (self.waiting and self.round is None and self.closing is None and not hub.replacing
                and self.binding.offers_wake()):
            self.waiting = False
            self.round = Round(wake_key(), hub.epoch if hub.named else None)
            self.binding.wake_armed(self.round.key)

    def finish(self, current, *, rearm=False):
        """`current`'s turn is over. `rearm`: it ran and left notices waiting, or never reached native."""
        if self.round is not current:
            return  # Its worker or epoch ended before its line was written.
        self.round = None
        # Without a reply nothing tells the old signals from new ones. Wait for the next one.
        self.waiting = rearm or (self.waiting and current.answered)
        self.closing = asyncio.create_task(self.close(current.callers))

    async def close(self, callers):
        """Let every caller of a finished round have its answer before the next key goes out."""
        try:
            if callers:
                await asyncio.wait(callers)
        finally:
            self.closing = None
        self.arm()
