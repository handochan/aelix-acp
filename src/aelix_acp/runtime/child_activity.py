"""`children/activity`: one binding's child changes, each child once per frame (ACP #66)."""
from __future__ import annotations

import asyncio
from collections import OrderedDict

from .child_hub import vocabulary

# A frame leaves this long after the first change it carries: at most ten a second, also
# where a timer may fire one clock tick early (15.6 ms on Windows).
INTERVAL = 0.12


class ChildActivity:
    """Changed children by epoch, held until their frame is queued on stdout.

    A child that ended keeps its terminal row through later coalescing and through the end
    of its worker, since nothing follows it. An epoch whose snapshot is void keeps only its
    ends. They go out first, then the compact resync hint that asks the client to list again.
    """

    def __init__(self, binding):
        self.binding = binding
        self.epochs: OrderedDict[str, dict] = OrderedDict()
        self.voided = set()
        self.task = None

    def changed(self, epoch, child_id, child):
        if not vocabulary(child.state, child.end):
            self.void(epoch)
            return
        rows = self.epochs.setdefault(epoch, {})
        if child.end is not None or epoch not in self.voided:
            rows[child_id] = {"id": child_id, "state": child.state, "end": child.end, "seq": child.seq}
        self.schedule()

    def void(self, epoch):
        """The client's snapshot of `epoch` may no longer hold: ask it to list again."""
        rows = self.epochs.get(epoch, {})
        self.epochs[epoch] = {child_id: row for child_id, row in rows.items() if row["end"] is not None}
        self.voided.add(epoch)
        self.schedule()

    def schedule(self):
        if self.epochs and self.task is None and self.binding.live():
            self.task = asyncio.create_task(self.pump())

    async def pump(self):
        try:
            while self.epochs:
                await asyncio.sleep(INTERVAL)
                if not self.binding.live():
                    return
                epoch, rows = self.epochs.popitem(last=False)
                payload = {"epoch": epoch, "children": list(rows.values())}
                if not rows or not self.binding.fits_notification(self.binding.ACTIVITY, payload):
                    payload = {"epoch": epoch, "resync": True}
                    self.voided.discard(epoch)
                elif epoch in self.voided:
                    self.epochs[epoch] = {}  # The hint takes the next frame.
                    self.epochs.move_to_end(epoch, last=False)
                await self.binding.notify(self.binding.ACTIVITY, payload)
        finally:
            self.task = None
