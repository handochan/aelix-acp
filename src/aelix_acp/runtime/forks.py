"""Fork points, and the one native file a fork may publish before ACP binding."""
from __future__ import annotations

from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import uuid

from .leases import acquire, acquire_file, lease_path
from ..wire.errors import ProtocolError, SESSION_LOCKED, fork_point_unavailable, require_object

EXPECTED_HEAD = "aelix/expectedHead"
POINT = "aelix/forkPoint"
MAX_REFERENCE = 128


def requested_point(metadata):
    """The settled position a client wants to fork at, or None for a HEAD fork.

    A native entry never changes its ancestry, so this reference stays exact
    after the parent advances. HEAD forks need the digest of the whole file.
    """
    if POINT not in metadata:
        return None
    point = require_object(metadata[POINT], POINT)
    fields = {"turn"} if "turn" in point else {"nativeSessionId", "entryId"}
    if (EXPECTED_HEAD in metadata or set(point) != fields
            or any(not isinstance(value, str) or not 0 < len(value) <= MAX_REFERENCE for value in point.values())):
        raise ProtocolError("Invalid native fork point")
    return point


def save_point(db, session_id, turn, entry):
    with db:
        db.execute("INSERT OR REPLACE INTO fork_points VALUES(?,?,?,?)",
                   (session_id, turn, entry["nativeSessionId"], entry["entryId"]))


def resolve_point(db, session_id, point):
    """Turn a client's turn reference into the native entry that ended it."""
    if "turn" not in point:
        return point
    row = db.execute("SELECT native_id,entry_id FROM fork_points WHERE session_id=? AND turn=?",
                     (session_id, point["turn"])).fetchone()
    if row is None:
        raise fork_point_unavailable()
    return {"nativeSessionId": row[0], "entryId": row[1]}


def receipt_path(state_dir, session_id):
    return lease_path(state_dir, session_id, "fork-receipt").with_suffix(".sha256")


def reserve(db, state_dir, session_id, parent_id, parent_file):
    native_id = str(uuid.uuid4())
    timestamp = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    filename = timestamp.replace(":", "-").replace(".", "-") + f"_{native_id}.jsonl"
    target = Path(parent_file).resolve(strict=True).with_name(filename)
    with db:
        db.execute("INSERT INTO pending_forks VALUES(?,?,?,?)", (session_id, parent_id, native_id, str(target)))
    return {"nativeId": native_id, "target": str(target), "receipt": str(receipt_path(state_dir, session_id).resolve())}


def discard(db, state_dir, session_id):
    """Reclaim a draft while holding its ACP lease and a native writer lock."""
    row = db.execute("SELECT native_id,file FROM pending_forks WHERE session_id=?", (session_id,)).fetchone()
    if not row:
        return
    native_id, filename = row
    target = Path(filename)
    staged = Path(filename + ".tmp")
    receipt = receipt_path(state_dir, session_id)
    if not target.is_absolute() or not target.name.endswith(f"_{native_id}.jsonl"):
        raise ValueError("Invalid pending fork path")
    if target.parent.is_dir():
        with acquire_file(Path(filename + ".lock")):
            if target.is_symlink() or staged.is_symlink():
                raise ValueError("Pending fork must not be a symbolic link")
            if target.exists():
                with target.open("rb") as stream:
                    header = json.loads(stream.readline(65536))
                    stream.seek(0)
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                if (not isinstance(header, dict) or header.get("type") != "session" or header.get("id") != native_id
                        or not receipt.is_file() or receipt.is_symlink()
                        or receipt.read_text(encoding="ascii") != digest):
                    raise ValueError("Pending fork changed after publication")
                target.unlink()
            staged.unlink(missing_ok=True)
    receipt.unlink(missing_ok=True)
    with db:
        db.execute("DELETE FROM pending_forks WHERE session_id=?", (session_id,))


def recover(db, state_dir, parent_id=None):
    """Reclaim abandoned drafts without interfering with another live adapter."""
    rows = db.execute(
        "SELECT session_id FROM pending_forks WHERE (? IS NULL OR parent_id=?)",
        (parent_id, parent_id),
    ).fetchall()
    for (session_id,) in rows:
        try:
            with acquire(state_dir, session_id):
                discard(db, state_dir, session_id)
        except ProtocolError as error:
            if error.code != SESSION_LOCKED:
                raise
        except (ValueError, OSError):
            # Preserve drafts that are still locked, modified or inaccessible.
            continue
    if parent_id is not None and db.execute(
            "SELECT 1 FROM pending_forks WHERE parent_id=?", (parent_id,)).fetchone():
        raise cleanup_pending()


def cleanup_pending():
    return ProtocolError("A previous fork still needs cleanup", -32006,
                         {"kind": "fork_cleanup_pending", "retryable": False})
