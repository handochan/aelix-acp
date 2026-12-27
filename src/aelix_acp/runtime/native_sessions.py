"""Sessions that native stores and that no ACP client created here."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import uuid

from ..stdio import write_diagnostic
from ..wire.errors import ProtocolError, require_object
from ..wire.process import terminate_owned
from .store import write_store

META = "aelix/nativeSessions"
PACKAGE = Path(__file__).resolve().parents[1]
WORKER_SECONDS = 60
SCAN_SECONDS = 20
REPLY_LIMIT = 1024 * 1024
MAX_ID = 128
LATEST = 253_402_300_799  # The last second that `datetime` can represent.


def requested(params):
    metadata = require_object(params.get("_meta") or {}, "_meta")
    if META not in metadata:
        return False
    if type(metadata[META]) is not int or metadata[META] != 1:
        raise ProtocolError("Invalid native session request")
    return True


def unavailable():
    return ProtocolError("Native sessions could not be listed", -32603, {"kind": "native_sessions_unavailable"})


async def refresh(server):
    """Index native's session folder. Only files that changed since the last call are read again."""
    async with server.native_sessions_lock:
        known = {file: facts for file, *facts in
                 server.db.execute("SELECT file,stamp,id,cwd,title,updated FROM native_sessions")}
        try:
            async with asyncio.timeout(WORKER_SECONDS):
                found = await scan(server.args, known)
            # ACP can have created sessions during the scan. A fork has a file before it has a session row.
            owners = {}
            for identifier, file in server.db.execute(
                    "SELECT id,file FROM sessions WHERE file IS NOT NULL UNION ALL SELECT session_id,file FROM pending_forks"):
                owners.setdefault(os.path.realpath(file), set()).add(identifier)
            rows = await asyncio.to_thread(lambda: [row for entry in found["rows"] if (row := index_row(entry, owners))])
            complete = found["complete"] is True
        except (OSError, TimeoutError, ValueError, KeyError, TypeError) as error:
            write_diagnostic(f"[aelix-acp] Native session listing failed: {type(error).__name__}")
            raise unavailable() from None
        await write_store(server.args.state_dir, replace, rows)
        server.native_sessions_complete = complete


def index_row(entry, owners):
    """One index row, or None for a path SQLite cannot hold.

    A session is offered when it has a conversation, its folder still exists,
    ACP does not serve the file under an ID of its own, and its ID can be used
    in a request and in a cursor.
    """
    identifier, file, title = entry["id"], entry["file"], entry["title"]
    try:
        folder = Path(entry["cwd"])
        workspace = folder.resolve() if folder.is_absolute() else folder
        for value in (identifier, file, str(workspace)):
            value.encode("utf-8")
        offered = (title is not None and folder.is_absolute() and workspace.is_dir()
                   and identifier.isascii() and identifier.isprintable() and 0 < len(identifier) <= MAX_ID
                   and owners.get(os.path.realpath(file), {identifier}) == {identifier})
    except (OSError, RuntimeError, ValueError):
        return None
    if title is not None:
        title = title.encode("utf-8", "replace").decode("utf-8")
    updated = min(max(int(entry["updated"]), 0), LATEST)
    return identifier, file, str(workspace), title, updated, entry["stamp"], offered


def replace(db, rows):
    with db:
        db.execute("DELETE FROM native_sessions")
        db.executemany("INSERT OR IGNORE INTO native_sessions VALUES(?,?,?,?,?,?,?)", rows)


def adopt(db, session_id, cwd, profile):
    """Register an offered session under its native ID, so `session/load` can open it."""
    with db:
        cursor = db.execute(
            "INSERT OR IGNORE INTO sessions SELECT id,cwd,?,file,title,updated FROM native_sessions "
            "WHERE id=? AND cwd=? AND offered", (profile, session_id, cwd))
    return cursor.rowcount > 0


def release(db, session_id):
    """Undo `adopt` after a load that failed: ACP does not serve this session yet."""
    with db:
        db.execute("DELETE FROM sessions WHERE id=?", (session_id,))
        for table in ("preferences", "events", "recovered_history", "turns", "fork_points"):
            db.execute(f"DELETE FROM {table} WHERE session_id=?", (session_id,))


async def scan(args, known):
    """Run the catalog extension in a worker with no session, MCP server or project of its own."""
    directory = tempfile.mkdtemp(prefix="aelix-acp-")
    process = job = None
    try:
        root = Path(directory)
        result, nonce = root / "result.json", uuid.uuid4().hex
        (root / "known.json").write_text(json.dumps(known), encoding="utf-8")
        (root / "mcp.json").write_text('{"mcpServers": {}}', encoding="utf-8")
        env = {key: value for key, value in os.environ.items() if not key.startswith("AELIX_ACP_")}
        env.update(PYTHONUNBUFFERED="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8", AELIX_MCP_CONFIG=str(root / "mcp.json"),
                   AELIX_ACP_CATALOG=json.dumps({"nonce": nonce, "known": str(root / "known.json"),
                                                 "result": str(result), "seconds": SCAN_SECONDS}))
        command = [args.aelix, *getattr(args, "aelix_arg", []), "--mode", "rpc", "--offline", "--no-extensions",
                   "--no-session", "--no-agents", "-e", str(PACKAGE / "catalog.py")]
        if sys.platform == "win32":
            from ..windows import WorkerJob
            job = WorkerJob()
            # As for a session worker: nothing native runs before it joins the owned job.
            gate = getattr(sys, "_base_executable", None) or sys.executable
            command = [gate, "-I", "-S", "-B", str(PACKAGE / "windows.py"), *command]
        process = await asyncio.create_subprocess_exec(
            *command, cwd=directory, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, limit=REPLY_LIMIT,
            **({} if sys.platform == "win32" else {"start_new_session": True}))
        if job is not None:
            job.assign(process.pid)
            process.stdin.write(b"\0")
        process.stdin.write((json.dumps({
            "id": nonce, "type": "aelix_control", "method": "commands/run",
            "params": {"text": f"/aelix-acp-catalog {nonce}"}}) + "\n").encode())
        await process.stdin.drain()
        while True:
            line = await process.stdout.readline()
            if not line:
                raise ValueError("The catalog worker closed its stream")
            reply = json.loads(line)
            if isinstance(reply, dict) and reply.get("id") == nonce:
                break
        messages = (reply.get("data") or {}).get("messages") or [{}]
        if reply.get("success") is not True or messages[0].get("text") != "catalog-ok":
            raise ValueError("The catalog command failed")
        return json.loads(result.read_text(encoding="utf-8"))
    finally:
        if process is not None:
            with contextlib.suppress(OSError):
                process.stdin.close()
            if job is not None:
                job.close()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(process.wait(), 5)
            await terminate_owned(process)
        elif job is not None:
            job.close()
        shutil.rmtree(directory, ignore_errors=True)
