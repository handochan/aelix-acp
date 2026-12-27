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
from ..wire.errors import ProtocolError
from ..wire.process import terminate_owned
from .store import write_store

META = "aelix/nativeSessions"
PACKAGE = Path(__file__).resolve().parents[1]
WORKER_SECONDS = 60
SCAN_SECONDS = 20
REPLY_LIMIT = 1024 * 1024


def requested(params):
    value = (params.get("_meta") or {}).get(META)
    return type(value) is int and value == 1


def unavailable():
    return ProtocolError("Native sessions could not be listed", -32603, {"kind": "native_sessions_unavailable"})


async def refresh(server):
    """Index native's session folder. Only files that changed since the last call are read again."""
    async with server.native_sessions_lock:
        known = {file: [stamp, title, updated] for file, stamp, title, updated in
                 server.db.execute("SELECT file,stamp,title,updated FROM native_sessions")}
        created = {os.path.realpath(file): identifier for identifier, file in
                   server.db.execute("SELECT id,file FROM sessions WHERE file IS NOT NULL")}
        try:
            async with asyncio.timeout(WORKER_SECONDS):
                found = await scan(server.args, known)
            rows = await asyncio.to_thread(lambda: [row for entry in found if (row := index_row(entry, created))])
        except (OSError, TimeoutError, ValueError, KeyError, TypeError) as error:
            write_diagnostic(f"[aelix-acp] Native session listing failed: {type(error).__name__}")
            raise unavailable() from None
        await write_store(server.args.state_dir, replace, rows)


def index_row(entry, created):
    """One index row, or None for a path SQLite cannot hold.

    A session is offered when it has a conversation, its folder still exists,
    and ACP does not already serve the file under an ID of its own.
    """
    identifier, file, title = entry["id"], entry["file"], entry["title"]
    try:
        workspace = Path(entry["cwd"]).resolve()
        for value in (identifier, file, str(workspace)):
            value.encode("utf-8")
        offered = (title is not None and workspace.is_dir()
                   and created.get(os.path.realpath(file), identifier) == identifier)
    except (OSError, RuntimeError, ValueError):
        return None
    if title is not None:
        title = title.encode("utf-8", "replace").decode("utf-8")
    return identifier, file, str(workspace), title, int(entry["updated"]), entry["stamp"], offered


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


async def scan(args, known):
    """Run the catalog extension in a worker with no session, MCP server or project of its own."""
    directory = tempfile.mkdtemp(prefix="aelix-acp-")
    process = job = None
    try:
        root = Path(directory)
        result, nonce = root / "result.jsonl", uuid.uuid4().hex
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
        return [json.loads(line) for line in result.read_text(encoding="utf-8").splitlines()]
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
