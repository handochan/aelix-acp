"""Aelix extension: describe the sessions that the terminal client can resume.

Loaded into a worker that has no session of its own. It reads the native
session folder with native's own code. It never opens, locks or writes a
session, and it never sees a prompt.
"""
import hmac
import json
import os
import time

# Native decides and labels a larger file without decoding all of it.
DECODED_BYTES = 1024 * 1024
TITLE_CELLS = 200
SAVED_NAME = b'"session_info"'


def saved_name(filename):
    """The last name in a large file, found without decoding its messages."""
    name = None
    with open(filename, "rb") as stream:
        for line in stream:
            if SAVED_NAME in line and len(line) < 65536:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if isinstance(entry, dict) and entry.get("type") == "session_info":
                    name = entry.get("name")
    return name.strip() if isinstance(name, str) else None


def describe(meta, size):
    """The title and last use of one session. A session without a conversation has no title."""
    from aelix_coding_agent.cli import session_labels

    if not session_labels.with_conversation([meta]):
        return None, 0
    name = session_labels.session_display_name(meta.path) if size <= DECODED_BYTES else saved_name(meta.path)
    title = name or session_labels.first_user_message(meta.path) or ""
    return session_labels.short_field(title, TITLE_CELLS), int(session_labels.session_activity_epoch(meta) or 0)


async def scan(known, seconds):
    """Yield every session file, newest first. `known` holds the facts of files read before."""
    from aelix_agent_core.session.jsonl_repo import JsonlSessionRepo
    from aelix_coding_agent.cli.config import get_session_dir

    deadline = time.monotonic() + seconds
    found = []
    for meta in await JsonlSessionRepo(sessions_root=get_session_dir()).list():
        try:
            stat = os.stat(meta.path)
        except OSError:
            continue
        found.append((stat.st_mtime_ns, stat.st_size, meta))
    for modified, size, meta in sorted(found, key=lambda row: row[0], reverse=True):
        stamp = f"{size}:{modified}"
        facts = known.get(meta.path)
        if facts is None or facts[0] != stamp:
            if time.monotonic() >= deadline:
                continue  # The next scan keeps today's facts and reads this one.
            facts = [stamp, *describe(meta, size)]
        yield {"id": meta.id, "file": meta.path, "cwd": meta.cwd, "stamp": stamp, "title": facts[1], "updated": facts[2]}


def setup(aelix):
    request = json.loads(os.environ.pop("AELIX_ACP_CATALOG"))

    async def catalog(args, ctx):
        if not hmac.compare_digest(args.encode(), request["nonce"].encode()):
            raise ValueError("The catalog command requires its startup authorization")
        with open(request["known"], encoding="utf-8") as stream:
            known = json.load(stream)
        with open(request["result"], "x", encoding="utf-8") as stream:
            async for row in scan(known, request["seconds"]):
                stream.write(json.dumps(row) + "\n")
        return "catalog-ok"

    aelix.register_command("aelix-acp-catalog", description="List native sessions for ACP", handler=catalog)
