"""Aelix extension: describe the sessions that the terminal client can resume.

Loaded into a worker that has no session of its own. It reads the native
session folder with native's own code. It never opens, locks or writes a
session, and it never sees a prompt.
"""
import contextlib
import hmac
import json
import os
import time
import unicodedata

# Native decides and labels a larger file without decoding all of it.
DECODED_BYTES = 1024 * 1024
# Native's own bound for the header line.
HEADER_BYTES = 64 * 1024
TITLE_LENGTH = 200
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


def one_line(text):
    """`text` as a short label: one line without control characters.

    Native's own `short_field` counts terminal columns with `prompt_toolkit`. That
    package belongs to native's `tui` extra, which a bundle can leave out.
    """
    cleaned = "".join(" " if unicodedata.category(character) == "Cc" else character for character in text)
    return " ".join(cleaned.split())[:TITLE_LENGTH]


async def describe(filename, size, modified):
    """The ID, folder, title and last use of one session. Without a conversation it has no title."""
    from aelix_agent_core.session.fs import LocalFileSystem
    from aelix_agent_core.session.jsonl_storage import load_jsonl_session_metadata
    from aelix_coding_agent.cli import session_labels

    with open(filename, "rb") as stream:
        if not stream.readline(HEADER_BYTES).endswith(b"\n"):
            raise ValueError("The file has no session header")
    meta = await load_jsonl_session_metadata(LocalFileSystem(), filename)
    if not session_labels.with_conversation([meta]):
        return meta.id, meta.cwd, None, 0
    name = session_labels.session_display_name(filename) if size <= DECODED_BYTES else saved_name(filename)
    title = name or session_labels.first_user_message(filename) or ""
    try:
        used = int(session_labels.session_activity_epoch(meta) or 0)
    except (OSError, OverflowError):
        # A time without a zone goes through the C library. That of Windows refuses years before 1970 and after 3000.
        used = modified // 10**9
    return meta.id, meta.cwd, one_line(title), used


def children(folder):
    """The entries of a folder. One that does not exist has none."""
    with contextlib.suppress(FileNotFoundError), os.scandir(folder) as entries:
        return list(entries)
    return []


def session_files(root):
    """Native's session files as (modified, size, path), newest first, and whether everything could be read.

    Links are left out, as they can lead elsewhere. A `root` that cannot be
    read raises, because it must not look like one without sessions.
    """
    found, complete = [], True
    for folder in children(root):
        try:
            files = children(folder.path) if folder.is_dir(follow_symlinks=False) else ()
        except OSError:
            files, complete = (), False
        for file in files:
            try:
                if file.name.endswith(".jsonl") and file.is_file(follow_symlinks=False):
                    stat = os.lstat(file.path)
                    found.append((stat.st_mtime_ns, stat.st_size, file.path))
            except OSError:
                complete = False
    return sorted(found, reverse=True), complete


async def scan(root, known, seconds):
    """Describe every session file. `known` holds the facts of files read before.

    Return the rows and whether all files were read. One bad file must not hide
    the other sessions, so it is left out. A module that this worker lacks is no
    fault of a file, so it ends the scan.
    """
    deadline = time.monotonic() + seconds
    files, complete = session_files(root)
    rows, failed = [], False
    for modified, size, filename in files:
        stamp = f"{size}:{modified}"
        facts = known.get(filename)
        if facts is None or facts[0] != stamp:
            if time.monotonic() >= deadline:
                complete = False
                continue
            try:
                facts = [stamp, *await describe(filename, size, modified)]
            except ImportError:
                raise
            except OSError:
                complete = False  # Unlike a damaged file, it can be a good session.
                continue
            except Exception:
                failed = True
                continue
        rows.append(dict(zip(("stamp", "id", "cwd", "title", "updated"), facts), file=filename))
    if failed and all(row["title"] is None for row in rows):
        complete = False  # No session could be read, so the files may not be the reason.
    return rows, complete


def setup(aelix):
    request = json.loads(os.environ.pop("AELIX_ACP_CATALOG"))

    async def catalog(args, ctx):
        from aelix_coding_agent.cli.config import get_session_dir

        if not hmac.compare_digest(args.encode(), request["nonce"].encode()):
            raise ValueError("The catalog command requires its startup authorization")
        with open(request["known"], encoding="utf-8") as stream:
            known = json.load(stream)
        # The repository's default, when no folder is configured.
        root = get_session_dir() or os.path.expanduser("~/.aelix/sessions")
        rows, complete = await scan(root, known, request["seconds"])
        with open(request["result"], "x", encoding="utf-8") as stream:
            json.dump({"rows": rows, "complete": complete}, stream)
        return "catalog-ok"

    aelix.register_command("aelix-acp-catalog", description="List native sessions for ACP", handler=catalog)
