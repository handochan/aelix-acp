"""Write a synthetic native session that is too long to replay at once.

The defaults give the acceptance case of aelix-studio #8: 48,000 messages in
about 117 MB. Such a file is generated where it is needed and never committed.

    python scripts/make_long_session.py ~/.aelix/sessions /path/to/project

Run it with a throwaway account or HOME: the terminal client and Studio list the
new session next to the real ones. It only creates one new file.
"""
import argparse
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import re
import uuid


def messages(turns, tools, result_bytes, start):
    """Yield each turn with its times: a question, tool calls with their results, and the answer."""
    clock = start

    def message(role, *content, **fields):
        nonlocal clock
        clock += timedelta(seconds=1)
        # Native writes no time into a user message.
        timestamp = None if role == "user" else int(clock.timestamp() * 1000)
        return clock, {"role": role, "content": list(content), "timestamp": timestamp, **fields}

    for turn in range(turns):
        yield message("user", {"type": "text", "text": f"Question {turn}"})
        for tool in range(tools):
            call = f"call-{turn}-{tool}"
            yield message("assistant", {"type": "text", "text": f"Checking {turn}"},
                          {"type": "toolCall", "tool_call_id": call, "tool_name": "read",
                           "input": {"path": f"src/{turn}.py"}}, stop_reason="toolUse")
            yield message("toolResult", {"type": "text", "text": "r" * result_bytes},
                          tool_call_id=call, tool_name="read", is_error=False)
        yield message("assistant", {"type": "text", "text": f"Answer {turn} " + "a" * 400}, stop_reason="stop")


def utc(time):
    return time.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def write_session(root, workspace, *, turns=8000, tools=2, result_bytes=6300):
    """Create the file in native's layout. Return its path, session ID and message count."""
    workspace = Path(workspace).resolve(strict=True)
    start = datetime.now(UTC) - timedelta(seconds=turns * (2 * tools + 2) + 60)
    session_id, parent, count = str(uuid.uuid4()), None, 0
    folder = Path(root) / "--{}--".format(re.sub(r"[/\\:]", "-", re.sub(r"^[/\\]", "", str(workspace))))
    folder.mkdir(parents=True, exist_ok=True)
    filename = folder / f"{re.sub('[:.]', '-', utc(start))}_{session_id}.jsonl"
    with filename.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps({"type": "session", "version": 3, "id": session_id, "timestamp": utc(start),
                                 "cwd": str(workspace)}) + "\n")
        for time, message in messages(turns, tools, result_bytes, start):
            count += 1
            entry = {"type": "message", "id": f"{count:08x}", "parentId": parent, "timestamp": utc(time), "message": message}
            stream.write(json.dumps(entry) + "\n")
            parent = entry["id"]
    return filename, session_id, count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("root", type=Path, help="native session folder, for example ~/.aelix/sessions")
    parser.add_argument("workspace", type=Path, help="existing project folder that the session belongs to")
    parser.add_argument("--turns", type=int, default=8000)
    parser.add_argument("--tools", type=int, default=2, help="tool calls in each turn")
    parser.add_argument("--result-bytes", type=int, default=6300, help="size of each tool result")
    options = parser.parse_args()
    path, identifier, total = write_session(options.root, options.workspace, turns=options.turns,
                                            tools=options.tools, result_bytes=options.result_bytes)
    print(json.dumps({"file": str(path), "sessionId": identifier, "messages": total, "bytes": path.stat().st_size}))
