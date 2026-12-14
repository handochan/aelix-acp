"""D16 profile identities and the display projection of native profiles."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import unicodedata

SCOPES = ("bundled", "user", "project")
REVISION = re.compile(r"sha256:[0-9a-f]{64}")
POLICY_FIELDS = {
    "builtinTools": "builtin_tools", "excludeTools": "exclude_tools",
    "inheritSkills": "inherit_skills", "extensions": "extensions",
    "inheritExtensions": "inherit_extensions", "contextFiles": "context_files",
    "thinking": "thinking", "role": "role", "outputCap": "output_cap",
    "timeoutMs": "timeout_ms", "agents": "agents",
}
# Every field of native's agents/show profile that the preview projects.
NATIVE_FIELDS = frozenset({
    "name", "scope", "file_path", "filePath", "ref", "description", "body", "system_prompt",
    "provider", "model", "tools", "skills", "approval_mode", *POLICY_FIELDS.values(),
})


MAX_PREVIEW_BYTES = 24 * 1024
MAX_REDACTION_INPUT = 16384
PROMPT_PREVIEW = 512
# Absolute paths can contain spaces and quote characters. In free text,
# redact through the line unless a double quote gives an unambiguous end.
# Treat the slashes of an ordinary URL scheme as part of the URL.
PATH_COMPONENT = r"""(?=[^/\s"'`]|[^\S\n]+[^\n/]+/)"""
UNC_SLASHES = rf"(?:(?<!:)|(?<=external:))/{{2,}}{PATH_COMPONENT}"
# Home-relative and environment-rooted: ~, ~user, $VAR, ${VAR}, %VAR% and $env:VAR.
HOME_PATH = r"(?:~[\w.-]*|\$\{?[a-z_][a-z0-9_]*\}?|%[a-z_][a-z0-9_]*%|\$env:[a-z_][a-z0-9_]*)[\\/]"
PATH_START = rf"(?:file:/|[a-z]:[\\/]|\\\\|{UNC_SLASHES}|{HOME_PATH}|/{PATH_COMPONENT})"
# A word character ends a relative path such as src/lib. Prose in another
# script can run straight into an ASCII path, unlike a slash between two words
# of that script.
PATH_BOUNDARY = r"(?:(?<![\w/\\.])|(?<=[^\x00-\x7f])(?!/[^\x00-\x7f]))"
# Directly after an opening quote, a slash starts a path even before a space.
QUOTE_ROOT = r"""(?:['`‘“«「『](?=/[^\n'"`’”»」』]))"""
REDACTION = re.compile(
    r"""(?ix)(?P<key>(?<!\w)["']?(?:api[_ -]?key|password|passwd|secret|"""
    r"""(?:access|refresh|auth)[_ -]?token|authorization)["']?[ \t]*[:=][ \t]*)"""
    r"""|(?P<bearer>\bbearer[ \t]+)"""
    rf"""|(?P<quoted_path>"(?={PATH_START}|/[^\n"]))"""
    rf"""|(?P<line_path>(?:{PATH_BOUNDARY}{PATH_START}|['`]{PATH_START}|{QUOTE_ROOT})[^\n]*)"""
    r"|(?P<secret>\b(?:sk-(?:proj-|ant-)?|gh[pousr]_|github_pat_|xox[baprs]-)[A-Za-z0-9_-]{8,}"
    r"""|\b[a-z][a-z0-9+.-]*://[^\s/?#<>"`]+@)"""
)
PATH_KINDS = frozenset({"quoted_path", "line_path"})
# Escapes that can spell a path separator, drive colon or URL user info.
# Detection also runs on the text with these decoded. An escaped quote stays:
# the literal scan already reads it as part of a quoted value.
ESCAPE = re.compile(
    r"%(?P<percent>[0-9a-f]{2})|\\u(?P<unicode>[0-9a-f]{4})|\\x(?P<byte>[0-9a-f]{2})"
    r"|\\(?P<char>[/\\])|&#(?:x(?P<hex>[0-9a-f]{1,6})|(?P<decimal>[0-9]{1,7}));",
    re.IGNORECASE,
)
ESCAPE_PASSES = 3  # Covers text that was encoded more than once.
MARKER = re.compile(r"\[redacted (?:path|credential)\]")
LEGACY_REDACTION_REMAINDER = re.compile(r"(\[redacted (?:path|credential)\])[^\r\n]*")
AUTH_SCHEME = re.compile(r"(?:bearer|basic|token)[ \t]+", re.IGNORECASE)
SCALAR_END = re.compile(r"""[^\s,;\]}]+""")
BLOCK = re.compile(r"[|>](?:[+-][1-9]?|[1-9][+-]?)?[ \t]*(?:#[^\n]*)?\n")


class DisplayTooLarge(ValueError):
    pass


def quoted_end(value, start):
    quote = value[start]
    index = start + 1
    while index < len(value):
        char = value[index]
        if char == "\\":
            if value[index + 1:index + 2] == "\n":
                return None
            index += 2  # Escaped quotes are part of the value.
        elif char == "\n":
            return None
        elif char == quote:
            if quote == "'" and value[index + 1:index + 2] == "'":
                index += 2  # YAML escapes single quotes by doubling them.
            else:
                return index + 1
        else:
            index += 1
    return None


def quoted_path_end(value, start):
    end = quoted_end(value, start)
    if end is None:
        return None
    newline = value.find("\n", end)
    line_end = len(value) if newline < 0 else newline
    # A raw quote can occur within a POSIX filename. Path text immediately
    # after the quote, or another quote on the line, makes the end ambiguous.
    if (value.find('"', end, line_end) >= 0
            or (end < line_end and not value[end].isspace() and value[end] not in ",.;:!?)]}")):
        return line_end
    return end


def block_end(value, start, after_header):
    line_start = value.rfind("\n", 0, start) + 1
    indent = len(value[line_start:]) - len(value[line_start:].lstrip(" \t"))
    end = after_header
    while end < len(value):
        newline = value.find("\n", end)
        stop = len(value) if newline < 0 else newline + 1
        line = value[end:stop]
        if line.strip() and len(line) - len(line.lstrip(" \t")) <= indent:
            break
        end = stop
    return end


def credential_end(value, match):
    start = match.end()
    if match.lastgroup == "key" and "authorization" in match.group().casefold():
        if scheme := AUTH_SCHEME.match(value, start):
            start = scheme.end()
    if start == len(value):
        return start
    char = value[start]
    if char in "\"'":
        return quoted_end(value, start)
    if char in "|>":
        header = BLOCK.match(value, start)
        if header is None:
            return None
        end = block_end(value, match.start(), header.end())
        return end if end > header.end() or end == len(value) else None
    if match.lastgroup == "key":
        newline = value.find("\n", start)
        return len(value) if newline < 0 else block_end(value, match.start(), newline + 1)
    scalar = SCALAR_END.match(value, start)
    return scalar.end() if scalar else start


def sensitive_spans(value):
    """`(start, end, is_path)` for each sensitive span, or None if an extent is unknown."""
    spans = []
    position = 0
    while match := REDACTION.search(value, position):
        kind = match.lastgroup
        end = match.end()
        if kind in {"key", "bearer"}:
            end = credential_end(value, match)
        elif kind == "quoted_path":
            end = quoted_path_end(value, match.start())
        if end is None:
            return None
        spans.append((match.start(), end, kind in PATH_KINDS))
        position = end
    return spans


def escaped_character(match):
    if match.group("char") is not None:
        return match.group("char")
    for group, base in (("percent", 16), ("unicode", 16), ("byte", 16), ("hex", 16), ("decimal", 10)):
        digits = match.group(group)
        if digits is None:
            continue
        code = int(digits, base)
        # Control characters stay encoded, so decoding cannot end a line or
        # quoted value early. A single byte above ASCII is part of a sequence.
        if (code < 0x20 or code == 0x7F or 0xD800 <= code <= 0xDFFF or code > 0x10FFFF
                or (code > 0x7F and group in ("percent", "byte"))):
            return None
        return chr(code)
    return None


def decoded_views(value):
    """Yield `value` decoded once, twice and so on, with each character's span in `value`.

    Every view is checked: a later pass can also collapse an escaped
    backslash pair that spelled a UNC prefix.
    """
    if ESCAPE.search(value) is None:
        return
    text, starts, ends = value, list(range(len(value))), list(range(1, len(value) + 1))
    for _ in range(ESCAPE_PASSES):
        chars, step_starts, step_ends = [], [], []
        position = 0
        for match in ESCAPE.finditer(text):
            character = escaped_character(match)
            if character is None:
                continue
            chars.append(text[position:match.start()])
            step_starts.extend(range(position, match.start()))
            step_ends.extend(range(position + 1, match.start() + 1))
            chars.append(character)
            step_starts.append(match.start())
            step_ends.append(match.end())
            position = match.end()
        if not position:
            return
        chars.append(text[position:])
        step_starts.extend(range(position, len(text)))
        step_ends.extend(range(position + 1, len(text) + 1))
        starts = [starts[index] for index in step_starts]
        ends = [ends[index - 1] for index in step_ends]
        text = "".join(chars)
        yield text, starts, ends


def redact(value, *, stored=False):
    # Work on complete spans before applying any display-length cutoff.
    if len(value) > MAX_REDACTION_INPUT:
        return ""
    value = value.replace("\r\n", "\n").replace("\r", "\n")
    if stored:
        # Older previews could leave a path suffix after either marker, since
        # a drive path with @ could be mistaken for URL user info.
        value = LEGACY_REDACTION_REMAINDER.sub(r"\1", value)
    spans = sensitive_spans(value)
    if spans is None:
        return ""  # The extent of this value cannot be established.
    # Percent, JSON and HTML escapes can spell a separator or user info.
    for decoded, starts, ends in decoded_views(value):
        hidden = sensitive_spans(decoded)
        if hidden is None:
            return ""
        spans += [(starts[start], ends[end - 1], path) for start, end, path in hidden]
    pieces = []
    position = 0
    for start, end, path in merge_spans(spans):
        pieces.append(value[position:start])
        pieces.append("[redacted path]" if path else "[redacted credential]")
        if value[end - 1:end] == "\n":
            pieces.append("\n")
        position = end
    return "".join(pieces) + value[position:]


def merge_spans(spans):
    merged = []
    for start, end, path in sorted(spans):
        if merged and start < merged[-1][1]:
            previous_start, previous_end, previous_path = merged[-1]
            merged[-1] = (previous_start, max(previous_end, end), previous_path or path)
        else:
            merged.append((start, end, path))
    return merged


def catalog_description(value, *, stored=False):
    if not isinstance(value, str):
        raise ValueError("Invalid profile description")
    return display_text(redact(value, stored=stored))[:1024]


def display_text(value, *, multiline=False):
    if not isinstance(value, str):
        raise ValueError("Invalid profile text")
    return "".join(
        character if (multiline and character == "\n") or not unicodedata.category(character).startswith("C")
        else " " for character in value
    )


def newlines(value):
    return value.replace("\r\n", "\n").replace("\r", "\n")


def text_digest(part, value):
    data = f"studio-profile-text/1\0{part}\0".encode("utf-8") + value.encode("utf-8", "surrogatepass")
    return hashlib.sha256(data).hexdigest()


def text_integrity(prompt, description):
    """Digests of a profile's raw free text, kept beside its redacted display.

    A card compares raw text through these digests rather than through the
    redacted display.
    """
    prompt = newlines(prompt)
    return {"promptHead": text_digest("prompt-head", prompt[:PROMPT_PREVIEW]),
            "promptRest": text_digest("prompt-rest", prompt[PROMPT_PREVIEW:]),
            "description": text_digest("description", newlines(description))}


def valid_integrity(value):
    return (isinstance(value, dict) and value.keys() == {"promptHead", "promptRest", "description"}
            and all(isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) for digest in value.values()))


def shown_text(preview):
    """Each free-text field's raw identity, and whether the preview displays it exactly.

    None when the preview cannot establish its raw text. Older records kept
    no digests, so only an untruncated display without a redaction marker
    stands for its own text.
    """
    prompt, description = preview["promptPreview"], preview["description"]
    integrity = preview.get("integrity")
    if not valid_integrity(integrity):
        if preview["promptTruncated"] or MARKER.search(prompt) or MARKER.search(description):
            return None
        integrity = text_integrity(prompt, description)
    return {
        "prompt": ((integrity["promptHead"], integrity["promptRest"]),
                   text_digest("prompt-head", prompt) == integrity["promptHead"]),
        "description": (integrity["description"],
                        text_digest("description", description) == integrity["description"]),
    }


def valid_name(value):
    return (isinstance(value, str) and 0 < len(value) <= 256 and value == value.strip()
            and value not in {".", "..", "--none"} and not any(c in value for c in "/\\:")
            and display_text(value) == value and redact(value) == value)


def valid_ref(value):
    return (isinstance(value, dict) and set(value) == {"name", "scope", "revision"}
            and valid_name(value["name"]) and value["scope"] in SCOPES
            and isinstance(value["revision"], str) and REVISION.fullmatch(value["revision"]) is not None)


def source_digest(scope, source_uri):
    return hashlib.sha256(f"studio-profile/1\0{scope}\0{source_uri}\0".encode("utf-8"))


def profile_ref(name, scope, source_uri, chunks):
    digest = source_digest(scope, source_uri)
    if isinstance(chunks, bytes):
        chunks = (chunks,)
    for chunk in chunks:
        digest.update(chunk)
    return {"name": name, "scope": scope, "revision": "sha256:" + digest.hexdigest()}


def source_label(scope, path):
    filename = path.name
    if (scope not in SCOPES or not filename.endswith(".md") or filename.startswith(".")
            or display_text(filename) != filename or any(c in filename for c in "/\\:")):
        raise ValueError("Invalid profile source")
    if redact(filename) != filename:
        raise ValueError("Invalid profile source")
    return f"{scope}:agents/{filename}"


def file_stamp(value):
    return (value.st_dev, value.st_ino, value.st_ctime_ns, value.st_mtime_ns, value.st_size)


def file_chunks(stream, max_bytes):
    remaining = max_bytes
    while True:
        chunk = stream.read(65536 if remaining is None else min(65536, remaining + 1))
        if not chunk:
            return
        if remaining is not None:
            remaining -= len(chunk)
            if remaining < 0:
                raise DisplayTooLarge()
        yield chunk


def file_identity(native, *, max_bytes=None):
    name, scope = native["name"], native["scope"]
    path = Path(native["file_path"] if "file_path" in native else native["filePath"])
    if not valid_name(name) or not path.is_absolute():
        raise ValueError("Invalid native profile")
    source = source_label(scope, path)
    resolved = path.resolve(strict=True)
    if not resolved.is_file() or resolved.suffix.lower() != ".md":
        raise ValueError("Invalid profile file")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    flags |= getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(resolved, flags), "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise ValueError("Invalid profile file")
        if max_bytes is not None and before.st_size > max_bytes:
            raise DisplayTooLarge()
        ref = profile_ref(name, scope, resolved.as_uri(), file_chunks(stream, max_bytes))
        after = os.fstat(stream.fileno())
    stamp = file_stamp(after)
    if file_stamp(before) != stamp or path.resolve(strict=True) != resolved:
        raise ValueError("Profile changed during inspection")
    # Windows can report creation time through stat() and change time through
    # fstat(). Compare two handle snapshots, including the current path target.
    with os.fdopen(os.open(resolved, flags), "rb") as current:
        if file_stamp(os.fstat(current.fileno())) != stamp:
            raise ValueError("Profile changed during inspection")
    return ref, source, stamp


def path_labels(paths, source):
    if not isinstance(paths, list):
        raise ValueError("Invalid profile paths")
    parent = Path(source).parent
    labels = []
    for path in paths:
        candidate = Path(path)
        if candidate.is_relative_to(parent):
            labels.append(display_text(candidate.relative_to(parent).as_posix()))
        else:
            digest = hashlib.sha256(candidate.as_posix().encode("utf-8")).hexdigest()
            labels.append(f"external:{display_text(candidate.name)} (sha256:{digest})")
    return labels


def preview(native, ref, source):
    raw_prompt = native["body"]
    prompt = display_text(redact(raw_prompt), multiline=True)
    policy = {key: native[field] for key, field in POLICY_FIELDS.items()}
    policy["extensions"] = path_labels(policy["extensions"], native["file_path"])
    result = {
        "ref": ref, "source": source, "description": catalog_description(native["description"]),
        "promptMode": native["system_prompt"], "promptPreview": prompt[:512],
        "promptTruncated": len(raw_prompt) > 512 or len(prompt) > 512, "provider": native["provider"],
        "model": native["model"], "tools": native["tools"],
        "skills": path_labels(native["skills"], native["file_path"]),
        "approvalMode": native["approval_mode"], "policy": policy,
    }
    if result["promptTruncated"]:
        result["omittedPromptDigest"] = hashlib.sha256(raw_prompt[512:].encode("utf-8")).hexdigest()
    if not valid_preview(result, ref):
        raise ValueError("Invalid native profile preview")
    result["integrity"] = text_integrity(raw_prompt, native["description"])
    # A native field that the preview does not display cannot be shown on a card.
    if (not prompt and raw_prompt) or not NATIVE_FIELDS.issuperset(native):
        result["safeForConsent"] = False
    return safe_preview(result)


def text_list(value):
    return isinstance(value, list) and all(isinstance(s, str) and display_text(s) == s for s in value)


def optional_text(value):
    return value is None or (isinstance(value, str) and display_text(value) == value)


def valid_preview(value, ref):
    if not isinstance(value, dict) or value.get("ref") != ref:
        return False
    try:
        source = value["source"]
        label = source_label(ref["scope"], Path(source.removeprefix(ref["scope"] + ":agents/")))
        policy = value["policy"]
        digest = value.get("omittedPromptDigest")
        return (
            source == label and optional_text(value["description"]) and isinstance(value["description"], str)
            and value["promptMode"] in ("append", "replace")
            and isinstance(value["promptPreview"], str) and len(value["promptPreview"]) <= 512
            and display_text(value["promptPreview"], multiline=True) == value["promptPreview"]
            and type(value["promptTruncated"]) is bool
            and (digest is None or (value["promptTruncated"] and isinstance(digest, str)
                                    and REVISION.fullmatch("sha256:" + digest)))
            and optional_text(value["provider"]) and optional_text(value["model"])
            and (value["tools"] is None or text_list(value["tools"])) and text_list(value["skills"])
            and value["approvalMode"] in ("inherit", "ask", "auto", "deny")
            and isinstance(policy, dict) and set(POLICY_FIELDS) <= policy.keys()
            and all(type(policy[key]) is bool for key in
                    ("builtinTools", "inheritSkills", "inheritExtensions", "contextFiles"))
            and text_list(policy["excludeTools"]) and text_list(policy["extensions"])
            and optional_text(policy["thinking"]) and policy["role"] in ("leaf", "orchestrator")
            and type(policy["outputCap"]) is int
            and (policy["timeoutMs"] is None or type(policy["timeoutMs"]) is int)
            and (policy["agents"] is None or text_list(policy["agents"]))
        )
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def public_preview(value):
    fields = ("ref", "source", "description", "promptMode", "promptPreview", "promptTruncated",
              "provider", "model", "tools", "skills", "approvalMode")
    return {**{field: value[field] for field in fields},
            "policy": {field: value["policy"][field] for field in POLICY_FIELDS}}


def safe_preview(value, *, stored=False):
    """Whitelist, redact and bound the same representation for cards and SQLite."""
    result = public_preview(value)
    if value.get("omittedPromptDigest"):
        result["omittedPromptDigest"] = value["omittedPromptDigest"]
    if valid_integrity(value.get("integrity")):
        result["integrity"] = dict(value["integrity"])
    safe = value.get("safeForConsent", True) is True

    def authority(item):
        nonlocal safe
        if isinstance(item, list):
            if len(item) > 128:
                raise DisplayTooLarge()
            return [authority(entry) for entry in item]
        if isinstance(item, str):
            filtered = redact(item, stored=stored)[:512]
            safe = safe and filtered == item
            return filtered
        return item

    for field in ("provider", "model", "tools", "skills"):
        result[field] = authority(result[field])
    for field, item in result["policy"].items():
        result["policy"][field] = authority(item)
    result["description"] = catalog_description(result["description"], stored=stored)
    old_prompt = result["promptPreview"]
    result["promptPreview"] = display_text(redact(old_prompt, stored=stored), multiline=True)[:512]
    if old_prompt and not result["promptPreview"]:
        safe = False
    if not safe:
        result["safeForConsent"] = False
    if len(json.dumps(result, ensure_ascii=False).encode("utf-8")) > MAX_PREVIEW_BYTES:
        raise DisplayTooLarge()
    return result
