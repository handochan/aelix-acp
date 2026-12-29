"""Newline JSON-RPC ACP server backed by real `aelix --mode rpc` children."""
from __future__ import annotations

import argparse
import base64
import sqlite3
import asyncio
import contextlib
from dataclasses import dataclass
import errno
import json
from itertools import chain
import os
from pathlib import Path
import re
import shutil
import signal
import sys
import uuid
import time
import math

from .image_policy import VERIFIED_IMAGE_POLICIES
from . import __version__
from .wire.errors import (BackendError, ProtocolError, SESSION_LOCKED, TURN_FAILED_AFTER_DISPATCH,
                          fork_head_changed, require_object, require_string)
from .runtime.store import (open_store, load_preferences, history_records, legacy_permission_mode,
                            save_preferences, cache_recovered_history, delete_session, display_recorded_update,
                            with_assistant_origin, write_store)
from .runtime.controls import MODE_IDS
from .runtime.resource_identifiers import public_text_fields
from .runtime.studio_resources import SELECTION_MUTATIONS
from .runtime.studio_selections import SelectionTargetIO
from .runtime import child_relay
from .runtime import managed_extensions
from .runtime.subagents import META_KEY as SUBAGENTS_META
from .stdio import StdinReader, offer_stderr, write_diagnostic
from .wire.transport import decode_frame, encode_frame, ErrorReplies, InvalidFrame, StdoutWriter
from .runtime.extensions import run_extension_action, require_consent
from .runtime.leases import acquire as acquire_lease
from .runtime.leases import lease_path
from .runtime import (extension_relay, forks, host_bytes, manual_approval, native_history, native_sessions,
                      profile_reselection, session_instructions, session_lock, session_profile, session_relay,
                      transcript)
from .runtime.children import NESTED_TOOL_CALLS, nested_only
from .runtime.image_inputs import visible as visible_images
from .runtime.skill_commands import typed_command

from .session import CONCURRENT_CONTROLS, LONG_CONTROLS, Session, text_content, tool_call
from .wire.errors import session_changing

__all__ = ["Server", "Session", "ProtocolError", "main", "tool_call", "text_content"]
SESSION_MUTATIONS = {"session/load", "session/fork", "session/delete", "session/close", "session/prompt",
                     "session/set_mode", "session/set_model", "session/set_config_option", "_aelix/manage"}
# `_aelix/manage` actions forwarded to native control when native lists them.
# children/resume (aelix-ai #836): native resumes a stopped delegated agent in the
# foreground, as agents/run runs one, so it shares agents/run's deadline and cancel.
MANAGE_ACTIONS = frozenset({"resources/list", "resources/reload", "settings/get", "settings/set", "tools/set_active",
                            "mcp/status", "mcp/configure", "auth/status", "auth/set_api_key", "auth/login",
                            "auth/logout", "extensions/list", "agents/list", "agents/show", "agents/use",
                            "agents/run", "permissions/get", "children/notices", "children/resume",
                            *CONCURRENT_CONTROLS})
# A model can ask for a skill in its answer. Studio's Host then sends the skill as the next prompt of the same turn,
# and shows it nowhere (aelix-studio-host, aionui-conversation: response_middleware.rs, turn_continuation_policy.rs).
SKILL_PROMPT = re.compile(r"\[Skill: [^\]\n]+\]\nSkill root \(resolve every relative path in this body against it\): ")
# How long the adapter waits for the client's answer to a request it sent, unless the caller says.
CLIENT_REQUEST_SECONDS = 290
STDOUT_DRAIN_SECONDS = 1
MAX_WITHDRAWABLE_REQUESTS = 256
MAX_CANCEL_RESPONSES = 64
MAX_CANCEL_RESPONSE_ID_BYTES = 4096


@dataclass(frozen=True)
class PendingCancel:
    session: Session
    generation: int
    management_task: asyncio.Task | None
    task: asyncio.Task


class Server:
    def __init__(self, args):
        self.args = args
        self.db = open_store(args.state_dir)
        self.selection_target_io = SelectionTargetIO()
        self.initialized = False
        self.relay_enabled = False
        self.relay_ad = None  # This connection's handshake lists, the upper bound of every open reply.
        self.manual_approval_enabled = False
        self.host_bytes = None
        # Populate only with exact provider/model/API/endpoint routes that pass
        # final HTTP, Stop and log qualification with the pinned distribution.
        self.image_policies = VERIFIED_IMAGE_POLICIES
        self.active_request_ids = set()
        self.sessions = {}
        self.pending_stop_sessions = {}
        self.restarting = {}  # Sessions replacing their worker under the binding they keep.
        self.starting_ids = set()
        self.native_sessions_lock = asyncio.Lock()
        self.native_sessions_complete = False
        self.pending = {}
        self.manual_requests = {}
        self.response_limits = {}
        self.tasks = set()
        self.validation_replies = set()
        self.error_replies = ErrorReplies()
        self.cancel_tasks = {}
        self.cancel_replies = asyncio.Queue(MAX_CANCEL_RESPONSES)
        self.cancel_reply_ids = set()
        self.withdrawals = set()
        self.withdrawal_slots = asyncio.BoundedSemaphore(MAX_WITHDRAWABLE_REQUESTS)
        self.cleanup_tasks = set()
        self.closing = False  # The client is gone: sessions end without sending.
        self.input_closed = False
        self.output_lock = asyncio.Lock()
        self.output = None
        self.output_error = None
        self.run_task = None
        self.managed_extensions = getattr(args, "managed_extensions", None)

    async def send(self, message, *, before_send=None, display_count=None):
        await self._send_frame(message, before_send=before_send, display_count=display_count)

    async def _send_frame(self, payload, *, before_send=None, display_count=None):
        async with self.output_lock:
            if self.output_error is not None:
                raise self.output_error
            if self.closing:
                raise BrokenPipeError("ACP server is closing")
            raw = payload if isinstance(payload, bytes) else encode_frame(payload)
            if self.output is None:
                self.output = StdoutWriter(on_failure=self.output_failed)
            if display_count is not None:
                # This display frame remains queued if its waiter is
                # cancelled. Count it before releasing the encoding lock.
                def count_queued_frame():
                    display_count["totalFrames"] += 1

                await self.output.write(raw, after_queue=count_queued_frame)
            elif before_send is None:
                await self.output.write(raw)
            else:
                await self.output.write(raw, before_queue=before_send)

    def output_failed(self, error):
        self.output_error = error
        if self.run_task is not None and not self.closing:
            self.run_task.cancel()

    def task_done(self, tasks, task):
        tasks.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            if not self.closing and self.output_error is None:
                write_diagnostic(f"[aelix-acp] Request task failed: {type(error).__name__}")

    async def reject(self, request_id, code, message):
        response = {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}
        if request_id is not None:
            await self.error_replies.put(encode_frame(response))
        elif not self.closing and len(self.validation_replies) < 16:
            # Unidentifiable input has its own best-effort error budget.
            task = asyncio.create_task(self.send(response))
            self.validation_replies.add(task)
            task.add_done_callback(lambda done: self.task_done(self.validation_replies, done))

    def stop_session(self, params):
        session_id = require_string(params.get("sessionId"), "sessionId")
        return self.pending_stop_sessions.get(session_id) or self.session(params)

    async def admit_cancel(self, request_id, params):
        try:
            session = self.stop_session(params)
        except ProtocolError as error:
            await self.reserve_cancel_reply(request_id, error=error)
            return

        pending = self.cancel_tasks.get(session.id)
        generation = session.cancel_generation
        management = session.management_task
        if (pending is None or pending.task.done() or pending.session is not session
                or pending.generation != generation
                or (management is not None and pending.management_task is not management)):
            if not session.begin_cancel():
                await self.reserve_cancel_reply(request_id)
                return
            previous = pending.task if pending is not None and not pending.task.done() else None
            if previous is not None:
                previous.cancel()
            task = asyncio.create_task(self.run_cancel(session, generation, previous))
            self.cancel_tasks[session.id] = PendingCancel(session, generation, management, task)
            task.add_done_callback(lambda done: self.cancel_done(session.id, done))
        else:
            task = pending.task
        await self.reserve_cancel_reply(request_id, task=task)

    async def run_cancel(self, session, generation, previous):
        if previous is not None:
            # Release the previous turn's RPC wait before issuing the new Stop.
            await asyncio.gather(previous, return_exceptions=True)
        if session.cancel_generation == generation:
            await session.cancel_native()

    def cancel_done(self, session_id, task):
        pending = self.cancel_tasks.get(session_id)
        if pending is not None and pending.task is task:
            self.cancel_tasks.pop(session_id)
        if not task.cancelled() and (error := task.exception()) is not None and not self.closing:
            write_diagnostic(f"[aelix-acp] Native cancel failed: {type(error).__name__}")

    async def reserve_cancel_reply(self, request_id, *, task=None, error=None):
        if request_id is None:
            return
        # Native Stop was admitted first. Even if this producer must now
        # wait for error-output space, the native operation can proceed.
        if sys.getsizeof(request_id) > MAX_CANCEL_RESPONSE_ID_BYTES:
            await self.reject(request_id, -32000, "Cancel response ID exceeds the reservation limit")
            return
        if len(self.cancel_reply_ids) >= MAX_CANCEL_RESPONSES:
            await self.reject(request_id, -32000, "Too many pending cancel responses")
            return
        self.active_request_ids.add(request_id)
        self.cancel_reply_ids.add(request_id)
        if task is None:
            self.queue_cancel_reply(request_id, error)
        else:
            task.add_done_callback(lambda done: self.complete_cancel_reply(request_id, done))

    def complete_cancel_reply(self, request_id, task):
        if task.cancelled():
            error = ProtocolError("Cancel was superseded by newer session work", -32000)
        else:
            error = task.exception()
        self.queue_cancel_reply(request_id, error)

    def queue_cancel_reply(self, request_id, error):
        if self.closing:
            return
        response = {"jsonrpc": "2.0", "id": request_id}
        if error is None:
            response["result"] = {}
        elif isinstance(error, ProtocolError):
            response["error"] = {"code": error.code, "message": str(error)}
        else:
            response["error"] = {"code": -32603, "message": "Native cancel failed"}
        self.cancel_replies.put_nowait(response)

    async def write_cancel_replies(self):
        while True:
            response = await self.cancel_replies.get()
            request_id = response["id"]
            try:
                await self.send(response)
            except OSError:
                return  # The stdout writer has already initiated shutdown.
            finally:
                self.active_request_ids.remove(request_id)
                self.cancel_reply_ids.remove(request_id)

    def withdrawal_done(self, task):
        self.withdrawal_slots.release()
        self.task_done(self.withdrawals, task)

    async def forward_stderr(self, raw):
        if sys.stderr is not None:
            with contextlib.suppress(OSError):
                offer_stderr(sys.stderr.fileno(), raw)

    async def client_request(self, method, params, *, withdraw=False, timeout=None,
                             max_response_bytes=None, before_send=None, manual=False):
        """The client's result for one request, waited for up to `timeout` (CLIENT_REQUEST_SECONDS) seconds.

        `withdraw` (a delegated child's question, aelix-ai #612 fix round 1,
        P-LOW-1): a request the adapter stops waiting for before the client
        answered is taken back with ACP's `$/cancel_request`, which a client may
        ignore; its later answer is then dropped.
        """
        if withdraw:
            # Reserve delivery before displaying a question. Validation errors
            # cannot consume these slots, even while stdout is backed up.
            if self.withdrawal_slots.locked():
                raise ProtocolError("Too many outstanding approval requests", -32000)
            await self.withdrawal_slots.acquire()
        request_id = "acp-" + uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = future
        if max_response_bytes is not None:
            self.response_limits[request_id] = max_response_bytes
        if manual:
            self.manual_requests[request_id] = asyncio.current_task()
        try:
            frame = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
            if manual:
                if len(encode_frame(frame)) > manual_approval.MAX_CARD_BYTES:
                    raise manual_approval.CardTooLarge()
                loop = asyncio.get_running_loop()
                deadline = loop.time() + (timeout or CLIENT_REQUEST_SECONDS)
                async with asyncio.timeout_at(deadline):
                    await self.send(frame, before_send=before_send)
                    answer = await future
                    if loop.time() >= deadline:
                        raise TimeoutError
                    return answer
            if before_send is None:
                await self.send(frame)
            else:
                await self.send(frame, before_send=before_send)
            async with asyncio.timeout(timeout or CLIENT_REQUEST_SECONDS):
                return await future
        except (asyncio.CancelledError, TimeoutError):
            if withdraw and not self.closing and (manual or future.cancelled() or not future.done()):
                task = asyncio.create_task(self.send(
                    {"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": request_id}}))
                self.withdrawals.add(task)
                task.add_done_callback(self.withdrawal_done)
                withdraw = False  # The notification now owns the reserved slot.
            raise
        finally:
            if withdraw:
                self.withdrawal_slots.release()
            self.pending.pop(request_id, None)
            self.manual_requests.pop(request_id, None)
            self.response_limits.pop(request_id, None)

    def session(self, params):
        try:
            return self.sessions[require_string(params.get("sessionId"), "sessionId")]
        except KeyError:
            raise ProtocolError("Unknown session; use session/load before prompting") from None

    async def client_action(self, session, action, arguments):
        metadata = getattr(self, "client_capabilities", {}).get("_meta") or {}
        if metadata.get("aelix/clientActions") is not True:
            raise ProtocolError(f"/{action} requires Aelix Studio's client-action integration", -32004,
                                {"kind": "client_action_required", "action": action})
        return await self.client_request("_aelix/client_action", {"sessionId": session.id, "action": action, "arguments": arguments})

    async def extension_action(self, session, arguments):
        return await run_extension_action(self, session, arguments)

    async def branch_session(self, session, arguments):
        if "sessions/branch" not in session.controls.capabilities.get("methods", []):
            raise ProtocolError("Aelix runtime does not support non-destructive branching", -32004)
        guarded = session.native_lock_errors()
        worker = session.proc
        original = (session.state.get("sessionFile"), session.state.get("sessionId"))
        settled = False
        keep_worker = not guarded
        try:
            try:
                result = await session.rpc("aelix_control", method="sessions/branch", params=arguments,
                                           _timeout=getattr(self.args, "command_timeout", 600) or None)
            except ProtocolError as error:
                # A refusal confirms the outcome. Timeout and stream loss leave it unknown.
                settled = isinstance(error, BackendError) or error.code == SESSION_LOCKED
                raise
            settled = True
            if guarded and not await session.verify_branch_binding(worker, original):
                settled = False
                raise ProtocolError("Aelix did not return to the original session", -32603)
            if result.get("cancelled"):
                keep_worker = True
                return result
            filename = result.get("sessionFile")
            if not isinstance(filename, str) or not Path(filename).is_file():
                raise ProtocolError("Aelix did not persist the new branch", -32603)
            identifier = str(uuid.uuid4())
            preferences = load_preferences(self.db, session.id)
            preferences.pop("config", None)
            preferences.pop("forkProjection", None)
            preferences.pop("forkHead", None)
            preferences["backendMessageCount"] = 1

            def save_branch(db):
                db.execute("INSERT INTO sessions VALUES(?,?,?,?,?,?)", (identifier, session.cwd, self.args.profile,
                           filename, result.get("title") or "Aelix branch", int(time.time())))
                save_preferences(db, identifier, preferences)

            await write_store(self.args.state_dir, save_branch)
            await session.controls.refresh()
            await session.restore_tools()
            await session.save()
            keep_worker = True
            return {"sessionId": identifier, "parentSessionId": session.id}
        except Exception:
            if guarded and settled:
                # Native can publish a branch even when its return switch fails.
                keep_worker = await session.verify_branch_binding(worker, original)
            raise
        finally:
            if not keep_worker:
                await session.close()

    async def native_history(self, session):
        messages = await session.read_native_history()
        rows, count = [], 0
        try:
            for position, message in enumerate(messages):
                rows.append(transcript.Row({"entryId": position}, message.get("role"), []))
                for update in self.native_message_updates(session, message):
                    count += 1
                    if count > native_history.MAX_UPDATES:
                        raise native_history.InvalidHistory
                    rows[-1].updates.append(update)
                await asyncio.sleep(0)
        except (native_history.InvalidHistory, UnicodeError):
            raise native_history.unavailable() from None
        transcript.occurrences(rows, session.id)
        updates = [update for row in rows for update in row.updates]
        if updates:
            try:
                recorded = (with_assistant_origin(update, "model") for update in updates)
                await cache_recovered_history(self.args.state_dir, session.id, recorded)
            except (OSError, sqlite3.Error, ValueError):
                raise native_history.unavailable() from None
        return updates

    def chat_updates(self, session, message, position):
        """What the chat shows of a stored message: of a user's, what the user typed.

        That is nothing, so an empty entry, for a prompt that the Host wrote.
        """
        blocks = native_history.content_blocks(message) if message.get("role") == "user" else ()
        if blocks and blocks[0].get("type") == "text":
            text = native_history.string(blocks[0].get("text"))
            if session.private_host and SKILL_PROMPT.match(text):
                return ()
            if (typed := typed_command(text)) is not None:
                message = {**message, "content": [{**blocks[0], "text": typed}, *blocks[1:]]}
        return self.native_message_updates(session, message, canonical=True, position=position)

    def native_message_updates(self, session, message, *, canonical=False, position=None):
        role = message.get("role")
        if role not in ("user", "assistant", "toolResult"):
            return  # Harness-only messages aren't transcript rows.
        if role == "toolResult":
            call_id = native_history.tool_identity(message.get("tool_call_id") or message.get("toolCallId"))
            yield {"sessionUpdate": "tool_call_update", "toolCallId": call_id,
                   "status": "failed" if message.get("is_error") or message.get("isError") else "completed",
                   "content": native_history.tool_content(message)}
            return
        kind = "user_message_chunk" if role == "user" else "agent_message_chunk"
        has_text = False
        blocks, marker = native_history.content_blocks(message), None
        if canonical and session.private_host and (shown := visible_images(message, position or {})) is not None:
            blocks, marker = shown
        for block in blocks:
            block_type = block.get("type")
            if role == "assistant" and block_type == "toolCall":
                call_id = native_history.tool_identity(block.get("tool_call_id") or block.get("id"))
                name = native_history.tool_identity(block.get("tool_name") or block.get("name"))
                args = block.get("input") if canonical else None
                omitted = block.get("argumentsOmitted") is True
                if isinstance(args, dict) and len(json.dumps(args).encode()) > native_history.TOOL_CONTENT_BYTES:
                    args, omitted = None, True
                update = {"sessionUpdate": "tool_call", **tool_call(
                    call_id, name, args if isinstance(args, dict) else {}, session.cwd, "in_progress")}
                if omitted:
                    update["content"] = native_history.omitted_tool_content(native_history.TOOL_ARGUMENTS_OMITTED)
                yield update
                has_text = False
            elif canonical and block_type == "thinking":
                thought = native_history.string(block.get("thinking", ""))
                for offset in range(0, len(thought), native_history.TEXT_CHUNK):
                    yield {"sessionUpdate": "agent_thought_chunk",
                           "content": native_history.text_block(thought[offset:offset + native_history.TEXT_CHUNK])}
                has_text = False
            elif parts := native_history.display_parts(block):
                if has_text and block_type == "text":
                    yield {"sessionUpdate": kind, "content": native_history.text_block("\n")}
                has_text = block_type == "text"
                # JSON escapes can take six bytes. Keep outbound frames small
                # even when a single native text block spans many MiB.
                for text in parts:
                    for offset in range(0, len(text), native_history.TEXT_CHUNK):
                        yield {"sessionUpdate": kind,
                               "content": native_history.text_block(text[offset:offset + native_history.TEXT_CHUNK])}
        if marker is not None:
            yield {"sessionUpdate": kind, "content": native_history.text_block("\n\n" + marker if blocks else marker)}

    async def replay_history(self, session):
        await session.live_history.flush()
        recorded = ((store, sequence, display_recorded_update(update, protected=session.private_host))
                    for store, sequence, update in history_records(self.db, session.id))
        nesting = session.declares(NESTED_TOOL_CALLS)
        if session.transcript_enabled():
            snapshot = await transcript.read(
                session.rpc, lambda message, position: self.chat_updates(session, message, position),
                newest=transcript.NEWEST_MESSAGES if session.transcript_pages() else None)
            session.require_live_worker()
            async for update in transcript.reconcile(snapshot, recorded, session_id=session.id, nesting=nesting):
                if session.private_host:
                    update = {key: value for key, value in update.items() if key != "rawOutput"}
                await session.notify("session/update", {"sessionId": session.id, "update": update})
                await asyncio.sleep(0)
            return snapshot.marker
        display = (transcript.display_update(update) for _, _, update in recorded
                   if transcript.result_link(update) is None)
        if (first := next(display, None)) is not None:
            for update in chain((first,), display):
                if not nesting and nested_only(update):
                    continue
                if session.private_host:
                    update.pop("rawOutput", None)
                await session.notify("session/update", {"sessionId": session.id, "update": update})
        elif not session.fork_projection:
            for update in await self.native_history(session):
                await session.notify("session/update", {"sessionId": session.id, "update": update})
                await asyncio.sleep(0)
        return None

    async def older_history(self, session, params):
        """The messages in front of one that the client already has, in the form of a replay."""
        if not session.transcript_pages():
            raise ProtocolError("Older history was not negotiated", -32601)
        entry_id = require_string(params.get("beforeEntryId"), "beforeEntryId")
        limit = params.get("limit", transcript.PAGE_MESSAGES)
        if type(limit) is not int or not 1 <= limit <= transcript.MAX_PAGE_MESSAGES:
            raise ProtocolError(f"limit must be an integer from 1 to {transcript.MAX_PAGE_MESSAGES}")
        await session.live_history.flush()
        recorded = [(store, sequence, display_recorded_update(update, protected=session.private_host))
                    for store, sequence, update in history_records(self.db, session.id, tools_only=True)]
        page = await transcript.read_before(
            session.rpc, lambda message, position: self.chat_updates(session, message, position), entry_id, limit)
        updates = []
        async for update in transcript.reconcile(page, recorded, session_id=session.id,
                                                 nesting=session.declares(NESTED_TOOL_CALLS), older=True):
            updates.append({key: value for key, value in update.items() if key != "rawOutput"}
                           if session.private_host else update)
        return {**page.marker, "updates": updates}

    async def fork_head(self, params):
        parent = require_string(params.get("sessionId"), "sessionId")
        cwd = str(Path(require_string(params.get("cwd"), "cwd")).expanduser().resolve())
        mcp = params.get("mcpServers", [])
        if not isinstance(mcp, list):
            raise ProtocolError("mcpServers must be an array")
        if any(key in params for key in ("entryId", "lastTurnId", "anchor")):
            raise ProtocolError("An earlier fork point must be given in _meta")
        metadata = require_object(params.get("_meta") or {}, "_meta")
        binding_id = session_relay.open_binding(metadata) if self.relay_enabled else None
        point = forks.requested_point(metadata)
        expected_head = metadata.get(forks.EXPECTED_HEAD)
        if point is None and (not isinstance(expected_head, str) or not expected_head
                              or len(expected_head) > forks.MAX_REFERENCE):
            raise fork_head_changed()
        row = self.db.execute("SELECT cwd,profile,file FROM sessions WHERE id=?", (parent,)).fetchone()
        if not row or row[:2] != (cwd, self.args.profile) or not Path(cwd).is_dir():
            raise ProtocolError("Saved session does not match this workspace and profile")
        filename = row[2]
        if not filename or not Path(filename).is_file():
            raise ProtocolError("No persisted Aelix session file is available to fork")
        await write_store(self.args.state_dir, forks.recover, self.args.state_dir, parent)
        if len(self.sessions) + len(self.starting_ids) >= getattr(self.args, "max_sessions", 16):
            raise ProtocolError("Session limit reached; close a session first", -32000)

        identifier = str(uuid.uuid4())
        session = Session(self, identifier, cwd)
        session.studio_resources.starting_binding = binding_id
        session.client_mcp = mcp
        session.instructions = session_instructions.requested(metadata)
        preferences = load_preferences(self.db, parent)
        head = preferences.pop("forkHead", None)
        if point is not None:
            cut = {"point": forks.resolve_point(self.db, parent, point)}
            # The parent measured its current head, which can be beyond this cut.
            preferences.pop("lastContextMeasurement", None)
        elif not isinstance(head, dict) or head.get("id") != expected_head or not isinstance(head.get("sha256"), str):
            raise fork_head_changed()
        else:
            cut = {"expectedSha256": head["sha256"]}
        saved_mode = legacy_permission_mode(self.db, parent)
        if saved_mode is not None:
            preferences.setdefault("permission_mode", saved_mode)
        with contextlib.ExitStack() as stack:
            peer = None
            try:
                stack.enter_context(acquire_lease(self.args.state_dir, parent))
            except ProtocolError as error:
                if error.code != SESSION_LOCKED:
                    raise
                # A sibling ACP worker can retain the writer lease while idle.
                # Native checks the compatible marker at the snapshot boundary.
                peer = str(lease_path(self.args.state_dir, parent, "fork-peer-v1").resolve())
            self.starting_ids.add(identifier)
            try:
                session.lease = acquire_lease(self.args.state_dir, identifier)
                draft = await write_store(self.args.state_dir, forks.reserve, self.args.state_dir,
                                          identifier, parent, filename)
                async with session.publication_lock:
                    await session.start(fork_source={**draft, **cut, "file": filename, "peer": peer, "sessionId": parent},
                                        fork_preferences=preferences)
                    await session.commands()
                    result = {"sessionId": identifier, **session.selectors()}
                    await session.save(session.fork_history(), live=True)
                    if restore_operation := session.studio_resources.restore_operation:
                        restore_operation.require_restore_current()
                    self.sessions[identifier] = session
                try:
                    forks.receipt_path(self.args.state_dir, identifier).unlink(missing_ok=True)
                except OSError:
                    write_diagnostic("[aelix-acp] Could not remove committed fork receipt")
            except BaseException:
                # Retain the draft's lifetime lease through shutdown and rollback.
                lease, session.lease = session.lease, None
                try:
                    await session.close()
                    if lease is not None:
                        await write_store(self.args.state_dir, forks.discard, self.args.state_dir, identifier)
                except (OSError, ValueError, sqlite3.Error, ProtocolError):
                    raise forks.cleanup_pending() from None
                finally:
                    if lease is not None:
                        lease.close()
                raise
            finally:
                self.starting_ids.discard(identifier)
        return child_relay.bind_session(session, result, binding_id)

    async def close_session(self, session):
        # Defense in depth: normal dispatch acquires the activity lease first
        # and rejects a conflicting request before it reaches this check.
        if session.mutation_lock.locked():
            raise ProtocolError("Session is busy", -32000)
        async with session.mutation_lock:
            await session.close()
            # A failed compaction recovery can retain an already-closed
            # session for retry. An explicit close releases that handle too.
            if self.sessions.get(session.id) is session:
                self.sessions.pop(session.id)
        return {}

    async def dispatch(self, method, params, *, response_id=None):
        require_object(params)
        if handler := session_relay.RESOURCE_REQUESTS.get(method):
            resource = method.removeprefix(session_relay.METHOD_PREFIX)
            return await self.relay_request(handler, params, response_id=response_id,
                                            manual=resource in manual_approval.LIVE_METHODS)
        if child_relay.negotiated(self) and (handler := child_relay.REQUESTS.get(method)):
            return await self.child_request(handler, params, response_id)
        if handler := session_relay.REQUESTS.get(method):
            return await self.relay_request(handler, params, through_restart=method == session_relay.LOOKUP_METHOD)
        if self.host_bytes is not None and (handler := session_relay.IMAGE_REQUESTS.get(method)):
            return await self.relay_request(handler, params)
        if self.managed_extensions is not None and (handler := extension_relay.REQUESTS.get(method)):
            return await self.relay_request(handler, params, response_id=response_id,
                                            manual=method == extension_relay.SET, through_restart=True)
        if method.startswith(session_relay.METHOD_PREFIX):
            raise ProtocolError("Unsupported session relay method.", -32601)
        if method == "_aelix/manage" and isinstance(params.get("action"), str) and params["action"] in CONCURRENT_CONTROLS:
            # aelix-ai #612: neither the activity lease nor mutation_lock, which a
            # running session/prompt or agents/run holds (Session.intervene).
            return await self.intervene(params)
        if method in SESSION_MUTATIONS:
            session_id = require_string(params.get("sessionId"), "sessionId")
            live = self.sessions.get(session_id)
            candidate = self.pending_stop_sessions.get(session_id) or live
            close_requested = method == "session/close" or (
                method == "_aelix/manage" and params.get("action") == "sessions/close")
            if close_requested and candidate is not None:
                candidate.studio_resources.retire_approval()
            if method == "session/load":
                replacement = session_relay.open_binding(params.get("_meta")) if self.relay_enabled else None
                cwd = params.get("cwd")
                if (candidate is not None and isinstance(cwd, str)
                        and str(Path(cwd).expanduser().resolve()) == candidate.cwd):
                    resources = candidate.studio_resources
                    binding = resources.binding()
                    if replacement is not None and binding is not None and replacement != binding:
                        resources.retire_replaced_approval(replacement)
                        if child_relay.negotiated(self):
                            candidate.void_questions(lambda _key: True)
                    else:
                        resources.retire_pre_dispatch_writes()
            if (live is not None and method == "_aelix/manage" and params.get("action") == "resources/reload"
                    and isinstance(params.get("arguments", {}), dict)
                    and live.studio_resources.supports("resources/reload")):
                live.studio_resources.retire_pre_dispatch_writes()
            pending_open = live is not None and live.studio_resources.restore_operation is not None
            if pending_open or (method in ("session/load", "session/delete", "session/close")
                                and session_id in self.starting_ids):
                raise ProtocolError("Session is already starting", -32000)
            registered = session_id in self.sessions or self.db.execute(
                "SELECT 1 FROM sessions WHERE id=?", (session_id,)).fetchone()
            if not registered and method == "session/load" and isinstance(params.get("cwd"), str) and await write_store(
                    self.args.state_dir, native_sessions.adopt, session_id,
                    str(Path(params["cwd"]).expanduser().resolve()), self.args.profile):
                try:
                    with acquire_lease(self.args.state_dir, session_id, purpose="activity"):
                        return await self.dispatch_request(method, params)
                except BaseException:
                    # Another adapter can have opened it meanwhile. That one holds the lease and the record.
                    with contextlib.suppress(ProtocolError), acquire_lease(self.args.state_dir, session_id):
                        await write_store(self.args.state_dir, native_sessions.release, session_id)
                    raise
            if registered:
                action = params.get("action")
                selection_write = (live is not None and method == "_aelix/manage"
                                   and isinstance(action, str) and action in SELECTION_MUTATIONS)
                selection_operation = None
                selection_admission = contextlib.nullcontext()
                if selection_write:
                    resources = live.studio_resources
                    if live.mutation_lock.locked() or resources.waiting_operation is not None or live.stop_pending():
                        raise ProtocolError("Session is busy", -32000)
                    selection_operation = profile_reselection.Operation(resources)
                    selection_admission = resources.selection_write(selection_operation)
                async with selection_admission:
                    # A prompt can be admitted while this writer waits. Never
                    # wait for its mutation lock with the selection lock held.
                    if selection_write and (live.mutation_lock.locked() or live.changing or live.stop_pending()):
                        raise ProtocolError("Session is busy", -32000)
                    with acquire_lease(self.args.state_dir, session_id, purpose="activity"):
                        readback = method == "_aelix/manage" and action in (
                            "resources/list", "agents/list", "agents/show", "mcp/status", "permissions/get",
                        )
                        if (live is not None and live.studio_resources.uncertain and not readback
                                and method not in {"session/load", "session/close", "session/delete"}):
                            raise ProtocolError("Reopen the session to recover its profile and tool state.", -32004)
                        if selection_operation is not None:
                            return await self.dispatch_request(method, params, selection_operation=selection_operation)
                        return await self.dispatch_request(method, params)
            if method == "session/fork":
                raise ProtocolError("Saved session does not match this workspace and profile")
        return await self.dispatch_request(method, params)

    async def relay_request(self, handler, params, *, manual=False, through_restart=False, **kwargs):
        """One request of the session's current binding.

        A session that replaces its own worker keeps its binding. A handler that answers
        for that window by itself is served `through_restart`. Any other is refused.
        """
        if not self.relay_enabled:
            raise ProtocolError("Session relay was not negotiated.", -32601)
        fields = {"sessionId", "bindingId", "payload"}
        if manual and "_meta" in params:
            fields.add("_meta")
        session_relay.require_fields(params, fields)
        session_id = require_string(params["sessionId"], "sessionId")
        binding_id = require_string(params["bindingId"], "bindingId")
        restarting = self.restarting.get(session_id) if through_restart else None
        session = restarting or self.sessions.get(session_id)
        relay = session.input_relay if session is not None else None
        if (relay is None or relay.binding_id != binding_id
                or session.studio_resources.retired_binding == binding_id
                or (restarting is None and (session_id in self.starting_ids
                                            or session.studio_resources.restore_operation is not None))):
            raise ProtocolError("Session relay binding is unavailable.", session_relay.SCOPE_DENIED)
        if "response_id" in kwargs:
            session_relay.validate_response_id(kwargs["response_id"])
        if manual and self.manual_approval_enabled and relay.manual_ready:
            kwargs["manual_operation"] = manual_approval.live_operation(params.get("_meta"))
        return await handler(relay, params["payload"], **kwargs)

    async def child_request(self, handler, params, response_id):
        """One S3 request, in the binding the open reply granted it to (ACP #66).

        Outside the activity lease and mutation_lock, as the direct children actions
        are. A binding whose worker is being replaced is still the caller's, so its
        handlers answer for it.
        """
        session_relay.require_fields(params, {"sessionId", "bindingId", "payload"})
        session_id = require_string(params["sessionId"], "sessionId")
        binding_id = require_string(params["bindingId"], "bindingId")
        session = self.sessions.get(session_id) or self.restarting.get(session_id)
        relay = session.input_relay if session is not None else None
        if (relay is None or relay.binding_id != binding_id or relay.children is None
                or not relay.children.announced or session.studio_resources.retired_binding == binding_id):
            raise child_relay.scope_denied()
        session_relay.validate_response_id(response_id)
        return await handler(relay.children, params["payload"], response_id=response_id)

    async def intervene(self, params):
        session_id = require_string(params.get("sessionId"), "sessionId")
        arguments = require_object(params.get("arguments", {}), "arguments")
        if session_id in self.starting_ids:
            raise session_changing()
        session = self.session(params)
        if session.studio_resources.restore_operation is not None:
            raise session_changing()
        if params["action"] not in session.controls.capabilities.get("methods", []):
            raise ProtocolError("Unsupported management action")
        return await session.intervene(params["action"], arguments)

    async def dispatch_request(self, method, params, *, selection_operation=None):
        if method == "initialize":
            if self.initialized:
                raise ProtocolError("Already initialized", -32600)
            if type(params.get("protocolVersion")) is not int or params.get("protocolVersion") < 1:
                raise ProtocolError("protocolVersion must be a positive integer")
            capabilities = params.get("clientCapabilities", {})
            require_object(capabilities, "clientCapabilities")
            if capabilities.get("_meta") is not None:
                require_object(capabilities["_meta"], "clientCapabilities._meta")
            forks.recover(self.db, self.args.state_dir)
            self.initialized = True
            self.client_capabilities = capabilities
            relay_ad = extension_relay.advertise(session_relay.advertisement(capabilities), self.managed_extensions)
            self.relay_enabled = relay_ad is not None
            relay_ad = self.relay_ad = child_relay.advertise(relay_ad, capabilities)
            self.manual_approval_enabled = self.relay_enabled and manual_approval.offered(capabilities)
            if self.relay_enabled and host_bytes.offered(capabilities):
                self.host_bytes = host_bytes.HostBytes(self)
            return {"protocolVersion": 1,
                    "agentInfo": {"name": "aelix-acp", "title": f"Aelix {self.args.profile.title()}", "version": __version__},
                    "agentCapabilities": {"loadSession": True, "promptCapabilities": {"embeddedContext": True, "image": True},
                                          "mcpCapabilities": {"http": True, "sse": True},
                                          "sessionCapabilities": {"list": {"_meta": {native_sessions.META: 1}},
                                                                  "delete": {}, "close": {},
                                                                  "fork": {"_meta": {forks.EXPECTED_HEAD: 1, forks.POINT: 1}}},
                                          "_meta": {SUBAGENTS_META: {"version": 1, "on": "tool_call_update"},
                                                    **({session_relay.META_KEY: relay_ad} if relay_ad else {}),
                                                    **({manual_approval.META_KEY: manual_approval.VERSION}
                                                       if self.manual_approval_enabled else {}),
                                                    **({host_bytes.META_KEY: {"version": 1}} if self.host_bytes else {}),
                                                    transcript.META: transcript.PAGES,
                                                    session_instructions.META: session_instructions.VERSION,
                                                    session_profile.META: session_profile.VERSION,
                                                    "aelix/errors": {"sessionLocked": SESSION_LOCKED, "turnFailedAfterDispatch": TURN_FAILED_AFTER_DISPATCH}}},
                    "_meta": {"aelix/control": {"version": 1, "methods": ["_aelix/capabilities", "_aelix/manage"],
                              "clientActionCapability": "aelix/clientActions"},
                              **({managed_extensions.META: {"version": managed_extensions.VERSION}}
                                 if self.managed_extensions is not None else {})}, "authMethods": []}
        if method == "session/fork":
            return await self.fork_head(params)
        if method in ("session/new", "session/load"):
            binding_id = session_relay.open_binding(params.get("_meta")) if self.relay_enabled else None
            cwd = str(Path(require_string(params.get("cwd"), "cwd")).expanduser().resolve())
            if not isinstance(params.get("mcpServers", []), list):
                raise ProtocolError("mcpServers must be an array")
            instructions = session_instructions.requested(params.get("_meta"))
            profile = session_profile.requested(params.get("_meta")) if method == "session/new" else None
            if not Path(cwd).is_dir():
                raise ProtocolError("Session cwd must be an existing directory")
            session_file = None
            index_snapshot = None
            if method == "session/load":
                session_id = require_string(params.get("sessionId"), "sessionId")
                row = self.db.execute("SELECT cwd,profile,file FROM sessions WHERE id=?", (session_id,)).fetchone()
                if not row or row[0] != cwd or row[1] != self.args.profile:
                    raise ProtocolError("Saved session does not match this workspace and profile")
                index_snapshot = row
                session_file = row[2]
                if not session_file or not Path(session_file).is_file():
                    preferences = load_preferences(self.db, session_id)
                    if preferences.get("backendMessageCount") == 0:
                        session_file = None
                    else:
                        raise ProtocolError("No persisted Aelix session file is available")
            else:
                session_id = str(uuid.uuid4())
            if session_id not in self.sessions and len(self.sessions) + len(self.starting_ids) >= getattr(self.args, "max_sessions", 16):
                raise ProtocolError("Session limit reached; close a session first", -32000)
            previous = self.sessions.get(session_id)
            if previous and previous.mutation_lock.locked():
                raise ProtocolError("Session is busy; cancel its turn before loading", -32000)
            self.starting_ids.add(session_id)
            session = None
            snapshot = None
            try:
                session = Session(self, session_id, cwd,
                                  initial_mode=getattr(self.args, "permission_mode", "default") if method == "session/new" else None)
                session.index_snapshot = index_snapshot
                session.client_mcp = params.get("mcpServers", [])
                session.instructions = instructions
                session.opening_profile = profile
                if method == "session/load":
                    self.pending_stop_sessions[session_id] = session
                    session.studio_resources.opening_load = True
                    if transcript.offered(getattr(self, "client_capabilities", {})):
                        session.load_display_frames = {"totalFrames": 0}
                session.studio_resources.starting_binding = binding_id
                if previous:
                    self.sessions.pop(session_id, None)
                    await previous.close()
                async with session.publication_lock:
                    await session.start(session_file)
                    session.studio_resources.opening_load = False
                    await session.commands()
                    if method == "session/load":
                        if not session.in_team:
                            snapshot = await self.replay_history(session)
                        await session.publish_context_usage()
                        await session.save(live=True)
                    await session.publish_recovery_warnings()
                    await session.live_history.flush()
                    if restore_operation := session.studio_resources.restore_operation:
                        restore_operation.require_restore_current()
                    session.require_live_worker()
                    self.sessions[session_id] = session
            except BaseException:
                if self.sessions.get(session_id) is session:
                    self.sessions.pop(session_id, None)
                if session:
                    await (session.close() if profile is None else session.discard())
                raise
            finally:
                self.pending_stop_sessions.pop(session_id, None)
                self.starting_ids.discard(session_id)
            result = {**session.selectors(), **({"sessionId": session_id} if method.endswith("new") else {})}
            if snapshot is not None:
                session.load_display_frames.update(snapshot)
                result["_meta"][transcript.META] = session.load_display_frames
            else:
                session.load_display_frames = None
            return child_relay.bind_session(session, result, binding_id)
        if method == "session/close":
            return await self.close_session(self.session(params))
        if method == "session/delete":
            session_id = require_string(params.get("sessionId"), "sessionId")
            row = self.db.execute("SELECT profile FROM sessions WHERE id=?", (session_id,)).fetchone()
            if row is None or row[0] != self.args.profile:
                raise ProtocolError("Unknown session")
            live = self.sessions.get(session_id)
            if live and live.mutation_lock.locked():
                raise ProtocolError("Session is busy; cancel its turn before deleting", -32000)
            lease = live.lease if live and live.lease else acquire_lease(self.args.state_dir, session_id)
            if live:
                live.lease = None  # Hold the lease across native close and SQL deletion.
            close_completed = False
            self.starting_ids.add(session_id)
            try:
                async with (live.mutation_lock if live else asyncio.Lock()):
                    if live:
                        await live.close()
                        close_completed = True
                    await write_store(self.args.state_dir, delete_session, session_id)
                    if live is not None and self.sessions.get(session_id) is live:
                        self.sessions.pop(session_id)
            except BaseException:
                # A retained handle with a completed close cannot release a returned lease.
                if live and not close_completed and self.sessions.get(session_id) is live:
                    live.lease, lease = lease, None
                raise
            finally:
                if lease:
                    lease.close()
                self.starting_ids.discard(session_id)
            return {}
        if method == "session/list":
            table, clauses, values = "sessions", ["profile=?"], [self.args.profile]
            if native := native_sessions.requested(params):
                table, clauses, values = "native_sessions", ["offered"], []
                if not params.get("cursor"):
                    await native_sessions.refresh(self)
            if params.get("cwd"):
                clauses.append("cwd=?")
                values.append(str(Path(require_string(params["cwd"], "cwd")).expanduser().resolve()))
            if params.get("cursor"):
                try:
                    cursor = require_string(params["cursor"], "cursor")
                    if len(cursor) > 512:
                        raise ValueError()
                    updated, identifier = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
                    if type(updated) is not int or not isinstance(identifier, str):
                        raise ValueError()
                except (ValueError, TypeError):
                    raise ProtocolError("Invalid session cursor") from None
                clauses.append("(updated < ? OR (updated = ? AND id < ?))")
                values.extend([updated, updated, identifier])
            rows = self.db.execute(f"SELECT id,cwd,title,updated FROM {table} WHERE " + " AND ".join(clauses) +
                                   " ORDER BY updated DESC,id DESC LIMIT 101", values).fetchall()
            from datetime import datetime, timedelta, timezone
            # `fromtimestamp` asks the C library, and that of Windows refuses times after the year 3000.
            epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
            result = {"sessions": [{"sessionId": r[0], "cwd": r[1], "title": r[2],
                       "updatedAt": (epoch + timedelta(seconds=r[3])).isoformat()} for r in rows[:100]]}
            if len(rows) > 100:
                row = rows[99]
                result["nextCursor"] = base64.urlsafe_b64encode(json.dumps([row[3], row[0]]).encode()).decode().rstrip("=")
            if native:
                result["_meta"] = {native_sessions.META: {"complete": self.native_sessions_complete}}
            return result
        if method == "session/prompt":
            session = self.session(params)
            if session.mutation_lock.locked():
                raise ProtocolError("Session is busy", -32000)
            async with session.mutation_lock:
                metadata = params.get("_meta") or {}
                require_object(metadata, "_meta")
                anchor = metadata.get("aelix/forkHead")
                if anchor is not None and (not isinstance(anchor, str) or not anchor or len(anchor) > 128):
                    raise ProtocolError("Invalid native fork reference")
                return await session.prompt(params.get("prompt"), metadata.get("aelix/requestId"), anchor)
        if method == "session/cancel":
            await self.stop_session(params).cancel()
            return {}
        if method in ("session/set_mode", "session/set_model", "session/set_config_option"):
            session = self.session(params)
            config_id, value = {
                "session/set_mode": ("permission_mode", params.get("modeId")),
                "session/set_model": ("model", params.get("modelId")),
                "session/set_config_option": (params.get("configId"), params.get("value")),
            }[method]
            if session.mutation_lock.locked():
                raise ProtocolError("Session is busy", -32000)
            async with session.mutation_lock:
                await session.recover_after_compaction()
                result = await session.controls.set(config_id, value)
            return result if method == "session/set_config_option" else {}
        if method == transcript.PAGE:
            return await self.older_history(self.session(params), params)
        if method == "_aelix/capabilities":
            session = self.session(params)
            return {"version": 1, "runtime": session.controls.capabilities,
                    "configOptions": session.controls.options(), "clientActionMethod": "_aelix/client_action"}
        if method == "_aelix/manage":
            session = self.session(params)
            action = require_string(params.get("action"), "action")
            arguments = require_object(params.get("arguments", {}), "arguments")
            if action == "sessions/close":
                return await self.close_session(session)
            if session.mutation_lock.locked():
                raise ProtocolError("Session is busy", -32000)
            already_cancelled = session.cancelled
            async with session.mutation_lock:
                if not session.studio_resources.uncertain:
                    if selection_operation is not None:
                        await session.studio_resources.recover_selection_write(selection_operation)
                    else:
                        await session.recover_after_compaction()
                if action == "sessions/branch":
                    return await self.branch_session(session, arguments)
                if action == "workspace/trust":
                    trusted = arguments.get("trusted")
                    if type(trusted) is not bool:
                        raise ProtocolError("trusted must be a boolean")
                    await require_consent(self, session, "Change project trust", {"cwd": session.cwd, "trusted": trusted})
                    await session.restart(trust_project=trusted)
                    return {"trusted": trusted}
                if action == "agents/enable":
                    enabled = arguments.get("enabled")
                    if type(enabled) is not bool:
                        raise ProtocolError("enabled must be a boolean")
                    if enabled and session.client_mcp:
                        raise ProtocolError("Remove this session's MCP servers before turning agent delegation on",
                                            -32004, {"kind": "delegation_excludes_mcp"})
                    await require_consent(self, session, "Change agent delegation", {"enabled": enabled})
                    await session.restart(agents_enabled=enabled)
                    return {"enabled": enabled}
                if action in (managed_extensions.LIST, managed_extensions.SET):
                    if self.managed_extensions is None:
                        raise ProtocolError("Managed extensions are unavailable", -32004,
                                            {"kind": "managed_extensions_unavailable"})
                    if action == managed_extensions.LIST and not arguments:
                        return await self.managed_extensions.status(session)
                    if action == managed_extensions.SET and set(arguments) == {"extensionId", "value"}:
                        return await self.managed_extensions.set(self, session, arguments["extensionId"], arguments["value"])
                    raise ProtocolError("Invalid managed extension arguments")
                if action == "extensions/action":
                    return await self.extension_action(session, require_string(arguments["command"], "command") if "command" in arguments else arguments)
                if action not in MANAGE_ACTIONS or action not in session.controls.capabilities.get("methods", []):
                    raise ProtocolError("Unsupported management action")
                if action == "children/notices":
                    return await session.notice_turn()
                if action in SELECTION_MUTATIONS:
                    result = await self.legacy_selection_write(
                        session, action, arguments, already_cancelled, selection_operation)
                else:
                    result = await session.rpc("aelix_control", method=action, params=arguments,
                        _timeout=(getattr(self.args, "command_timeout", 600) or None) if action in LONG_CONTROLS else 60)
                if action == "mcp/configure" and session.delegating != session.may_delegate:
                    await session.restart()
                    result = await session.rpc("aelix_control", method="mcp/status", params={})
                if action == "tools/set_active":
                    session.active_tools = result["activeTools"]
                    session.studio_resources.invalidate_pages()
                    await session.save()
                if action == "resources/reload":
                    await session.commands()
                if action == "agents/use":
                    await session.commands()
                if action in {"auth/set_api_key", "auth/login", "auth/logout", "resources/reload", "settings/set", "agents/use"}:
                    await session.controls.refresh()
                    if action == "agents/use":
                        await session.sync_profile_tools()
                    await session.save()
                    await session.update({"sessionUpdate": "config_option_update", "configOptions": session.controls.options()})
                if action in {"resources/list", "tools/set_active", "mcp/status", "mcp/configure"}:
                    return session.studio_resources.public_inventory(result)
                if action == "agents/show":
                    return session.studio_resources.public_native_profile(result)
                return result
        if method == "authenticate":
            raise ProtocolError("Configure provider authentication using the existing Aelix CLI first")
        raise ProtocolError(f"Method not supported: {method}", -32601)

    async def legacy_selection_write(self, session, action, arguments, already_cancelled, operation):
        resources = session.studio_resources
        operation = operation or profile_reselection.Operation(resources)

        def before_write():
            if session.stop_pending():
                raise profile_reselection.Stopped()
            operation.before_write(allow_cancelled=already_cancelled)

        resources.legacy_operation = operation
        try:
            if action == "mcp/configure":
                return await session.configure_mcp(arguments.get("servers"), before_write=before_write)
            if action == "resources/reload":
                return await session.reload_resources(arguments, timeout=60, before_write=before_write)
            if action == "tools/set_active":
                return await resources.legacy_tools(arguments, timeout=60, before_write=before_write)
            return await session.rpc("aelix_control", method=action, params=arguments, _timeout=60,
                                     _before_native_write=before_write)
        finally:
            resources.legacy_operation = None

    async def handle(self, message):
        request_id = message.get("id")
        replied = False
        try:
            method = message["method"]
            if request_id is None and (method in {"initialize", "session/load", "session/prompt"}
                                       or method.startswith(session_relay.METHOD_PREFIX)):
                return  # These methods are requests and require a correlated reply.
            kwargs = ({"response_id": request_id}
                      if method in session_relay.RESOURCE_REQUESTS or method in extension_relay.REQUESTS
                      or method in child_relay.REQUESTS else {})
            result = await self.dispatch(method, message.get("params") or {}, **kwargs)
            if request_id is not None:
                response = {"jsonrpc": "2.0", "id": request_id, "result": result}
                if method == session_relay.LOOKUP_METHOD:
                    response = session_relay.bounded_lookup_response(response)
                session = None
                if method in ("session/new", "session/load", "session/fork"):
                    session = self.sessions.get(result.get("sessionId") or message.get("params", {}).get("sessionId"))
                resources = getattr(session, "studio_resources", None)
                restore_operation = getattr(resources, "restore_operation", None)
                relay = session.input_relay if session is not None else None
                if relay is not None and not self.manual_approval_enabled and relay.children is None:
                    relay = None
                if restore_operation is None and relay is None:
                    await self.send(response)
                else:
                    def admit_binding():
                        if restore_operation is not None:
                            restore_operation.require_restore_current()
                            resources.restore_operation = None
                            resources.starting_binding = None
                        if relay is not None and session is not None and session.input_relay is relay:
                            relay.manual_ready = True
                            if relay.children is not None:
                                relay.children.announce()

                    try:
                        await self.send(response, before_send=admit_binding)
                    except ProtocolError:
                        await session.close()
                        raise
                replied = True
                if resources is not None:
                    resources.starting_binding = None
                if session:
                    marker = (result.get("_meta") or {}).get(transcript.META)
                    if marker is not None and marker is session.load_display_frames:
                        session.load_display_frames = None
                    # Follows the open response, so the host observes the restored policy.
                    await session.update({"sessionUpdate": "current_mode_update",
                                          "currentModeId": session.controls.permission_mode})
        except Exception as exc:
            if self.output_error is not None or self.closing:
                return
            if request_id is not None and not replied:
                error = {"code": getattr(exc, "code", -32603), "message": str(exc)}
                if method in session_relay.RESOURCE_REQUESTS or method in extension_relay.REQUESTS or (
                        method.startswith(session_relay.METHOD_PREFIX) and error["code"] == -32601):
                    error["message"] = "Outcome unknown." if error["code"] == -33100 else "Request refused."
                elif isinstance(exc, ProtocolError) and exc.data is not None:
                    error["data"] = exc.data
                params = message.get("params")
                if (method == "_aelix/manage" and isinstance(params, dict) and params.get("action") in (
                        "resources/list", "tools/set_active", "agents/show", "mcp/status", "mcp/configure")):
                    error = public_text_fields(error, "message")
                if method in child_relay.REQUESTS:
                    error = child_relay.error_fields(error["code"])  # Never native's text.
                await self.send({"jsonrpc": "2.0", "id": request_id, "error": error})
            else:
                detail = type(exc).__name__ if self.host_bytes else str(exc)
                write_diagnostic(f"[aelix-acp] {detail}")
        finally:
            self.active_request_ids.discard(request_id)

    async def start_request(self, message):
        # Starting a handler is ordered, even if readline() can immediately
        # return another buffered frame. Its I/O and completion run concurrently.
        started = asyncio.Event()

        async def handle():
            started.set()
            await self.handle(message)

        task = asyncio.create_task(handle())
        self.tasks.add(task)
        task.add_done_callback(lambda done: self.task_done(self.tasks, done))
        await started.wait()

    async def run(self):
        loop = asyncio.get_running_loop()
        self.run_task = run_task = asyncio.current_task()

        def stop():
            if not self.closing:
                run_task.cancel()

        input_deadline = None

        def end_input():
            nonlocal input_deadline
            self.input_closed = True
            self.manual_approval_enabled = False
            if input_deadline is None and not self.closing:
                input_deadline = loop.call_later(STDOUT_DRAIN_SECONDS, stop)
                self.error_replies.end_input()

        reader = StdinReader(on_eof=end_input)
        installed_signals = []
        for sig in [signal.SIGTERM, *([signal.SIGHUP] if hasattr(signal, "SIGHUP") else [])]:
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, stop)
                installed_signals.append(sig)
        cancel_writer = asyncio.create_task(self.write_cancel_replies())
        error_writer = asyncio.create_task(self.error_replies.run(self._send_frame))
        eof = False
        try:
            while line := await reader.readline():
                try:
                    message = decode_frame(line)
                except InvalidFrame as error:
                    if error.response_id in self.manual_requests:
                        future = self.pending[error.response_id]
                        if not future.done():
                            future.set_exception(ProtocolError("Invalid manual approval response"))
                    else:
                        await self.reject(error.request_id, error.code, str(error))
                    continue
                if "method" not in message:
                    future = self.pending.get(message.get("id"))
                    if future and not future.done():
                        limit = self.response_limits.get(message.get("id"))
                        if limit is not None and len(line.removesuffix(b"\n")) > limit:
                            future.set_exception(ProtocolError("Client response exceeds the byte limit"))
                        elif "error" in message:
                            error = message["error"]
                            future.set_exception(ProtocolError("Client request failed", -32603,
                                {"kind": "client_error", "code": error.get("code") if isinstance(error, dict) else None}))
                        else:
                            result = message.get("result") or {}
                            if isinstance(result, dict):
                                future.set_result(result)
                            else:
                                future.set_exception(ProtocolError("Client response result must be an object"))
                    continue
                request_id = message.get("id")
                if request_id is not None and request_id in self.active_request_ids:
                    await self.reject(request_id, -32600, "Duplicate active request id")
                    continue
                if not self.initialized and message["method"] != "initialize":
                    if request_id is not None:
                        await self.reject(request_id, -32600, "Call initialize first")
                    continue
                if message["method"] == "$/cancel_request" and request_id is None:
                    cancelled_id = message.get("params", {}).get("requestId")
                    if isinstance(cancelled_id, str) and (task := self.manual_requests.get(cancelled_id)):
                        task.cancel()
                    continue
                if message["method"] == "session/cancel":
                    await self.admit_cancel(request_id, message.get("params", {}))
                    continue
                if len(self.tasks) >= 64:
                    if request_id is not None:
                        await self.reject(request_id, -32000, "Too many concurrent requests")
                    continue
                if request_id is not None:
                    self.active_request_ids.add(request_id)
                await self.start_request(message)
            eof = True
        except EOFError:
            eof = True  # EOF observed while stdin admission was waiting on stdout.
        except asyncio.CancelledError:
            if input_deadline is None and self.output_error is None:
                raise
        finally:
            reader.close()
            self.closing = True
            self.manual_approval_enabled = False
            if input_deadline is not None:
                input_deadline.cancel()
                eof = self.output_error is None
            tasks = self.tasks | self.validation_replies | self.withdrawals
            tasks.update(pending.task for pending in self.cancel_tasks.values())
            tasks.update((cancel_writer, error_writer))
            for task in tasks:
                task.cancel()
            if self.output:
                if eof and self.output.pending:
                    remaining = (STDOUT_DRAIN_SECONDS if input_deadline is None
                                 else max(0, input_deadline.when() - loop.time()))
                    try:
                        await self.output.drain(remaining)
                    except TimeoutError:
                        self.output_error = TimeoutError(errno.ETIMEDOUT, "ACP stdout drain timed out")
                self.output.close()
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.gather(*(s.close() for s in self.sessions.values()), return_exceptions=True)
            await asyncio.gather(*list(self.cleanup_tasks), return_exceptions=True)
            self.db.close()
            self.run_task = None
            for sig in installed_signals:
                loop.remove_signal_handler(sig)
        if self.output_error is not None:
            raise self.output_error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--profile", choices=["coding", "analytics"], default="coding")
    parser.add_argument("--aelix", default=shutil.which("aelix") or str(Path.home() / ".local/bin/aelix"))
    parser.add_argument("--aelix-arg", action="append", default=[], help="Prefix argument for the Aelix executable (repeatable)")
    parser.add_argument("--analytics-extension", default=os.environ.get("AELIX_ANALYTICS_EXTENSION"))
    parser.add_argument("--state-dir", default=os.environ.get("AELIX_ACP_STATE_DIR", str(Path.home() / ".aelix/acp")))
    parser.add_argument("--max-sessions", type=int, default=16)
    parser.add_argument("--trust-project", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--enable-agents", action="store_true", help="Enable Aelix's bounded native delegation")
    parser.add_argument("--command-timeout", type=float, default=600, help="Seconds per extension command; 0 disables the deadline")
    parser.add_argument("--offline", action="store_true", help="Disable extension-manager catalog/package network access")
    parser.add_argument("--turn-timeout", type=float, default=600, help="Seconds per model turn; 0 disables this deadline")
    parser.add_argument("--permission-mode", choices=sorted(MODE_IDS), default="default",
                        help="Initial mode for new sessions; saved sessions restore their recorded mode")
    parser.add_argument("--extension-manager", help="Writable Aelix CLI used for extension package management")
    parser.add_argument("--extension", action="append", default=[], help="Explicit trusted Aelix extension path (repeatable)")
    parser.add_argument("--managed-extensions", type=managed_extensions.read_launch,
                        help="Absolute path to the Studio launch snapshot for managed extensions")
    parser.add_argument("--provider")
    parser.add_argument("--model")
    args = parser.parse_args()
    if any(arg.split("=", 1)[0] in session_lock.LAUNCH_FLAGS for arg in args.aelix_arg):
        parser.error("session writer attribution flags are reserved for Studio-managed launches")
    if args.max_sessions < 1 or args.max_sessions > 256 or any(not math.isfinite(value) or value < 0 for value in (args.turn_timeout, args.command_timeout)):
        parser.error("max-sessions must be 1..256 and timeouts must be finite and nonnegative")
    if args.managed_extensions is not None and any(
        arg.startswith("-e") or arg.split("=", 1)[0] == "--extension"
        for arg in args.aelix_arg
    ):
        parser.error("use adapter --extension for explicit extensions in managed mode")
    try:
        asyncio.run(Server(args).run())
    except (KeyboardInterrupt, BrokenPipeError, asyncio.CancelledError):
        pass
    except (sqlite3.DatabaseError, ValueError, OSError) as error:
        write_diagnostic(f"[aelix-acp] Startup or transport failed: {error}")
        raise SystemExit(2) from None


if __name__ == "__main__":
    main()
