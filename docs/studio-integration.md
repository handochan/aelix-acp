# Studio integration contract v1

Handoff for the separate `aelix-studio` project. This is an API contract,
not evidence that its UI is connected. Bundle the ACP version and exact
native release from `runtime-reference.json` together. Verify the released wheels
against its checksums. Advertise client actions only after implementing them.

## Standard ACP

1. Initialize with `protocolVersion: 1` and respect the negotiated result.
2. Create/load with absolute `cwd` and `mcpServers`.
3. Render returned `configOptions` and complete `config_option_update` catalogs.
   Legacy modes/models also exist. Model values are opaque `provider/id` strings;
   the model portion can contain `/`.
4. Use `session/set_config_option` with `sessionId`, `configId`, `value`.
   IDs: `permission_mode`, `model`, `thinking_level`, `steeringMode`,
   `followUpMode`, `autoCompactionEnabled`, `autoRetryEnabled`. Boolean options
   use string `true`/`false`. Replace the catalog after model changes.
   `permission_mode` is `default` (Ask) or `yolo`. A `current_mode_update`
   follows every new/load response with the restored mode.
   Native can run with no current model (no `defaultProvider`/`defaultModel`
   and no `--model`). `model` is then still offered with the available models,
   with `currentValue: ""` and `models.currentModelId: ""`; `""` is never a
   selectable value. Read the selection from `currentValue`: AionCore's derived
   model catalog shows an empty current value as its first (or desired) model,
   while its reconcile compares the raw `""`. `thinking_level` appears once a
   model is current, in the `config_option_update` that follows the selection.
   Model input (and `/compact`) is refused before it reaches native with
   `-32004` and
   `{kind:"model_selection_required", configId:"model", availableModels, retryable:false}`,
   after a catalog that changed meanwhile is published.
   With `availableModels: 0` there is no `model` option: configure a provider
   first. Slash commands still run, including `/model provider/id`. Native RPC
   `set_model` does not store a default model, so each new session starts
   unselected; load, worker restart and fork restore the session's own choice.
5. Render available commands, text/thought chunks, tool calls, updates, status,
   raw input/output and file locations. Answer `session/request_permission`
   with a listed option ID. Dismissal denies/cancels.
6. Send slash commands as normal prompt text. Do not execute a second client
   copy. Unknown commands fail; `//` is ordinary text.
7. Support cancel, paginated list (`nextCursor` → `cursor`) and delete.
   Delete removes ACP records, retaining native transcript files. The list
   holds sessions that ACP created or opened. For the rest see
   [Sessions created outside ACP](#sessions-created-outside-acp).

Input supports text, text embedded resources, resource links and base64
PNG/JPEG/GIF/WebP up to 8 MiB decoded per image, subject to 16 MiB frames and
model support. Audio/video and a general HTML renderer are absent.

Generate a stable turn ID before first send:

```json
{"jsonrpc":"2.0","id":10,"method":"session/prompt","params":{"sessionId":"...","prompt":[{"type":"text","text":"Inspect the project"}],"_meta":{"aelix/requestId":"client-turn-uuid"}}}
```

Reuse only for identical content. Completed duplicates return the stop result
without repeating output; reload history if output was lost. A refusal before
native work (`-32602`, `-32004`, `-32601`) is recorded too and replayed for the
same key and content, even after its cause is fixed: after choosing a model for
a `model_selection_required` refusal, send the prompt with a new request ID.
`-32006` means unresolved effects: show history and require a deliberate new
user action.
Never silently retry with a fresh key. `-32008` is changed content under one
key, `-32007` RPC timeout, `-32004` missing capability/client action or an
unmet session precondition (`model_selection_required`),
`-32000` busy/limit, `-32003` denied management approval, `-32602`
invalid parameters and `-32603` backend failure before native work started.
Use `error.data`, not parsing human error messages, when details are provided.

Two application codes sit outside the ranges JSON-RPC and ACP reserve, and are
also listed in `agentCapabilities._meta["aelix/errors"]`:

| Code | `data` | Meaning |
|---|---|---|
| `-33001` | `{kind:"session_locked", sessionId, lockedBy:"native"\|"acp", holder:"cli"\|"studio"\|null, retryable:false}` | Another writer holds the session. Reopen after that writer closes. `lockedBy` identifies the native writer lock or the adapter lease. |
| `-33002` | `{kind:"turn_failed_after_dispatch", retryable:false, cause?}` | The turn failed after native accepted work, where the failure would otherwise be `-32603`. Model calls or tool effects may have happened; do not resend automatically. |

AionCore maps both to a non-retryable protocol error, so its automatic turn
replay (only for `retryable == true`) does not run. After native work started,
a failure with a more specific code keeps that code instead of `-33002`:
`-32007` (native may have started work), `-32000`, `-32602`, `-32004`,
`-32003`, `-32006`, `-32008` or `-33001`. AionCore treats all of them as
non-retryable too. An adapter crash or closed transport has no adapter error at
all; AionCore v0.2.2 replays that turn once until handochan/aelix-studio-host#6
lands.

For a Studio-managed launch (`AELIX_ACP_STUDIO_MANAGED=1`), ACP marks the
native RPC writer with `--session-writer-kind=studio` and requests structured
lock errors with a fresh `--rpc-session-lock-errors=<nonce>`. Offer the integer
`1` in `initialize.clientCapabilities._meta["aelix/sessionLockHolder"]` to receive
a verified `holder`. ACP sends `null` for unknown holders, adapter leases
and clients without the offer. Intel Macs (`darwin-x64`) and Windows use the
generic lock text with a `null` holder in native v0.1.1. Write exclusion
remains active. The Intel attribution fix is tracked in
[aelix-ai #930](https://github.com/handochan/aelix-ai/issues/930).
Both flags are reserved in `--aelix-arg` for every ACP launch. Generic
launches use the existing native refusal text. ACP keeps the native
transcript path out of structured lock errors.
[Native control-v1](https://github.com/handochan/aelix-ai/blob/v0.1.1/docs/contracts/control-v1.md#session-lock-errors-on-opted-in-stdio-868-adr-0316)

### Native provider failures (ACP #64, Host #71)

A failed native assistant `message_end` with `stop_reason: "error"` and an
error diagnostic adds `data.cause = {kind, retryable}` to the `-33002` error.
If native supplies a structured `message.error` object, ACP reads its integer
`status` and then its `type` when the status has no mapping. The structured
object is authoritative, including when the resulting cause is `unknown`.
See [native #921](https://github.com/handochan/aelix-ai/issues/921).

The `83714045` baseline serializes failed HTTP responses, connection failures,
and stream errors into the same `error_message` field. A provider can supply
identical text in an HTTP 200 stream, including a complete SDK-formatted
diagnostic. ACP uses `unknown` for every failure on this pin that lacks
structured provenance.

| Structured HTTP status | Structured error type | ACP `data.cause.kind` |
|---|---|---|
| 400, 404, 422 | `invalid_request_error` | `provider_bad_request` |
| 401, 403 | `authentication_error`, `permission_error` | `provider_auth` |
| 429 | `rate_limit_error` | `provider_rate_limit` |
| 500–599, including 529 | `overloaded_error`, `api_error` | `provider_unavailable` |
| No mapped status | `connection_error` | `provider_network` |
| Absent or unrecognized | Absent or unrecognized | `unknown` |

The cause contains only the enum and a boolean. Both `retryable` fields are
`false` because replaying a dispatched turn could repeat model calls or tool
effects. Direct replies to standard clients keep the native diagnostic.
ACP records a generic `Request failed.` entry for dispatched failures and
records whether new assistant chunks came from model output, adapter output,
or a prompt failure. Protected replay uses that origin for new entries and
uses the old `Request failed:` prefix only for ambiguous legacy entries.
The origin marker is private to ACP storage. `session/prompt`
requires an ID. An ID-less prompt has no effect. This is the protected Studio
Host error for a structured authentication failure.

```json
{
  "code": -33002,
  "message": "Native model request failed",
  "data": {
    "kind": "turn_failed_after_dispatch",
    "retryable": false,
    "cause": {"kind": "provider_auth", "retryable": false}
  }
}
```

The host should allowlist `cause.kind` against the vocabulary above, accept
a boolean `cause.retryable`, and keep the generic turn failure for `unknown`,
absent, or unrecognized causes. Keep filtering free-form peer details on the
protected relay and use the outer `data.retryable` for turn replay decisions.
See [Host #71](https://github.com/handochan/aelix-studio-host/issues/71).

## Transcript synchronization (ACP #22, Host #4)

When the client offers transcript v1 and the native worker advertises
control-v1 `transcript/list`, ACP replays one complete projection of the
selected branch during `session/load`.
It reads and validates all pages before emitting the projection. Successful
load replies carry `_meta["aelix/transcript"]` with the completed snapshot
coordinates. A load error or a response without that marker gives the host no
snapshot to apply. Clients without the offer and older native workers use the
legacy replay path and retain its display-event history. An incomplete or
over-budget scan fails with `native_history_unavailable`. No load invokes
the model, sends a prompt, or executes a tool.

For example, these are the `update` of a replayed `session/update` and the
snapshot marker in the successful load result:

```json
{
  "sessionUpdate": "user_message_chunk",
  "content": {"type": "text", "text": "Appended in the CLI"},
  "_meta": {"aelix/transcript": {
    "source": "replay", "nativeSessionId": "native-123", "entryId": "4ad1b348",
    "parentEntryId": "a8c13400", "sequence": 3, "role": "user", "part": 0
  }}
}
```

```json
{"_meta": {"aelix/transcript": {
  "version": 1, "nativeSessionId": "native-123", "leafId": "c8434a01",
  "totalMessages": 4, "totalFrames": 4, "recovered": false
}}}
```

The optional nonnegative integer `totalFrames` counts the display
`session/update` notifications emitted during the completed load, including native
parts, synthetic tool cards, adapter display updates and recovery warnings.
It excludes lifecycle updates such as the command catalog and context usage. When present,
the client must check that it received that many replay frames. Older
adapters can omit it, so clients still verify the native entry count and
contiguous parts. A present marker with a frame count mismatch gives the host
no snapshot to apply.

A replayed prompt-failure entry counts as one display frame. Protected replay
keeps the stored adapter coordinates when it replaces the diagnostic text
with `Request failed.` Legacy failure entries without adapter coordinates
are available through legacy replay. Structured provider causes belong to
`session/prompt` error replies and are outside the load projection.

The durable key is `(nativeSessionId, entryId)`. Sequence is the one-based
native message ordinal on the selected path. Siblings can share an ordinal,
and forks use a new native session ID. Parts start at zero for each entry and
are emitted in order. One assistant entry can contain text, thoughts and tool
calls. A result is a separate `toolResult` entry, projected to the related
card's terminal `tool_call_update`. Every native entry has at least one
update, including empty or unencodable rows. Image blocks use display
placeholders. On a Host connection, images that arrived during a run use the
block in [Running images](running-images.md#outcome-after-a-reload-and-images-in-the-history)
instead. Bounded display projections can omit oversized tool inputs or
results. The same snapshot replays the same keys and order on each load. One
load includes each logical entry once, even where ACP had already recorded
its content or a terminal result. A valid empty snapshot has
`totalMessages: 0`; a damaged but readable native path sets `recovered: true`.

The adapter advertises support in `agentCapabilities._meta["aelix/transcript"]`
as `{"version":1,"pages":1}`. The `pages` field belongs to
[long sessions](#long-sessions). The native `v0.1.1` release includes aelix-ai #655 and offers
`transcript/list` on eligible writer-owned CLI-RPC bindings. Host #4 requires
both the adapter offer and the session capability to apply replay.

Offer `{"version":1}` in `clientCapabilities._meta["aelix/transcript"]`.
Each successful `session/new` or `session/load` with a supporting native worker
reports `_meta["aelix/transcriptCapability"] = {"version":1}`. Its absence
indicates legacy behavior for that session. The session capability is distinct
from the completed snapshot marker, which appears only after canonical replay.

**An agent of a Team offers no transcript.** Native has what the agent got, and
in a Studio Team that is not what the chat shows: the Host puts the Team's
instructions around the words of the user, and wakes the agents with notices of
its own. A projection of native's history would show these texts instead of the
user's messages, and drop the messages it cannot match. The Host has the right
rows itself. So a session whose request names the MCP server `aionui-team`,
which the Host reserves for its Teams, reports no `aelix/transcriptCapability`,
its live updates carry no transcript coordinates, and `session/load` brings no
history (`Session.in_team`). ACP still records the coordinates, so the same
native session opened as an ordinary chat has its transcript.
`_aelix/transcript/page` still answers, for a Team chat that an earlier adapter
has filled from a transcript. A turn that a terminal client makes in such a
session does not appear in the Team's chat. A load also ends no step there that
was running when the Host was closed, as the replay does for other chats. Its
stored status stays `in_progress`, and the client decides how to show it.

**A skill the model asked for is no message of the user.** When an answer holds
`[LOAD_SKILL: <name>]`, Studio's Host sends the text of the skill as the next
prompt of the same turn, and stores no row for it. In a replay or an older page
for Studio's Host (a client with `aelix/hostBytes`), a stored user message whose
text begins with the Host's opening, `[Skill: <name>]` and then the line
`Skill root (resolve every relative path in this body against it): `, has an
empty text, for which the Host shows no row. The entry keeps its place, so keys,
pages and forks do not move. A message with anything in front of this opening is
a message of the user.

**A skill command is shown as it was typed.** For `/skill:<name> <arguments>`
native stores the whole text of the skill as the user's message. In a replay or
an older page such a message goes out as the command and its arguments, if it is
exactly what native makes of it (`runtime/skill_commands.py`). The entry keeps
its place. The message goes out as it is stored if its text leaves open where
the user's words begin: the skill or the arguments can hold a line `</skill>` of
their own. A message in which a person wrote exactly this form, such as a pasted
block with changed text, cannot be told apart and is shown as a command too. A
prompt template (`/<name>`) leaves no mark in the text, so its expansion is shown.

When both the offer and per-session native capability are present, assistant
and tool stream updates carry live metadata when native supplies it. ACP emits
live user chunks with their end receipt so the host can associate the submitted
input with its stored message. Only a message with images from a run also has a
`messageId`, which lets the Host add it to the running turn. A live delta and its later settlement look like this:

```json
{
  "sessionUpdate": "agent_message_chunk",
  "content": {"type": "text", "text": "Done"},
  "_meta": {"aelix/transcript": {
    "source": "live", "nativeSessionId": "native-123",
    "bindingId": "native-binding", "streamId": "native-stream", "role": "assistant"
  }}
}
```

```json
{"jsonrpc":"2.0","method":"_aelix/transcript/settled","params":{
  "sessionId":"acp-session",
  "source":"live","nativeSessionId":"native-123","bindingId":"native-binding",
  "streamId":"native-stream","role":"assistant","status":"stored",
  "entryId":"c8434a01","parentEntryId":"4ad1b348","sequence":4,"replaced":false
}}
```

Group provisional chunks by `(bindingId, streamId)`. Only a `stored` settlement
binds them to durable coordinates. `notStored`, `unknown`, `storageOnly`, and a
missing settlement can leave provisional display content. A later load also
resolves stored replacements, abandoned branches, lost receipts and native
messages without a live event. Tool execution frames use the result stream.
The live card continues to use `toolCallId`, and replay retains that ID
where the call is unambiguous within the selected path. Repeated native
call IDs get distinct replay card IDs.

A `toolCallId` names one call in all sessions of a client. Some models and
gateways count their calls instead (`functions.bash:0` in every session,
`bash_1` in every native process, `call_0` in every answer), so ACP replaces
such an ID with `aelix-call-<32 hex digits>`, made from the native session, the
entry and the occurrence of the ID in it (`runtime/call_ids.py`). The live
updates, the permission request, `parentToolCallId`, the replay and older pages
carry the same one. A fork has its own. A call that native did not store has a
random one.

An ID stays as it is when it has a known random form (a UUID, Bedrock's
`tooluse_...`) or holds, beside the tool's name, an unbroken run of 16 or more
letters and digits that is not a word, a number or a word with a number behind
it. `call_<24 characters>`, `toolu_...`, `chatcmpl-tool-...` and the
`call|item` pairs of the Responses API stay. An ID with a shorter random part
(`call_x7k2m9qa`) is replaced too, which changes nothing else: records of
earlier adapters are matched to the new ID. A counter behind a longer mixed
word that is not the tool's name (`functionCallForTool1`) is taken for a random
ID and stays. Native and the model always keep their own ID.

ACP records the result receipt's
durable key against the originating call occurrence. A reducer can rewrite
the stored `tool_call_id`, and replay still completes the original card using
the stored result. Progress on a verified tool stream follows that call
occurrence, including when another turn reuses its raw call ID. Late progress
that cannot be attributed to an occurrence stays in the archived display
history, as does other legacy tool metadata without a verifiable association.
ACP also excludes already-active children from a later occurrence's replay
snapshot when their late progress reached the same live raw-ID card.
Tool progress retains `_meta["aelix/subagents"]` and the negotiated nested
tool metadata. With `aelix/nestedToolCalls`, ACP also replays recorded
standalone synthetic parent cards and their nested tool updates, including
when the native snapshot is empty. Those replay frames have adapter
coordinates derived from their stored event positions. They retain their
identities across repeated loads and adapter restarts. If a child reuses a
tool ID after the previous call ends, replay gives each occurrence its own
card ID and routes tool updates to the corresponding card.

### First load of an existing Studio conversation

Host #4 must stage the replay through the successful load result. It keeps
the old display history as an archive, then rebuilds the active native-backed
portion from the complete projection, keyed by native IDs. Merge or replace
by those keys on subsequent loads. Preserve application-owned messages,
ACP-only updates and tool metadata with a verified card association. Adapter
display events carry `source: "adapter"` and retain their recorded order.
Treat their opaque `eventId` as a display-event key. Their `sequence` is scoped
to the adapter `bindingId` and can have gaps. Adapter events count toward
`totalFrames`. They have no native `entryId` and do not count toward
`totalMessages`. Keep native keys and ordinals in their own namespace. Fold
tool card creates and updates by `toolCallId`, and use the adapter coordinates
to identify the individual frames across replays. Ambiguous legacy content
remains in the archive. The host can retain its prior clean
view when a load reports recovery. Keep composer echoes provisional and
avoid inserting them again as native user messages. Older assistant chunking,
formatted user echoes, images, tool output formatting, and old branch or
cancelled display content can differ in the active conversation after
reconstruction. The archive preserves the original representation.

The native pin and Host #4 integration are coordinated under Studio D16.

### Long sessions

A complete replay of a long session is slow, and beyond 64 MiB or 65,536
messages it fails. A client that offers
`clientCapabilities._meta["aelix/transcript"] = {"version":1,"pages":1}` gets the
newest part instead and asks for the rest when it needs it.

`session/load` then replays about the last 1,000 messages of the selected
branch, or fewer when they exceed 16 MiB. A shorter branch is replayed
completely. The marker names the first replayed message in `firstSequence`, so
the replay covers `firstSequence` to `totalMessages`:

```json
{"_meta": {"aelix/transcript": {
  "version": 1, "nativeSessionId": "native-123", "leafId": "0000bb80", "firstSequence": 47002,
  "totalMessages": 48000, "totalFrames": 1332, "recovered": false
}}}
```

`_aelix/transcript/page` returns the messages in front of one that the client
already has. `limit` is 1 to 500 messages and defaults to 200. It also works
while a turn is running, but it can pause the streamed answer: native reads the
whole file again after a message was stored, about 1 s for 48,000 messages. Ask
for a page when the user needs it, not ahead.

```json
{"jsonrpc":"2.0","id":7,"method":"_aelix/transcript/page",
 "params":{"sessionId":"acp-session","beforeEntryId":"0000b79a","limit":200}}
```

```json
{"version":1,"nativeSessionId":"native-123","firstSequence":46802,"recovered":false,"updates":[]}
```

`updates` holds the same objects as the `update` of a replayed `session/update`,
in order, up to the message right before `beforeEntryId`. The history ends when
`firstSequence` is 1. The ancestors of an entry never change, so a page stays
valid while the session continues, and also after it moved to another branch.
An unknown entry is `native_history_unavailable`.

- A part never starts with a tool result: a result comes with its call. A part
  can therefore hold a few messages less than the limit, or more when a single
  call has more results than the limit.
- A page holds about 4 MiB and drops its oldest messages first. A message that
  exceeds this alone is replaced by `[Native message unavailable.]`. A call stays
  with all its results, even when they exceed it together.
- Tool card IDs are unambiguous within one part. Two parts can hold cards with
  the same ID only if a model repeats one that looks random. The durable key of a
  card is its entry.
- Adapter updates without a call of their own come with the load. A page holds
  only the updates that belong to its calls.
- With `pages`, replayed coordinates carry `timestamp`, the time of the native
  message in milliseconds, where native stored one. It stores none for a user
  message. The message after it is the better estimate: the answer follows soon,
  but the message in front can be hours older.
- `recovered` means that native skipped damaged lines of the file. The pages of
  such a session work as well.

`scripts/make_long_session.py` writes a synthetic session of 48,000 messages in
about 117 MB, the acceptance case of
[aelix-studio #8](https://github.com/handochan/aelix-studio/issues/8).
[Product validation](product-validation.md#long-sessions) has the measurements.

## Session instructions (Studio #182)

A client can give the model context of its own, such as an assistant's rules or
a skills index, without putting it in the user's first message. When
`agentCapabilities._meta["aelix/sessionInstructions"]` is `{version:1}`, send the
text with `session/new`, `session/load` and `session/fork`:

```json
{"_meta":{"aelix/sessionInstructions":{"version":1,"text":"[Assistant Rules]\n...\n[/Assistant Rules]"}}}
```

ACP passes `text` to native as one more `--append-system-prompt-file`, after the
adapter profile. The model receives it in the system prompt of every turn,
including after a profile change, a reload, a fork or a compaction
(`tests/test_native_session_instructions.py`).

Native does not write appended prompts to the session file, so the stored first
message, the CLI's `/resume` title and transcript replay hold only what the user
sent. ACP does not store the text either: it keeps it in memory for workers that
it restarts on the same connection, and deletes the prompt file once the worker
has read it. Send the text with every new, load and fork. A load without it opens
the session without it, as the terminal CLI does.

`text` is at most 1 MiB of UTF-8, native's limit for a prompt file. A malformed
value returns `-32602` before a worker starts, and blank text is ignored. Without
the advertisement, a client has only the user message to carry such context.

## Session profile at start (Studio #146)

Studio's teams, schedules and channels open a conversation and send its first
turn with no user present. A client whose conversation must run under an agent
profile from that first turn names the profile in `session/new`. When
`agentCapabilities._meta["aelix/sessionProfile"]` is `{version:1}`, send:

```json
{"_meta":{"aelix/sessionProfile":{"version":1,"profile":{"name":"quiet","scope":"user","revision":"sha256:..."}}}}
```

`profile` is a `ProfileRef` as `profiles/list` and `profiles/show` return it
([below](#studio-session-profiles-tools-and-project-selections)). ACP replies
only when native runs under exactly that profile and the session has recorded
it, as `profiles/use` does.

ACP compares the whole ref with the profile that native finds under the name in
that workspace. A trusted project's own profile of the same name is therefore a
different ref. Native compares the ref itself when it advertises
`profileRefGuard:1`. The pinned native does not, so ACP reads the profile,
compares it, applies it by name, reads it back and compares again. The A to B
to A limit of the interim pin applies here too.

Any other outcome refuses the start with `-32004`. Nobody is asked to accept a
changed profile, because the client is the one to choose again:

| Outcome | `error.data` |
|---|---|
| No profile has the name, or native does not load it in a session (a profile with `extensions:`, an unknown tool) | `{kind:"profile_unavailable",profile:name}` |
| The profile's scope or revision differs | `{kind:"profile_reselection_required",reason:"unanswered",recovery:{action:"restore-original-and-reopen",original:ref}}` |
| The runtime cannot apply profiles | `{kind:"restrictions_unenforceable",methods:["agents/use"]}` |

A malformed value or an unknown version returns `-32602` before a worker starts.
A key that is present is never ignored, `null` included.

A refused start leaves no session. Native writes a session file and its `.lock`
when it starts, before any profile applies, so ACP ends the worker and removes
both, and its own record, before it replies. It does the same when the client
disconnects during the start. An adapter that is killed, or a native that exits
before it names the file, can leave a file without a conversation. The CLI's
resume lists leave such files out.

`session/load` and `session/fork` do not read this key. They restore the
recorded profile, and a changed one still needs the approval described below.
The vectors are in `tests/fixtures/studio-146-session-profile-v1.json`.

## HEAD fork

The ACP `session/fork` capability takes the registered parent ID, the same
workspace, the client's MCP servers and `_meta["aelix/expectedHead"]`. The host
sends a turn reference in `session/prompt` as `_meta["aelix/forkHead"]`. ACP
binds it to the saved native snapshot when the turn settles. The fork compares
the expected reference and the captured snapshot before writing a child. A
missing or stale reference returns `-33003` with `kind: "fork_head_changed"`.
See the [Host #43 wire examples](https://github.com/handochan/aelix-studio-host/issues/43).

A matching request opens a child with a new ACP ID and
returns its selectors. The native repository copies the active path through the
current leaf and records the parent. The parent can stay open in a compatible
ACP worker while idle. An active parent returns `-32000`. A writer running an
older adapter or an independently owned native session returns `-33001`.

The fork response omits historical replay. The host copies its message
projection first and uses the same reference on child startup. Later `session/load`
with transcript v1 replays the child's selected native branch, including the
inherited prefix. Legacy replay uses the inherited text followed by the
child's ACP events. The native worker projects text from the captured cut
before publication. Image
payloads stay in the native transcript and remain available to the model.

The adapter reserves one native destination before calling the worker and
clears the reservation in the SQLite transaction that binds the child. A
failed open closes the worker and removes its reserved transcript and staging
file. Cleanup verifies the generated transcript's digest before deleting it,
so a draft changed by a writer is preserved. An interrupted adapter leaves a
reservation for recovery on the next initialize or fork. If cleanup cannot
finish, another fork of that parent returns `-32006` with `kind:
"fork_cleanup_pending"`. The reservation covers ACP binding. The fixed host
does not send an operation ID to recover an already successful ACP fork whose
response the host lost before recording the new child ID.

### Fork at an earlier entry

`sessionCapabilities.fork._meta["aelix/forkPoint"] = 1` advertises forks at any
message of the current branch. Send one durable reference in place of
`aelix/expectedHead`. A request with both is `-32602`.

```json
{"sessionId":"acp-parent","cwd":"/work","mcpServers":[],
 "_meta":{"aelix/forkPoint":{"nativeSessionId":"native-123","entryId":"4ad1b348"}}}
```

```json
{"sessionId":"acp-parent","cwd":"/work","mcpServers":[],"_meta":{"aelix/forkPoint":{"turn":"turn_8f2c"}}}
```

`nativeSessionId` and `entryId` are the transcript coordinates of a replayed or
settled message. `turn` is the value the host sent as `aelix/forkHead`. ACP
records the last stored native message of each such turn, including a cancelled
or failed one. A turn that stored no message, such as `/compact`, has no point.
Two kinds of message have no turn reference and need the entry form: the reply
of a notice turn, which runs through `children/notices`, and every message a
child inherited. An inherited message keeps its `entryId`. Send it with the
child's own `nativeSessionId`.

The child holds the parent's path up to the next entry that tells the model
something new: a message, a background job's notice, or the summary of another
branch. The copy therefore never knows more than the chosen message did. A
compaction or model change recorded in between stays, and tool results stay with
their calls. A cut at the last message is the same as a HEAD fork unless such a
notice or summary follows it. An entry's ancestry never changes, so
the parent can advance in Studio or in the CLI without invalidating the
reference, and no digest is compared. The writer rules above still apply. If the
entry is unknown, belongs to another native session, or left the current branch,
the request fails before a child is written with `-33003` and `kind:
"fork_point_unavailable"`. The child starts without the parent's context
measurement, which describes a later point.

## Sessions created outside ACP

`sessionCapabilities.list._meta["aelix/nativeSessions"] = 1` advertises a second
listing: sessions that native stores and that ACP did not create, such as those
of the terminal client. Ask for it with the same key. `cwd` and `cursor` work as
usual, and the standard list is unchanged.

```json
{"jsonrpc":"2.0","id":4,"method":"session/list","params":{"_meta":{"aelix/nativeSessions":1}}}
```

```json
{"sessions":[{"sessionId":"05de95b0-3b55-4b7d-9be2-ad68d8facece","cwd":"/work/app",
  "title":"Fix the login test","updatedAt":"2026-12-20T00:00:00+00:00"}],
 "_meta":{"aelix/nativeSessions":{"complete":true}}}
```

Any other value of the request key is `-32602`. Without `cwd`, the list covers
every folder of the operating system account. The host decides who may see it.

`sessionId` is the native session ID. `session/load` with that ID and `cwd`
opens the session under the same ID and continues in the same native file. The
native writer lock still applies: while the terminal client holds the session,
the load fails with `-33001`, and the same request succeeds after it closes.
A session that failed to open does not enter the standard list. An opened
session stays in this listing, so a client leaves out the ones it already shows.

A request without a cursor reads the native session folder first. It starts a
worker without a session, MCP server or project, which uses native's own
`/resume` labels and writes nothing. Files that have not changed since the last
request are not read again. Reading stops after 20 seconds, and the next request
reads the rest. `complete` is `false` when sessions can be missing from the
reply: the time ran out, a project's folder or a file could not be read, or
files were skipped as damaged and no session was left. A title is one line of at
most 200 characters and needs no package of native's `tui` extra.

These sessions are not listed: those without a conversation, those whose folder
no longer exists, those ACP already serves under an ID of its own, and those
with an ID that is not 1 to 128 printable ASCII characters. A damaged file is
skipped, and links are not followed. When the worker fails, lacks a module or
cannot read the session folder itself, the reply is `-32603` with
`kind: "native_sessions_unavailable"`. A session folder set with `--session-dir`
is not supported here; `AELIX_CODING_AGENT_SESSION_DIR` is.

Native control-v1 has no catalog method. With one
([aelix-ai #290](https://github.com/handochan/aelix-ai/issues/290)) ACP would
not need the pinned release's library for this.

## Closing the native writer

When `agentCapabilities.sessionCapabilities.close` is advertised, send
`session/close` with the live ACP `sessionId`. ACP returns `{}` after the
native worker exits and the session lease is released. The saved ACP
identity, history, and native transcript are retained for `session/load`.
An active session operation returns `-32000` without cancelling the turn.
A `children/` control in flight is not such an operation: the close goes on
and ends it as any worker change does (`tests/test_children.py`, a steer in
flight at `session/close`), and on POSIX a native with aelix-ai #612
gets up to 45 s to end before it is killed, so `{}` can take that long (see
[Delegated children](#delegated-children) and the close latency measured in
[product validation](product-validation.md)).

## Studio session profiles, tools, and project selections

This section covers Studio #7 units A and B.

Offer `clientCapabilities._meta["aelix/sessionRelay"] = {version:1, notifications:false}`
and use the binding echoed by `session/new` or `session/load`. The host sends
`{sessionId,bindingId,payload}` on each advertised `_aelix/session/` method.
The session methods in [Studio #7 D16 v1](https://github.com/handochan/aelix-studio/issues/7#issuecomment-7164048476)
are available through the same conversation extension route as running input.

| Method suffix | Payload | Result |
|---|---|---|
| `profiles/list` | `{}`, `{limit}`, or `{cursor}` | Winning profiles sorted by UTF-8 name, active name and saved ref, diagnostics and next cursor |
| `profiles/show` | `{name}` | Current winner's ref, relative source, prompt preview, and model, tool, skill and policy fields |
| `profiles/use` | `{profile,requestId}` | On success, active name and ref with `toolOverride:null`. A null profile clears the selection. |
| `tools/set-active` | `{names,requestId}` | On success, persisted `toolOverride` and native `activeTools`. An empty array explicitly enables zero tools. |
| `selections/list` | `{kind,limit?}` or `{kind,cursor}` | Project and global scope status, selection rows, policy pending, and next cursor |
| `selections/set` | `{scope:"project",kind,changes,requestId}` | Saved project changes, relative filenames, mismatches, and native apply status |
| `extensions/overrides/list`, `extensions/overrides/set` | See [managed extension overrides](studio-extension-overrides.md#session-relay) | Advertised only by an adapter with a managed extension snapshot |
| `requests/lookup` | `{requestId}` | Receipt in the original binding, with `pending`, `completed`, `unknown`, or `unavailable` status |

A `ProfileRef` contains `name`, `scope` and `revision`. The revision is the
SHA-256 of `studio-profile/1`, the scope and the source, each followed by a NUL
byte, and then the original Markdown bytes. The source of a user or project
profile is its resolved file URI. A bundled profile ships with the app, whose
path can change: macOS runs a downloaded app from a random path until the user
moves it. Its source is therefore its place in the bundle, `bundled:agents/`
followed by the file name. Only native assigns that scope. Lists use a default
page size of 40 and accept limits from 1 to 100. A binding retains up to eight
snapshots with a 2 MiB total budget and a 60-second expiration. A full budget
refuses new snapshots and preserves existing cursors until expiry or state
invalidation. Start again when a cursor is stale. The 256 KiB reply limit reserves space for JSON-RPC
IDs up to 4 KiB so a continuation can be replayed with another ID.
Prompt previews are cleaned and limited to 512 Unicode scalars.
`approvalMode` describes the profile's delegation policy.

An idle write uses a UUIDv7 and shares the binding's 256 receipts with running
input. Identical requests share the result for up to 600 seconds. Reusing an
ID for different content returns `-32602`. Profile and tool override writes
are accepted once native application and SQLite persistence succeed. `-33100` means the effect
could not be confirmed. Look up the original receipt and read current state.
Reopen the session before mutating again when the worker and saved preferences
may have diverged.

Studio's relay saves `agentRef` and a bounded, redacted `agentPreview`.
The saved preview also keeps `integrity`: a SHA-256 digest of each card
consent group's values as native returned them, including the whole prompt,
and the lengths of the prompt and description.
On load, a matching ref restores with the saved model, permission mode and
verified tool override. Direct management, `/agents use`, and name-only
restoration keep the legacy name-based behavior. For drift, ACP asks once
through `session/request_permission` with the card described below. A stale explicit
pick returns `profile-changed` before the card. Decline, cancellation, 45-second
timeout, and a candidate that changes again during apply require restoring
the original profile and reopening the same conversation. A load refusal
uses `-32004` and `kind:"profile_reselection_required"`. Project trust and
native launch requirements still apply.

When native advertises `profileRefGuard:1`, ACP requires a `profile.ref`
bound to the parsed preview on `agents/show` and sends
`agents/use({name,expectedProfile})`. Native uses the same immutable parse
for comparison and application. Each listing uses one native discovery pass.
On the interim pin, discovery metadata is provisional and an explicit pick
requires a checked `profiles/show` for its ref. ACP sends the name alone after
a pre-check and compares the active name and freshly resolved ref after application. A detected mismatch requires recovery with the original saved
preferences. The native call can already have changed runtime or history
state. A file change from A to B and back to A can pass both checks while B is
applied. [Native guard request](https://github.com/handochan/aelix-ai/issues/925)

### Studio manual approval v1

The protected Studio relay offers `"aelix/manualApproval":{"version":1}`
in `initialize.params.clientCapabilities._meta` on its validated standalone
`builtin-aelix` connection. ACP acknowledges the same value in
`agentCapabilities._meta` when H1 is also negotiated. Consent requires this
handshake on the current connection. Without it, profile drift returns
recovery and first-file creation returns `consent-required` with
`cause:"unanswered"`. The connection's authority ends on disconnect.
[ACP #72 wire contract](https://github.com/handochan/aelix-acp/issues/72#issuecomment-7177157156) ·
[Host #76 trust decision](https://github.com/handochan/aelix-studio-host/issues/76#issuecomment-7176860013)

During opening `session/load`, ACP can issue the profile card for the
requested session and provisional H1 binding before returning the echo. The
card uses `operation:"load"` and `purpose:"profile-reselection"`. Live
`_aelix/session/profiles/use`, `_aelix/session/selections/set` and
`_aelix/session/extensions/overrides/set` can issue a card after the binding
echo. They use the opaque operation ID from
`params._meta["aelix/manualApproval"].operation` and the corresponding purpose
`profile-reselection`, `project-file-create` or `extension-override`.

Each card is a `session/request_permission` request of at most 64 KiB with a
fresh string RPC ID, two one-shot choices (`allow-once` and `reject-once`),
and a description in `toolCall.rawInput.description`. The card's
`params._meta["aelix/manualApproval"]` contains `bindingId`, `operation`,
`purpose`, and a 64-character lowercase hexadecimal `nonce`. The selected
reply must match the pending RPC ID and echo the nonce in
`result._meta["aelix/manualApproval"].nonce`. ACP accepts LF-terminated
frames and consumes each answer once.

The operation holds the candidate or native dialog ID, worker, binding, and
cancellation generation across the decision. ACP withdraws the card on Stop,
a matching `$/cancel_request`, replacement, retirement, or expiry. When idle
Stop drops a card, Host is expected to forward a generation-fenced
`session/cancel` to the surviving ACP binding and order the next write after
the cancelled operation settles. Until that forwarding is available, ACP's
45-second fallback bounds the approval wait. A follow-on write can return
`busy` during that wait or native refusal cleanup. [Host PR #87](https://github.com/handochan/aelix-studio-host/pull/87)

A declined, cancelled, or unanswered card follows the D16 refusal or recovery
path. ACP rechecks profile operation lifetime at native application, SQLite
commit admission, and binding publication.

Host shows a card's title, `rawInput.description` and choices. No card
carries free text from a profile or a request. The description holds only
lines that ACP writes, and the enumerated `rawInput.consent` object holds the
same values. The profile card shows the profile's name, which D16 validates.
The first-file card lists the request's public selection keys, with each
control, format, line separator and paragraph separator character escaped as
`\uXXXX`. The extension card shows the launcher's extension ID.

| Purpose | `rawInput.consent` |
|---|---|
| `profile-reselection` | `permissionMode` and `writesNeedApproval` before and after (the session's Ask or Yolo mode, which the card leaves as it is); the profile's `approvalMode` and `scope` before and after; `changed` or `unchanged` for `tools`, `skills`, `extensions`, `delegation`, `model`, `prompt` and `description`; and `characters` before and after for the prompt and the description |
| `project-file-create` | `permissionMode`, `writesNeedApproval`, `projectFile:".aelix/settings.json"`, `creates:true`, `kind`, and the request's public `turnOn` and `turnOff` keys |
| `extension-override` | `permissionMode`, `writesNeedApproval`, `extensionId`, `override` before and after (`inherit`, `on` or `off`), `enabled` before and after (what the setting asks for), and `defaultEnabled` (`null` when the extension is not installed) |

The profile card also shows both revisions. Its groups cover every displayed
field except `source`, whose scope the card shows, and `approvalMode`, which
has a line of its own. `promptTruncated` needs no group, because the prompt
digest covers the whole prompt. ACP compares the groups through the
`integrity` digests. An edit anywhere in the prompt or description, of any length,
therefore gets a card that reports the group as changed with both character
counts. ACP compares a saved record without digests through its own values,
and only when none of them was redacted, truncated or emptied. A value at a
display cut length counts as truncated: 1,024 characters for the description
and 512 for other text.

ACP sends no card when these fields cannot describe the change. That happens
when native returns a profile field that the preview does not project, or when
a saved record without digests may not hold exact values. A card frame over
64 KiB is not sent either, nor is a card for a preview over 24 KiB or with a
list of more than 128 entries. Profile drift on load then returns
`reason:"unanswered"` with `detail:"undisplayable-change"`. A live
`profiles/use` returns `consent-required` with `cause:"unanswered"` and the
same `detail`. Both keep the D16 recovery. A first-file `selections/set` whose
card frame is too large returns the same `consent-required` refusal with
`written:[]`. A live pick of a preview over the bound returns
`profile-refused` with the same `detail`. Studio's current parser accepts
these refusals. When no group
changed, for example after a formatting edit, the card says that only the file
changed.

D16 displays such as `profiles/show`, stale differences and saved previews
redact absolute Windows and POSIX paths, home-relative paths, credential
values, known token forms and URL user info. Drive paths and file URIs take
precedence over URL user info. If a path's end is ambiguous, ACP redacts the
rest of that line. No card uses this redacted text. `PATH_FORMS` in
`tests/test_profile_reselection.py` checks that none of its path and
credential forms reaches a card.

`tests/fixtures/studio-7-d16-v1.json` covers D16 decision outcomes, display
differences, recovery, and native effects. The negotiation, card and reply
wire fragments are in `tests/fixtures/acp-manual-approval-v1.json`. They
include the echoed nonce, the consent and description of the D16 example
card, and the four `undisplayable-change` refusals. Synchronizing the shared
D16 fixture in Studio requires updating its renderer and web-host copies and
the web-host checksum assertion together. Two Studio items go with that
follow-up. One is a label for `detail:"undisplayable-change"`, which Studio
now shows as an unanswered approval. The other is keeping the description's
line breaks in the permission panel.
[PR #78 review](https://github.com/handochan/aelix-acp/pull/78#issuecomment-7679112097) ·
[Studio follow-ups](https://github.com/handochan/aelix-acp/pull/78#issuecomment-7684759089)

### Project selections

`kind` is `tool`, `skill`, or `mcp`. Native must advertise the requested
kind and method. List rows retain the native saved value, source of the
decision, applied and in-force values, live observation, and pending state.
A tool list also returns the saved session `toolOverride` and the worker's
`activeTools`. ACP takes the active tools and loaded rows from one native
snapshot. The pinned native snapshot marks excluded tools with the
`excluded` lock tag and supplies the live state for every tool row. A prompt
can change that live state through an extension hook while the snapshot
remains consistent. Fresh selection reads share a separate lock with ACP
tool, profile, reload, and selection writes so the override and native state
are read after those writes finish. A read waits at most five seconds to
acquire that lock, then returns the existing `unreadable` outcome if it
cannot get a snapshot. `cursor-stale` applies to invalid continuations.
Relay and legacy management writers wait for the selection lock before
reserving session activity. Stop, Close, binding retirement, and reload
cancel resource writes at any await before their first native mutation.
This releases the request's activity lease and locks, including while a
read-only probe or native preflight reply is outstanding.
After acquiring the lock, a writer rechecks its lifetime and tries session
admission without waiting for a prompt or slash command.
Legacy management applies the Stop and Close fence again before its first
native mutation, including after any inventory preflight.
The first resource write after a compaction timeout can recover the saved
session under its activity lease. Stop and Close still retire that request
during restart. ACP checks the binding and replacement worker before
mutation. A checked profile preview remains usable in the same binding and
its revision is resolved again on the replacement worker.
The shared pager sorts selection keys by UTF-8 bytes and binds
each snapshot to its session binding, method, and kind. Repeat `kind` on
continuations. A cursor expires 60 seconds after the snapshot is taken.
Replays before expiry return the same page. The reply budget includes the JSON
envelope. A row or common header that cannot fit returns `result-too-large`.
ACP runs selection target discovery and file identity checks on up to four
daemon probe threads per adapter while retaining the write locks for write
checks. A running probe holds its slot until it returns, even if its request
is cancelled. Slot acquisition waits up to five seconds.
A saturated pre-dispatch write whose wait expires returns `busy`. On EOF,
ACP completes normal worker, transport, and store
cleanup and can exit with a blocked read-only probe still outstanding.
After waiting for a slot, catalogue reads recheck their binding and snapshot
generation and check for pending Close before starting a filesystem probe.
Daemon probes avoid the default executor's shutdown join on Windows and
POSIX. The OS releases their read handles on exit. ACP refuses a fresh
native selection snapshot while Stop is pending. Stop sends its own control
frames independently of any outstanding snapshot reply. An already-started
tool or skill settings read can still block the pinned native event loop,
which delays native handling of the Stop frames.
[Native off-loop settings I/O](https://github.com/handochan/aelix-ai/issues/929)
Identifiers pass through unchanged when they are nonblank, at most 8,192
Unicode characters, and contain no slash, backslash, leading drive prefix,
non-displayable Unicode character, or text flagged by the existing sensitive
text redaction. The names `.` and `..` and the prefixes `selection:` and
`readonly:` are reserved. Native v0.1.1 uses reversible hex after
`readonly:` for display-only keys containing invalid Unicode. Every native
identifier outside the pass-through rules becomes a binding-scoped
`selection:<hex>` key. The same key appears in rows, active tool and override
lists, changes, apply deltas, and keyed refusals. Use it in `tools/set-active`
and `selections/set` and refresh after rebinding. ACP resolves the key against
the current native inventory and stores the native override so it can restore
it after restart. The session management inventory and tool selector use the
same keys. Profile skill source labels describe provenance.
Every projected selection label passes the sensitive-text check, including
labels that differ from their native keys. Projected inventory descriptions,
reasons, and error messages use the same redaction.

Set accepts 1–1024 distinct, ordered `{key,on}` entries with boolean
`on`. ACP checks each key and lock against a fresh native list and sends
project scope exclusively. Global listings report `writable:false` with
`reason:"management-helper"`. Global writes return `-33102` before a native
call. Confirmation, paths, cwd, and commands are outside the payload schema.
Under the session write lease, ACP requires the expected project filename,
rejects aliased directories and files, and checks the project and global file
identities before dispatch and after native replies. A reported save must
create or atomically replace the project file. Unexpected file or directory
changes produce an unknown outcome and fence the worker. The pinned native
writer resolves and locks its own target later. A path retarget can still
affect another file before ACP detects it, and a retarget restored before
readback may be invisible if its effect is outside the observed files. A native
guard must bind the expected project directory and target to the transaction.
Beta allows project writes with this residual risk.
[Native target guard](https://github.com/handochan/aelix-ai/issues/927) ·
[Beta decision](https://github.com/handochan/aelix-studio/issues/7#issuecomment-7176049795)

First-time creation of `.aelix/settings.json` requires an Ask session,
the negotiated manual approval capability, and a live operation ID.
ACP validates the native confirmation before showing the one-shot card.
It verifies the target and the dialog's lifetime again before replying to
native, then runs the normal save readback. An unanswered first-file request
without the capability returns `consent-required` before native dispatch.
Existing project files remain editable through the same selection API.
Project trust is checked separately.

For tools and skills, native saves `defaultTools` or `skills` in
`.aelix/settings.json`. The effect is `next_request`. A confirmed save can
return `accepted:true` with `apply.applied:false`, including a deferred apply.
Refresh the list to confirm applied state and surface mismatches alongside the
saved result. An explicit tool override, including `[]`, is restored and
verified under the same mutation lock before replying to an immediate tool
apply. If native defers a tool apply while an override exists, reopen the
session before prompting so startup can apply that override to the saved
defaults. The override is still stored in the session preferences.

ACP reads the saved catalog again after a write and compares all requested
keys. It derives changed values from the keyed snapshots because the pin
reports display labels that can be shared by multiple rows. A missing
requested row returns `selection-missing`. Its `written` paths report any
observed partial save so the client can refresh before taking another action.
This is a settled outcome and can leave the worker available. An unknown
write outcome uses `-33100` and fences the worker.
When native refuses a missing row before saving, `written` is empty even
if an external edit had already replaced the file.
Atomic batch validation requires a native transaction change.
[Native batch validation and keyed results](https://github.com/handochan/aelix-ai/issues/928)

MCP edits `mcpServers.<name>.enabled` in the project `.aelix/mcp.json` when
that file is in effect. The project file replaces the global MCP file as a
whole. The native writer requires an existing file. MCP saves return
`effect:"restart"` and `apply:null`. Close and load the same session on a
new worker, then list again to check the applied and live values.

### Restoring inheritance proposal

The pinned native `selections/set` accepts boolean edits. Its tool and skill
editors can sometimes drop a selector while setting a boolean. Equal
effective values are skipped, so a boolean write cannot guarantee removal of a
scope's override. An omitted MCP `enabled` defaults to true within the
effective file.

For D16 v1.1, advertise supported kinds with `selectionUnsetKinds` and
extend a change entry with the disjoint form `{key,unset:true}`. Start with
tool and skill. Native would remove that row's explicit selector under the
existing scope lock, then re-evaluate it from the lower-priority scope or
defaults. It would refuse an unset when a shared pattern or replacing list
still decides the row or removing it would change unrelated rows. An absent
override is an idempotent no-op, including when the file does not exist.
ACP would forward project unsets through the same receipt and apply path. The
global helper would use its existing expected-revision check and lock. Studio
would offer “Restore inherited value” for advertised kinds and confirm the
source on a fresh list. MCP needs a separate per-server inheritance contract.

## Management

For app defaults and conversation-specific extension selection, Studio uses the
[managed extension override contract](studio-extension-overrides.md). It
defines both the launcher snapshot and the versioned ACP management actions.

`_aelix/capabilities` takes `{sessionId}` and returns `version:1`, native
`runtime` capabilities and `configOptions`. Discover actual methods.

```json
{"jsonrpc":"2.0","id":11,"method":"_aelix/manage","params":{"sessionId":"...","action":"settings/get","arguments":{}}}
```

| Action | Arguments | Behavior |
|---|---|---|
| `sessions/close` | `{}` | Close process, retain identity/history |
| `sessions/branch` | `{kind:"clone"}` or `{kind:"fork",entryId:"..."}` | New ACP ID, parent preserved |
| `settings/get` | `{}` | Settings + typed schema, choices, scope, reload flag |
| `settings/set` | `{key,value}` | Only schema keys; reload as indicated |
| `resources/list` | `{}` | Tools, skills, prompts, hooks, extension errors, trust |
| `resources/reload` | `{}` | Native reload; refresh views/selectors/commands |
| `tools/set_active` | `{names:[...]}` | Select loaded names |
| `auth/status` | `{provider?}` | Configured/source, no credential values |
| `auth/set_api_key` | `{provider,key}` | Native store; never log params |
| `auth/login` / `auth/logout` | `{provider}` | OAuth dialogs / removal |
| `mcp/configure` | `{servers:[...]}` | Replace client servers, ACP entry format |
| `mcp/status` | `{}` | Names/connections, no credentials; tools in resources/list |
| `extensions/list` | `{}` | Installed distribution/version/entry reference |
| `extensions/action` | `{action,target?}` | list/verify/discover/install/remove/update/enable/disable/reload |
| `agents/list` / `agents/show` | `{}` / `{name}` | Native profiles and diagnostics |
| `agents/use` | `{name}` | Native name-based selection. `--none` clears. |
| `agents/run` | `{name,task,allowProject?}` | Native delegation, enabled explicitly |
| `agents/enable` | `{enabled:bool}` | Consent + restart. `true` is refused with `delegation_excludes_mcp` while the client's MCP servers are set |
| `workspace/trust` | `{trusted:bool}` | Consent + restart |
| `children/list` | `{}` | `{epoch, children:[row]}`: native's live and recently ended delegated children |
| `children/events` | `{id, afterSeq?}` | Native's kept frames of one child after the cursor |
| `children/steer` | `{id, text, mode?:"steer"\|"follow_up"}` | A message to a running child; `{outcome, phase, verb, ended, reason}` |
| `children/wrap_up` | `{id}` | Ask a running child to finish; same answer shape |
| `children/stop` | `{id}` | Stop a child; `{state}` |
| `children/notices` | `{}` | One native notice turn; `{started, placed, placedInTurn, reason, remaining, stopReason}`. `placedInTurn` counts every notice the turn placed, its boundaries' included, and comes only from a native with aelix-ai #857; `placed` counts those placed before its first model call |
| `children/resume` | `{id, task}` | Resume a stopped child the model delegated (native aelix-ai #836): `id` is its session id, `task` the next instruction (at most 64,512 UTF-8 bytes); `{result}` as `agents/run`'s, with its deadline and cancel. A consent dialog the native asks reaches a client-action client as a `dialog` client action, also on a session just opened with `session/load` |

Mutations require idle sessions. Cancel first or disable controls during a turn.
The five `children/` actions other than `children/notices` are the exception:
they are answered during a turn and during `agents/run` (see
[Delegated children](#delegated-children)).
Refresh capabilities/resources after profile/auth/resource changes.
Enable extensions by absolute path or installed `module:factory`. Inspect
`ready`, `loadErrors`, `requiresReload`; a successful pip exit does not imply
a different bundled interpreter can import the package.
For `update`, use the inventory's distribution name or omit the target to
update recorded sources. `remove` accepts the extension entry-point name.
Offline updates need a recorded local source or configured local index.

Create/load can return `_meta["aelix/recoveryWarnings"]`. Display these warnings
alongside the effective selectors; warnings are also emitted as text. Missing
model choices retain the native fallback. A saved agent profile that can no
longer be loaded refuses the load with `-32004` and
`{kind:"profile_unavailable", profile}`; the user restores or recreates that
profile, or starts a new session. A saved tool selection that the runtime
cannot enforce refuses the load (`-32004`, `kind:"restrictions_unenforceable"`).
`_meta["aelix/permission"]` reports the native posture read back with
`permissions/get` next to the client approval policy.

Skills/prompts are native files. Studio can author them through its file
editor, set `skill_paths` / `prompt_template_paths` and reload. This API
does not provide a terminal-widget-to-web editor converter.

Client MCP servers use the native namespace `acp_NAME`, with tools named
`acp_NAME__TOOL`. Use returned tool names unchanged for tool selection.

A session with client MCP servers has no `agent` tool, even with
`--enable-agents`. Native 0.1.1 forgets the tools of these servers when the
`agent` tool registers itself again, at the first prompt of a worker and after
every change of the agent profiles. The adapter therefore starts the worker with
`--no-agents`, and `mcp/configure` restarts an idle worker when servers appear or
the last one goes. The choice made by `agents/enable` or `--enable-agents` stays
and applies again without servers. Servers from Aelix's own `mcp.json` are not
affected.

## Agent-to-client actions

Opt in at initialization:

```json
{"protocolVersion":1,"clientCapabilities":{"_meta":{"aelix/clientActions":true}}}
```

Handle requests to `_aelix/client_action` with
`{sessionId,action,arguments}` and reply with an object. Unsupported clients
receive `client_action_required`; the LLM is never asked to emulate UI.
Avoid deadlocks: acknowledge before calling a mutation on the same session
from an active slash action.

| Action | Arguments | Client behavior |
|---|---|---|
| `dialog` | Native event, `id`, `method`, `title`, options, etc. | Render and return result below |
| `new_session` | `{cwd}` | Queue creation/navigation after acknowledging |
| `open_session` | `{sessionId,parentSessionId?}` | Queue load/navigation after acknowledging |
| `login` / `logout` | Raw argument string | Open provider management |
| `trust` | Raw argument string | Open trust controls |
| `statusline` / `hotkeys` / `expand` | Raw argument string | Studio presentation |
| `import` | Raw argument string | Open transcript import workflow |

These are extension points. Native transcript import and Studio preferences
screens are not implemented by this adapter. `/new` and `/resume` never
overwrite the current native file. `/tree` returns forkable entries, not a
complete graphical lineage tree.

Dialog methods: `select`, `confirm`, `input`, `editor`, `oauth`, `oauthSelect`.
Dismissal replies `{cancelled:true}`. Select/input/editor/oauthSelect use
`{value:...}`; select values must match options. Confirm uses
`{confirmed:true|false}`. OAuth shows/opens the supplied URL/instructions;
reply `{}` to continue or cancel. Never persist OAuth codes/inputs/URLs as
transcript text. Native deadline is 300 seconds, client request slightly less.

`_aelix/notification` carries transient auth progress and needs no response.

## Delegated children

A child started by the model's `agent` tool is reported on that tool call, in
standard ACP. Every `tool_call_update` for the parent after the first child
event carries:

```json
{"sessionUpdate":"tool_call_update","toolCallId":"call_1","status":"in_progress",
 "_meta":{"aelix/subagents":{"version":1,"children":[{"id":"sub-…","profile":"reviewer",
 "state":"running","currentTool":"read","elapsedMs":2300,"tokens":0,"cost":0.0,
 "model":"one","provider":"fixture","event":"subagent_tool"}]}}}
```

`children` is the complete latest list for that call (at most 32), so a client
that keeps only the newest frame, or merges frames with JSON merge-patch as
AionCore stores them, still has every child. `state` is native's
`starting|running|done|error|stopped`; text fields are child-authored, bounded
to 256 characters and stripped of control characters. Native's own progress
card text keeps arriving as the call's `content`. A late child event after the
call ended carries `_meta` without `status`. `agent action=resume` moves the
child to the new call. Native runs `agent` calls one at a time, which is what
lets the adapter attribute `aelix_subagent` children without a parent ID.

A child event with no open `agent` call (for example `/agents run`) is still
sent as the `_aelix/subagent` notification `{sessionId,event,data}`. AionCore
ignores agent-to-client extension notifications. Progress is not a
crash-recovery queue or an independent child chat.

### With a native that has aelix-ai #612

These hold only when `_aelix/capabilities` lists the `children/` methods in
`runtime.methods` (aelix-ai `ff755b58` or later, with delegation enabled for
the session). The native then also emits `aelix_child`, one frame per change of
a child, each naming the call that started it (aelix-ai ADR-0307).

**On the parent card, for every client.** A child's entry gains `lastText`,
`stuck` (native's open pattern name, such as `"repeat"` or `"error loop"`, or
`null`), `wrappingUp`, `currentTool` (the tool of its latest call still open, or
`null`) and, on its last frame, `end`: `completed`, `wrapped_up`, `stopped`,
`cancelled` or `failed`. The update also carries `_meta["aelix/child"]` =
`{id, epoch, seq, event, end?}`; deduplicate by `(epoch, id, seq)`, since ACP
does not promise the order of a notification and a response. A child spawned in
the background (`agent action=spawn`) never sends `aelix_subagent`: its entry is
created from `aelix_child` with `event:null` and no model or usage, and keeps
reaching the spawning call's card after that call completed and after later
prompts, with the `profile`, `state`, `wrappingUp` and other fields it last
showed (`tests/test_native_children.py`, a spawned child's entry after the next
prompt; a real model, `docs/product-validation.md`). A parent call id that native
hashes (over 128 bytes as the wire writes it, see below) or that the model used
again still reaches its card: a child stays on the card it started on.
ACP's `stopReason` stays `end_turn` or `cancelled`; a child's own end is only
in `end`.

**When the worker is replaced or ended** (a restart, `session/close`,
`sessions/close`, `/quit`, `session/delete`, a worker that died), the
`tool_end` and terminal `state` frames native writes while it stops a child
still arrive. A child still live when the worker is gone gets its last update
from the adapter: its open calls
`failed`, its entry `state` and `end` `stopped`, with
`_meta["aelix/child"].closedBy: "adapter"`, and its top-level card (below)
`failed`. These updates are recorded; they are sent while the client is
connected and was not told the session was replaced, so a `session/load` of the
same live session gets them in its replay instead.

**Nested tool calls, opt in.** Declare
`clientCapabilities._meta["aelix/nestedToolCalls"]: true`. Each of a child's own
calls then arrives as a `tool_call` / `tool_call_update` with
`toolCallId: "<child id>:<native call id>"` and
`_meta.parentToolCallId` naming the parent card: `in_progress` at its start,
`pending` while it waits for approval, `completed`, or `failed` (also for a call
native closed without a result). A child with no parent call (`/agents run`)
gets a top-level card `aelix-child:<child id>` (`kind:"other"`, title
`agent <profile>`) that its calls nest under, closed `completed` (end
`completed` or `wrapped_up`) or `failed` (any other end). These updates are
recorded, and `session/load` replays them only to a client that declared
`aelix/nestedToolCalls`; a client that did not gets the parent card's updates
alone, as it did live.

**Controls.** `children/list`, `children/events`, `children/steer`,
`children/wrap_up` and `children/stop` (Management table) are sent to native
outside the session's turn lock and its activity lease, so they are answered
while `session/prompt` or `agents/run` runs. While the native worker is being
replaced or ended (trust, delegation or extension changes, `/trust`,
`session/close`, `sessions/close`, `/quit`, `session/delete`, `session/load` of
the same live session, compaction recovery, adapter shutdown) a new one is
refused before anything is written: `-32000`, `"the session is changing"`,
`data:{kind:"session_changing"}`. One already written is ended only when the
worker's close begins (for a restart, after the restart's own checks): if
native has not answered it by then, it is answered `-33002`, `"the session
changed while this request ran; its delivery is unknown"`,
`data.cause:{kind:"session_changed",command}`, since a steer or wrap-up may have
reached the child. One native answered before the close began returns that
answer, on every supported Python, also when the answer came after the change
began (`tests/test_children.py`: a steer written before a restart and answered
before that restart's close returns native's answer). One whose worker died
first is answered `-32603` (`"Aelix process closed its RPC stream"`). A native
reload (`resources/reload`, `/reload`) is fenced by native itself, whose answer
passes through unchanged. The rows of `children/list` are native's here, with the
model's own ID in `parentToolCallId`. A `children/list` or `children/events` reply names
native's current `epoch`; the adapter retires an older one when it sees it.

**Notices, opt in.** Declare `clientCapabilities._meta["aelix/notices"]: true`
to get `{"method":"_aelix/notice","params":{sessionId,event:"queued",data:{}}}`
when a background job's result or attention notice waits (native
`aelix_notice`; not recorded, not replayed, and while the worker is being ended
sent only as the card updates above are). Wake the session with
`_aelix/manage children/notices` while it is idle (it takes the turn lock, so it
is `-32000` busy during a turn), and call again while `remaining > 0`; the
next prompt also places waiting notices first. The call runs one native notice
turn the way a prompt runs: the turn timeout applies, `session/cancel` cancels
it (the answer is then `{stopReason:"cancelled"}` alone), and a cancel of an
earlier turn does not deny its tools. A failure after the request was sent is
`-33002`.

### Child approvals

When the client declared `aelix/clientActions` and native lists
`children/list`, ACP enables native child approvals
(`ui/enable {enabled:true, childApprovals:true}`). A child of an Ask
(`default`) session then asks before each change, and each question arrives as
a standard `session/request_permission` (owner, 2026-11-18: "default로 돌며
물어봄 (권장)"; a background child's question while the session is idle is sent
at once, "즉시 대화창 (권장)"):

```json
{"sessionId":"…","toolCall":{"toolCallId":"sub-3f2a:call_9","title":"write",
 "kind":"edit","status":"pending","rawInput":{"path":"out.txt","content":"…"},"locations":[{"path":"/abs/child/cwd/out.txt"}],
 "_meta":{"aelix/child":{"id":"sub-3f2a","epoch":"…","profile":"worker","jobId":null,"background":false},
          "parentToolCallId":"call_1"}},
 "options":[{"optionId":"allow-once","name":"Allow once","kind":"allow_once"},
            {"optionId":"allow-always","name":"Allow for this agent","kind":"allow_always"},
            {"optionId":"reject-once","name":"Reject","kind":"reject_once"}]}
```

**Required packages.** Native's environment must contain the packages of native's
`tui` extra: `prompt_toolkit`, `rich` and `wcwidth`. v0.1.1 loads its terminal
dialog on the way to a child's question. In a bundle that lacks one of them no
question arrives. The call does not run, and the child ends as `failed`.
`tests/test_native_child_relay.py` checks this.

For a nesting client (as above), `toolCallId` is the same id as the nested call
and `title` is that card's own title, the tool's name, so the request does not
rename the card. `parentToolCallId` is sent only to a nesting client
(`aelix-child:<id>` for a child with no parent call). A client without nesting
gets native's descriptive title instead (`"worker agent sub-3f2a asks:
Create/overwrite out.txt?"`), and its `toolCallId` names no card that client
received.
`allow-always` is native's "Yes, for this agent": the child's own session
grant, so its next such call is not asked; it never answers the parent or
another child (aelix-ai ADR-0308; not run live through ACP). Paths in `locations` resolve against the child's own directory.
Anything other than a selected offered option denies: a cancelled outcome
(also one that names an option), `session/cancel` (it cancels every open
question, during a manual `/compact` too, and one native sent as the cancel
arrived, which the client is then never asked), a client error response, and a
question asked while a cancelled turn is still ending. A question from a native
epoch the adapter has seen replaced is denied without asking; one from an epoch
it never saw is asked. The parent's own approvals keep their two options; a
parent's and a child's question can be open at the same time, and neither waits
for the other. Native asks one child question at a time (its permission
gate's lock, aelix-ai `builtin/permission.py` `decide_for_child`): a second
child's question arrives after the first one ends.

**A question native drops.** When native drops an open question (the child
ends or is stopped or wrapped up, the question's approval step is `withdrawn`
or `denied`, or a newer native epoch appears, for example after
`resources/reload` or a worker restart), the adapter answers native for it and
sends ACP's `$/cancel_request` notification, `{"method":"$/cancel_request",
"params":{"requestId":"<the request's id>"}}`, so the client can close its
dialog. A client may ignore that notification: its dialog then stays open, and
an answer the human gives in it has no effect (`tests/test_native_children.py`:
`children/stop`, `children/wrap_up` and `resources/reload` with a question open;
a late Allow wrote nothing). Native gives a question 300 s: then it answers the
child itself ("no answer from the host within 300 s"), and its `denied` step
takes the request back the same way; the adapter waits up to 330 s for the
client only as a backstop past that (read from native's source, aelix-ai
`rpc/control_ui.py` and `aelix_agents/child_approvals.py`, and held by a unit
test with the bounds shortened; a 300 s wait was not run).

Without `aelix/clientActions` the adapter does not enable child approvals and a
child of an Ask session runs under native `plan` (read-only), as before. This
is narrower than the owner's Q-A (2026-11-18, "default로 돌며 물어봄 (권장)"),
which has every Ask session's child ask: keeping the questions to clients that
declared client actions is the lead's call.

### Studio S3: one parent's children over the session relay

ACP #66 serves Studio's child view over `aelix/sessionRelay`. The frozen contract is
[S3 delegated children](studio-93-s3-contract.md) with its
[examples](../tests/fixtures/studio-93-s3-v1.json). `tests/test_child_relay.py`,
`test_child_control.py` and `test_child_wake.py` replay ACP's side of them through the
real server loop. The direct `_aelix/manage children/` actions above are unchanged.

**Negotiation.** Offer `aelix/sessionRelay = {version:1, notifications:true}`. The
handshake then lists the S3 names ACP implements, as an upper bound. The echo on
`session/new`, `load` and `fork` carries this parent's own finite `requests` and
`notifications` beside the nonce, from the live worker's `capabilities.methods`. An S3 name
needs a parent that can be listed and its own native method, and a control-v1 reply
with all seven of its keys. A host that offers `notifications:false` keeps the
nonce-only echo. ACP checks the method again when it serves a request: one the worker
lost answers `-33102` at once, one it gained waits for the next open.

| Name after `_aelix/session/` | Payload | Result |
|---|---|---|
| `children/list` | `{}`, or `{epoch,page}` to continue | `{epoch,children,nextPage,childApprovals,notice}`. Rows carry `id`, `parentToolCallId`, `profile`, `state`, `end`, `seq` and `lowSeq` |
| `children/events` | `{epoch,childId,afterSeq?}` | Native's retained records of that child from the cursor on, with `nextSeq`, `lowSeq`, `gap` and `hasMore` |
| `children/steer` | `{epoch,childId,text,mode?,requestId}` | `{outcome,phase,verb,ended,reason}`. `mode` is `steer` or `follow_up` |
| `children/wrap-up` | `{epoch,childId,requestId}` | As above with `verb:"wrap_up"` |
| `children/stop` | `{epoch,childId,requestId}` | `{state}`, the state native saw when its stop returned, often still `running` |
| `children/notices` | `{requestId}`, the wake key | `{started,placed,placedInTurn,reason,remaining,stopReason}`, or `{stopReason:"cancelled"}` |
| `children/activity` (notification) | | `{epoch,children:[{id,state,end,seq}]}`, or `{epoch,resync:true}` when the client should list again |
| `children/notice` (notification) | | `{event:"queued",data:{},requestId}` with the wake key |

A page holds whole rows or records within the 256 KiB line limit. The first list page
fixes its snapshot for 60 seconds, in the binding's shared budget of eight snapshots and
2 MiB. A refusal is a result, `{accepted:false,reason}`, with `stale-epoch`,
`stale-page`, `invalid-cursor`, `result-too-large` or `session-changing`. A child of
another parent, one native no longer keeps and one that never existed all answer
`-33102`. Errors carry a code and a fixed message, never native's text.

ACP answers from what the bound worker published. It follows native's epoch, keeps every
live child and the latest 64 ended ones, and folds a list reply where it stands among
the frames. Activity is sent at most ten times a second, each changed child once per
frame. When ACP replaces the worker under a binding it keeps (a trust or delegation
change, compaction recovery), it asks the client to list again. After `agents/enable false`
the new worker has no children to list: no hint follows, and the next request gets `-33102`.

**Control.** The three writes work during `session/prompt` and `agents/run`. Each names an
epoch, a child and a UUIDv7. ACP reserves the binding's receipt for that key, method and
payload before anything is written, shares the 256 receipts and 600 seconds of running
input, and hands native at most one line per key. The same key returns the same outcome,
also after the child ended or the epoch changed, and `requests/lookup` reads it. Another
payload under it is `-32602`. `stale-epoch`, `ended`, `session-changing` and
`dedup-capacity` are refusals from before the hand-over. Native's typed `not_sent`
passes with `reason:null`. A typed `unknown`, an error text, a timeout or a worker that
ended after the hand-over is `-33100` with an `unknown` receipt. ACP never repeats one.

Native's controls take a bare child id, so ACP proves the target itself
(`src/aelix_acp/runtime/child_hub.py`). It checks the binding, the live method, the
epoch and the child in the step that writes the line, to the worker whose frames and
lists named them. Native replaces its hub in place for `resources/reload`,
`sessions/branch`, a session switch, or an extension command that reloads. ACP cannot know
what an extension command will do, so every one counts. From such a line until native has
answered it and named an epoch again, all three writes answer `session-changing`, Stop
included, and the client is then asked to list again. Offer them again once that list is in.

An extension that keeps its command's context can also reload later, which nothing
announces. Native starts its input lines in order, ends the old children first and mints a
child id for one run only. A write that crosses such a reload therefore finds no child, and
never another one. `tests/test_native_child_relay.py` shows both orders of a stop and a
reload, an extension command that reloads, a later reload and two parents on the released
worker. A write that is not in `child_relay.FENCED` is neither listed nor served.

**Notices.** The `children/notice` and `children/notices` pair needs a job service and a
listable parent. ACP gives a queued notice one key, shows it in `children/list` as
`notice:{requestId}` and sends it once. Every tab and reconnect of the binding shares
that key, and it buys at most one native notice turn. ACP runs the turn under
`mutation_lock` and the activity lease, as it runs a prompt, also for the direct
`_aelix/manage children/notices`. While something ACP drives holds that lock the answer
is `busy`: no receipt is kept, the key stays armed, and the client tries it again when
the parent's turn has ended. A `session/fork` of the parent is `busy` too and ends no
turn, so try the key again after it as well. A key that is not the armed one is
`stale-wake`.

Once the line is written the key is spent. A turn that ran and left `remaining > 0`, or a
notice native queues after its reply, opens the next round with a new key, sent after the
callers of the last round have their answers. A turn that did not start, was cancelled
or ended in an error opens none: the next queued notice does. Native's own refusal of
a parent that is not idle comes as text, so it is `-33100` and the receipt reads
`unknown`. A key ends with its worker and with the epoch it was seen on. A notice native
announces while it reloads or starts, or once it has, belongs to what comes after and
gets a new key. One it announces while delegation is being switched off is not sent: the
next one goes out as `_aelix/notice`.

Every `agent_message_chunk`, `agent_thought_chunk` and tool update of that turn carries
`params._meta["aelix/noticeTurn"] = {requestId}` with the JSON-RPC id of the relay request
that started it. A child of an earlier turn that reports meanwhile does not. The mark is
not recorded. A worker with jobs and no children keeps `_aelix/notice`; a binding
with the pair does not get both.

**Approvals.** Declare `aelix/childApprovals:true` beside the relay offer. It enables
native child approvals for this parent and nothing else: other native dialogs stay
cancelled. ACP sends one `ui/enable` per relay worker, with both `enabled` and
`childApprovals`, because native takes its approver back when a later call omits it.
`children/list` reports what native confirmed, not whether the
[required packages](#child-approvals) are there. The question is the standard
`session/request_permission` above. ACP asks it only for a live child of the current
epoch, and holds one that arrives during an open until the open reply is on stdout.
Replacing the binding withdraws it.

## Packaging and acceptance

Keep app resources immutable and user state/auth outside the bundle. Provide
a separately managed writable runtime for packages. Closed-network installers
need exact wheels, extension/MCP dependencies and CA configuration;
`--offline` is not a complete air-gap mechanism.

Studio still needs UI acceptance for changing selectors, permission rejection,
reconnect, OAuth cancellation, extension errors, MCP replacement, subagent
display, import and every client action. Test Windows installation and
process-tree cleanup with the packaged runtime. Adapter tests do not prove
these screens or packaging work.
