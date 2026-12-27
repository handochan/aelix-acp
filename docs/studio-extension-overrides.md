# Studio managed extension overrides (v1)

Studio owns the installed generation and the app defaults. ACP owns
conversation overrides, keyed by ACP session ID. The host forwards ACP
requests and responses for the target conversation.

## Launcher input

After choosing and leasing a verified generation, the Studio launcher passes
`["--managed-extensions", absoluteSnapshotPath]` as two adapter arguments.
The snapshot is a UTF-8 JSON file, up to 1 MiB, written by the launcher in
Studio-owned storage. It is read once during argument parsing. Studio chooses
the generation and reads the app defaults used to build this snapshot. It
includes all verified entries, including those disabled by default.

```json
{
  "version": 1,
  "generation": "g00000012-feed",
  "sitePackages": "/studio/runtime/generations/g00000012-feed/venv/lib/python3.12/site-packages",
  "extensions": [
    {
      "id": "aelix-notes:notes",
      "defaultEnabled": true,
      "reference": "aelix_notes:setup"
    },
    {
      "id": "aelix-calendar:calendar",
      "defaultEnabled": false,
      "reference": "/studio/runtime/generations/g00000012-feed/pack-inputs/calendar",
      "entryPoints": ["aelix_calendar:setup"]
    }
  ]
}
```

- `version` is the integer `1`. Generation and entry IDs use an ASCII letter
  or digit followed by up to 255 ASCII letters, digits, dots, underscores,
  colons or hyphens. Entry IDs are case-sensitive and unique. Studio should
  use the canonical distribution name and the stable entry-point name.
  If multiple entry points load the same pack, publish one entry with a
  stable ID for the group and list all of its entry-point aliases.
- `defaultEnabled` is a boolean. Use `true` for a verified installation with
  no user preference. `extensions` may be empty.
- `sitePackages` is the absolute import directory of the leased generation.
  It is required whenever the snapshot contains a module entry.
- A module entry has exactly `id`, `defaultEnabled`, and `reference`. Its
  reference is `module.path:factory`. Use `:setup` explicitly for bare module
  entry points. Module components and the factory are ASCII Python
  identifiers. A single-letter module before the colon is drive-relative
  on Windows. ACP passes a private absolute loader file to native `-e`.
  The loader resolves the named module from `sitePackages`. The generation
  finder and native workspace import exclusions also apply during factory
  lookup, including lazy lookup, in trusted workspaces and on reload.
  Before returning the factory to native, ACP checks the actual function's
  code path and defining module. It also checks loaded modules in all
  catalogued packages and in the factory's package, including cached
  package and submodule imports. Each file-backed module must have
  `__spec__.origin` and `__file__` resolving to the same existing file inside
  `sitePackages`. Symlinks and junctions are checked at their resolved targets.

  The factory may be a file-backed Python function, a bound Python method,
  a Python class, or a callable instance. ACP also verifies the target of a
  plain `functools.partial`, bound method, or `staticmethod`. For a class ACP checks the
  class's `__module__` and the effective metaclass `__call__`, class
  `__new__`, and class `__init__` slots, including inherited methods.
  The default machinery (`type.__call__`, `object.__new__`, and
  `object.__init__`) is allowed. For a callable instance ACP checks its
  class's `__module__` and effective `__call__`. A custom dispatch slot
  must resolve statically to verifiable Python code. ACP rejects dynamic
  metaclass constructor lookup, opaque descriptors, C-backed dispatch
  other than the standard wrappers and defaults above, and unverified
  Python code paths.

  C extension modules can be dependencies. When their module origin is
  checked, they must meet the same file-backed path rule. Namespace packages
  can be containers if every search directory resolves inside `sitePackages`.
  They cannot define the factory. Other modules with missing file metadata
  fail verification. Python dependencies from other generation packages and
  standard-library imports remain available.

  Module import and lazy factory attribute lookup run before result
  verification. A failed check prevents ACP from handing the factory to
  native for invocation and registration. The class check covers dispatch
  on the advertised class. If a verified Python `__new__` returns an object
  with a different initializer, Python selects that initializer as part of
  the factory's behavior. Calls made by verified Python code during
  registration and later extension behavior retain normal Python capabilities.

  Studio's current D04 load gate invokes native with the direct `-e`
  reference and checks `resources/list`. Native accepts a callable when
  its registration succeeds. That gate may pass an opaque or C-backed
  callable that this managed module contract refuses. Studio must also
  apply the managed load contract to certify an entry for the managed
  snapshot. The native pack load check still applies to pack entries.
- A pack entry also has `entryPoints`, a nonempty array of explicit
  `module.path:factory` references. Its reference names an absolute wrapper
  directory with exactly one child directory containing
  `aelix-plugin.toml`. A symlink or junction to the installed pack is valid.
  ACP reads the manifest plugin ID and includes its explicit Python factory,
  if present, in alias matching. The wrapper is passed to native `-e`, which
  binds the child's manifest. Use the manifest's existing D04 load checks.
- ACP rejects duplicate JSON keys, unexpected fields, repeated IDs or pack
  plugin IDs, and overlapping reference or entry-point aliases. An invalid
  supplied snapshot stops adapter startup. A launcher with a legacy
  generation may omit the argument and use its legacy launch path until
  the individual pack inputs have been verified.
- The launcher attaches the generation's site-packages to the **native**
  worker's import path and holds the generation lease for the lifetime of
  the adapter. Use the same directory for `sitePackages` and the worker's
  generation import path. Pass each managed selection through the snapshot only.
  Operator `--extension` arguments remain available for separate trusted
  extensions. ACP rejects overlapping operator references before launch.
  A known legacy session reference migrates to an `on` override unless
  the session already has an override for that ID. An indirect overlapping
  reference, such as a directory with several packs, is rejected. Direct
  native extension arguments inside `--aelix-arg` are refused in managed mode.

The snapshot is trusted launch configuration. Only the launcher supplies
references or paths. Session requests supply IDs. The launch argument works
independently of the Studio package-write policy.

## ACP requests

An adapter that received a snapshot returns
`_meta["aelix/extensionOverrides"] = {"version":1}` from `initialize`.
An empty snapshot supports the same API and can report dormant overrides.
Without a snapshot the feature is unavailable and the capability is absent.

```json
{"jsonrpc":"2.0","id":1,"method":"_aelix/manage","params":{"sessionId":"s","action":"extensions/overrides/list","arguments":{}}}
{"jsonrpc":"2.0","id":2,"method":"_aelix/manage","params":{"sessionId":"s","action":"extensions/overrides/set","arguments":{"extensionId":"aelix-notes:notes","value":"off"}}}
```

`set` accepts exactly `extensionId` and `value` in its arguments.
`on` and `off` override the app default. `inherit` removes the override and
also clears a saved override for an entry that is currently unavailable.
An unchanged override returns the current snapshot without prompting or
restarting. A change requires an idle conversation and the existing ACP
`session/request_permission` approval. The device's extension package is
already installed. The action selects it for the conversation. Managed
`/extension enable TARGET` and `/extension disable TARGET` share the setter.
They prefer the exact stable ID and accept an unambiguous reference,
entry-point alias or pack ID. Use the structured `set` request to restore inheritance.
With a snapshot, `enable` through either the slash command or
`extensions/action` refuses a target outside the snapshot before requesting
permission. This keeps new session loads within the launcher's verified
catalog. Existing legacy session entries can still be disabled.

Both actions return the same shape.

```json
{
  "generation": "g00000012-feed",
  "extensions": [
    {
      "extensionId": "aelix-notes:notes",
      "defaultEnabled": true,
      "override": "off",
      "desiredEnabled": false,
      "state": "disabled",
      "reason": null
    }
  ]
}
```

`state` is `active`, `deferred` (registered for activation on its first
command), `disabled`, `unavailable`, or `error`. `reason` is a machine-readable
code or null. A dormant row has `defaultEnabled: null`, `desiredEnabled: false`
and `reason: "not_installed"`. A selected entry that cannot be confirmed has
`state: "error"`. Native's extension inventory and selection diagnostics
report actual registration and on-demand activation. An active row describes
the extension registration. Its individual capabilities and MCP connections
remain governed by native.

Invalid arguments return `-32602`. An ambiguous managed alias returns
`-32602` with `data.kind: "managed_extension_ambiguous"`. Busy or rejected
requests use the existing ACP errors (`-32000` or `-32003`). `-32004` carries a `data.kind` of
`managed_extensions_unavailable`, `managed_extension_unavailable`,
`managed_extension_conflict`, `managed_extension_not_applied`, or
`managed_extension_change_failed`. When a change fails,
`data` includes the requested `extensionId`, reason and `recovered` status.
If verification fails in the change candidate, `failedExtensionId`
identifies that entry. `recovered` reports whether ACP restored a worker from durable preferences.
Stop can cancel the replacement until ACP authorizes the final SQLite commit. If Stop
wins, the write rolls back, ACP reopens the saved worker and the change returns
`-32003`. After commit admission, Stop still reaches native and the change
returns the commit outcome.

## Session relay

A client outside the conversation, such as a Studio control, uses the binding of the
[session relay](studio-integration.md#studio-session-profiles-tools-and-project-selections).
An adapter that received a snapshot adds two names to the relay advertisement. Without
a snapshot they are absent, and a call returns `-32601`.

| Method suffix | Payload | Result |
|---|---|---|
| `extensions/overrides/list` | `{}`, `{limit}`, or `{cursor}` | `generation`, the rows described above sorted by `extensionId`, and `nextCursor` |
| `extensions/overrides/set` | `{extensionId,value,requestId}` | `{accepted:true,generation,extension}` with the changed row, or `null` when the cleared extension is not installed |

The list can be read during a turn. Its pages, limits and expiry are those of the other
relay lists. A change retires the open pages.

`set` uses the same stored override, restart, verification and recovery as
`_aelix/manage`, under the relay's write rules: an idle session, a UUIDv7 `requestId`,
one result for repeated requests, and `requests/lookup`. An accepted change is in force
when the reply arrives, so the next prompt uses it. A request with an older binding
returns `-33102` and changes nothing.

The binding stays the same while the worker is replaced. During that time a lookup returns
`pending`, the list returns `unreadable`, and another `set` returns `busy`. The other relay
methods need the worker and return `-33102` until it runs again.

The restart ends what the worker runs in the background. `set` refuses while delegated
agents are running. Native gives an RPC client no list of background commands that `bash`
started, so ACP cannot refuse for those, and the card says that they stop.

`inherit` returns to the default in the adapter's own snapshot. `defaultEnabled` shows
that default. An app default that changed later applies when the next adapter starts.

Each change needs one manual card with the purpose `extension-override`
([manual approval v1](studio-integration.md#studio-manual-approval-v1)), in Ask and in
Yolo sessions. An unchanged value needs no card and does not restart the worker. The card
shows whether the setting enables the extension before and after the change. The list shows
whether the worker loaded it.

A refusal is `{accepted:false,reason}` with these reasons.

| `reason` | Meaning |
|---|---|
| `busy` | A turn, another write or a worker change is running. With `detail:"children-running"`, delegated agents are still running and the restart would end them. |
| `extension-unavailable` | The ID is not in the snapshot. A saved override for such an ID can only be cleared, with `inherit`. |
| `profile-changed` | The session's profile is missing, or its file changed since it was recorded. A restart could not restore it, so nothing was changed. ACP checks this before the card and again after it was allowed. Choose the profile again first. |
| `consent-required` | `cause` is `declined`, `cancelled` or `unanswered`. Nothing was changed. |
| `apply-failed` | The restart did not succeed. `override` is the saved value. `recovered` tells whether the previous worker selection runs again. `code` is one of the codes below. `failedExtensionId` names the extension that failed verification, or is `null`. |
| `dedup-capacity` | The binding's receipts are full. |
| `unreadable`, `cursor-stale`, `result-too-large` | List refusals, as for the other relay lists. |

| `code` | Meaning |
|---|---|
| `load_failed` | Loading the extension raised an error. |
| `not_registered` | The worker does not list the extension. |
| `activation_failed` | Native reported a problem with the pack. |
| `activation_unverified` | Native did not report the pack exactly once, so its state is not known. |
| `unexpectedly_loaded` | The worker loaded an extension that is off. |
| `cancelled` | Stop ended the change. |
| `restart_failed` | The worker did not start, for any other reason. |

The first five are also the `reason` of a row in `state:"error"`. A change is not refused
because of an extension that already failed before it, unless it is the one being changed.

With `recovered:false` the session is closed and its binding is refused. Open the
conversation again. The saved override in the reply is what that start uses.

`tests/fixtures/studio-7-extension-overrides-v1.json` holds the wire vectors. Studio
keeps a byte-identical copy.

## Worker startup and recovery

ACP composes the requested managed references before every worker start.
The order is operator and legacy session references, then the selected
managed entries in snapshot order, then the approval bridge. Native still
runs with `--no-extensions`. An unexpected registration of a disabled entry
refuses the worker.

ACP holds the session activity lock through a managed change and its recovery.
It reopens the same native transcript and verifies the entire managed
selection before persisting the override in `sessions.sqlite3`. Selected
extensions must be active or registered for on-demand activation. Unselected
extensions must be absent. If any entry fails verification, ACP reopens with
the previous preferences and verifies registration of every managed extension selected
by that configuration. An extension that already failed before the change does not have to
load, unless it is the one that the change turns on. ACP reads which ones failed before it
asks for approval. If the candidate exits before commit admission, the
write rolls back. If it exits after commit and before registration, ACP reports
`session_worker_closed_after_commit` as the reason and recovers the committed
selection. If startup or registration fails during recovery,
ACP reports `recovered: false`, closes the worker, and the client can retry
using `session/load`. The saved history and last committed override are retained. A request that loses its response can read back the current
override after reconnecting. Session changes do not write native
`selections/set` global or project preferences.

A worker restart uses the same adapter snapshot. On a new adapter, the
launcher chooses the current generation and prepares a new snapshot.
`session/load` combines that snapshot with the persisted overrides. An entry
missing from the current generation is unavailable until the same ID
returns, or until the user clears the override.
