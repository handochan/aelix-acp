# Running image input

[ACP #44](https://github.com/handochan/aelix-acp/issues/44) implements the ACP side of [Studio #94 §10](https://github.com/handochan/aelix-studio/blob/865777ec4c13a031ecd7b20f6e42412bcd8da8e6/docs/studio-release-train/session-and-management-contracts.md#running-input-images). It uses the A-0 sliding window and the [Host #61 byte-source v1 contract](https://github.com/handochan/aelix-studio-host/blob/e98b749bb17961963e2b1a8dffadf4604a12d749/docs/host-32/byte-grants.md). Native wheels are unchanged.

- H1 and `aelix/hostBytes` v1 together advertise `input/steer-images`, `input/follow-up-images` and `input/image-state`. The image writes take `{turnId,requestId,message,grants}`, with ordered opaque IDs from Host prepare. Use the same ID for Host `prepareId` and ACP `requestId`. Re-preparing with the original key recovers the same immutable grant and expiry. After an uncertain dispatch, query `requests/lookup` with the original binding and key.
- A receipt with `accepted:true` means native queued the input. It includes `inputKind:"pixels"` and `captionAdded`. ACP records explicit pre-write failures as unissued and retains uncertain outcomes after a native pipe write. It sends at most one native queue write per receipt. The same binding and retained key return the original outcome even after Stop, an omitted image, or a late drain.
- Each binding writes steer in submission order and follow-up in submission order, for text and image inputs together. An image holds its place while ACP acquires the bytes. A later write can proceed after the earlier frame enters native stdin or its pre-write rejection settles. Native retains the separate steer and follow-up drain boundaries.
- ACP checks the turn, Stop generation, model, worker and binding before reverse dispatch, retries and the native write. Stop, turn end, worker or binding change cancel unfinished acceptance, drop any late reverse reply and release ACP buffers. An already committed reverse frame can still reach Host. H-1 v1 releases a snapshot on accepted finish or binding invalidation. A read abandoned before EOF retains its Host snapshot until the original 30-second reader deadline, and an unused grant expires at the 60-second idle deadline.
- `input/image-state` returns model eligibility, the request budget, and the effective cap for a fresh submission on the active turn. Each available sample describes the latest validated request with successful response headers for the current worker and model. `workerGeneration`, `requestTurnId` and `requestSequence` identify that sample. `omittedCount` and `reasons` report the older suffix replaced in that request.
- On Host-negotiated, allow-listed routes, the A-1 window and final payload validator count every image from ordinary prompts, both queues, tool results and resumed history. The total is at most 8 MiB of decoded pixels and 20 images per request. Responses user messages and function-call outputs carry the pinned native encoder's base64 data URL in `input_image.image_url`. ACP checks the input arrays after JSON serialization, including tuples serialized as arrays, and passes the validated JSON shape to the provider. Unknown inputs, null entries, remote images and file references fail closed. Tool JSON schemas do not participate in image accounting.
- ACP rejects running image submissions on unqualified routes as `model-unverified`. A transient ACP annotation on the native queue frame becomes a provenance marker in the native image's `source` field before persistence. The JPEG/PNG data remains canonical, and an ordinary occurrence of identical bytes stays ordinary after save and reopen. The marker is `aelix-acp:running-image:v2;<request ID as 32 hex digits>;<1 if ACP wrote the text, else 0>`. The `v1` marker of earlier development adapters named no request. ACP still treats it as a queued image.
- On a negotiated connection ACP drains unused native terminal history frames in chunks, caps other events at 16 MiB and caps a correlated `get_messages` reply at 64 MiB. Native stderr stays in the bounded internal startup-refusal tail, tool updates omit raw payloads, and provider failure diagnostics use fixed text. An oversized tool-end event retains the root error and the immediate tool result error, while its payload is streamed past. The Host SDK trace fix is required for the paired acceptance.

| Connection | Route | Ordinary prompt, tool and resume images | Queued images in history |
| --- | --- | --- | --- |
| Generic ACP | Any | Base behavior | Placeholder if marked |
| Host-negotiated | Allow-listed | Full A-1 window and validator | Counted in the same window |
| Host-negotiated | Unqualified | Base behavior | Placeholder if marked |

The hook loads for Host-negotiated workers and for generic workers reopening or forking native transcripts with queued-image provenance. A generic reopen or fork gets provenance filtering without route budgets.

## Outcome after a reload, and images in the history

[Studio #105](https://github.com/handochan/aelix-studio/issues/105). Relay receipts belong to one binding and last 600 seconds. ACP also records each image submission in its private session database, so a new binding, worker or adapter process can still report it. A record holds the request ID, mode, turn, image count, dimensions, byte sizes and state. It never holds pixels, text, grants, digests or paths, and `session/delete` removes it.

`input/image-state` returns these records in `receipts`, oldest first:

```json
{"requestId": "019b0000-0000-7000-8000-000000000001", "mode": "steer", "turnId": "t1", "status": "queued",
 "count": 1, "images": [{"mimeType": "image/png", "width": 1152, "height": 864, "bytes": 3309295}],
 "captionAdded": true}
```

| Status | Meaning | Evidence |
| --- | --- | --- |
| `pending` | ACP is acquiring the bytes, or waits for native's reply | Relay request |
| `queued` | Native accepted it. The model has not read it | Native reply |
| `refused` | Nothing was written. `reason` is the relay's fixed code | ACP check before the write |
| `unknown` | Written, and nothing confirms the result yet | Lost reply or native error |
| `consumed` | Native put it into the conversation | The marker in a native `message_end`, or in the stored history |
| `withdrawn` | Stop took it back before the model finished answering it | Native `input_withdrawn`, or after Stop an empty queue and no marker in the stored history |
| `undelivered` | Its worker ended first, or its turn ended without Stop and native no longer has it. The input is not in the conversation | The marker is missing from the stored history |

- ACP stores the record before it writes to native. If that fails, it refuses the input as `preflight-unavailable`. It stores a refusal before it answers. After a lost adapter or worker, the next worker reads the end of native's transcript once and settles every open record. If the transcript cannot be read, the record stays `unknown`.
- Native v0.1.1 can lose an input without any event: one it has taken from its queue, but not yet stored, when Stop cancels the turn. With a 3 MB image, 15 of 80 Stops sent 20 to 80 ms after the previous answer did this on the bare worker. In a notice turn it can even store the input without its `message_end`. At the end of each turn ACP therefore looks at the inputs it still counts as accepted. If the worker is idle and `pendingMessageCount` is 0, none of them is waiting, and the stored history tells which ones arrived. If it cannot be read, they stay as they are until the next turn or worker.
- A repeated request ID never writes to native again. On the same binding it returns the retained answer. On a later one it reports what became of the input: accepted for `queued` and `consumed`, `cancelled` for `withdrawn`, `stale-turn` for `undelivered`, and error -33100 for `unknown`. A record has no fingerprint, so a later binding does not notice an ID that is reused with different content.
- ACP drops a damaged record with a fixed diagnostic. It never keeps the conversation from opening.
- A 65th submission is refused as `dedup-capacity` while 64 are open. That refusal has no record.
- A fork starts without records. It can read the images in its copied history.
- `consumed` lists the latest 16 with ID, mode and turn only, because the conversation shows them. A session keeps 64 records.
- `input/image-dismiss` with `{requestIds}` hides outcomes the user has read. A later change of the same submission is listed again.

When native stores a message whose images name a request, ACP adds one `user_message_chunk` with the native entry ID as `messageId`. The Host stores it as a user row at that point of the running turn. A replay sends the same text again, and the Host replaces the live row. The displayed text is the user's own text followed by a block for Studio:

```text
[[AELIX_RUNNING_IMAGES]]
{"v":1,"requestId":"019b…","captionAdded":true,"entryId":"8560d46f","sequence":3,"images":[{"mimeType":"image/png","width":1152,"height":864,"bytes":3309295}]}
[[/AELIX_RUNNING_IMAGES]]
```

A client that pins this ACP has to understand the block. Host aelix.14 stores and shows the text as it is, so a Studio without its half of [#105](https://github.com/handochan/aelix-studio/issues/105) would print the JSON line. Merge that half before any pin that contains this change.

The fixed English caption is left out only if the marker says that ACP wrote it. The same sentence typed by the user stays. A connection without the Host byte source gets the ordinary image placeholder.

`input/image-read` with `{entryId, sequence, index, offset}` returns the stored pixels of a running image from native's transcript, 180,000 bytes at a time: `{status:"available", mimeType, byteLength, offset, eof, data}`. It answers `unavailable` for any other entry, and `busy` while native cannot read its transcript. ACP keeps the last message it opened for 30 seconds.

A text-only steer or follow-up has no such marker. Native does not report which input a stored text came from ([aelix-ai #865](https://github.com/handochan/aelix-ai/issues/865)), so its receipt still ends with the binding.

## Verification

Run with the installed, unchanged wheels from Studio native `83714045439478b17ab0c61248dc5c414435927a`. The tests inject a policy for an isolated loopback model. They exercise the exact serialized 8 MiB rejection with 6 MiB raw, byte and count window boundaries, both image queues, response loss and Stop receipts, a model switch, a reducer and a late payload hook, HTTP rejection and explicit recovery, and queued file history reopened without H-1. The native Codex MockTransport matrix checks ordinary small and large GIF and PNG prompts, tool results, remote URLs and resumed queued provenance with and without Host negotiation. It compares the cases that retain base behavior with the baseline adapter. The loopback checks that 20 ordinary images plus one queued image and 26 ordinary images both yield 20 outgoing images. It also checks that three 3,303,999-byte PNGs yield 6,607,998 outgoing image bytes.

```sh
PYTHONPATH=src "$native/python" scripts/test_running_images.py --aelix "$native/aelix" --stop-trials 100
PYTHONPATH=src "$native/python" scripts/test_running_images_host.py --host "$host" --aelix "$native/aelix" --studio "$studio"
```

The review run used the deployed 64 KiB native stdout reader. The macOS arm64 pinned-wheel loopback covered 26 provider requests, the ordered text/image submissions in both native queues, and a 48,944,611 B `agent_end` frame. The worker settled Stop and served the next explicit request.

The paired Host probe uses Bun and a Studio checkout with its workspace dependencies installed. It drives the Studio running-input client through the protected Host. The client reports `unknown` after an aborted image-write HTTP request and recovers the receipt by looking up the original key. The probe confirms the immutable re-prepare and verifies that standard assistant, tool and RPC error markers reach the Host wire, then checks Host SDK TRACE and HTTP diagnostics for raw and JSON-escaped copies. Use `--expect-sdk-leak` against the original H-1 head as a positive control. Renderer console and crash breadcrumbs require Studio integration evidence.

The pipe timing probe writes an 8,387,799 B steer line to an OS subprocess and immediately writes abort while the peer delays reading for 20 ms. It measures until the abort ACK. Native/provider settling is measured separately above.

| OS | Trials | p95 | Max |
| --- | ---: | ---: | ---: |
| macOS arm64 | 100 | 27.04 ms | 56.04 ms |
| Linux arm64 (container) | 100 | 23.28 ms | 91.40 ms |
| Windows x64 | 100 | 25.67 ms | 153.53 ms |

The Windows figures are from [push CI at b3105c9f](https://github.com/handochan/aelix-acp/actions/runs/44900834383/job/136836174740). The [same-head PR run](https://github.com/handochan/aelix-acp/actions/runs/44900838909/job/136836188402) hit an intermittent `sessions.sqlite3-shm` cleanup denial in the forced-adapter-death test. That test initializes with no Host byte-source offer, and its process-death assertion passed before temporary directory cleanup. The lifecycle code remains outside this change.

## Peak RSS with the deployed reader

```sh
PYTHONPATH=src "$native/python" scripts/measure_running_images.py --aelix "$native/aelix"
```

macOS arm64, pinned wheels and separate processes for ACP, native and the synthetic HTTP fixture. Each row uses fresh file-backed sessions, starts concurrent Stop requests while the provider is held, and verifies the next prompt succeeds. The peak figures are maxima from `ps` snapshots, sampled every 25 ms plus the sampling command's own runtime. Native RSS is the sum across the measured workers at each snapshot. The pipe-only peer is excluded.

| Raw history per worker | Concurrent workers | `get_messages` before Stop | Fixture peak MiB | ACP peak MiB | Native aggregate peak MiB | All Stop outcomes |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| 4 MiB | 1 | No | 73.2 | 390.9 | 506.2 | 41 ms |
| 32 MiB | 1 | No | 117.2 | 392.0 | 585.1 | 377 ms |
| 32 MiB | 1 | Yes | 112.9 | 397.4 | 527.2 | 356 ms |
| 32 MiB | 2 | No | 131.4 | 376.5 | 1,082.9 | 838 ms |
| 32 MiB | 2 | Yes, concurrent | 120.9 | 444.1 | 934.0 | 577 ms |

During the concurrent `get_messages` phase, ACP sampled 444.1 MiB and native workers sampled 887.3 MiB combined. The Stop samples measure session settling through ACP. The 100-trial figures above measure pipe acknowledgement timing.

## Production route qualification

[ACP #52](https://github.com/handochan/aelix-acp/issues/52) qualifies the `openai-codex` provider with model `gpt-6-luna`, API `openai-codex-responses` and base URL `https://chatgpt.com/backend-api`. The native row must advertise image input. The four resolved strings must match exactly. An endpoint alias, another provider or another API requires separate qualification. The Codex endpoint authenticates with an existing OAuth access token. Responses validation alone does not qualify the public OpenAI API or any other deployment.

To qualify another route, verify the pinned native serialization and actual endpoint with the same H-1 and ACP path. Compare final HTTP image identities and marker recognition for both queues, confirm the 8 MiB/20-image window and placeholder behavior with deterministic overflow tests, and check image-only receipts, pending Stop and diagnostics. Record the native route fields and results before extending the list. The 12 MiB payload cap and context allowances are ACP guardrails. The live smoke uses synthetic images and verifies the outgoing bytes and recognition at the tested sizes.

Run the opt-in macOS smoke manually with the installed, unchanged native wheels at the commit in `runtime-reference.json`. It uses an actual Codex account.

```sh
"$native/python" scripts/test_running_images_codex.py
```

Use `--auth-store` and `--models` if the existing Aelix login and Codex model row are in different locations. The probe requires at least ten minutes of token validity and stops on expiry or an authentication rejection. The parent opens the original auth store read-only and passes the access token to native over a socket in a private temporary directory. Native receives an in-memory override and the original store path stays out of the worker environment. The macOS sandbox denies ACP and native read/write access to the original store directory. A preflight verifies both denials before starting ACP. The smoke disables built-in tools and checks that only `a1b_probe` is active through native resources and in each serialized HTTP request. HOME, sessions and diagnostic capture are isolated. The probe disables auth writes and refresh and sends HTTP only to the exact Codex Responses endpoint. These controls protect this smoke's original credential store. They do not form a general same-user isolation boundary.

On macOS arm64 with native `83714045`, real Codex HTTP 200 responses recognized the synthetic PNG sent through steer, the JPEG sent through follow-up with `captionAdded:true`, and a client-derived 2048×1365 JPEG from a 6000×4000 source. Every outgoing image-bearing HTTP request contained one `input_image` whose SHA-256 matched the fixture. During Stop the grant was pending and the turn cancelled. The `inputImageCount` field stayed zero for every request in the Stop window through session close. Auth refresh/write guards and diagnostic marker counts were zero. These checks use ACP stdio with an H-1 byte-source fixture. Studio owns automatic resizing, preview and renderer diagnostics, and the live OS matrix remains separate. [Studio real-provider baseline](https://github.com/handochan/aelix-studio/issues/104#issuecomment-7075062758) · [Responses input reference](https://developers.openai.com/api/reference/resources/responses/methods/create)
