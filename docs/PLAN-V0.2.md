# PLAN-V0.2 — hermes-quixi: real-time voice + bidirectional file transfer + full Spixi parity

Authority: docs/SPEC.md (v0.1), docs/ARCH-CONTRACT.md (v1), docs/SPIXI-FUNCTIONS-MATRIX.md
(research companion to this plan — all wire facts verified there against pinned sources).
Baseline: v0.1.0 pushed at `7b6383b`, working tree clean.

Scope approved by user:
1. **Hermes real-time voice** — clause-by-clause streaming TTS via the gateway adapter
   streaming seam, barge-in interruption, spoken-text preprocessing, stop-phrase hang-up.
2. **Bidirectional Spixi file transfer** (plugin ↔ Spixi client).
3. **All Spixi functions available between a Spixi client and QuIXI** where the plugin can
   surface them (phased; matrix = docs/SPIXI-FUNCTIONS-MATRIX.md).

Rules carried from v0.1: no core overrides/patches, public imports only, validator clean,
stdlib-only `tools.py`, funds = notifications only (never sign/send transactions), every
behavior change lands with tests (baseline ≥48 passing must hold and grow).

---

## A. Streaming TTS over the gateway seam

### A.1 What the core already gives us (verified)

`gateway/streaming_tts_consumer.py` drives an adapter through four hooks defined on
`BasePlatformAdapter` (`gateway/platforms/base.py:2945-2964`) plus `StreamingTTSHandle` /
`AudioFormat` (`gateway/platforms/base_streaming_tts.py`):

```python
supports_streaming_tts(chat_id, audio_format) -> bool      # default False
begin_streaming_tts(chat_id, audio_format, metadata=None) -> Optional[StreamingTTSHandle]
write_streaming_tts(handle, chunk: bytes) -> None          # raw LE PCM, handle.audio_format
finish_streaming_tts(handle, *, interrupted=False) -> None
abort_streaming_tts(handle, error=None) -> None            # idempotent; late chunks dropped
```

Pipeline: LLM deltas → `SentenceChunker` (clause boundaries, `<think>` stripping) → thread-safe
queue → drain task synthesises each clause via a `StreamingTTSProvider` → `write_streaming_tts`.
Outcome flags: `completed` / `partial` / `suppress_whole_file` (set as soon as ANY chunk is
audible — the gateway then never replays whole-file auto-TTS for that turn,
`run_turn.py:1401-1409`). `on_delta(None)` flushes segment boundaries without ending audio.

### A.2 Adapter implementation (new: `streaming_tts.py` in plugin; adapter wires it)

Add to `QuixiAdapter`:

- `supports_streaming_tts(chat_id, audio_format)` → True iff there is an ACTIVE call for
  `chat_id` with a live `SpixiOpusCodec`, and `audio_format` is convertible (any rate/channel
  count/width — we resample; reject only if codec missing or call closed). Chat-id-keyed, so
  text chats keep the whole-file fallback path untouched.
- `begin_streaming_tts(chat_id, fmt, metadata)` → returns a `SpixiStreamHandle` (dataclass
  extending `StreamingTTSHandle`) holding: peer address, session_id, the call's codec, a
  resampler, an outbound frame batcher, `tts_active=True` on the `ActiveCall` (suppresses the
  idle watchdog exactly like `send_voice` does today — §8 row semantics preserved), and an
  abort event. Returns None (⇒ clean whole-file fallback) when no active call.
- `write_streaming_tts(handle, chunk)`:
  1. Resample chunk to 16 kHz mono s16le (see A.3), buffering partial frames.
  2. Cut 20 ms Opus frames (320 samples / 640 bytes), encode via the call codec.
  3. Batch frames per existing `BATCH_MIN_BYTES`(150)/`BATCH_MAX_FRAMES`(10) rules, wrap with
     `pack_opus_frames` (2-byte LE length prefixes), send ONE `/sendSpixiMessage?type=21`
     AppData message, then `await asyncio.sleep(FRAME_PACING_S * len(group))` — identical
     pacing discipline to v0.1 `send_voice`, so Spixi's receiver jitter buffer sees the same
     cadence it already handles.
  4. If `handle.aborted` → drop the chunk silently (contract requirement).
  5. First successful write flips `handle.audible = True` ⇒ consumer sets
     `suppress_whole_file` ⇒ gateway skips the whole-file auto-TTS reply. Nothing extra to do;
     the core owns suppression (turn-scoped key, `run_turn.py:1407`).
- `finish_streaming_tts(handle, interrupted)`: flush encoder tail, send remaining batch, set
  `call.tts_active = False`, reset VAD, mark call `active`. On `interrupted=True` also fire the
  barge-in annotation path (§B.4).
- `abort_streaming_tts(handle, error)`: idempotent — set `aborted`, `tts_active=False`, cancel
  any in-flight pacing sleep (sleep in small slices or use an Event.wait with timeout), leave
  the CALL itself alive (abort ≠ hangup; only type 31 ends a call). Late producer chunks are
  dropped by the handle check above.

Concurrency guard: at most one open streaming handle per call; a second `begin` while one is
open closes the previous handle first (abort semantics), because two pacing loops sharing one
AppData stream would interleave frames destructively.

### A.3 Sample-rate handling & resampling to 16k Opus

- Providers declare `sample_rate` (typically 24000; AudioFormat default 24000/1/2). Spixi VoIP
  is fixed 16 kHz mono (`Config.VoIP_sampleRate=16000`).
- New pure-Python helper `resample_pcm16(pcm, src_rate, dst_rate=16000)` in `quixi_voice.py`:
  linear interpolation with rounding, mono only; down-mix (mean) + width conversion (s32/f32→
  s16) defensively even though AudioFormat declares int16 — cheap insurance, unit-testable.
  No numpy dependency (keep plugin import-light); if profiling shows CPU pain on long replies,
  swap implementation later behind the same function signature.
- Frame cutter keeps a byte-level carry buffer so chunks of arbitrary size map cleanly onto
  640-byte frames (same invariant as v0.1 decode path).

### A.4 Spoken-text preprocessing

The consumer already strips markdown per clause (`_strip_markdown_for_tts`) and the SentenceChunker
handles clause splitting. Two plugin-side additions:
- Pass-through hook: `prepare_tts_text` base implementation exists; we do NOT override it (core
  behavior is right), but the voice-call system note should instruct concise spoken replies
  (mirrors `voice-mode.md` response guidance) — implemented as metadata on the MessageEvent
  path only if core exposes it; otherwise documented limitation.
- Numbers/symbols cleanup is core-owned; plugin adds nothing unless a defect is filed.

### A.5 Gateway fallback interaction (must-hold invariants)

1. Streaming fails BEFORE first audible chunk ⇒ `_HandleDeclined`/None ⇒ gateway falls back to
   whole-file TTS via `send_voice` (already implemented in v0.1 — keep bit-for-bit).
2. Streaming fails AFTER audible ⇒ outcome `partial` + `suppress_whole_file=True` ⇒ no replay.
3. Barge-in abort ⇒ consumer `abort("barge-in")` preserves suppression; pending-message flow
   queues the interrupting utterance for the next turn (§B).

---

## B. Barge-in during Spixi calls

Current v0.1 behavior: mic frames arriving while `state == "thinking"` are DROPPED (§7), and
during TTS playback (`tts_active`) frames still reach the VAD but the resulting utterance would
start a new thinking task mid-playback. That is the bug barge-in fixes.

### B.1 Detection

While a streaming handle (or legacy `send_voice`) is active for a call, inbound AppData frames
keep feeding a dedicated **playback VAD** (`EnergyVad` instance separate from the utterance VAD,
same thresholds but configurable `vad_threshold_playback`, default higher, e.g. 900 RMS, to
resist echo/line-leakage from the peer's own speakers — Spixi link has NO echo cancellation).
Speech onset sustained ≥ `min_speech_ms` while `tts_active` ⇒ barge-in event.

### B.2 Abort sequence (adapter-local, fast path)

On barge-in detected:
1. `handle.aborted = True`; consumer's next `write_streaming_tts` drops chunks; its drain loop
   notices via the existing aborted checks (no core change needed).
2. Cancel pacing sleeps; flush encoder state; `tts_active = False`.
3. The core ALSO runs its own path when the queued event surfaces: `run_turn.py:1088-1114`
   fires `agent.interrupt(pending_text)` + `_stts.abort("barge-in")` on the 200 ms pending-message
   poll — our adapter just needs the interrupting utterance to land in `_pending_messages`
   (it does automatically once we `handle_message(...)` the completed barge-in utterance).
   Do NOT duplicate `agent.interrupt` ourselves; rely on the gateway monitor (single owner).

### B.3 Queue / annotate / listen again

- The barge-in utterance completes normally (VAD end-of-speech), becomes a `MessageType.VOICE`
  MessageEvent (media cached wav) and is dispatched like any inbound voice message ⇒ it either
  interrupts the running turn (busy path) or becomes the next turn. Transcript/annotation:
  prefix metadata `{"quixi_barge_in": True}` so observability can distinguish.
- After abort, call returns to `state="active"`, VAD reset, idle watchdog re-armed — i.e.
  "listen again" without hanging up. Hang-up remains explicit: type 31 (stop phrase/tool/idle/
  corrupt stream).
- Guard: barge-in detection is suppressed for the first 250 ms after our first outbound frame
  (our own audio can leak into the peer's mic and back) — constant `BARGE_IN_GUARD_S`.

### B.4 Interrupted-flag bookkeeping

`finish_streaming_tts(handle, interrupted=True)` is called by the consumer when `abort()` raced
with completion; we use it only to log + set the annotation, never to alter call state twice
(idempotent flag flips).

---

## C. Stop-phrase hang-up — feasibility decision

Research finding: `speech/voice_mode_transcript.is_voice_stop_phrase` + `voice.stop_phrases`
(default `("stop",)`) exist ONLY in CLI/TUI voice mode (`speech/voice/mode.py`). The gateway
platform path has NO stop-phrase hook (grep of `gateway/` for `stop_phrases|is_voice_stop_phrase`:
zero hits). There is no core extension point that lets a platform adapter veto transcription
before dispatch.

Decision (two options, recommend both, A now / B upstream):

- **Option A (v0.2, shipped):** register tool `quixi_end_call(address?)` (§E) and speak a hint
  when a call is accepted ("say 'hang up' or 'goodbye' to end the call") via the existing TTS
  path. The AGENT decides to hang up from transcript semantics — works today with zero core
  changes and covers "stop/hang up/goodbye/that's all" naturally. A purely deterministic
  adapter-side matcher was considered and REJECTED: the adapter never sees transcripts
  pre-dispatch (STT happens gateway-side), so no phrase can be intercepted without a core hook.
- **Option B (upstream feature request, not this repo):** platform-level stop-phrase interception
  in `run_inbound_transcription` (adapter-declared `stop_phrases` consulted after STT, before
  `handle_message`). File as a Hermes core issue with a proposed patch sketch; out of scope for
  v0.2 code.

Risk if neither: users expect "stop" to hang up like CLI voice mode. Mitigation: Option A hint +
README note + the upstream issue link.

---

## D. Bidirectional file transfer

### D.1 Protocol recap (exact encodings — verified in matrix §2.4)

All payloads are inside `SpixiMessage.data`, sent via `/sendSpixiMessage?type=<code>&data=<hex>`.
Strings = .NET BinaryWriter format (7-bit continuation length prefix + UTF-8) — helper
`_write_dotnet_string` ALREADY EXISTS and is tested in `quixi_protocol.py`. Integers little-endian
fixed width (`uint64` = 8 B, `int32` = 4 B).

**fileHeader (12)** — sender → receiver:
```
str uid            (GUID "N" hex, 32 chars; generated locally)
str fileName       (sanitized basename, ≤ NAME_MAX_LEN)
uint64 fileSize    (LE)
int32 preview_len  (+ preview bytes if > 0; we always send 0 in v0.2)
int32 packetSize   (default 102400; may be lowered — see D.4 URL-size risk)
int32 channel      (usually 0)
```

**acceptFile (13)** — receiver → sender: `str uid`. Receiver side effect: create
`filePath = <dir>/<fileName>.<uid>.ixipart`, `SetLength(fileSize)`.

**requestFileData (11)** — receiver → sender, strictly sequential packet pull:
`str uid` + `uint64 packet_number`.

**fileData (10)** — sender → receiver: `str uid` + `uint64 packet_number` +
`int32 data_len` (+ chunk ≤ packetSize; last chunk shorter; `data_len=0` sentinel allowed).

**fileFullyReceived (23)** — receiver → sender on completion: payload =
`Crypto.stringToHash(uid)` = the uid string HEX-DECODED to 16 raw bytes (GUID hex → bytes).
Python equivalent: `bytes.fromhex(uid)`. Sender maps it back with `.hex()`.

### D.2 Outbound state machine (plugin sends a file TO a Spixi contact)

Tool-driven (`quixi_send_file`, §E). States: `PREPARING → HEADER_SENT → ACCEPTED → SENDING →
DONE | FAILED | TIMED_OUT | CANCELLED`.

1. PREPARING: validate local path exists, is a regular file, size within `max_outbound_size_bytes`
   (default 25 MiB — well under any HTTP/proxy limits after hex-doubling; configurable), read
   filename basename. Generate `uid = uuid4().hex`. Open file for read.
2. HEADER_SENT: build fileHeader bytes (preview_len=0, packetSize=CONFIG value, channel from
   metadata/default 0) → REST type 12. Record start timestamp.
3. WAIT accept: subscribe MQTT topic `AcceptFile` (add to TOPICS tuple); match `Uid` (case:
   model dict gives string uid) within `accept_timeout_s` (default 120 s) else FAILED(timeout).
   Mismatched uids ignored. Peer rejection manifests as no accept until timeout (Spixi UI has no
   explicit reject-wire message) — document that.
4. SENDING: on acceptFile(uid) → send packet 0 immediately (mirror
   `receiveAcceptFile → sendFileData(0)`). Then drive the exchange reactively: inbound
   `RequestFileData` MQTT events for our uid/packet N ⇒ reply type 10 with chunk N. Enforce
   sequentiality: cache chunks on demand (seek+read `packetSize*N`), never prefetch unbounded.
   Progress callback: `packet_done/total_packets` → optional status line every N packets (log only;
   no chat spam by default — `progress_interval_packets`, default 0=off).
5. DONE: receiver finalizes locally and emits fileFullyReceived(23) → we verify
   `bytes.fromhex(uid)` matches, close+dispose file, remove transfer state, report success with
   bytes+packets+duration. Failing that, DONE-on-last-packet-sent (some peers differ) — treat
   "all packets acknowledged by requests advancing past last" as terminal too (belt and braces,
   guarded by overall `transfer_timeout_s`, default 30 min).
6. Cleanup: finally-block disposes the stream; transfer removed from registry on ANY terminal
   state; stale transfers (no activity `packet_request_timeout_s`=60 s beyond their retry
   budget) are reaped by a periodic housekeeping task (reuse `_spawn` pattern; cap registry at
   4 concurrent outbound transfers, `MAX_ACTIVE_TRANSFERS`).

### D.3 Inbound state machine (Spixi peer sends a file TO the plugin)

Trigger: MQTT `FileHeader` (pre-mapped JSON dict `{Uid, FileName, FileSize, Preview, PacketSize,
Channel}` — dual-shape tolerant parse: dict OR base64-of-raw-binary, same philosophy as
`parse_app_data_message`).

Policy gate BEFORE any disk write:
- Sender allowlist: `settings.is_sender_allowed(sender)` AND new setting
  `files_auto_accept` (default **false**). Auto-accept off ⇒ log offer + notify agent as a
  DOCUMENT-flavored informational MessageEvent? NO — v0.2 keeps it simple: log + emit a TEXT
  MessageEvent "incoming file offer from <nick>: <name> (<size>); ask me to accept" ONLY when
  `files_notify_offers=true` (default true). Acceptance happens via tool `quixi_accept_file`
  (§E) or config allowlist auto-accept. Never silent-auto-accept from strangers.
- Sanitization: `fileName` → strip path separators (`os.path.basename`, also reject `\`), drop
  `.`/`..` names, strip control chars, enforce `NAME_MAX_LEN=128`, refuse empty. Download dir =
  plugin-managed `QUIXI_FILES_DIR` (default `<profile home>/quixi-files`), resolved+contained
  (final path must stay under dir after `realpath`). Collision: append `-N` before extension
  (mirror Spixi).
- Size gate: `FileSize` ≤ `max_inbound_size_bytes` (default 25 MiB) else REJECT with log+notify.
  Also enforce declared `PacketSize` sane (≤ 1 MiB) and consistent with what we compute.

States: `OFFERED → (ACCEPT_PENDING | DECLINED) → RECEIVING → COMPLETE | FAILED | TIMED_OUT`.

1. OFFERED: store transfer record `{uid, name, size, packetSize, channel, sender, temp_path}`;
   temp file `<safe_name>.<uid>.ixipart` created ONLY on accept (mirror Spixi: `File.Create` +
   `SetLength(fileSize)` — preallocation; Python: open wb + truncate(size)).
2. On accept (auto or tool): send type 13 acceptFile(`str uid`); set
   `lastTimeStamp=now`, `lastPacket=0`.
3. RECEIVING: inbound `FileData` MQTT events (mapped dict `{Uid, PacketNumber, Data:b64}`):
   - dedup log per uid (set of received packet numbers, bounded — prune on complete);
   - strict sequence: accept only `PacketNumber == lastPacket` else DROP (matches Spixi
     semantics; duplicates tolerated via dedup set);
   - sanity: `PacketNumber * packetSize >= fileSize` ⇒ drop; clamp write length to remainder;
   - seek+write at `packetSize * PacketNumber`; update `lastPacket += 1`, timestamp;
   - advance: if `(lastPacket * packetSize) >= fileSize` ⇒ COMPLETE (finalize below) else send
     type 11 requestFileData(uid, lastPacket).
   - stall watchdog: per-transfer timer; no progress for `packet_request_timeout_s` (60 s) ⇒
     re-request `lastPacket` (mirror `TransferManager.onUpdate`), up to `max_stall_retries`
     (default 5) then FAILED(timeout) + cleanup temp file.
4. COMPLETE: close file; atomic-ish rename temp → final safe path (collision suffix); remove
   from registry; send type 23 `fileFullyReceived` with `bytes.fromhex(uid)` hex-encoded; emit
   MessageEvent mapping the finished file by MIME/extension (§E.3); log summary.
5. Cleanup guarantees: temp `.ixipart` deleted on FAILURE/TIMEOUT/CANCEL/disconnect (housekeeping
   reaper scans for orphaned `*.ixipart` older than 24 h at connect — best effort). Registry
   capped (`MAX_ACTIVE_INBOUND`, default 4); excess offers declined by policy log.

### D.4 Limits, sizes, and the URL-length risk

- Hex doubling: a 102400-byte packet → ~205 KB query string on a GET. HttpListener default max
  URI is generous (~32 kchars historically configurable; .NET Core HttpListener has no hard
  small cap but proxies/LBs may cut). **MITIGATION (design decision):** our OWN outbound
  transfers negotiate `packetSize` down to `QUIXI_FILE_PACKET_SIZE` default **16384 B** (→ ~33 KB
  URL, safely under typical limits). Receivers honor the header's packetSize (Spixi reads it from
  the header; `TransferManager.receiveFileData` uses `transfer.packetSize`), so this is protocol-
  legal. INBOUND transfers use whatever packetSize the PEER chose (peer default 102400 → inbound
  MQTT payloads are broker-sized, not URL-sized — no problem). **Empirical probe required before
  coding (task P0):** send one real 16 KiB and one 100 KiB hex `fileData` via curl against the
  live node; record breakage threshold. If 100 KiB works, default can rise (config, not code).
- Max file size defaults: outbound/inbound 25 MiB each (config-bound; hard ceiling advice
  100 MiB). Rationale: memory-bounded chunking means size is mostly disk+time; timeouts bound it.
- Filename limits: `NAME_MAX_LEN=128`, sanitization list above. Preview bytes: never generated
  outbound (int32 0), never trusted inbound (ignored in v0.2).

### D.5 Security notes (file transfer)

- Path traversal: NEVER join unsanitized `FileName` onto any base; basename-only + containment
  check after realpath resolve. Symlink attack on download dir: create dir with mode 0700,
  refuse if it is a symlink.
- Zip-bomb style abuse: preallocated sparse temp + size gate bounds disk; total concurrent disk
  budget = `MAX_ACTIVE_* × max_size_bytes` (documented).
- Content-type trust: inbound files are DATA, never executed; MEDIA mapping is display-only.
- Uid spoofing: accept/request/fileData handlers match uid AND sender address against the
  transfer record (a random stranger guessing a GUID cannot steer our state).
- No wallet interaction anywhere in this feature.

---

## E. New tools & event mappings

### E.1 Tools added to `tools.py` (stdlib urllib, sync handlers, JSON-string results — same
contract as v0.1 seven tools):

| Tool | Params | Behavior |
|---|---|---|
| `quixi_send_file` | `address`, `path`, [`channel`=0] | Drives D.2 via the adapter-side service (DD-2 bridge below); returns `{success, uid, bytes, packets, duration_s}` or a clean error when no adapter is connected. |
| `quixi_accept_file` | `address`, `uid` | Sends type 13 via REST; adapter's inbound state machine (already subscribed) takes over. Non-blocking. |
| `quixi_reject_file` | `address`, `uid` | Log+decline (no wire reject exists; records local decline + optional notification message). |
| `quixi_end_call` | [`address`] (default: single active call, else error listing active calls) | Sends type 31 appEndSession via REST only (tools never touch the adapter instance — import-light rule); the adapter observes the `AppEndSession` MQTT topic it already subscribes to and performs local cleanup. Zero coupling. |
| `quixi_files_list` (optional, phase 3) | [`address`] | Lists recent inbound completions from the files dir manifest. |

**E.1a — the MQTT-in-tools problem:** `quixi_send_file` must wait for `AcceptFile`, which arrives
on MQTT, but tools must stay stdlib-only and must not import the adapter. Options considered:
(i) short-lived synchronous paho subscriber inside the tool — violates the stdlib-only rule and
duplicates broker connections: REJECTED. (ii) REST polling of `/getLastMessages` — AcceptFile is
not a chat message and never appears there: REJECTED.
**Chosen (DD-2):** module-level service-request bridge — `tools.py` publishes a request onto a
plain `queue.Queue`/future registry exposed by a tiny shared module (no adapter import); the
`QuixiAdapter` registers a handler at connect() and drains requests on the gateway loop, running
the full D.2 exchange with REST sends + MQTT waits, then resolves the future the tool awaits
(with timeout). Tools stay import-light; all protocol logic stays in the adapter. When no
adapter is connected (pure CLI tool use), the tool returns a clear error: "outbound file transfer
requires the quixi platform to be connected". Flagged for Cassandra review as DESIGN DECISION DD-2.

### E.2 Inbound attachment mapping (completed inbound files + offers)

Map finished inbound files to `MessageEvent` media by sniffing magic bytes first, falling back
to extension:
- image/* → `MessageType.PHOTO`; video/* → `VIDEO`; audio/* → `AUDIO` (voice-note-ish short
  clips → `VOICE` only if ≤ `max_utterance_s*2`; else AUDIO); everything else → `DOCUMENT`.
- Text files (`.txt/.md/.csv/.json/.log`, ≤ 64 KiB) additionally attach contents as event `text`
  (truncated, labeled) so the agent can read them without a file tool round-trip.
- Source: reuse `gateway.media_repair`/`cache_audio_from_bytes` conventions; media_urls point at
  the finalized file path (NOT the temp). Caption/metadata: `{sender nick, size, packets, uid,
  channel}`.
- Voice-call recordings: none in v0.2 (calls are live, not recorded) — explicit non-goal.

### E.3 Outbound attachments (agent → peer)

v0.2 ships file SENDING via `quixi_send_file` only. Attaching media generated by the agent to a
Spixi chat (e.g. "send me that chart") = same tool with the produced file path; no changes to
`send()`/`send_voice()` signatures. Photo/audio inline in normal chat stays whole-file via
existing paths (out of scope).

---

## F. Additional Spixi features — phasing

| Phase | Features | Wire path | Notes |
|---|---|---|---|
| P1 (v0.2 core) | streaming TTS, barge-in, stop-phrase (Option A), file transfer both directions, `quixi_end_call`, `quixi_send_file`, `quixi_accept_file` | REST + MQTT topics listed in D | acceptance criteria below |
| P2 (v0.2 stretch) | `chatStream` (53) streamed reply text via `/sendChatStreamMessage` (auto-sequenced); inbound `MsgTyping` awareness (log only); `msgRead/MsgReceived` surfaced as delivery annotations on previously sent messages | REST + `ChatStream`/`MsgRead`/`MsgReceived` topics | Only ship chatStream if peer-client interop test passes (sequence-gap semantics); otherwise defer |
| P3 (v0.3 candidate) | `msgReaction` outbound (👍 on understood commands) + inbound reaction annotations; `MsgDelete` honoring; `Avatar` caching + PHOTO-event option; `Nick` change notifications; `LeaveConfirmed` → cache cleanup + optional removeContact; `FriendStatusUpdate` presence in `get_chat_info` | mixed | all low-risk, individually toggleable via config |
| P4 (deferred, needs live group testing) | Group chats (`FriendType.Group`): groupAddress/groupSenderAddress plumbing on chat/appData/file flows, bot-action handling (kick/ban notifications), `createGroup` UX | — | QuIXI group semantics untested against real groups; do not promise |
| Unsupported (documented, never emit) | legacy call codes 14–17, keys/keys2 (internal handshake), msgReport, secureConnection 50/51, reserved 0xF0–0xFF, botGetMessages | — | listed in matrix §2 |

Funds/transactions (5/6/18/46/47/48/49): **notification-only**, any phase. Render as
"incoming payment request/notification" texts with tx ids; NEVER construct, sign, or broadcast;
no config may enable sending. (QuIXI exposes no funds-send REST anyway.)

---

## G. Task breakdown (file-level, for delegation)

Roles: Daedalus = implementation; Cassandra = QA/verification; Perdix = integration/spike
(PROTOCOL PROBES P0); Metis = docs/contracts; Teto = security review; Talos = release/QA gates
(same crew as v0.1 per docs/VERIFICATION.md history).

| ID | Owner | Files | Work |
|---|---|---|---|
| P0 | Perdix | `scripts/probe_rest_sizes.sh` (throwaway, scratch) | Empirical: hex `fileData` URL-size probe vs live QuIXI (16 KiB vs 100 KiB packets); confirm AcceptFile/FileHeader mapped-dict JSON shapes on the wire; confirm stop-phrase absence claim. Output: findings memo appended to MATRIX (research artifacts allowed in scratch only). |
| T1 | Daedalus | `quixi_voice.py` | `resample_pcm16`, frame-cutter carry buffer helpers + unit tests (rates 24k/44.1k/48k/8k→16k, odd lengths, mono downmix defensive paths). Pure logic, no libopus. |
| T2 | Daedalus | `quixi_protocol.py` | .NET-string/int packers for file-header/data/request/accept/fully-received payloads (`pack_file_header`, `pack_file_data`, `unpack_file_header_dict` dual-shape parser, `dotnet_str` reader export); tests incl. GUID-uid round trip and `bytes.fromhex(uid)` equivalence with `Crypto.stringToHash`. |
| T3 | Daedalus | `streaming_tts.py` (new) + `adapter.py` | Streaming-TTS seam (§A): handle class, begin/write/finish/abort, pacing loop refactor shared with `send_voice` (extract `_pump_opus_batches` used by both), single-handle-per-call guard, `BARGE_IN_GUARD_S`, playback-VAD wiring. Tests: fake provider stream → assert paced type-21 sends, abort drops late chunks, finish flushes tail, fallback unchanged when no call. |
| T4 | Daedalus | `adapter.py` | Barge-in state machine (§B): playback VAD instance, busy-path event dispatch, annotation metadata, guard window; idle-watchdog interplay regression tests (tts_active suppression rows must still pass). |
| T5 | Daedalus | `files_transfer.py` (new) + `adapter.py` | Inbound state machine (§D.3) + outbound service (§D.2/DD-2 queue bridge); MQTT topic additions (`FileHeader, AcceptFile, RequestFileData, FileData, FileFullyReceived`); sanitization helpers; watchdog/reaper; tests: sequential-drop/dedup/stall-retry/timeout/cleanup/traversal-refusal/size-gate/uid-spoof. |
| T6 | Daedalus | `tools.py` | `quixi_send_file`, `quixi_accept_file`, `quixi_reject_file`, `quixi_end_call` (+service-request queue bridge, DD-2); stdlib-only maintained; tests for schema/validation/no-adapter fallback error. |
| T7 | Daedalus | `config.py` | New settings: `files_dir`, `files_auto_accept`(false), `files_notify_offers`(true), `max_in/outbound_size_bytes`, `file_packet_size`(16384 post-P0), `accept_timeout_s`, `transfer_timeout_s`, `max_active_transfers`, `vad_threshold_playback`, `barge_in_guard_s`; bounded-int parsing + warnings like v0.1 M2 rows. |
| T8 | Cassandra | `tests/test_streaming_tts.py`, `tests/test_file_transfer.py`, extend `tests/mock_quixi.py` | Mock-node scenarios: full outbound transfer (header→accept→seq packets→fullyReceived), inbound counterpart, barge-in abort mid-stream, stop-phrase tool hangup, resampler golden vectors, fallback-path regression. Keep total suite green ≥ prior count. |
| T9 | Teto | review pass | Security review vs §D.5 checklist + funds-notification-only invariant grep audit (no signing code paths introduced); secret logging scan; path-containment fuzz on filename sanitizer. |
| T10 | Metis | `docs/ARCH-CONTRACT.md` (v2 addendum), `README.md`, `plugin.yaml` version bump | Contract addendum for new modules/state machines; README feature table + stop-phrase honest-limitation note + upstream issue link; catalog entry refresh per pinning policy. |
| T11 | Talos | release gate | Re-run full verification doc pattern (docs/VERIFICATION.md style), smoke_real_node.py extension for one real file echo if a testnet contact exists, tag v0.2.0 only when all AC below pass. |

Sequencing: P0 → T1/T2 (parallel) → T3+T4 (one PR-sized slice: voice) → T5+T6+T7 (files slice)
→ T8 throughout → T9/T10 → T11. Each slice independently shippable behind config flags
(`voice.streaming_tts`, `files.enabled` default true but inert without tools usage).

---

## H. Risks & unknowns

| # | Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|---|
| R1 | Large hex GET URLs rejected/truncated by HttpListener or intermediary | Med | High (outbound files) | P0 probe; default packetSize 16384; per-transfer failure surfaced cleanly |
| R2 | Echo self-trigger: peer speaker audio leaks into their mic → instant self-barge-in loops on half-duplex Spixi link | High | Med | playback-VAD threshold raised, 250 ms guard window, config-tunable; document headphones recommendation (same as Grok full_duplex note) |
| R3 | Streaming provider rate/format surprises (44.1k, stereo, float) | Low | Med | Defensive resampler conversions + unit tests; AudioFormat respected as declared truth |
| R4 | No stop-phrase hook in gateway path ⇒ expectation mismatch | Certain (documented) | Low | Option A tool+hint; upstream issue (Option B) filed; README honesty section |
| R5 | MQTT payload shape drift between QuIXI builds (dict vs base64) | Med | Med | Dual-shape parsers everywhere (proven pattern from v0.1 AppData); P0 confirms live shapes |
| R6 | Peer cancels/vanishes mid-transfer (no wire reject) | Med | Low | Timeouts + reaper + temp cleanup; user-visible failure states |
| R7 | Concurrent transfers interleave AppData pacing with TTS pacing on one call | Low | Med | Single pacer owner per call: file sends and TTS never share a call simultaneously (guard: begin_streaming_tts rejects while transfer active and vice versa) |
| R8 | Suite growth breaks the ≥48-test baseline discipline | Low | Low | T8 grows suite additively; CI-style local run before tag (Talos) |
| R9 | Group-chat assumptions leak into DM code paths | Med | Med | P4 explicitly deferred; group fields ignored (logged) in P1–P3 |
| R10 | Funds-topic misuse (agent tries to pay) | Low | High | Notification-only rendering; Teto invariant audit; no REST exists for sending |

Open questions needing empirical answers (P0 / live node):
1. Exact HTTP limit behavior for ~33 KB vs ~205 KB query strings on the deployed QuIXI build.
2. Live JSON shapes for FileHeader/AcceptFile/RequestFileData/FileData topics (mapped dicts vs
   base64) on the actual node version in production.
3. Whether a stock Spixi client auto-prompts or auto-accepts incoming file offers (affects
   whether `quixi_accept_file` is usually unnecessary for human peers).
4. Spixi client behavior on `fileFullyReceived` mismatch (uid hash collisions impossible at
   GUID scale — assumed benign).

---

## I. Acceptance criteria (numbered; all must pass for v0.2.0)

1. With an active Spixi call and a streaming TTS provider configured, a reply begins speaking
   after the FIRST clause; measured: first outbound type-21 AppData precedes LLM generation
   completion (integration test with fake delta source proves ordering).
2. Outbound audio is 16 kHz mono Opus in 20 ms frames, batched ≥150 B / ≤10 frames, paced at
   20 ms/frame; a captured send sequence decodes back to intelligible PCM (round-trip test).
3. When streaming audio became audible, the gateway does NOT send a whole-file auto-TTS reply
   for that turn (suppression asserted via `suppress_whole_file` + turn-key marking).
4. When streaming fails before first audible chunk, the v0.1 whole-file `send_voice` path fires
   unchanged (regression test with failing fake provider).
5. Barge-in: speech detected during playback (above `vad_threshold_playback`, after guard
   window) stops audio within one pacing slice; the utterance is queued/dispatched as a VOICE
   MessageEvent with `quixi_barge_in` metadata; the call returns to listening (state=active,
   idle watchdog armed); no type-31 is sent.
6. Stop phrase (Option A): `quixi_end_call` sends type 31 and the adapter cleans up on the
   observed `AppEndSession` event; call state CLOSED, timers cancelled; README documents the
   no-core-hook limitation and links the upstream request.
7. Outbound file transfer to a mock peer completes end-to-end: header(uid,name,size,packetSize,
   channel) → accept → strictly sequential data packets → completion; result JSON reports
   uid/bytes/packets/duration; unit-tested against `tests/mock_quixi.py`.
8. Inbound file transfer from a mock peer completes: offer gated by allowlist/auto-accept
   policy; sanitized temp path contained under files dir; sequential receive with dedup;
   stall re-request after 60 s (mock clock); finalize renames atomically-ish and emits
   type 23 with `bytes.fromhex(uid)`; MessageEvent mapping asserts PHOTO/AUDIO/VIDEO/DOCUMENT
   cases + text-attachment case.
9. Security refusals proven by tests: directory-traversal filenames (parent-directory
   segments) rejected; oversized file rejected; non-allowlisted sender never auto-accepted;
   uid-mismatched AcceptFile/RequestFileData/FileData ignored; failed/timed-out transfer
   leaves no `.ixipart` orphan (reaper test).
10. New settings parse with bounded-int guards and warn on invalid values (M2-row parity);
    defaults documented in README/config comments.
11. `tools.py` remains stdlib-only (urllib/json/base64) — validated by import-graph test;
    tools work without the adapter running (clean error) and route through the adapter when
    connected (DD-2 queue bridge test).
12. Funds topics (SentFunds/RequestFunds/transaction*) render as notifications only; audit grep
    proves no transaction-construction/signing/broadcast code path exists in the plugin.
13. Full test suite green: zero failures, count ≥ v0.1 baseline (≥48) + all new tests;
    `hermes plugins validate` clean (no private-import warnings).
14. Docs updated: ARCH-CONTRACT v2 addendum merged, MATRIX reflects any P0 findings, README
    feature + limitations sections current; catalog pin refreshed only at release commit.
15. Smoke on real node (if environment permits): one text round trip, one voice call with
    streaming TTS, one file echo — recorded in VERIFICATION-style doc; otherwise skipped with
    stated reason (no fabricated results).
