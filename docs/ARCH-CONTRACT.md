# hermes-quixi — Architecture Contract (v1)

Authority: docs/SPEC.md (v0.1). This document freezes module boundaries, threading, state
machines and invariants. Implementation (Daedalus) must not deviate without a written
deviation note. No core overrides; public imports only (validator clean).

## 1. Components

```
                       Hermes gateway (read-only core)
                                |  MessageEvent / send() / send_voice()
+-------------------------------v--------------------------------+
| adapter.py  QuixiAdapter(BasePlatformAdapter)                   |
|  - inbound dispatch _handle_event(topic, payload)               |
|  - call state machine (ActiveCall per peer)                     |
|  - config resolution (config.py, extra_or_secret)               |
+-----+----------------+------------------+-----------------------+
      |                |                  |
      v                v                  v
quixi_client.py   MQTT subscriber     quixi_voice.py
 REST (httpx)     (paho-mqtt,          SpixiOpusCodec (opuslib, lazy),
 GET only,        dedicated network    EnergyVad, pcm_to_wav_bytes,
 Basic auth,      thread)              decode_audio_file_to_pcm16k (ffmpeg
 15s timeout)                            subprocess, arg-list only)
      |                |                  |
      +-------+--------+                  |
              v                           v
       QuIXI node (127.0.0.1:8001 /  :1883 MQTT)   Spixi peers

tools.py  register_tools(ctx): quixi_status, quixi_contacts,
quixi_send_message, quixi_get_messages, quixi_add_contact,
quixi_accept_contact, quixi_remove_contact  (stdlib urllib only,
own HTTP path, no adapter import — import-light discovery contract)
```

Ownership split: quixi_protocol.py = pure codec (AppDataMessage encode/decode,
frame pack/iter, both MQTT payload shapes). quixi_client.py = REST. quixi_voice.py =
audio. adapter.py = orchestration only. tools.py = independent, no adapter deps.

## 2. Threading / async model

- paho-mqtt runs its own network thread (loop_start). The MQTT callback MUST NOT touch
  asyncio objects directly. It serializes (topic, payload) into a queue.Queue and a
  single asyncio consumer task drains it via loop.call_soon_threadsafe onto the gateway
  loop. All adapter logic (state machine, handle_message awaits) runs on the loop.
- MQTT thread lifetime == adapter connect()/disconnect(). Reconnect via paho built-in
  backoff; on reconnect, resubscribe all SPEC topics, QoS 0, no retained messages.
- REST calls are httpx async in adapter; tools use sync urllib (15 s timeout) inside
  the sync handler — tools never run on the loop.
- ffmpeg runs as asyncio subprocess (never blocking the loop); 60 s timeout, kill on
  expiry. opuslib encode/decode is CPU-light per 20 ms frame and runs inline on the loop
  (acceptable for v1; note as future offload).
- Ordering guarantee: frames for one call are emitted sequentially by a single
  utterance-serialization path (see §7).

## 3. Call state machine (per peer address)

States: IDLE -> REQUESTED -> (ACTIVE | REJECTED_LOCAL | REJECTED_REMOTE | CLOSED)

Transitions (inbound, MQTT consumer task):
- AppRequest(22), allowlist OK, codec "opus" offered, no call for peer:
  IDLE -> REQUESTED; send accept (28, AppDataMessage(session, b"opus"),
  flags T,F,F,F); REQUESTED -> ACTIVE on our own send success (optimistic; no server ack).
- AppRequest when peer busy / no opus / not allowed / voice disabled / opuslib missing:
  send reject (29, flags T,T,T,F), stay IDLE. Empty allowlist => reject + WARN log.
- AppRequestAccept(28) (we never dial in v1, so this arrives only from peer-initiated
  flows or stale sessions): if session matches ACTIVE/REQUESTED call, mark ACTIVE;
  otherwise ignore+log.
- AppRequestReject(29) matching session: -> CLOSED, cleanup timers/buffers.
- AppEndSession(31) matching session: -> CLOSED, cleanup. Non-matching: ignore.
- disconnect(): for each non-CLOSED call, best-effort send appEndSession (31,
  AppDataMessage(session, None), flags T,T,F,F); then CLOSED.
- Timeout: state ACTIVE with no inbound AppData for 120 s => send 31, CLOSED (log).
  STATE "thinking" > 180 s => back to ACTIVE, reset VAD, log warning (SPEC-mandated).

ActiveCall fields: session_id, peer, nickname, codec, vad, encoder, decoder, state,
created. Session id = 16 raw GUID bytes, carried base64 inside AppDataMessage.

## 4. Identity mapping

- Ixian base58 address IS the identity: chat_id == user_id == normalized base58.
- Normalization: strip whitespace; if an "_checksum"-style "_..." suffix is present,
  take the part before "_". /contacts uses walletAddress.base58Address. Never store
  checksummed variants; always compare normalized.
- Session key = (peer_normalized, session_id). Message dedup key = (topic, sender,
  StreamMessage.id) via gateway MessageDeduplicator; fallback key for QoS-0 duplicates
  = sha256(topic|sender|data) within a 60 s window.
- Nickname cache: keyed by normalized address, updated from /contacts and Nick(2) events;
  unknown sender -> display name = truncated address.

## 5. Allowlist + auto-answer policy

- Auto-answer ONLY if voice_enabled AND (allow_all OR sender in QUIXI_ALLOWED_USERS).
- Otherwise reject(29) + log. Never auto-accept contact requests (RequestAdd2/AcceptAdd2):
  log only; acceptance is a manual quixi_accept_contact tool call.
- Contact add/accept/remove exist solely as explicit tools; the adapter never calls them.

## 6. Message id / dedup

- Text chat (topic Chat): dedup on StreamMessage.id; deliver once as TEXT MessageEvent.
- Voice frames: never deduped (loss is tolerable in v1; QoS 0 contract).
- Outbound text: send via REST /sendChatMessage; no server echo correlation — do not
  dedup our own sends against inbound (sender filter: ignore messages whose sender ==
  our own /mywallet address if it ever appears).

## 7. Concurrency limits

- Exactly one active call per peer; a second AppRequest from a busy peer is rejected(29).
- Utterance serialization per call: while state == "thinking" (waiting on
  handle_message VOICE round-trip), all inbound mic frames are dropped; TTS output via
  send_voice is streamed as one ordered sequence of appData(21) messages, paced at
  20 ms/frame, batched >= 150 bytes, <= 10 frames/message; state returns to ACTIVE only
  after the last frame is sent, then VAD + buffers reset for the next turn.
- One ffmpeg decode at a time per process (asyncio lock); one VAD per ActiveCall.

## 8. Failure modes

| Failure | Behavior |
|---|---|
| QuIXI REST down | send() returns SendResult(success=False); tools return {"success": false, "error": ...}; no crash; status tool reports it |
| MQTT down | adapter stays "connecting", paho retries w/ backoff; text chat silently degraded (inbound only); no state corruption |
| opuslib/libopus missing | check_fn passes (opus optional); at call time reject the call with log; text chat unaffected |
| ffmpeg failure/timeout | RuntimeError -> send_voice returns SendResult(success=False, error=...); call stays ACTIVE; log |
| Long TTS (> call timeout window) | pacing loop must not block the event loop; per-call silence timeout (§3) is measured from last inbound frame, not from TTS start — TTS in progress suppresses the timeout |
| Malformed/unknown MQTT payload | log at WARNING, drop; never raise into paho thread |
| Decoder desync/corrupt frame | skip frame (bounded: skip up to N consecutive, then reject call with 31) |

## 9. Security invariants (non-negotiable)

1. Wallet is NEVER read: no /mywallet in adapter hot path beyond optional identity
   self-check at connect; no key files, no private keys anywhere in the plugin.
2. No auto-accept of contacts, ever (adapter code path must not exist).
3. Secrets only via Hermes scope: get_scoped_secret / get_secret / extra_or_secret;
   never bare os.environ for QUIXI_API_USER/PASSWORD; never log secrets or full auth
   headers; tools wrap get_secret in try/except (UnscopedSecretError -> defaults).
4. ffmpeg invoked via exec arg-list only (create_subprocess_exec, no shell=True, no
   user-controlled strings in format flags).
5. No arbitrary file writes: audio materialized only via cache_audio_from_bytes /
   pcm_to_wav_bytes in-memory or Hermes-managed paths.
6. Public imports only; no hermes_cli.* / gateway.* internals; zero core patches.
7. All Spixi flag strings sent as "true"/"false" (QuIXI bool.Parse) — no truthy garbage.

## 10. Acceptance criteria (v1 checklist)

1. pytest (Hermes venv python) green with no live QuIXI/mosquitto: protocol roundtrip
   (AppDataMessage both wire shapes), opus frame pack/iter, VAD state, adapter tests
   via injected _handle_event + fake REST client.
2. hermes plugins validate --install-deps exits 0; hermes plugins doctor loads clean.
3. py_compile clean for all modules; provides_tools matches the 7 exact tool names.
4. Text: inbound Chat -> TEXT MessageEvent (dedup proven); send() -> /sendChatMessage
   with URL-encoded params.
5. Calls: allowlisted AppRequest accepted with exact flag sets (28: T,F,F,F;
   29: T,T,T,F; 31: T,T,F,F); non-allowlisted and busy-peer requests rejected and
   logged; RequestAdd2 logged only, never accepted.
6. Voice: appData -> PCM -> WAV -> VOICE event; send_voice streams length-prefixed
   opus frames paced and batched per §7; state returns to ACTIVE; 180 s thinking
   timeout resets to ACTIVE; silence timeout closes call.
7. Degradation matrix (§8) each covered by at least one test — MET 2026-12-22: the
   REST-down / MQTT-down / opuslib-missing rows are proven by
   `tests/test_b2_failure_rows.py` (17 tests, Talos B2 closure) and the corrupt-frame row
   by `tests/test_hardening.py` (Talos G2); full coverage map in `docs/VERIFICATION.md`.
8. Invariant audit (§9): grep-level check that no module reads wallet keys, no
   os.environ for secrets, no shell=True, no auto-accept path; secrets never logged.
9. Address normalization proven for "_checksum" suffix and whitespace cases.
10. README documents voice.auto_tts prerequisite, ffmpeg use, QuIXI/mosquitto setup,
    limitations; LICENSE MIT; no binaries/.pyc/wallet files committed.

---

# v0.2 addendum (streaming TTS · barge-in · file transfer · parity) — appended 2026-12-22

Authority: `docs/PLAN-V0.2.md`; verified surface: `docs/VERIFICATION.md` (v0.2.0 section),
`docs/SPIXI-FUNCTIONS-MATRIX.md`. Sections 1–10 above remain the v1 contract verbatim and
all §9 security invariants stay binding; where v0.2 extends behavior, this addendum wins.
New modules: `streaming_tts.py`, `files_transfer.py`, `spixi_parity.py` (adapter wiring in
`adapter.py`; codecs in `quixi_protocol.py`; settings in `config.py`).

## A2. Streaming TTS seam (extends §3, §7)

- Adapter implements the gateway streaming hooks on `QuixiAdapter`:
  `supports_streaming_tts` (True iff an ACTIVE call with a live codec exists for the chat_id
  and `QUIXI_VOICE_STREAMING_TTS` is not false), `begin_streaming_tts` →
  `SpixiStreamHandle` (holds peer, session_id, call codec, resampler, outbound batcher; sets
  `tts_active` on the ActiveCall), `write_streaming_tts` (resample provider PCM → 16 kHz mono
  s16le via linear interpolation, cut 20 ms / 640-byte frames with a byte-level carry buffer,
  Opus-encode, batch ≥150 B / ≤10 frames, pack with 2-byte LE length prefixes, ONE
  `/sendSpixiMessage?type=21` per batch, paced at 20 ms/frame — same discipline as v0.1
  `send_voice`), `finish_streaming_tts(interrupted)` (flush encoder tail + remaining batch,
  `tts_active=False`, VAD reset, state=active), `abort_streaming_tts` (idempotent; aborted
  handle silently drops late chunks and discards encoder carry; abort ≠ hangup — never sends
  type 31).
- Single open handle per call: a second `begin` aborts the previous handle first (two pacing
  loops on one AppData stream would interleave frames destructively). PLAN R7: file sending
  and streaming TTS never share one call simultaneously — each side refuses while the other
  is active.
- Suppression/fallback ownership stays with the core: first audible write ⇒ consumer sets
  `suppress_whole_file` ⇒ gateway skips whole-file auto-TTS for that turn. Streaming failure
  BEFORE the first audible chunk ⇒ clean fallback to the v0.1 whole-file `send_voice` path
  (bit-for-bit regression-tested). Failure AFTER audible ⇒ outcome `partial`, no replay.
- Idle-watchdog interaction (§3 timeout row): `tts_active` suppresses the 120 s idle hangup
  exactly like legacy `send_voice`; the flag clears on finish/abort and the watchdog re-arms
  on return to active. The 180 s `THINKING_SAFETY_S` behavior is unchanged.
- Import hygiene (pre-release hardening): the handle base type resolves through the PUBLIC
  `gateway.platforms.base` re-export of `StreamingTTSHandle`, with a local duck-typed
  stand-in as fallback — `streaming_tts.py` keeps no private-module imports (validator
  confirms; catalog rule 9 clean).

## A3. Barge-in (extends §7)

- Dedicated playback `EnergyVad` (threshold `QUIXI_VOICE_VAD_THRESHOLD_PLAYBACK`, default 900
  int16 RMS — higher than the utterance VAD because the Spixi link has NO echo cancellation)
  feeds on inbound AppData while `tts_active`. Sustained speech ≥ `min_speech_ms` after
  `BARGE_IN_GUARD_S` (default 0.25 s, `QUIXI_VOICE_BARGE_IN_GUARD_S`, measured from our first
  outbound frame — echo guard) ⇒ barge-in event.
- Abort sequence is adapter-local and fast: handle aborted → next writes dropped → pacing
  sleeps cancelled → encoder flushed → `tts_active=False`. The call returns to `state="active"`
  with the idle watchdog re-armed ("listen again"); NO type 31 is sent. Hangup remains explicit
  (type 31 only: stop phrase/tool/idle/corrupt stream/disconnect).
- The interrupting utterance completes normally and is dispatched as a VOICE MessageEvent
  annotated `quixi_barge_in=True` (consumed once). The gateway's pending-message monitor owns
  `agent.interrupt` + `stts.abort("barge-in")` — single owner; the adapter must NOT duplicate
  the interrupt. Legacy whole-file `send_voice` playback is barge-in capable too.
- Half-duplex caveat (documented in README): peer speaker leakage into their own mic can
  self-trigger barge-in; knobs are the playback threshold + guard window; headphones
  recommended.

## A4. Stop phrase — Option A (honest limitation)

- The gateway platform path has NO stop-phrase hook (`voice.stop_phrases` /
  `is_voice_stop_phrase` are CLI/TUI voice-mode only); STT happens gateway-side before
  dispatch, so no adapter can intercept phrases deterministically. Shipped (PLAN §C Option A):
  `quixi_end_call` tool (DD-2 service bridge → type 31 appEndSession; adapter cleans up on the
  observed `AppEndSession` MQTT event) + a hint logged at call accept; the agent hangs up from
  transcript semantics ("stop"/"hang up"/"goodbye"). Option B (platform-level interception in
  `run_inbound_transcription`) is an upstream Hermes core feature request tracked in
  PLAN-V0.2 §C — not implemented here.

## A5. File transfer subsystem (extends §3 discipline, §8 failure rows)

Wire protocol (matrix §2.4): `fileHeader`(12) → `acceptFile`(13) → strictly sequential
`requestFileData`(11)/`fileData`(10) pulls → `fileFullyReceived`(23) receipt. All payloads
via `/sendSpixiMessage?data=<hex>`; strings in .NET BinaryWriter form; sizes/packet numbers
uint64 LE; uid = GUID "N" hex (32 chars); type-23 payload = `bytes.fromhex(uid)` (16 raw
bytes, equivalent of `Crypto.stringToHash`). Inbound topics arrive pre-mapped JSON dicts;
parsers stay dual-shape tolerant (dict OR base64-of-raw-binary) per the v0.1 AppData pattern.
Subscription set extended: `FileHeader, AcceptFile, RequestFileData, FileData,
FileFullyReceived`.

- **Outbound** (`quixi_send_file` through the DD-2 queue bridge; `tools.py` stays stdlib-only
  and imports no adapter code — clean error JSON when no adapter is connected):
  `PREPARING → HEADER_SENT → (ACCEPTED) → SENDING → DONE | FAILED | TIMED_OUT | CANCELLED`.
  Header carries sanitized basename, uint64 size, preview_len=0, packetSize =
  `QUIXI_FILE_PACKET_SIZE` (default 102400 — Spixi's fixed packet size; clamp 4096..102400; large packets use JSON-RPC POST),
  channel. Peer accept awaited up to `QUIXI_FILE_ACCEPT_TIMEOUT_S` (120); the protocol has no
  wire-level reject, so a vanished peer surfaces as accept timeout. Sending serves reactive
  sequential pulls via seek+read (never unbounded prefetch). Completion is belt-and-braces:
  peer's type-23 receipt OR all packets requested past the last; overall deadline
  `QUIXI_FILE_TRANSFER_TIMEOUT_S` (1800). Registry capped at `QUIXI_MAX_ACTIVE_TRANSFERS`
  (4 per direction).
- **Inbound policy gate BEFORE any disk write**: offer stored; chat notification when
  `QUIXI_FILES_NOTIFY_OFFERS` (default true); acceptance ONLY via `quixi_accept_file` or
  `QUIXI_FILES_AUTO_ACCEPT=true` AND sender allowlisted (default **false** — strangers are
  never auto-accepted even when true). Sanitization: basename-only (separators and `\`
  rejected), `.`/`..`/empty/control-char names refused, `NAME_MAX_LEN=128`; target dir
  created mode 0o700 and chmod-ed, symlinked dir refused; final path realpath-contained under
  `QUIXI_FILES_DIR`; collisions get `-N` before the extension (Spixi-mirroring). Size gate:
  declared `FileSize ≤ QUIXI_MAX_INBOUND/OUTBOUND_FILE_MB` (25 MiB default, clamp 1..100);
  declared peer `PacketSize` sanity-capped ≤ 1 MiB (`MAX_PEER_PACKET_SIZE`). Unaccepted
  inbound `OFFERED` records expire on a short TTL (`OFFER_EXPIRE_S = 300`) reaped
  independently of the overall transfer deadline: the registry slot is released immediately
  (OFFERED records hold no temp file — the entry IS the parked metadata); young offers,
  `RECEIVING` transfers and outbound drives are unaffected.
- **Receiving semantics mirror Spixi `TransferManager`**: preallocated `.ixipart` temp
  (SetLength equivalent); strict sequential acceptance (`PacketNumber == lastPacket` else
  drop) with a bounded dedup set; write clamped to the remainder; advance ⇒ type-11 request
  for the next packet; stall watchdog re-requests `lastPacket` after
  `QUIXI_FILE_STALL_TIMEOUT_S` (60) up to 5 retries then FAILED + temp cleanup. COMPLETE:
  close, rename temp → final safe path, send type 23, emit MessageEvent media mapping
  (magic-byte sniff first, extension fallback: PHOTO/AUDIO/VIDEO/DOCUMENT; text-ish types
  ≤ `TEXT_MAX_BYTES` 64 KiB additionally inline as event text; short audio may map VOICE).
- **Cleanup guarantees**: temp deleted on ANY terminal state (FAILED/TIMED_OUT/CANCEL/
  disconnect); connect-time best-effort sweep deletes orphan `*.ixipart` older than 24 h;
  disconnect shuts the manager down.
- **Security invariants (strengthen §9)**: handlers match uid AND sender address against the
  transfer record (a guessed GUID cannot steer state); no unsanitized filename is ever joined
  onto a base path; inbound files are inert DATA (mapping display-only, never executed;
  `TransactionRequest.Instructions`-style payloads equally untrusted); no wallet interaction
  anywhere in this subsystem.

## A6. Spixi parity surface (extends §4 identity, §6 dedup)

`spixi_parity.ParityTracker` maintains a bounded event log (`QUIXI_SPIXI_EVENTS_MAX`, default
200, clamp 10..10000, oldest evicted) surfaced read-only via `quixi_message_events` (optional
sender filter, limit ≤200; NEVER triggers an agent turn):

- Receipts: `MsgRead`(8)/`MsgReceived`(9) annotate previously sent messages.
- Reactions: `MsgReaction`(34) inbound cached/logged; outbound `quixi_react` hand-builds
  `ReactionMessage` bytes (int32 msgId len + id + .NET-string reaction).
- Delete: `MsgDelete`(33) honored locally for own sends; outbound `quixi_delete_message`
  best-effort wire shape per matrix §2.1.
- Typing: `MsgTyping`(35) inbound debounced; outbound one-shot ping (gateway auto-sends
  during turns; `quixi_send_typing` override contract tested; REST failure swallowed, silent
  no-op without adapter).
- Avatars: `Avatar`(24) published <500 KB cached with magic-byte extension sniffing,
  size gate, containment check and symlink refusal; `quixi_avatar` reports
  `{path, ext, size, ts}` (no REST fetch endpoint exists).
- Presence/leave: `FriendStatusUpdate` heuristics feed contact state; `LeaveConfirmed` clears
  that contact's caches.
- ChatStream(53): outbound via `/sendChatStreamMessage` (`quixi_send_chat_stream`; QuIXI
  auto-sequences unless `sequence` given; `is_stream` marks unfinished streams); inbound
  streams accumulate per `MessageId` and emit ONE final TEXT event (budget-evicted), each
  assembly byte-capped at `STREAM_BUF_MAX_BYTES` (1 MiB UTF-8): overflow drops the whole
  stream record (warning + bounded audit event) and a tombstone suppresses any later
  fragment/final for that id, so a partial never resurrects as a message. NULL/
  empty message-id edge treated as uncorrelatable (pinned by tests).
- Funds — NOTIFICATION-ONLY hard rule: `SentFunds`(5), `RequestFunds`(6),
  `RequestFundsResponse`(18), `TransactionSend`(48), `TransactionRequest`(49),
  transactionSendRequest/Response(46/47) render as human notifications with tx ids and
  `quixi_funds` metadata; AST/grep-audited: no transaction construction/signing/broadcast
  path exists; no config can enable sending.
- Unsupported, documented, ignored inbound and never emitted: legacy call codes 14–17,
  keys/keys2 internals, msgReport(39), secureConnection 50/51, reserved 0xF0–0xFF,
  botGetMessages(20), createGroup(52), botAction handling. Group chats deferred (wire fields
  `groupAddress`/`groupSenderAddress` parsed but v0.2 behavior is DM-only).

## A7. v0.2 acceptance checklist (supersedes §10 where overlapping; PLAN-V0.2 §I)

1. Streaming TTS begins speaking after the FIRST clause (ordering proven with a fake delta
   source); outbound = 16 kHz mono Opus, 20 ms frames, batched ≥150 B / ≤10 frames, paced
   20 ms/frame; captured send sequence decodes back to intelligible PCM.
2. `suppress_whole_file` asserted once audio is audible; pre-audible streaming failure falls
   back to the v0.1 whole-file `send_voice` path unchanged (regression test).
3. Barge-in: abort within one pacing slice, NO type 31, call returns to active with watchdog
   armed, VOICE event carries `quixi_barge_in=True` consumed once; guard window + playback
   threshold reject quiet/echo-leak audio; legacy `send_voice` playback equally capable.
4. `quixi_end_call`: clean error JSON without adapter (DD-2 bridge); type 31 with adapter;
   multi-call rule lists addresses; cleanup on observed `AppEndSession`.
5. Outbound transfer e2e: header→accept→sequential packets→completion; result
   `{success, uid, bytes, packets, duration_s}`; `wait=false` background vs `wait=true`
   blocking semantics both tested.
6. Inbound transfer e2e: policy gate (allowlist ∧ auto-accept), containment, sequential +
   dedup + clamp receive, stall-retry budget, rename, type-23 `bytes.fromhex(uid)` receipt,
   PHOTO/AUDIO/VIDEO/DOCUMENT mapping + small-text-inline cases.
7. Security refusals tested: traversal filenames rejected, oversize rejected, non-allowlisted
   sender never auto-accepted, uid/sender-mismatch immunity, no `.ixipart` orphans after
   failures/timeouts (reaper tested).
8. New settings parse with M2-row bounded guards + warnings; defaults consistent across
   README config table ↔ `config.py` ↔ `plugin.yaml optional_env`.
9. `tools.py` stdlib-only (AST import-graph test); all 18 registered schemas match
   `plugin.yaml provides_tools` exactly; no-adapter fallbacks clean for every bridged tool.
10. Funds notification-only audit (AST/grep) green — no signing/broadcast path.
11. Suite gates (recorded in `docs/VERIFICATION.md` v0.2 section): **298 passed**;
    `verify_mock_e2e.py` **22/22**; `verify_v02_e2e.py` **37/37**; `hermes plugins validate
    --install-deps` exit 0; doctor registers **18 tools / 0 hooks** (deps-ERROR wording per
    the runtime caveat in PR-BODY).
12. Docs synced at release: this addendum, README features/limitations/stop-phrase honesty,
    MATRIX reflecting P0 probe findings, catalog pin refreshed only at the release commit.