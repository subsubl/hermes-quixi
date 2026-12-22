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