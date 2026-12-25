# quixi — Spixi / Ixian chat, voice calls and files for Hermes

Hermes platform plugin (`kind: platform`) that bridges the **Spixi** messenger (the phone
client of the **Ixian** S2 network) to Hermes Agent through a local **QuIXI** node.

- **Text chat**: message Hermes from the Spixi app on your phone; Hermes replies into your
  Spixi chats. Hermes can also send messages to your Spixi contacts.
- **Voice calls**: Spixi VoIP calls are answered by Hermes — or placed by Hermes with
  `quixi_call` for callbacks — incoming speech is transcribed (STT) and Hermes' reply is
  synthesized (TTS) and spoken back into the call as Opus audio, clause-by-clause
  (**streaming TTS**), with **barge-in**: speak over the reply to interrupt it (sustained
  speech only; table taps and clicks are ignored).
- **File transfer (v0.2)**: send local files to Spixi contacts and receive files from them.
  Inbound offers are never silently accepted — auto-accept is **off** by default.
- **Spixi parity (v0.2)**: streamed chat text, typing indicators, read/received receipts,
  reactions, message delete, avatar caching, presence/leave events — plus funds
  notifications only (the plugin never signs or sends transactions).
- **Tools**: nineteen `quixi_*` tools (status, contacts, messaging, calls, files, parity),
  usable from any Hermes session.

The plugin talks to a QuIXI node you run yourself (REST out, MQTT in). No changes to QuIXI or
Spixi are required, and no data goes to the plugin author.

**v0.2.1 (live-gateway compatibility):** MQTT now binds an explicit wildcard address so paho
connects through Hermes' happy-eyeballs socket wrapper; inbound events use an empty metadata map
(Hermes' native session admission rejects custom metadata keys); successful inbound chats send
automatic `msgRead` receipts (type 8).

**v0.3.2 (allowlist enforcement for parity events):** inbound parity/notification events
(reactions, receipts, deletes, typing, avatars, presence, ChatStream, funds notifications)
are now dropped unless the sender is allowlisted (`QUIXI_ALLOWED_USERS` / allow-all). This
closes a prompt-injection path where a stranger's reaction text (up to 120 chars) could be read
by the agent through `quixi_message_events`. The tool also filters stale events from
non-allowlisted senders at read time, and `quixi_avatar` refuses non-allowlisted addresses.

**v0.3.1 (Spixi mobile push notifications):** QuIXI's pending processor is hardcoded with
push disabled and never initializes `OfflinePushMessages`, so a closed Spixi app receives no
OneSignal notification. The plugin now sends an Ixian IPN notification-only wake-up ping
(`https://ipn.ixian.io/v2/push.php`, `tag=recipient`, empty `data`, `fa=our wallet address`)
after outgoing chat replies, matching Spixi-bot's push pattern. The Spixi app's OneSignal tag
`ixi` is its wallet address; tapping the wake-up opens the chat and QuIXI delivers its pending
queue when the app reconnects. Config: `QUIXI_IPN_PUSH_ENABLED` (default true),
`QUIXI_IPN_PUSH_URL`, `QUIXI_IPN_PUSH_TIMEOUT_S` (5 s). Skipped during active voice calls;
uses a separate unauthenticated HTTP client so QuIXI credentials never reach `ipn.ixian.io`.

**v0.3.0 (outgoing calls + conversational voice):** `quixi_call` places outgoing Spixi
VoIP calls (allowlist enforced, `QUIXI_CALL_DIAL_TIMEOUT_S` ring timeout); its optional
`message` is synthesized while the phone rings and played the instant the callee answers,
so callback reports start within ~0–2 s. Continuous inaudible Opus comfort noise
(±2 LSB, 200 ms every 200 ms) keeps Spixi's decoder and 10 s watchdog alive without
start-of-speech artifacts. Barge-in now requires a sustained 500 ms contiguous voiced run
(short taps/clicks reset after a 180 ms gap), and stale streaming-TTS completion marks from
a hung-up call no longer suppress the spoken reply on a callback call.

**v0.2.4 (Spixi call greeting):** before accepting an incoming call, the QuIXI plugin prepares
(caches/pre-renders) a short friend-style spoken greeting via the configured TTS provider, so the
caller keeps hearing ringback until the hello is ready and hears it immediately on pickup; the
call's own Opus encoder is also used for keepalive silence so Spixi's decoder sees one continuous
stream. Adds `QUIXI_CALL_GREETING` (default true).

**v0.2.3 (Spixi voice-call audio quality):** outbound Opus AppData is wrapped in the Spixi
`AppDataMessage` envelope; 4 s Opus-silence keepalive prevents Spixi's 10 s media watchdog from
dropping calls during listening/thinking; active calls force auto-TTS; streaming PCM uses a
stateful resampler (phase/byte carry across odd-sized provider chunks) and absolute-deadline
pacing with 0.25 s prebuffer so playback runs at true real time without underrun crackle.

**v0.2.2 (Spixi file transfer):** outbound packets default to Spixi's fixed 102400 bytes
(`QUIXI_FILE_PACKET_SIZE`), and large `sendSpixiMessage` payloads use QuIXI's JSON-RPC POST
endpoint at `/` so the ~205 KB hex fileData never hits URL-length limits. Confirmed live with
a Spixi phone (portrait 90 KiB reached 100%).

![QuIXI architecture](docs/assets/quixi-architecture.png)

## Architecture

```
 Spixi app (phone)              Ixian S2 network                 your server
 ───────────────              ────────────────                 ─────────────────────────
 contact: your                 post-quantum                    QuIXI node (.NET 10, MIT)
 Ixian address  ◄──────────── end-to-end E2E ───────────────►  ├─ wallet: ixian.wal (never read by plugin)
                                                               ├─ REST API  http://127.0.0.1:8001 ──► outbound (send chat, contacts, Spixi messages)
                                                               └─ MQTT publish ────────────────────► inbound events (Chat, AppRequest, AppData, ...)
                                                                                                              │
                                                                                                              ▼
                                                                                                   Hermes "quixi" plugin
                                                                                                   ├─ QuixiAdapter (BasePlatformAdapter)
                                                                                                   │    ├─ text:  MQTT Chat ──► Hermes turn ──► REST /sendChatMessage (+ chatStream)
                                                                                                   │    ├─ voice: AppRequest/AppData ──► Opus decode ──► VAD ──► WAV ──► STT
                                                                                                   │             Hermes reply ──► streaming TTS ──► Opus encode ──► type 21, paced
                                                                                                   │    ├─ files: FileHeader/AcceptFile/RequestFileData/FileData ⇄ types 12/13/11/10/23
                                                                                                   └─ tools: 18× quixi_* — status/contacts/messaging, end_call,
                                                                                                          send/accept/reject_file, react, send_typing, mark_read,
                                                                                                          delete_message, send_chat_stream, avatar, message_events
```

Inbound is push (MQTT topics published by QuIXI); outbound is always REST (QuIXI is
publish-only on the broker). Incoming events are deduplicated by message id, but only
*live* events are processed: messages sent while Hermes was down are **not** replayed
automatically on reconnect. Pull recent history on demand with `quixi_get_messages`.

## Prerequisites

1. **A QuIXI node** — a QuIXI (Ixian light client) build for .NET 10, running on **testnet**
   (free test IXI, recommended for trying things out) or **mainnet**. First run creates the
   wallet (`ixian.wal`) and prints your Ixian address. See the configuration example below.
2. **An MQTT broker** — Eclipse Mosquitto (or any MQTT 3.x broker) reachable by the QuIXI
   node, e.g. `127.0.0.1:1883`. QuIXI publishes streaming events there; the plugin subscribes.
3. **ffmpeg** — used to convert Hermes TTS audio files to 16 kHz mono PCM before Opus
   encoding (local subprocess, see Security & privacy).
4. **Opus libraries** — system `libopus` (Debian/Ubuntu: `apt install libopus0`) plus the
   Python `opuslib` package (installed with the plugin's dependencies). Without them, text
   chat still works; voice calls are rejected with a clear message.
5. **Hermes voice** — for spoken call replies, enable automatic TTS globally
   (`voice.auto_tts: true` in Hermes config) or per chat (`/voice on`). With TTS off, calls
   still work for hearing you: your reply is only sent as text in the Spixi chat.

Python dependencies installed by `hermes plugins install` / `validate --install-deps`:
`httpx`, `paho-mqtt`, `opuslib` (all version-bounded).

## Installation

From the catalog (once listed):

```bash
hermes plugins install quixi
```

From a local checkout (development):

```bash
hermes plugins install /path/to/hermes-quixi
# or validate without installing:
hermes plugins validate /path/to/hermes-quixi --install-deps
hermes plugins doctor /path/to/hermes-quixi
```

Then configure the environment variables below (see Configuration) and restart the gateway.

## Configuration

The plugin activates when at least one of `QUIXI_API_URL`, `QUIXI_API_USER`,
`QUIXI_API_PASSWORD` or `QUIXI_ALLOWED_USERS` is set. Credentials are read through Hermes'
secret scope (`agent.secret_scope.get_secret`), never from files directly. Per-value
resolution follows Hermes' `extra_or_secret` contract: the scoped `QUIXI_*` env var wins;
the profile's `config.extra` key is the fallback; otherwise the default below applies.

| Env var | Default | Meaning |
|---|---|---|
| `QUIXI_API_URL` | `http://127.0.0.1:8001` | QuIXI REST API base URL (trailing slash stripped). A non-loopback `http://` URL logs a warning once (still allowed) — Basic-auth credentials would travel in clear text. |
| `QUIXI_API_USER` | *(empty)* | QuIXI REST API user (from `addApiUser` in `ixian.cfg`). HTTP Basic auth is used when a password is set. |
| `QUIXI_API_PASSWORD` | *(empty)* | QuIXI REST API password. |
| `QUIXI_MQTT_HOST` | `127.0.0.1` | MQTT broker host (QuIXI's `mqHost`). Plaintext, unauthenticated hop — loopback connects silently; a non-loopback host logs a warning but is allowed, and is refused when combined with `QUIXI_ALLOW_ALL_USERS` (see Security & privacy). |
| `QUIXI_MQTT_PORT` | `1883` | MQTT broker port (QuIXI's `mqPort`). |
| `QUIXI_ALLOWED_USERS` | *(empty)* | Comma-separated base58 Ixian addresses allowed to talk to Hermes. **Strongly recommended.** Inbound contact requests from others are logged, never auto-accepted. VoIP calls are only auto-answered for these addresses. |
| `QUIXI_ALLOW_ALL_USERS` | `false` | Accept messages/calls from any sender (bypasses the allowlist). Not recommended; with a non-loopback broker, startup is refused (connect fails before any network I/O). |
| `QUIXI_VOICE_ENABLED` | `true` | Answer Spixi VoIP calls (subject to the allowlist policy above). Set `false` for text-only. |
| `QUIXI_VOICE_VAD_THRESHOLD` | `600` | Voice-activity RMS threshold (int16 samples) for detecting speech in the call. Clamped to 0–32767. |
| `QUIXI_VOICE_VAD_SILENCE_MS` | `800` | Silence duration (ms) that ends a spoken utterance. Clamped to 0–10000. |
| `QUIXI_VOICE_MIN_SPEECH_MS` | `300` | Minimum speech duration (ms) before an utterance counts. Clamped to 0–10000. |
| `QUIXI_VOICE_MAX_UTTERANCE_S` | `30` | Maximum utterance length (s) before forced finalization. Clamped to 1–300. |
| `QUIXI_VOICE_VAD_THRESHOLD_PLAYBACK` | `900` | Barge-in playback VAD threshold (int16 RMS, clamped 0–32767). Higher than the utterance threshold to resist echo leakage from the peer's speakers (the Spixi link has no echo cancellation). |
| `QUIXI_VOICE_BARGE_IN_GUARD_S` | `0.25` | Seconds after our first outbound audio frame during which barge-in detection is suppressed — echo guard (clamped 0–10). |
| `QUIXI_VOICE_STREAMING_TTS` | `true` | Clause-by-clause streaming TTS during calls; `false` = whole-file voice replies only. |
| `QUIXI_FILES_DIR` | `<hermes home>/quixi-files` | Download directory for received files (`$HERMES_HOME` or `~/.hermes`). Created mode 0700; symlinked dirs refused; filenames sanitized and containment-checked. |
| `QUIXI_FILES_AUTO_ACCEPT` | `false` | Auto-accept inbound file offers WITHOUT asking. Still requires the sender to be allowlisted — strangers are never auto-accepted even when true. |
| `QUIXI_FILES_NOTIFY_OFFERS` | `true` | Emit a chat notification for inbound file offers / policy declines. |
| `QUIXI_MAX_INBOUND_FILE_MB` | `25` | Maximum accepted inbound file size in MiB (clamped 1–100). |
| `QUIXI_MAX_OUTBOUND_FILE_MB` | `25` | Maximum outbound file size in MiB (clamped 1–100). |
| `QUIXI_FILE_PACKET_SIZE` | `102400` | Outbound file packet size in bytes (clamped 4096–102400). Spixi phone receivers ignore the header's packetSize and use a fixed 102400 B; large packets are sent via QuIXI JSON-RPC POST to avoid URL limits. |
| `QUIXI_FILE_ACCEPT_TIMEOUT_S` | `120` | Seconds to wait for a peer to accept an outbound offer (clamped 1–86400). |
| `QUIXI_FILE_TRANSFER_TIMEOUT_S` | `1800` | Overall per-transfer deadline in seconds (clamped 30–86400). |
| `QUIXI_FILE_STALL_TIMEOUT_S` | `60` | Seconds without progress before an inbound transfer re-requests the stalled packet; max 5 retries (clamped 5–3600). |
| `QUIXI_MAX_ACTIVE_TRANSFERS` | `4` | Concurrent tracked transfers per direction before new ones are declined (clamped 1–64). |
| `QUIXI_SPIXI_EVENTS_MAX` | `200` | Size bound of the Spixi-parity event log behind `quixi_message_events` (clamped 10–10000). |
| `QUIXI_AGENT_TAG` | `true` | Tell Spixi that this contact is an agent: when the Spixi of an allowed sender asks which app protocols this contact speaks, answer `spixi.agent.1` (at most once per 60 s). `false` = no answer. |
| `QUIXI_HOME_CHANNEL` | *(empty)* | Default contact (base58 address) for unsolicited/cron delivery. |

Out-of-range values for the clamped numeric settings fall back to their documented defaults
with a warning in the log.

Example env (Hermes profiles or shell):

```bash
QUIXI_API_URL=http://127.0.0.1:8001
QUIXI_API_USER=hermes
QUIXI_API_PASSWORD=***
QUIXI_MQTT_HOST=127.0.0.1
QUIXI_MQTT_PORT=1883
QUIXI_ALLOWED_USERS=<your-phone-ixian-address>,<another-contact>
```

### QuIXI node configuration (`ixian.cfg`)

Minimal example for a testnet node on loopback:

```ini
networkType = testnet
apiPort = 8001
apiBind = http://127.0.0.1:8001/
apiAllowIp = 127.0.0.1
addApiUser = hermes:change-me        ; HTTP Basic auth; use a strong password
mqDriver = mqtt
mqHost = 127.0.0.1
mqPort = 1883
streamCapabilities = 25              ; Incoming(1) + Apps(8) + AppProtocols(16)
addTestnetPeer = seedtest1.ixian.io:11234
```

Notes:

- `streamCapabilities = 25` is required for Spixi app/voice traffic (the code default when
  unset is different and does not include the app capabilities).
- Keep `apiBind`/`apiAllowIp` on loopback unless you know what you are doing; the plugin is
  designed for a local node.
- `ixian.wal` (created on first run) is your private key. Never commit, copy, or log it. The
  plugin never reads it.
- On mainnet, Spixi stream messages may require funded wallet balance; check via
  `quixi_status` (`/mywallet`). Testnet is free.

Run: `dotnet QuIXI.dll --testnet` (from the QuIXI output directory). Smoke test:

```bash
curl -s -u hermes:change-me http://127.0.0.1:8001/status
mosquitto_sub -t '#' -v              # watch inbound events (topics are literal: Chat, AppRequest, AppData, ...)
```

## Pairing a Spixi contact

Identity on Ixian is a base58 wallet address — no phone number, no server account.

1. Start QuIXI; note your address from `/mywallet` or the startup log.
2. In the **Spixi app** on your phone, add the QuIXI address as a contact (outgoing request
   from the phone), **or** use the tool/REST to send a request from the node:
   - Tool: `quixi_add_contact` with the phone's address.
   - REST: `GET /addContact?address=<phone-address>`.
3. Accept the request on the other side: in Spixi on the phone, or via
   `quixi_accept_contact` / `GET /acceptContact?address=<phone-address>`.
4. Add the accepted contact's address to `QUIXI_ALLOWED_USERS` so Hermes will actually
   process their messages and auto-answer their calls.

Incoming contact requests (`RequestAdd2` MQTT events) are **only logged** by the plugin —
it never auto-accepts anyone. Accepting contacts is always a deliberate action (tool or
Spixi side).

## Tools

Nineteen tools, available from any Hermes session (toolset `quixi`):

| Tool | Kind | Description |
|---|---|---|
| `quixi_status` | read | Node status, your wallet address and balance (`/status`, `/mywallet`). |
| `quixi_contacts` | read | Contact list with nickname, address, approved/online state (`/contacts`). |
| `quixi_send_message` | write | Send a chat message to a contact (`/sendChatMessage`). |
| `quixi_get_messages` | read | Recent message history for a contact (`/getLastMessages`). |
| `quixi_add_contact` | write | Send a contact request to an address (`/addContact`). |
| `quixi_accept_contact` | write | Accept a pending contact request (`/acceptContact`). |
| `quixi_remove_contact` | write | Remove a contact (`/removeContact`). |
| `quixi_call` | write | Place an **outgoing** Spixi VoIP call to an allowed contact and wait for answer (dial timeout `QUIXI_CALL_DIAL_TIMEOUT_S`, default 30 s). Optional `message` is synthesized while ringing and spoken immediately on pickup; best for callback reports. `address` optional when one allowed user/home channel is configured. |
| `quixi_end_call` | write | Hang up an active Spixi VoIP call (type 31). Omit `address` to end the only active call; with several active, the error lists them. |
| `quixi_send_file` | write | Send a local file to a contact. `address`, `path` (absolute) required; [`channel`=0]; [`wait`=false] returns the transfer uid immediately, `wait=true` blocks until done → `{success, uid, bytes, packets, duration_s}`. Requires the quixi platform to be connected. |
| `quixi_accept_file` | write | Accept a pending inbound file offer: `address`, `uid` (from the offer notification). Non-blocking. |
| `quixi_reject_file` | write | Locally decline a pending inbound offer: `address`, `uid`. The Spixi protocol has no wire-level reject. |
| `quixi_react` | write | React to an incoming message (type 34): `address`, `message_id` (hex or base64 of the raw id bytes), `reaction` (e.g. 👍 or `'liked'`). |
| `quixi_delete_message` | write | Request deletion of one of YOUR OWN sent messages (type 33, best-effort wire shape): `address`, `message_id`. |
| `quixi_send_typing` | write | One-shot typing-indicator ping (type 35; the peer shows "typing…" ~5 s): `address`. The gateway already sends these automatically during agent turns. |
| `quixi_mark_read` | write | Mark an incoming message as read (type 8): `address`, `message_id`. |
| `quixi_send_chat_stream` | write | Send text over the Spixi STREAM channel (type 53) via `/sendChatStreamMessage`: `address`, `message`, [`channel`=0], [`message_id`], [`sequence`] (auto when omitted), [`is_stream`=false marks an unfinished stream]. Prefer `quixi_send_message` for ordinary DMs. |
| `quixi_avatar` | read | Show locally-cached avatar info `{path, ext, size, ts}` for a peer (`address`). Avatars arrive over MQTT when the peer publishes one; there is no REST fetch endpoint. |
| `quixi_message_events` | read | Read-only view of the bounded parity event cache: read/received receipts, reactions, deletes, typing pings, presence updates, avatar caches, funds notifications, finalized streamed chats. Optional `address` filter; `limit` (default 20, max 200). Never triggers an agent turn. |

Write tools go through Hermes' normal tool-approval flow. The original seven tools talk REST
directly with the same `QUIXI_API_URL` / `QUIXI_API_USER` / `QUIXI_API_PASSWORD` configuration
as the adapter; the v0.2 call/file/parity tools route through the connected adapter via a
stdlib-only service bridge (`tools.py` imports no adapter code) and return a clean error JSON
when the platform is not connected.

## Voice calls

Call flow (Spixi VoIP ⇄ Hermes):

1. Your Spixi contact places a call (or Hermes calls them with `quixi_call`); QuIXI
   publishes/sends an `AppRequest` (Spixi message type 22, app id `spixi.voip`) with a
   16-byte session id and offered codecs.
2. The plugin auto-answers **only if** `QUIXI_VOICE_ENABLED` is true **and** the sender is
   allowlisted (`QUIXI_ALLOWED_USERS`, or `QUIXI_ALLOW_ALL_USERS`). Otherwise it sends an
   explicit reject (type 29) and logs it — with no allowlist configured at all, the log also
   warns and suggests `QUIXI_ALLOWED_USERS`. Malformed requests (a session id that is not
   exactly 16 bytes) and senders that already have an active call are rejected. Codec
   negotiation accepts `opus` only.
3. On accept, the call opens with 16 kHz mono Opus, 20 ms frames (320 samples / 640 PCM
   bytes per frame, length-prefixed on the wire — the exact Spixi framing).
4. Inbound audio: Opus packets are decoded to PCM, fed through an energy VAD; when your
   speech ends, the utterance is written to a WAV file and delivered to Hermes as a VOICE
   message (auto-transcribed by the Hermes gateway STT). Further mic frames are ignored
   while the agent is "thinking" (safety timer resets after 180 s). A call left active
   with no inbound audio for 120 s (and no thinking/TTS in progress) is hung up
   automatically with `appEndSession` (type 31).
5. Your reply: with `voice.auto_tts: true` (or `/voice on` for that chat), Hermes
   synthesizes TTS. With a streaming-capable provider (and `QUIXI_VOICE_STREAMING_TTS` not
   `false`), speech begins after the FIRST clause: provider audio is resampled to 16 kHz mono,
   encoded as 20 ms Opus frames, batched (≥150 B, ≤10 frames) and streamed back into the call
   paced at 20 ms/frame. If streaming fails before the first audible chunk, the whole-file path
   takes over unchanged (ffmpeg → PCM → Opus). The text reply is also sent as a normal Spixi
   chat message.
6. Barge-in (v0.3): speak while Hermes is replying to interrupt it. A dedicated playback VAD
   (higher threshold, `QUIXI_VOICE_VAD_THRESHOLD_PLAYBACK`, default 900) watches for a
   **sustained 500 ms contiguous voiced run** after a 0.25 s echo-guard window
   (`QUIXI_VOICE_BARGE_IN_GUARD_S`); short taps, clicks and bumps reset after a 180 ms gap
   and never accumulate into an interrupt. Detection aborts playback within one pacing slice
   — the call stays ALIVE (no hangup) — and your utterance is dispatched as a VOICE message
   annotated `quixi_barge_in`. Caveat: the Spixi link is half-duplex with NO echo
   cancellation, so your speaker audio can leak into your mic and self-trigger barge-in —
   **headphones are recommended**; raise the playback threshold or the guard window if it
   misfires.
7. Ending a call: say "hang up" / "goodbye" / "stop" — the agent ends the call with the
   `quixi_end_call` tool (see the honest limitation below). Either side sending
   `appEndSession` (type 31) tears down call state and cancels timers; on plugin/gateway
   disconnect the plugin sends hangup for every active call (best effort). An idle call (no
   inbound audio for 120 s, nothing playing or thinking) is hung up automatically.

### Ending calls by voice — honest limitation (stop phrase)

There is **no deterministic stop-phrase interception**: Hermes' gateway platform path has no
stop-phrase hook (transcription happens gateway-side before dispatch; the CLI voice mode's
`voice.stop_phrases` does not apply to platforms), and the adapter never sees transcripts
before they are dispatched. What v0.2 ships instead (PLAN-V0.2 §C "Option A"): the
`quixi_end_call` tool plus a hint logged at call accept, letting the agent hang up when the
caller says "stop"/"hang up"/"goodbye" from transcript semantics. A proper platform-level
stop-phrase hook is the upstream fix ("Option B", tracked in `docs/PLAN-V0.2.md` as a Hermes
core feature request — not implemented here).

Limitations:

- 1:1 calls only; one active call per peer; group calls not supported.
- Barge-in works during TTS playback; interrupting while the agent is *thinking* (before any
  audio plays) is still not supported — those mic frames are dropped.
- Half-duplex echo: no echo cancellation on the Spixi link (see the barge-in caveat above;
  headphones recommended).
- Streaming TTS needs a streaming-capable provider; otherwise (or with
  `QUIXI_VOICE_STREAMING_TTS=false`) replies use the whole-file path.
- Opus codec only (that is what Spixi offers); 16 kHz mono.
- Voice calls require `opuslib` + system `libopus` and `ffmpeg`; if missing, calls are
  rejected and text chat continues to work.
- Spoken replies require Hermes TTS (`voice.auto_tts: true` or `/voice on`); otherwise you
  only get the text transcript in the chat.
- Resource limits: at most **4 concurrent active calls**; the inbound MQTT event queue is
  bounded (1000 events, drop-on-full) and the nickname/channel caches are bounded, so a flood
  of events or calls cannot grow memory without limit.

## File transfer (v0.2)

Bidirectional Spixi file transfer between you and Hermes, using the native Spixi protocol
(`fileHeader` 12 → `acceptFile` 13 → sequential `fileData` 10 / `requestFileData` 11 pulls →
`fileFullyReceived` 23 receipt) over the same REST/MQTT paths as chat and calls.

**Sending** (`quixi_send_file`; requires the quixi platform connected): the peer accepts the
offer in their Spixi client, then the plugin serves strictly sequential packet pulls.
`wait=false` (default) returns the transfer uid immediately; `wait=true` blocks until
completion and returns `{success, uid, bytes, packets, duration_s}`. A peer that never accepts
surfaces as an accept timeout — the protocol has no wire-level reject.

**Receiving**: an inbound offer is logged and (by default) announced in chat; nothing is
written to disk until it is accepted — via `quixi_accept_file` (address + uid from the
notification), or automatically ONLY when `QUIXI_FILES_AUTO_ACCEPT=true` **and** the sender is
allowlisted. Auto-accept defaults to **false**, and strangers are never auto-accepted even
when it is true. Completed files are mapped to chat media by content sniffing then extension
(image → photo, video → video, audio → audio/voice-note, everything else → document); small
text files (.txt/.md/.csv/.json/.log, ≤64 KiB) additionally attach their contents inline so
the agent can read them directly. Received files are inert data — never executed.

**Limits & defaults** (all configurable — see the table above):

- Size gates: 25 MiB max per file in each direction (`QUIXI_MAX_INBOUND_FILE_MB` /
  `QUIXI_MAX_OUTBOUND_FILE_MB`, clamped 1–100).
- Outbound packets: 102400 B (`QUIXI_FILE_PACKET_SIZE`, clamped 4096–102400) — matches
  Spixi's fixed `Config.packetDataSize` (102400 B) which its phone receiver assumes; large
  `fileData` payloads go via QuIXI JSON-RPC POST (`/` with method `sendSpixiMessage`) so the
  ~205 KB hex payload never hits URL-length limits. Declared peer packet sizes are
  sanity-capped at 1 MiB.
- Timeouts: accept 120 s (`QUIXI_FILE_ACCEPT_TIMEOUT_S`), overall 1800 s
  (`QUIXI_FILE_TRANSFER_TIMEOUT_S`), inbound stall re-request after 60 s
  (`QUIXI_FILE_STALL_TIMEOUT_S`, max 5 retries — mirrors Spixi's own recovery).
- Concurrency: up to 4 tracked transfers per direction (`QUIXI_MAX_ACTIVE_TRANSFERS`).
- Offer expiry: an inbound offer nobody accepts expires after 300 s and frees its registry
  slot — independently of the 1800 s overall transfer deadline (young offers, active
  receiving transfers and outbound drives are unaffected).
- Storage safety: filenames sanitized (basename only; separators, `.`/`..`, control chars
  rejected; ≤128 chars) and every final path containment-checked under `QUIXI_FILES_DIR`
  (created mode 0700; a symlinked directory is refused); collisions get a `-N` suffix.
  Downloads land in a preallocated `*.ixipart` temp that is renamed on completion and deleted
  on ANY failure/timeout/cancel/disconnect; a connect-time sweep removes orphan temps older
  than 24 h. Handlers match transfer uid **and** sender address, so a guessed GUID cannot
  steer someone else's transfer.

## Spixi parity features (v0.2)

Beyond chat/calls/files, the plugin surfaces the rest of the Spixi protocol where it is
meaningful for a bot:

- **Streamed chat text** — `quixi_send_chat_stream` sends via `/sendChatStreamMessage`
  (type 53; QuIXI auto-sequences parts); inbound streams accumulate per message id and land
  as ONE final text event. Each inbound assembly is capped at 1 MiB of buffered UTF-8 text —
  a stream exceeding the cap is dropped (warning logged, bounded audit event recorded), and
  a tombstone ensures its later fragments/finals can never resurrect as a message.
- **Typing indicators** — type 35 pings both ways: the gateway sends them automatically during
  agent turns; inbound typing is debounced into the event log.
- **Receipts** — read/received acknowledgements (types 8/9) annotate previously sent messages;
  `quixi_mark_read` acknowledges inbound messages.
- **Reactions** — type 34: react to incoming messages (`quixi_react`, emoji or short text);
  inbound reactions are cached and logged.
- **Delete** — deletions of your own sent messages are requested via `quixi_delete_message`
  (best-effort wire shape) and inbound delete notices are honored locally.
- **Avatars** — peer-published avatars (type 24, <500 KB) are cached with magic-byte extension
  sniffing, size gating and path containment; `quixi_avatar` reports `{path, ext, size, ts}`.
- **Presence & leave** — `FriendStatusUpdate` heuristics feed contact state; `LeaveConfirmed`
  clears that contact's caches.
- **Funds (notification-only, hard rule)** — payment/transaction topics (sentFunds,
  requestFunds, transaction*, …) render purely as notifications with transaction ids. The
  plugin NEVER constructs, signs or broadcasts a transaction, treats instruction fields as
  untrusted data, and no configuration can enable sending.
- Everything above is observable read-only through `quixi_message_events` (bounded log,
  `QUIXI_SPIXI_EVENTS_MAX`, default 200 entries).

Not supported (ignored inbound, never emitted): legacy call codes 14–17, key-exchange internals
(keys/keys2), msgReport, secureConnection 50/51, reserved 0xF0–0xFF, botGetMessages,
createGroup. Group chats are deferred to a later version (wire fields are parsed, but v0.2
behavior is DM-only). Full code-by-code matrix: `docs/SPIXI-FUNCTIONS-MATRIX.md`.

## Security & privacy

Disclosures (what runs on your machine and where data goes):

- **Network**: the plugin makes HTTP calls only to the configured QuIXI REST API and opens
  an MQTT connection only to the configured broker — both loopback by default. No telemetry,
  no usage reporting, no calls to the plugin author or any third party. A non-loopback
  `http://` REST URL logs a warning once but is allowed: Basic-auth credentials would travel
  in clear text.
- **MQTT hop is a trust boundary**: the plugin's connection to the broker is plaintext TCP
  with no authentication — no username/password, no TLS in the plugin. Anything able to
  publish to that broker can inject or spoof chat and call events; inbound events are not
  cryptographically authenticated to the plugin. Keep the broker on loopback or otherwise
  locked down, and never expose it. Loopback brokers connect silently; a non-loopback
  `QUIXI_MQTT_HOST` logs a warning but is allowed. `QUIXI_ALLOW_ALL_USERS=true` with a
  non-loopback broker is refused outright: `connect()` returns False with a clear error and
  performs no network I/O.
- **Subprocess**: `ffmpeg` is invoked as a local subprocess on TTS audio files (conversion
  to 16 kHz PCM for the whole-file voice path; the streaming-TTS path receives PCM directly
  and needs no conversion). No shell is used; arguments are passed as an argv list, and
  option-like filenames are resolved to absolute paths so they can never be interpreted as
  ffmpeg flags.
- **Wallet**: the plugin never reads `ixian.wal` or any key material; it only calls the
  QuIXI REST API (address/balance queries included).
- **Files (v0.2)**: inbound file offers are never silently accepted (explicit tool accept, or
  auto-accept only for allowlisted senders with `QUIXI_FILES_AUTO_ACCEPT=true` — default
  false); filenames are sanitized and containment-checked under `QUIXI_FILES_DIR` (mode 0700,
  symlinked dirs refused); size gates + preallocated temps bound disk usage; uid+sender
  matching prevents cross-transfer steering; completed files are inert data (display-only
  media mapping, ≤64 KiB text attachments).
- **Funds (v0.2)**: payment/transaction topics are rendered as notifications only — no
  transaction is ever constructed, signed or broadcast, and no configuration can enable
  sending.
- **Contacts**: inbound contact requests are never auto-accepted. Outgoing contact requests
  only happen via the explicit `quixi_add_contact` tool (approval-gated).
- **Calls**: VoIP calls are auto-answered only for explicitly allowlisted contacts
  (`QUIXI_ALLOWED_USERS`); everything else is rejected. Without an allowlist, every call is
  rejected and a warning suggesting `QUIXI_ALLOWED_USERS` is logged.
- **Credentials**: read exclusively through `agent.secret_scope.get_secret`; never from
  `.env` files, `auth.json`, or other credential stores. Secrets are never logged.
- **Encryption**: message content is end-to-end encrypted by Ixian between the Spixi app
  and your QuIXI node — that protection covers the app↔node hop only. The local leg from
  your node through the broker to the plugin carries no encryption or authentication of its
  own (see the MQTT trust-boundary bullet above); it is safe only inside your own
  locked-down host/network.
- **Recommendation**: keep the REST API and MQTT broker on loopback (`apiBind`/`apiAllowIp`
  = `127.0.0.1`), set a strong `addApiUser` password, and always configure an allowlist.
  Never expose the broker (no LAN/public bind, no port-forward): with no auth or TLS on the
  MQTT hop, broker reachability *is* the security boundary.

## Troubleshooting

- **Platform shows as not connected** — at least one `QUIXI_*` env var must be set (see
  Configuration). Check `hermes plugins doctor quixi`.
- **HTTP 401 from the REST API** — `QUIXI_API_USER`/`QUIXI_API_PASSWORD` must match the
  `addApiUser` entry in `ixian.cfg`.
- **No inbound messages** — verify `streamCapabilities = 25` in `ixian.cfg`; watch the
  broker with `mosquitto_sub -t '#' -v`. The MQTT subscription is clean-session and the
  adapter processes live events only, so anything published while Hermes was down is not
  replayed on connect — fetch recent history with `quixi_get_messages` if you need it.
- **MQTT connection refused** — is Mosquitto running (`systemctl status mosquitto`) on the
  configured `QUIXI_MQTT_HOST`/`QUIXI_MQTT_PORT`? QuIXI must point at the same broker
  (`mqHost`/`mqPort`).
- **Calls are rejected** — check the allowlist (`QUIXI_ALLOWED_USERS` must contain the
  caller's base58 address), `QUIXI_VOICE_ENABLED`, and whether `opuslib`/`libopus0` are
  installed.
- **No spoken reply** — enable TTS: `voice.auto_tts: true` in Hermes config, or `/voice on`
  in the Spixi chat. Text replies are always sent regardless.
- **Audio conversion errors** — install `ffmpeg` and `libopus0`
  (`apt install ffmpeg libopus0`), then reinstall plugin dependencies.
- **Mainnet: messages not delivered / wallet balance errors** — Spixi stream data on
  mainnet may require IXI balance; check with `quixi_status`. Testnet is free — use it for
  testing.
- **File transfer stalls or fails** — the peer must accept the offer in their Spixi client
  (there is no wire-level reject; a vanished peer looks like an accept timeout). Check the
  size caps (`QUIXI_MAX_*_FILE_MB`), clamp warnings in the log, and that the quixi platform
  is connected — file/parity tools route through the adapter.

## Development & tests

Unit tests run **without** a live QuIXI node or broker (mocked REST, injected MQTT events):

```bash
cd hermes-quixi
~/.hermes/hermes-agent/venv/bin/python -m pytest -q     # Hermes venv python (imports Hermes modules)
~/.hermes/hermes-agent/venv/bin/python scripts/verify_mock_e2e.py   # v0.1 mock e2e, 22 checks (local mosquitto :1885)
~/.hermes/hermes-agent/venv/bin/python scripts/verify_v02_e2e.py    # v0.2 mock e2e, 37 checks (streaming TTS/barge-in/files/parity)
hermes plugins validate . --install-deps                 # manifest + security scan + deps
hermes plugins doctor .                                  # load check
```

Current suite status (2026-12-22): **312 unit/integration tests passed**; mock end-to-end
harnesses: `scripts/verify_mock_e2e.py` → **22/22** (v0.1 flows, unchanged) and
`scripts/verify_v02_e2e.py` → **37/37** (streaming TTS decode round trip, live barge-in abort,
file transfers both directions over real MQTT, parity surface). Exact outputs:
`docs/VERIFICATION.md`.

Repository layout: `plugin.yaml` (manifest), `__init__.py` (registration), `adapter.py`
(QuixiAdapter), `config.py`, `quixi_protocol.py` (REST/MQTT payload codecs incl. the
file-transfer wire formats), `quixi_voice.py` (Opus framing, VAD, WAV helpers, resampler),
`streaming_tts.py` (gateway streaming-TTS seam + frame batching), `files_transfer.py`
(inbound/outbound file state machines, sanitization, reaper), `spixi_parity.py` (bounded
parity event tracker), `quixi_client.py` (REST client), `tools.py` (stdlib-only tool
registration + service bridge), `tests/` + `scripts/` (audio fixtures and the mock QuIXI node
are vendored in-repo; the Hermes core checkout is auto-resolved via `$HERMES_AGENT_DIR` or
standard locations — no machine-specific paths).

## License

MIT — see `LICENSE`. Copyright (c) 2026 subsubl.

QuIXI is a third-party project (ixian-platform, MIT); this plugin is an independent
integration and is not affiliated with or endorsed by the Ixian/Spixi project or NousResearch.