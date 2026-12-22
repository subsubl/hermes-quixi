# quixi — Spixi / Ixian chat and voice calls for Hermes

Hermes platform plugin (`kind: platform`) that bridges the **Spixi** messenger (the phone
client of the **Ixian** S2 network) to Hermes Agent through a local **QuIXI** node.

- **Text chat**: message Hermes from the Spixi app on your phone; Hermes replies into your
  Spixi chats. Hermes can also send messages to your Spixi contacts.
- **Voice calls**: Spixi VoIP calls are answered by Hermes — incoming speech is transcribed
  (STT) and Hermes' reply is synthesized (TTS) and spoken back into the call as Opus audio.
- **Tools**: seven `quixi_*` tools for node status, contacts and messaging, usable from any
  Hermes session.

The plugin talks to a QuIXI node you run yourself (REST out, MQTT in). No changes to QuIXI or
Spixi are required, and no data goes to the plugin author.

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
                                                                                                   │    ├─ text:  MQTT Chat ──► Hermes turn ──► REST /sendChatMessage
                                                                                                   │    └─ voice: AppRequest/AppData ──► Opus decode ──► VAD ──► WAV ──► STT
                                                                                                   │             Hermes reply ──► TTS ──► Opus encode ──► /sendSpixiMessage (type 21)
                                                                                                   └─ tools: quixi_status, quixi_contacts, quixi_send_message,
                                                                                                          quixi_get_messages, quixi_add_contact,
                                                                                                          quixi_accept_contact, quixi_remove_contact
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

Seven tools, available from any Hermes session (toolset `quixi`):

| Tool | Kind | Description |
|---|---|---|
| `quixi_status` | read | Node status, your wallet address and balance (`/status`, `/mywallet`). |
| `quixi_contacts` | read | Contact list with nickname, address, approved/online state (`/contacts`). |
| `quixi_send_message` | write | Send a chat message to a contact (`/sendChatMessage`). |
| `quixi_get_messages` | read | Recent message history for a contact (`/getLastMessages`). |
| `quixi_add_contact` | write | Send a contact request to an address (`/addContact`). |
| `quixi_accept_contact` | write | Accept a pending contact request (`/acceptContact`). |
| `quixi_remove_contact` | write | Remove a contact (`/removeContact`). |

Write tools go through Hermes' normal tool-approval flow. Tools use the same
`QUIXI_API_URL` / `QUIXI_API_USER` / `QUIXI_API_PASSWORD` configuration as the adapter.

## Voice calls

Call flow (Spixi VoIP ⇄ Hermes):

1. Your Spixi contact places a call; QuIXI publishes an `AppRequest` (Spixi message type 22,
   app id `spixi.voip`) on MQTT with a 16-byte session id and offered codecs.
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
   synthesizes TTS; the plugin converts the audio with ffmpeg to 16 kHz PCM, encodes Opus,
   and streams it back into the call paced at 20 ms/frame. The text reply is also sent as a
   normal Spixi chat message.
6. Hangup: either side sends `appEndSession` (type 31); the plugin tears down call state and
   cancels timers. On plugin/gateway disconnect it sends hangup for every active call
   (best effort).

Limitations (v0.1):

- 1:1 calls only; one active call per peer; group calls not supported.
- Turn-based conversation via VAD — no barge-in/interruption while the agent thinks.
- Opus codec only (that is what Spixi offers); 16 kHz mono.
- Voice calls require `opuslib` + system `libopus` and `ffmpeg`; if missing, calls are
  rejected and text chat continues to work.
- Spoken replies require Hermes TTS (`voice.auto_tts: true` or `/voice on`); otherwise you
  only get the text transcript in the chat.
- Resource limits: at most **4 concurrent active calls**; the inbound MQTT event queue is
  bounded (1000 events, drop-on-full) and the nickname/channel caches are bounded, so a flood
  of events or calls cannot grow memory without limit.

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
  to 16 kHz PCM for the voice path). No shell is used; arguments are passed as an argv list.
- **Wallet**: the plugin never reads `ixian.wal` or any key material; it only calls the
  QuIXI REST API (address/balance queries included).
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

## Development & tests

Unit tests run **without** a live QuIXI node or broker (mocked REST, injected MQTT events):

```bash
cd hermes-quixi
~/.hermes/hermes-agent/venv/bin/python -m pytest -q     # Hermes venv python (imports Hermes modules)
hermes plugins validate . --install-deps                 # manifest + security scan + deps
hermes plugins doctor .                                  # load check
```

Repository layout: `plugin.yaml` (manifest), `__init__.py` (registration), `adapter.py`
(QuixiAdapter), `config.py`, `quixi_protocol.py` (REST/MQTT payload codecs),
`quixi_voice.py` (Opus framing, VAD, WAV helpers), `quixi_client.py` (REST client),
`tools.py` (import-light tool registration), `tests/` (audio fixtures and the mock QuIXI
node are vendored in-repo; the Hermes core checkout is auto-resolved via `$HERMES_AGENT_DIR`
or standard locations — no machine-specific paths).

## License

MIT — see `LICENSE`. Copyright (c) 2026 subsubl.

QuIXI is a third-party project (ixian-platform, MIT); this plugin is an independent
integration and is not affiliated with or endorsed by the Ixian/Spixi project or NousResearch.