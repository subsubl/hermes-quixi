# hermes-quixi — implementation specification (v0.1)

Plugin for Hermes Agent (`kind: platform`) exposing a **QuIXI** (Ixian/Spixi) gateway platform:
text chat with Spixi contacts **and** Spixi VoIP calls (the Spixi voice protocol) bridged to Hermes
voice (STT in / TTS out). Reads QuIXI REST + MQTT; no changes to QuIXI.

Repo root: `/home/hermes/workspace/hermes-quixi` (plugin dir = repo root, `name: quixi`).
Hermes source (read-only reference): `/home/hermes/hermes-agent` (symlink → `~/.hermes/hermes-agent`).
Product rules: read `/home/hermes/workspace/ixian/docs/HERMES-MARKET-POST.md` and
`/home/hermes/workspace/ixian/docs/PLAN-COMMUNITY.md`; catalog admission rules:
`/home/hermes/.hermes/hermes-agent/plugin-catalog/README.md`. No core overrides/patches; public
imports only (validator `hermes plugins validate` MUST pass with zero private-import warnings where
possible).

## Hard facts from QuIXI / Ixian-Core source (already verified — do not re-research)

### REST API (QuIXI node, default http://127.0.0.1:8001, HTTP Basic auth from `addApiUser`; all GET, query params URL-encoded)
- `/status`, `/mywallet` → `{"result": {...}, "error": null}`
- `/contacts` → result = list of Friend objects; fields: `walletAddress.base58Address`, `nickname`,
  `approved` (bool), `online`, `state`, `lastSeenTime`, `handshakeStatus`, ...
- `/addContact?address=`, `/acceptContact?address=`, `/removeContact?address=`
- `/sendChatMessage?address=&message=&channel=0` (channel usually 0)
- `/getLastMessages?address=&count=10&channel=0`
- `/sendSpixiMessage?address=&type=&data=&channel=0[&addToPendingMessages=true|false][&sendToServer=..][&sendPushNotification=..][&removeAfterSending=..]`
  - `data` is **hex-encoded raw bytes** (`Crypto.stringToHash` = hex decode → `Convert.ToByte` per 2 chars; must be even-length lowercase/uppercase hex).
  - QuIXI defaults if flags omitted: addToPendingMessages=false, sendToServer=false, sendPushNotification=false, removeAfterSending=true.
  - Spixi's own flag sets to mimic:
    - appRequest (22): addToPending=true, sendToServer=true, sendPush=true, removeAfter=false
    - appRequestAccept (28): true, false, false, false
    - appRequestReject (29): true, true, true, false (defaults in CoreStreamProcessor) — pass true,true,true,false
    - appData (21): false, false, false, true
    - appEndSession (31): true, true, false, false
  - QuIXI parses bools with `bool.Parse((string)param)` → send `"true"`/`"false"`.
- All responses JSON; errors: `{"result": null, "error": {"code": ..., "message": "..."}}` or HTTP 401.

### SpixiMessageCode (Ixian-Core `Streaming/SpixiMessage.cs`)
`chat=0, getNick=1, nick=2, appData=21, appRequest=22, appRequestAccept=28, appRequestReject=29, appEndSession=31, msgTyping=35, chatStream=53, requestAdd2=40, acceptAdd2=41, ...`

### AppDataMessage binary format (`Ixian-Core/Streaming/Models/AppDataMessage.cs`)
```
byte  session_id_len (uint8; 0 if none)
bytes session_id
int32 LE data_len (0 if data is null)
bytes data
optional string app_id  -- .NET BinaryWriter.Write(string): 7-bit encoded byte length prefix + UTF-8 bytes
```
- Used inside SpixiMessage payloads for types 21 (appData), 22 (appRequest), 28, 29, 31.
- For a VoIP call request: `session_id` = 16-byte GUID (`Guid.NewGuid().ToByteArray()`), `data` = UTF-8 codecs joined by `|` (Spixi phone offers e.g. `"opus|amrwb"`), `app_id` = `"spixi.voip"`.
- Accept: `AppDataMessage(session_id, b"opus")` (chosen codec string in data; no app_id).
- Media (appData 21): `AppDataMessage(session_id, opus_payload)` (no app_id).
- Hangup (appEndSession 31): `AppDataMessage(session_id, None)`.

### Opus framing inside appData payload (Spixi `VoIP/OpusEncoder.cs`, `OpusDecoder.cs`, Android recorder)
- Codec: **opus**, 16 kHz sample rate, 1 channel, 16-bit PCM, 20 ms frames → **320 samples = 640 PCM bytes** per frame.
- Each Opus packet on the wire is prefixed with a **2-byte little-endian int16 length** (`struct.pack('<h', len)`), followed by the raw Opus packet.
- Spixi concatenates multiple length-prefixed frames in one appData `data` payload; its sender flushes buffered frames once accumulated bytes ≥ **150** (can be ~1-10 frames). Decoder loops: read int16 size, take size bytes packet, continue while `offset + 2 <= len` and `offset + size <= len` (break otherwise).
- TTS/audio out: encode 16 kHz mono PCM in 320-sample frames, prefix each with `<h` length, batch ≥150 bytes (recommended max 10 frames per appData message to stay small), send via `/sendSpixiMessage` type=21, paced at 20 ms/frame real time.

### QuIXI MQTT topics (published by QuIXI `StreamProcessor.cs`; default broker localhost:1883; topic name = exact string, QoS 0, not retained)
Topics to subscribe: `Chat`, `AppRequest`, `AppData`, `AppRequestAccept`, `AppRequestReject`, `AppEndSession`, `RequestAdd2`, `AcceptAdd2`, `Nick`, `FriendStatusUpdate`.
Connection details: clean session, QoS 0, plaintext TCP without broker auth or TLS (the plugin never sets credentials) — treat the broker as a local trust boundary (see Config defaults → security posture).

Payload = JSON of `StreamMessage` (Newtonsoft):
```json
{
  "version": 1, "type": 2,
  "sender": "<base58 Ixian address>", "recipient": "<base58>",
  "data": { "type": 0, "channel": 0, "data": "hello" },
  "encryptionType": 4, "id": "<base64 msg id>", "timestamp": 123,
  "requireRcvConfirmation": true
}
```
- `Chat`: `data.type == 0` (chat; note Ixian-Docs wrongly says 1 — code `SpixiMessageCode.chat = 0`), `data.data` = UTF-8 text string, `data.channel` int.
- `AppRequest` / `AppRequestAccept` / `AppRequestReject` / `AppEndSession`: their SpixiMessage payload is NOT mapped by `SpixiMessageObjectMap` (commented out), so `data.data` is a **base64 string of the raw AppDataMessage binary** (Newtonsoft serializes byte[] as base64). Parse with `decode_app_data_message(base64.b64decode(...))`.
- `AppData`: `SpixiMessageCode.appData` IS mapped to `AppDataMessage` object, so `data.data` is likely a JSON object `{"sessionId": "<base64>", "data": "<base64>", "appId": null}` (Newtonsoft base64 for byte[]). **Handle BOTH shapes** in a helper: dict (`sessionId`,`data`,`appId`) OR base64 string of raw AppDataMessage binary. Similarly, in `AppRequest`, if `data.data` ever arrives as a dict, handle it too.
- `RequestAdd2`: inbound contact request — **never auto-accept**; log only.
- `Nick`: update cached nickname for sender if `data.data` is string.
- `FriendStatusUpdate`: optional presence cache update; ignore safely if shape unexpected.
- Exact sender: `StreamMessage.sender` is serialized by `AddressConverter` = `Address.ToString()` (base58, no `_checksum` suffix). Normalize any address by stripping whitespace and taking the part before `_` only if `_` suffix present (for `/contacts` values use `walletAddress.base58Address`).

### Hermes plugin rules / APIs (verified in source + docs)
- `plugin.yaml` manifest at repo root; `name: quixi`, `kind: platform`, `label: QuIXI`, `version: "0.1.0"`, `requires_hermes: ">=1.0.4"`, `provides_tools:` exact list, `optional_env:` entries (rich dicts), `requires_env: []` (none strictly required; defaults work), `author`, `homepage`, `license`.
- Python deps in **`pyproject.toml`** `[project] dependencies` (bounded):
  `httpx>=0.28.1,<0.30`, `paho-mqtt>=2.1,<3`, `opuslib>=3.0.1,<4` (pure-python ctypes wrapper for system `libopus.so.0`; import lazily).
  `hermes plugins validate --install-deps` installs these into Hermes venv.
- Public imports allowed by validator (`hermes_cli/data/plugin_api.json`):
  - `gateway.platforms.base`: `BasePlatformAdapter`, `SendResult`, `cache_audio_from_bytes`, `describe_proxy_error` (public names)
  - `gateway.platforms.event`: `MessageEvent`, `MessageType`
  - `gateway.platforms.helpers`: `MessageDeduplicator` (public)
  - `gateway.platforms._shared`: `extra_or_secret`, `get_scoped_secret`, `seed_extra_from_env`, `env_is_connected`, `config_connected_extra`
  - `gateway.config`: `Platform`, `PlatformConfig`
  - `agent.secret_scope`: `get_secret` (tools)
  - Everything else in Hermes is private → avoid imports. Do NOT import `hermes_cli.*` or `gateway.*` internals.
- Adapter:
  - `class QuixiAdapter(BasePlatformAdapter)`, `__init__(self, config: PlatformConfig)`: `super().__init__(config=config, platform=Platform("quixi"))`.
  - `async def connect(self, *, is_reconnect: bool = False) -> bool`
  - `async def disconnect(self) -> None`
  - `async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[dict] = None) -> SendResult`
  - `async def get_chat_info(self, chat_id: str) -> dict` → `{"name": nickname or chat_id, "type": "dm"}`
  - `async def send_voice(self, chat_id, audio_path, caption=None, reply_to=None, metadata=None, **kwargs) -> SendResult` (streams TTS audio into an active call; return `SendResult(success=False, error="no active voice call")` if none).
  - Inbound: `source = self.build_source(chat_id=addr, chat_name=nick, chat_type="dm", user_id=addr, user_name=nick, message_id=msg_id)`; then `MessageEvent(text=..., message_type=MessageType.TEXT|VOICE, source=source, message_id=..., raw_message=payload, metadata={"channel": channel, "ixian_sender": addr})`; `await self.handle_message(event)`.
  - `self._mark_connected()` / `self._mark_disconnected()`; `self.name` exists.
  - Voice input events: `MessageEvent(text="", message_type=MessageType.VOICE, media_urls=[wav_path], media_types=["audio/wav"], metadata={...}, ...)`. Hermes gateway auto-transcribes VOICE events via STT (`gateway/run_inbound_transcription`), runs the agent, and if the user has `voice.auto_tts: true` (or `/voice on` for the chat) auto-synthesizes TTS and calls `adapter.send_voice(chat_id, audio_path)` (or `play_tts` → default calls `send_voice`). Document this prerequisite in README (`voice: auto_tts: true`; recommend `auto_tts_mode: voice_only` optional). Both voice and text reply are then sent; `send()` sends the text transcript to Spixi chat.
  - Use `cache_audio_from_bytes(wav_bytes, ".wav")` (public helper) to materialize WAV utterances for the VOICE event. Do not write arbitrary paths.
- Tools plugin contract:
  - `tools.py` with `register_tools(ctx)` called from package `register(ctx)` AND by loader during discovery. Keep `tools.py` import-light (stdlib `urllib`, `json`; no adapter imports).
  - `ctx.register_tool(name=..., toolset="quixi", schema={"name":..., "description":..., "parameters": {...}}, handler=handler, description=...)`; sync handler signature `def handler(args: dict, **kwargs) -> str` (returns JSON string).
  - Tools (exact names for manifest `provides_tools`):
    `quixi_status`, `quixi_contacts`, `quixi_send_message`, `quixi_get_messages`, `quixi_add_contact`, `quixi_accept_contact`, `quixi_remove_contact`.
  - Tool auth/config: `from agent.secret_scope import get_secret`; `api_url = get_secret("QUIXI_API_URL", "http://127.0.0.1:8001")` (strip trailing slash); `user = get_secret("QUIXI_API_USER", "")`; `password = get_secret("QUIXI_API_PASSWORD", "")`; Basic auth if password set. Wrap `get_secret` in try/except (UnscopedSecretError fallback default). GET via `urllib.request` with `urlencode`, timeout 15s; parse JSON; if `error` non-null or HTTP error return `json.dumps({"success": False, "error": ...})`; else `{"success": True, "data": ...}`.
  - Handler output should be sane JSON; `quixi_send_message` returns success + friend/result; `quixi_contacts` can return full `/contacts` result (or trimmed list retaining base58 address, nickname, approved, online); `quixi_get_messages` returns raw `result`.
- `register_platform(...)` in `__init__.py` (see `plugins/platforms/a2a/__init__.py` and docs `adding-platform-adapters.md`):
  ```python
  ctx.register_platform(
      name="quixi", label="QuIXI", adapter_factory=QuixiAdapter,
      check_fn=check_requirements, validate_config=validate_config, is_connected=is_connected,
      required_env=[], install_hint="pip install httpx paho-mqtt opuslib (system libopus)",
      env_enablement_fn=_env_enablement,
      cron_deliver_env_var="QUIXI_HOME_CHANNEL",
      allowed_users_env="QUIXI_ALLOWED_USERS", allow_all_env="QUIXI_ALLOW_ALL_USERS",
      allowlist_suppresses_pairing=True, max_message_length=4000,
      emoji="📞", dashboard_description="Spixi/Ixian chat and voice calls through your QuIXI node.",
      platform_hint=("You are chatting over Ixian/Spixi through a local QuIXI node. Keep replies concise. "
                     "Spixi can also place live voice calls; speech is transcribed to you and your reply is spoken back when voice.auto_tts is enabled."),
  )
  ```
  Feature-detect newer `allowlist_suppresses_pairing`? It exists in current Hermes (v1.0.4) — verified. Could still guard with dataclasses.fields if safe; simpler pass directly since requires_hermes >=1.0.4.
  - `check_requirements()`: passive — return `httpx` and `paho.mqtt.client` importable (use importlib.util.find_spec; never pip install). (opuslib optional at this stage; voice calls degrade with clear reject if missing.)
  - `validate_config(config)`: defaults always valid → `True` (or URL check).
  - `is_connected(config)`: True when `config.extra` has any quixi key or `env_is_connected("QUIXI_API_URL", "QUIXI_API_USER", "QUIXI_ALLOWED_USERS")(config)` (use whatever helper signature works; inspect `_shared.py`).
  - `_env_enablement()`: if none of `QUIXI_API_URL`, `QUIXI_API_USER`, `QUIXI_API_PASSWORD`, `QUIXI_ALLOWED_USERS` is set via `get_scoped_secret` → return None; else return `{"api_url":..., "api_user":..., "api_password":..., **seed_extra_from_env((("QUIXI_MQTT_HOST","mqtt_host",None),("QUIXI_MQTT_PORT","mqtt_port",int)), home_env="QUIXI_HOME_CHANNEL")}` (export only nonblank; never put secrets in logs).

### Config defaults (adapter + tools)
`QUIXI_API_URL=http://127.0.0.1:8001`, `QUIXI_API_USER=""`, `QUIXI_API_PASSWORD=""`, `QUIXI_MQTT_HOST=127.0.0.1`, `QUIXI_MQTT_PORT=1883`, `QUIXI_ALLOWED_USERS=""` (comma-separated base58 addresses), `QUIXI_ALLOW_ALL_USERS=false`, `QUIXI_VOICE_ENABLED=true`, `QUIXI_VOICE_VAD_THRESHOLD=600` (int16 RMS), `QUIXI_VOICE_VAD_SILENCE_MS=800`, `QUIXI_VOICE_MIN_SPEECH_MS=300`, `QUIXI_VOICE_MAX_UTTERANCE_S=30`, `QUIXI_HOME_CHANNEL=""`.
Config resolution: the scoped `QUIXI_*` env var wins over `config.extra` via `extra_or_secret(extra, "<extra_key>", "<ENV>")` (env → YAML extra → default); parse bool truthy {"1","true","yes","on"}; ints guarded.
Range clamps on the numeric voice settings: `QUIXI_VOICE_VAD_THRESHOLD` 0..32767 (default 600), `QUIXI_VOICE_VAD_SILENCE_MS` 0..10000 (default 800), `QUIXI_VOICE_MIN_SPEECH_MS` 0..10000 (default 300), `QUIXI_VOICE_MAX_UTTERANCE_S` 1..300 (default 30). Out-of-range values fall back to the default with a warning log.
Security posture: the MQTT connection is plaintext TCP — no broker username/password, no TLS in the plugin. The broker is a trust boundary: anyone able to publish to it can inject/spoof chat and call events, and inbound events are not cryptographically authenticated to the plugin. Loopback configurations connect silently. A non-loopback `QUIXI_MQTT_HOST` logs a warning but is allowed; `QUIXI_ALLOW_ALL_USERS=true` with a non-loopback broker makes `connect()` refuse — returns False with a clear error, zero network I/O. A resolved `api_url` that is `http://` and non-loopback logs a warning once (Basic-auth credentials in clear text) but is allowed.

## Voice call state machine (adapter)
- Auto-answer policy (secure default): accept a VoIP `AppRequest` only if `voice_enabled` AND sender is explicitly allowed: `allow_all` OR sender base58 in `QUIXI_ALLOWED_USERS`. Otherwise send `appRequestReject` (type 29, AppDataMessage(session, None), flags true,true,true,false) and log. If no allowlist at all configured, log a warning suggesting `QUIXI_ALLOWED_USERS` and reject.
- Reject if sender already has an active call (send reject for the new session id).
- Codec: accept only if `opus` in offered codecs (`data.decode("utf-8").split("|")`); else reject.
- Accept: send type 28 payload `encode_app_data_message(AppDataMessage(session, b"opus"))` flags (True, False, False, False).
- One active call per peer address; store `ActiveCall(session_id, peer, nickname, codec, vad, encoder, decoder, state, created)`.
- Inbound `AppData` matching active call: decode payload to Opus frames → PCM; feed VAD. On utterance final: state="thinking"; create WAV; `await self.handle_message(MessageEvent(...VOICE...))`. Ignore further mic frames while state=="thinking". Safety timer: if still thinking after 180 s reset to "active" (log warning). `send_voice` after streaming sets state="active" and resets VAD/utterance buffer for the next spoken turn.
- Inbound `AppRequestAccept`/`AppRequestReject`/`AppEndSession`: for matching session cleanup call and cancel timers; on disconnect send `appEndSession` (type 31, AppDataMessage(session, None), flags True,True,False,False) for each active call best effort.
- Missing `opuslib`/libopus at call time: reject the call (log error/message) — text chat still works.
- Validate inbound signaling: a call request's session id must be exactly 16 bytes (Spixi GUID size); anything else is rejected as malformed.
- Enforce `MAX_ACTIVE_CALLS = 4` concurrent active calls; requests beyond the cap are rejected (type 29) and logged.
- VAD parameters (threshold, silence, min speech, max utterance) are the range-clamped setting values — see Config defaults.

## Resource bounds (flood hygiene)

- The inbound MQTT dispatch queue is bounded: 1000 pending events, drop-on-full (events
  arriving while saturated are discarded — never unbounded growth).
- Nickname / last-channel caches (`_nicks`, `_last_channel`) are bounded with oldest-entry eviction.
- Concurrent active calls are capped at `MAX_ACTIVE_CALLS = 4` (see voice state machine).

## Audio helpers (quixi_voice.py)
- Lazy `import opuslib` inside functions; if ImportError raise `OpusUnavailable` with message "pip install opuslib and system libopus (e.g. apt install libopus0)".
- `SpixiOpusCodec`:
  - encoder: `opuslib.Encoder(16000, 1, opuslib.APPLICATION_VOIP)`; set bitrate 24000 if attribute exists (guard try/except); `encode_pcm(pcm: bytes) -> list[bytes]` buffers partial 640-byte chunks in `self._pending`; returns list of Opus packets for complete 20 ms frames. `flush() -> list[bytes]`: pad pending with zeros to 640 bytes, encode remaining, clear pending.
  - decoder: `opuslib.Decoder(16000, 1)`; `decode_payload(payload: bytes) -> bytes` iterates `<h` frames, decodes each with frame_size=320 (`decoder.decode(frame, 320)` returns bytes of len 640? If opuslib returns bytes; check actual opuslib API in test — if decode returns (bytes, samples) or raises on size mismatch handle it: catch opuslib.OpusError and try candidate frame sizes (160, 320, 480, 960) or skip corrupt frame). Verify with a quick pip-installed opuslib roundtrip test (encode PCM sine → decode → length matches).
- `pack_opus_frames(frames) -> bytes`, `iter_opus_frames(payload) -> Iterator[bytes]`.
- `pcm_to_wav_bytes(pcm, sample_rate=16000) -> bytes` via `wave` + `io.BytesIO` (mono, sampwidth 2).
- `async def decode_audio_file_to_pcm16k(path: str) -> bytes`: `asyncio.create_subprocess_exec("ffmpeg","-nostdin","-hide_banner","-loglevel","error","-i",path,"-f","s16le","-acodec","pcm_s16le","-ar","16000","-ac","1","pipe:1", stdout=PIPE, stderr=PIPE)`; timeout 60s; raise RuntimeError on nonzero; kill on timeout. Disclose ffmpeg use in README/catalog description (rule 13).
- `EnergyVad`: feed PCM bytes → track speech RMS threshold (int16 little-endian via `array('h')` or `struct`; compute RMS); start when RMS >= threshold; accumulate; end when after speech RMS < threshold for silence_ms AND speech duration >= min_speech_ms; max_utterance_s forces finalize; `flush()` finalizes if speech started; `reset()`.

## Files to produce (owner: Daedalus for code+tests; Metis for docs)
```
plugin.yaml
__init__.py
adapter.py
config.py
quixi_protocol.py
quixi_voice.py
quixi_client.py
tools.py
pyproject.toml
tests/test_protocol.py
tests/test_voice.py
tests/test_adapter.py   # mocked REST + injected MQTT events: text inbound, allowlist call accept/reject, appData utterance -> VOICE event, send_voice -> appData frames out
README.md               # setup (QuIXI testnet, mosquitto, env), voice.auto_tts note, security, limitations, disclosures
LICENSE (MIT, (c) 2026 subsubl)
.gitignore
.github/workflows/ci.yml  # pytest + hermes plugins validate once available (do not break if hermes absent)
```
NO binaries, NO .pyc, NO wallet/secret files. Keep every dependency bounded.
Tests must run WITHOUT a live QuIXI/mosquitto: unit tests for protocol/codec/VAD; adapter tests with fake REST client + calling internal handlers directly (`_handle_event(topic, payload)` public-ish method for tests) using a fake `handle_message` capture subclass or monkeypatched `adapter.handle_message`. Also must import Hermes modules: run tests with Hermes venv python `~/.hermes/hermes-agent/venv/bin/python -m pytest` (Hermes repo root on sys.path via conftest: insert `/home/hermes/.hermes/hermes-agent`).

## Acceptance (Gate 2 — must pass before reporting done)
1. `cd /home/hermes/workspace/hermes-quixi && ~/.hermes/hermes-agent/venv/bin/python -m pytest -q` → all tests pass.
2. `hermes plugins validate /home/hermes/workspace/hermes-quixi --install-deps` → exit 0; fix every failure; record warnings.
3. `hermes plugins doctor /home/hermes/workspace/hermes-quixi` → loads clean.
4. `python -m py_compile` all modules clean.
5. No secrets logged; no wallet access; no auto-accept of contacts.
Report exact command outputs + file list in final answer.

## Delegation note
Write files directly into `/home/hermes/workspace/hermes-quixi`. Do not modify anything under `/home/hermes/workspace/ixian`, `/home/hermes/workspace/quixi`, or Hermes core. If a Hermes API behaves differently than this spec, inspect source under `/home/hermes/.hermes/hermes-agent` and adapt, noting the deviation. Reply with what you implemented, test/validate output, and any deviations/gaps.
