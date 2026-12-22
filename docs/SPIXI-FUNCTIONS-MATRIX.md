# SPIXI-FUNCTIONS-MATRIX — hermes-quixi v0.2 scoping research

Status: RESEARCH ONLY (read-only pass; no code changed). Sources pinned at research date:
- Spixi client `~/workspace/ixian/Spixi/Spixi`: `Network/StreamProcessor.cs`, `Data/TransferManager.cs`,
  `Pages/Chat/SingleChatPage.xaml.cs`, `Meta/Config.cs`, `VoIP/`
- Ixian-Core `~/workspace/ixian/Ixian-Core`: `Streaming/SpixiMessage.cs` (enum + wire format),
  `Streaming/CoreStreamProcessor.cs`, `Streaming/StreamMessage.cs` (`SpixiMessageInternal`,
  `StreamMessageDataConverter`), `Streaming/SpixiMessageObjectMap.cs`, `Streaming/Models/*`,
  `Utils/IxiVarInt.cs`, `Utils/IxiUtils.cs`, `Meta/CoreConfig.cs`, `Crypto/Crypto.cs`
- QuIXI `~/workspace/ixian/QuIXI/QuIXI`: `API/APIServer.cs` (REST), `Network/StreamProcessor.cs`
  (inbound MQTT publish map), `MQ/IMessageQueue.cs` (MQTopics), `MQ/MessageQueueBase.cs`,
  `MQ/Drivers/MqttQueue.cs`, `MQ/Serializers/JsonStreamMessageSerializer.cs`
- Docs `~/workspace/ixian/Ixian-Docs/contents/docs/reference/quixi` (`rpc_v0/*`, `mq/index.mdx`)
- Hermes core `~/.hermes/hermes-agent`: `gateway/streaming_tts_consumer.py`,
  `gateway/platforms/base.py` + `base_streaming_tts.py` (streaming-TTS seam),
  `gateway/run_turn.py` / `run_turn_runner.py` (barge-in), `gateway/run_inbound_transcription.py`,
  `speech/voice_mode_transcript.py` (stop phrases — CLI voice-mode only),
  `apps/docs/content/en/developer-guide/streaming-tts.md`, `user-guide/features/voice-mode.md`

---

## 1. Wire-format primitives (verified from source)

### 1.1 SpixiMessage envelope (`Ixian-Core/Streaming/SpixiMessage.cs`, `getBytes()`/ctor)

```
int32   type          (SpixiMessageCode, little-endian)
int32   data_length   (0 if data == null; negative rejected on read)
byte[]  data          (data_length bytes)
-- everything below is OPTIONAL: read only if trailing bytes remain --
int32   channel       (default 0)
bytes   groupAddress        (IxiBytes: varuint length prefix + raw; null → single 0 byte)
bytes   groupSenderAddress  (IxiBytes, same form)
```

### 1.2 String / integer encodings

| Primitive | Encoding | Source |
|---|---|---|
| `.NET BinaryWriter.Write(string)` | 7-bit continuation-encoded byte-length prefix (LEB128-style, high bit = continue) + UTF-8 bytes | `TransferManager.cs`, `AppDataMessage.cs`, plugin `quixi_protocol._write_dotnet_string` (already implemented & tested) |
| `WriteUInt64/ReadUInt64` | fixed 8 bytes little-endian | `TransferManager.cs` file sizes, packet numbers |
| `WriteInt32/ReadInt32` | fixed 4 bytes little-endian | lengths, packetSize, channel |
| `IxiBytes` (`GetIxiBytes`/`ReadIxiBytes`) | unsigned IxiVarInt length prefix + raw bytes; null → `[0x00]` | `IxiUtils.cs` |
| `IxiVarInt` (signed/unsigned) | `<0xf8`: 1 byte value; else tag byte + LE payload: `0xfc`=u16, `0xfd`=u32, `0xfe`=u64; negatives `0xf8/0xf9/0xfa` | `IxiVarInt.cs` (used by ChatStreamMessage sequence, TransactionRequest fields) |
| Hex transport over REST | `/sendSpixiMessage?data=` is **hex-decoded** by `Crypto.stringToHash` (pairs of hex chars → bytes); odd length or non-hex throws server-side | `APIServer.cs:343`, `Crypto.cs:54` |

### 1.3 MQTT JSON shape (what the plugin actually parses)

QuIXI publishes the whole `StreamMessage` object serialized by `JsonStreamMessageSerializer`
(Newtonsoft). Top level: `{version, type(StreamMessageCode), sender, recipient, data, id, timestamp, ...}`.
The `data` field goes through `StreamMessageDataConverter.WriteJson` which rebuilds a
`SpixiMessageInternal` and then maps `spixi.data` through `SpixiMessageObjectMap.MapTypeToModel`:

```json
{
  "sender": "<base58>", "recipient": "<base58>", "id": "<base64 stream-msg id>",
  "timestamp": 0,
  "data": {                       // SpixiMessageInternal
    "type": <SpixiMessageCode int>,
    "channel": 0,
    "data": <MAPPED MODEL or RAW>,  // see mapping table below
    "groupAddress": "<base58>|null",
    "groupSenderAddress": "<base58>|null"
  }
}
```

**Mapped-model types** (JSON object with the model's own property names — NOT base64 blob):

| Type | Model class | JSON `data.data` shape |
|---|---|---|
| chat (0), nick (2) | — | plain UTF-8 string |
| keys (7) | `KeysMessage` | object |
| fileData (10) | `FileDataMessage` | `{"Uid": str, "PacketNumber": int, "Data": "<base64>"}` |
| requestFileData (11) | `RequestFileDataMessage` | `{"Uid": str, "PacketNumber": int}` |
| fileHeader (12) | `FileHeaderMessage` | `{"Uid": str, "FileName": str, "FileSize": int, "Preview": "<base64>|null", "PacketSize": int, "Channel": int}` |
| acceptFile (13) | `AcceptFileMessage` | `{"Uid": str}` |
| appData (21), appProtocolData (45) | `AppDataMessage` | `{"sessionId": "<b64>", "data": "<b64>", "appId": str|null}` (lowercase fields) |
| botAction (32) | `SpixiBotAction` | `{"action": int, "data": ...}` |
| msgReaction (34) | `ReactionMessage` | `{"msgId": "<base64>", "reaction": str}` |
| requestAdd2 (40) | `RequestAdd2Message` | `{"maxProtocolVersion": int, "pubKey": "<b64>"}` |
| acceptAdd2 (41) | `AcceptAdd2Message` | `{"version": int, "rsaPubKey": ..., "ecdhPubKey": ..., "mlkemPubKey": ..., "aesSalt": ..., "capabilities": int}` |
| keys2 (42) | `Keys2Message` | object |
| appProtocols (44) | `AppProtocolsMessage` | `{"protocolIds": ["<b64>", ...]}` |
| transactionRequest (49) | `TransactionRequest` | object (RequestId, Amount, Message, Instructions, PubKey) |
| transactionSend (48) | `TransactionSend` | object |
| transactionSendRequest (46) / transactionSendResponse (47) | models | objects |
| chatStream (53) | `ChatStreamMessage` | `{"MessageId": "<b64>", "Message": str, "Sequence": int, "IsStream": bool}` |

**Unmapped types** (`data => data` in the map, or absent) stay raw `byte[]` → Newtonsoft emits
them as a **base64 string**: getNick (1), requestAdd (3), acceptAdd (4), sentFunds (5),
requestFunds (6), msgRead (8), msgReceived (9), requestFundsResponse (18), acceptAddBot (19),
botGetMessages (20), appRequest (22), fileFullyReceived (23), avatar (24), getAvatar (25),
getPubKey/pubKey (26/27), appRequestAccept (28), appRequestReject (29), appRequestError (30),
appEndSession (31), msgDelete (33), msgTyping (35), leave (37), leaveConfirmed (38), msgReport (39),
getAppProtocols (43). Commented-out entries in the map (requestCall/acceptCall/rejectCall/callData,
fileFullyReceived/appRequestAccept/... model variants) never map — always raw.

> The existing v0.1 plugin parser (`parse_app_data_message`) already handles BOTH shapes for
> AppData (dict-with-lowercase-fields OR base64-of-raw-binary). The same dual-shape tolerance
> must be applied to every new topic handler.

### 1.4 Size / timeout constants (hard facts)

| Constant | Value | Source |
|---|---|---|
| `Config.packetDataSize` | 102400 B (100 KiB/file packet) | Spixi `Meta/Config.cs:41` |
| `Config.packetRequestTimeout` | 60 s (re-request stalled packet) | Spixi `Config.cs:42` |
| `CoreConfig.maxChatMessageSize` | 64000 B | `CoreConfig.cs:235` |
| `CoreConfig.maxMessageIdSize` | 16 B | `CoreConfig.cs:240` |
| avatar publish gate | `< 500000` B | QuIXI `StreamProcessor.cs:170`, Spixi `StreamProcessor.cs:389` |
| `CoreConfig.maxMessageSize` (network layer) | 50 000 000 B | `CoreConfig.cs:83` |
| VoIP audio | 16 kHz, 16-bit, mono; 20 ms Opus frames; 2-byte LE length prefix per frame | Spixi `Config.cs:64-66`, plugin `quixi_voice.py` |
| `messagesToLoad` | 100 msgs/chunk | Spixi `Config.cs:57` |

---

## 2. SpixiMessageCode feature matrix

Legend — *Inbound topic*: QuIXI MQTT publish topic (inbound-only; QuIXI never subscribes to
external topics for business logic). *Outbound REST*: QuIXI HTTP GET endpoint that can emit the
message. *v0.1*: already wired in the plugin. *Feasibility*: verdict for v0.2 plugin work.

### 2.1 Chat & messaging

| Code | Name | Payload / wire format | Inbound topic | Outbound REST | Feasibility & notes |
|---|---|---|---|---|---|
| 0 | `chat` | `data` = UTF-8 text ≤ 64000 B | ✅ `Chat` (published only if stored) | ✅ `/sendChatMessage?address=&message=&channel=` | **v0.1 done.** QuIXI auto-sends `msgReceived` receipt for non-bot peers. Plain-text outbound via REST string param (URL-encoded). |
| 53 | `chatStream` | `data` = `ChatStreamMessage.getBytes()`: `IxiBytes(MessageId≤16B)` + `IxiBytes(text≤64000B)` + `IxiVarInt(sequence)` + `byte IsStream` | ✅ `ChatStream` (only when newly stored) | ✅ `/sendChatStreamMessage?address=&message=&channel=[messageId=<b64>&sequence=<int>&isStream=...]` — QuIXI auto-sequences (`fm.sequence+1`) when `messageId` omitted | Phase 2. Enables token-by-token streamed chat text mirroring TTS clause cadence; peer renders partials. Gap-handling: receiver waits for missing sequences (Spixi `StreamProcessor.cs:427-439`). |
| 35 | `msgTyping` | `data` = null (Ixian-Core `CoreStreamProcessor.cs:2898` sends `new SpixiMessage(msgTyping, null, 0)`); docs show `"AQ=="` single-byte variant — treat both as "typing ping"; receiver shows typing 5 s | ✅ `MsgTyping` | ⚠️ via `/sendSpixiMessage?type=35&data=00` (empty data) — possible but low value for a bot | Phase 3 (nice-to-have). Peer UI effect only. |
| 8 | `msgRead` | `data` = raw message-id bytes (≤16 B); unmapped → base64 in JSON | ✅ `MsgRead` | ❌ no dedicated endpoint; could fake via `/sendSpixiMessage?type=8&data=<hex msgid>` but ids are peer-assigned — skip | Phase 3 / notifications-only. Inbound: annotate delivery state of previously sent messages. |
| 9 | `msgReceived` | same shape as msgRead | ✅ `MsgReceived` | ❌ (auto-sent by QuIXI/Spixi for non-bots) | Inbound notification only. |
| 33 | `msgDelete` | `data` = raw id of message to delete; unmapped → base64 | ✅ `MsgDelete` | ⚠️ theoretically via `/sendSpixiMessage?type=33`; deleting OUR sent messages is not meaningful for a bot | Phase 3. Inbound: remove from local log/annotation. |
| 34 | `msgReaction` | `data` = `ReactionMessage.getBytes()`: `int32 msgId_len + msgId + .NET-string reaction`; MQ JSON: `{"msgId","reaction"}` | ✅ `MsgReaction` | ⚠️ possible via `/sendSpixiMessage?type=34&data=<hex>` with hand-built bytes | Phase 3. Fun feature: react 👍 to understood commands. |
| 1 | `getNick` / 2 | `nick`: `data` = UTF-8 nickname string; unmapped getNick → base64 | ✅ `Nick` | ❌ no REST; nickname is node config (`name` in ixian.cfg) | **v0.1 done** (inbound nick cache). Outbound not applicable. |
| 24 | `avatar` | `data` = raw image bytes, only published if `< 500000` B | ✅ `Avatar` | ❌ none | Phase 3 (store as contact thumbnail; optionally map to MessageEvent PHOTO metadata). Low priority. |
| 52 | `createGroup` | group creation payload (`CreateGroupMessage` exists in Models) | ❌ NOT published by QuIXI (falls to `default:` warn) | ❌ none | Out of scope v0.2 — record as unsupported. |
| 37/38 | `leave` / `leaveConfirmed` | empty/raw bytes; leaveConfirmed published, leave NOT published | ✅ `LeaveConfirmed` only | ❌ | Phase 3: on LeaveConfirmed, drop contact caches + optionally `removeContact`. |

### 2.2 Contacts

| Code | Name | Payload | Inbound topic | Outbound REST | Notes |
|---|---|---|---|---|---|
| 3 / 40 | `requestAdd` / `requestAdd2` | raw bytes / `RequestAdd2Message{maxProtocolVersion,pubKey}` | ✅ `RequestAdd2` | ✅ `/addContact?address=` (outbound request; sends requestAdd2 + handshake) | **v0.1**: inbound logged, never auto-accepted. v0.2: keep manual/allowlist-gated; add `quixi_accept_contact` already exists (REST `/acceptContact`). Security: auto-accept OFF by default. |
| 4 / 41 | `acceptAdd` / `acceptAdd2` | `AcceptAdd2Message{version,rsaPubKey,ecdhPubKey,mlkemPubKey,aesSalt,capabilities}` | ✅ `AcceptAdd2` | ✅ `/acceptContact?address=` | v0.1 logs acceptance. capabilities bitfield: 1=Incoming,2=Outgoing,4=IPN,8=Apps. |
| 19 | `acceptAddBot` | raw | ✅ `AcceptAddBot` | ❌ | Bot-onboarding path; ignore in v0.2. |
| 7 / 42 | `keys` / `keys2` | key-exchange models | ❌ (handled internally, not published) | ❌ | Internal handshake — never touch from plugin. |
| 39 | `msgReport` | raw | ❌ not published | ❌ | Unsupported. |

### 2.3 Mini-apps & VoIP (session channel)

| Code | Name | Payload | Inbound topic | Outbound REST | Notes |
|---|---|---|---|---|---|
| 22 | `appRequest` | `AppDataMessage.getBytes()`: `byte sessionId_len + sessionId(16B GUID) + int32 data_len + data [+ .NET-string appId]`; appId `"spixi.voip"` ⇒ voice call; other appIds ⇒ mini-app launch | ✅ `AppRequest` | ✅ `/sendSpixiMessage?type=22` (flags true,true,true,false); also `/sendAppData?address=&appId=&data=` (session data, different semantic) | **v0.1 done** for VoIP accept/reject. |
| 28 / 29 / 30 | `appRequestAccept` / `Reject` / `Error` | AppDataMessage-shaped raw bytes | ✅ topics (accept/reject/error) | ✅ via `/sendSpixiMessage?type=28|29` | v0.1: accept (28) + reject (29) done. Error (30) unused. |
| 21 | `appData` | AppDataMessage; VoIP payload = length-prefixed Opus packets (2-byte LE size + frame), 16 kHz mono | ✅ `AppData` | ✅ `/sendSpixiMessage?type=21` (flags false,false,false,true) and `/sendAppData` | **v0.1 done.** This is the TTS-downlink and mic-uplink carrier. |
| 31 | `appEndSession` | AppDataMessage (sessionId only) | ✅ `AppEndSession` | ✅ via `/sendSpixiMessage?type=31` (flags true,true,false,false) | v0.1 done (hangup, idle timeout, corrupt-stream hangup). |
| 43 / 44 / 45 | `getAppProtocols` / `appProtocols` / `appProtocolData` | protocol-id lists / AppDataMessage | ✅ topics | ⚠️ `/sendAppData?protocolId=` covers 45 outbound | Phase 3+: capability discovery between QuIXI and Spixi apps; not needed for chat/voice parity. |
| 32 | `botAction` | `SpixiBotAction{action,data}`; actions incl. kickUser/banUser | ✅ `BotAction` | ❌ (bots receive only) | Group-bot admin signal; ignore v0.2. |
| 20 | `botGetMessages` | raw | ❌ not published | ❌ | Bot API legacy; unsupported. |
| 14–17 | `requestCall`/`acceptCall`/`rejectCall`/`callData` | legacy call codes — commented out in ObjectMap; modern VoIP rides appRequest(22)+appData(21) with appId `spixi.voip` | ❌ | ❌ | Unsupported/obsolete. Document as such. |

### 2.4 File transfer (the v0.2 centerpiece)

Full protocol exchange (Spixi `TransferManager.cs` + `SingleChatPage.xaml.cs:687-708`):

```
SENDER                                   RECEIVER
fileHeader (12) ───────────────────────────▶  store offer, show UI
                                            acceptFile (13) ───────▶
fileData pkt#0 (10) ◀─────────────────────────  (receiver pre-allocates
fileData pkt#1 (10) ────────────────────────────  filePath = name.uid.ixipart)
requestFileData (11) pkt#1 ────────────────▶     (strict sequential pull;
fileData pkt#1 (10) ◀──────────────────────────   re-request after 60 s stall)
...
fileData last pkt ──────────────────────────▶  completeFileTransfer locally
fileFullyReceived (23) ◀─────────────────────  sender marks transfer complete
(group variant: receivers add "fileReceived:" reaction instead)
```

| Code | Name | Exact binary payload (inside SpixiMessage `data`) | Inbound topic | Outbound REST |
|---|---|---|---|---|
| 12 | `fileHeader` | `.NET-string uid` + `.NET-string fileName` + `uint64 fileSize` + `int32 preview_len` (+preview bytes, may be 0) + `int32 packetSize` (sender's `Config.packetDataSize`=102400) + `int32 channel` | ✅ `FileHeader` — arrives PRE-MAPPED as `FileHeaderMessage` JSON dict (see §1.3); no base64 decoding needed | ✅ `/sendSpixiMessage?type=12&data=<hex of above>` |
| 13 | `acceptFile` | `.NET-string uid` | ✅ `AcceptFile` — mapped `{"Uid": str}` | ✅ `/sendSpixiMessage?type=13&data=<hex>` |
| 11 | `requestFileData` | `.NET-string uid` + `uint64 packet_number` | ✅ `RequestFileData` — mapped dict | ✅ `/sendSpixiMessage?type=11&data=<hex>` |
| 10 | `fileData` | `.NET-string uid` + `uint64 packet_number` + `int32 data_len` (+chunk bytes) | ✅ `FileData` — mapped `{"Uid","PacketNumber","Data"(b64)}` | ✅ `/sendSpixiMessage?type=10&data=<hex>` |
| 23 | `fileFullyReceived` | `Crypto.stringToHash(uid)` = **16 raw bytes** (GUID "N" hex-decoded); receiver re-hexes back to the uid string | ✅ `FileFullyReceived` — UNMAPPED → base64 of those 16 bytes | ⚠️ `/sendSpixiMessage?type=23&data=<32 hex chars>` only when we are the receiver completing an inbound transfer — but the SENDER sends this code, receivers never do; plugin-as-receiver does NOT send 23. Sender-side completion is driven by receipt of last FileData only. |

Protocol semantics that the plugin must replicate (from `TransferManager.cs`):
- **Strictly sequential pull**: receiver processes packet N only after N−1; out-of-order/duplicate
  packets are dropped (`lastPacket != packet_number` → return false). Dedup log per transfer.
- **Stall recovery**: no progress for `packetRequestTimeout` (60 s) ⇒ re-send `requestFileData`
  for `lastPacket`.
- **Completion (receiver)**: when `packet_size*lastPacket >= fileSize` ⇒ finalize (move
  `<name>.<uid>.ixipart` → final path with `-N` collision suffix), then `completeFileTransfer`.
- **Group transfers**: extra `fileReceived:` reactions coordinate multi-receiver completion;
  single-peer path simply completes. v0.2: DM only, group deferred.
- Sender seeks `packet_num * packetDataSize` and reads min(packetSize, remainder) bytes.

Constraints found: **no explicit max-file-size constant anywhere** in Spixi/Ixian-Core for file
transfers — the practical ceiling is `maxMessageSize` (50 MB) per network message and each
packet is ≤102400 B + envelope. Filename handling on the receiver is naive
(`Path.Combine(downloadsPath, transfer.fileName)` — traversal-safe only because .NET Combine with
an absolute/ rooted second arg replaces the path, but `../` segments still leak on some platforms).
⇒ the plugin MUST sanitize (see PLAN §D).

### 2.5 Funds / transactions — **NOTIFICATIONS ONLY, NEVER SIGN OR SEND**

| Code | Name | Payload | Inbound topic | Outbound REST | Policy |
|---|---|---|---|---|---|
| 5 | `sentFunds` (deprecated → 48) | `data` = tx-id bytes; QuIXI additionally broadcasts `getTransaction` to verify on-chain | ✅ `SentFunds` | ❌ | Surface as payment-received notification. |
| 6 | `requestFunds` (deprecated → 49) | `data` = UTF-8 amount string | ✅ `RequestFunds` | ❌ | Surface as payment-request notification. **Never auto-pay.** |
| 18 | `requestFundsResponse` | UTF-8 `"<msgId>[:<txId>]"` (declined = no txId part) | ✅ `RequestFundsResponse` | ❌ | Notification only. |
| 49 | `transactionRequest` | `TransactionRequest`: IxiBytes(RequestId?) + IxiNumber(Amount) + IxiBytes(Message?) + IxiBytes(Instructions) + IxiBytes(PubKey?) | ✅ `TransactionRequest` | ❌ | Notification only; Instructions field = spending conditions — treat as untrusted data, never execute. |
| 48 | `transactionSend` | `TransactionSend` wrapping a full `Transaction` | ✅ `Transaction` (publishes the inner Transaction object) | ❌ | Notification only. |
| 46/47 | `transactionSendRequest` / `Response` | models | ✅ topics | ❌ | Notification only. |
| 50/51 | `openSecureConnection` / `closeSecureConnection` | — | ❌ not published | ❌ | Unsupported. |
| 0xF0–0xFF | `reserved` (custom apps/services) | — | ❌ | ❌ | Do not emit; ignore inbound. |

**Hard security rule (carried from v0.1 invariant audit):** the plugin never reads wallet keys,
never constructs/signs/broadcasts transactions, and every funds-related topic is rendered as a
human notification with an explicit "act in your wallet manually" framing. No REST endpoint for
sending funds exists in QuIXI anyway (`APIServer.cs` has none) — this is belt-and-braces.

---

## 3. QuIXI REST surface (complete, `API/APIServer.cs`)

All GET, URL-encoded query params, `{"result":..., "error":...}` envelope, Basic auth from
`addApiUser`. Boolean params parsed with `bool.Parse` ⇒ literal `"true"`/`"false"` strings.

| Endpoint | Params | Emits |
|---|---|---|
| `/status`, `/mywallet` | — | node/wallet info (GenericAPIServer base) |
| `/contacts` | — | Friend list |
| `/addContact` | `address` | requestAdd2 + handshake |
| `/acceptContact` | `address` | acceptAdd2 |
| `/removeContact` | `address` | local removal |
| `/sendChatMessage` | `address`, `message`, `channel` | chat (0) |
| `/sendChatStreamMessage` | `address`, `message`, `channel`, [`isStream`], [`messageId` b64], [`sequence`] | chatStream (53), auto-sequenced |
| `/sendSpixiMessage` | `address`, `type`, `data` (**hex**), `channel`, [4 bool flags] | ANY SpixiMessageCode with caller-built bytes |
| `/sendAppData` | `address`, `appId` OR `protocolId`, `data` (UTF-8 string param) | appData (21) / appProtocolData (45) |
| `/getLastMessages` | `address`, [`count`=10], [`channel`=0] | reads local store only |

**Gap analysis:** MQTT is inbound-only publish (QuIXI has `SubscribeAsync` plumbing in
`MqttQueue` but nothing in the business path uses it). Every outbound capability therefore must
go through REST. `/sendSpixiMessage` is the universal escape hatch: any code + any hex bytes ⇒
file transfer, typing, reactions, app protocol — all reachable without QuIXI changes. Its limits:
GET query-string length (large `fileData` packets hex-encoded ≈ 2×100 KiB ≈ 200 KB+ URL — verify
against the deployed HttpListener; mitigation: smaller `packetSize` negotiated in our own
`fileHeader`, or POST-less chunking at a lower per-transfer packet size). Flagged as RISK-3 in
the plan; needs an empirical probe against the real node before committing packet sizes.

---

## 4. Feasibility summary for the quixi-hermes plugin (v0.2)

| Feature | Verdict | Blockers / prerequisites |
|---|---|---|
| Streaming TTS into Spixi calls | **FEASIBLE, high value** — gateway seam (`supports_streaming_tts` / `begin/write/finish/abort_streaming_tts`) exists; adapter owns the handle and can pace AppData sends | resample provider PCM (typically 24 kHz) → 16 kHz mono; Opus encode; suppression/fallback already handled by consumer+gateway |
| Barge-in during playback | **FEASIBLE** — VAD already present; deliver completed utterance as MessageEvent while session busy ⇒ gateway's 200 ms pending-message monitor fires `agent.interrupt` + `stts.abort("barge-in")` | half-duplex echo risk (no echo cancellation on Spixi link) — mitigate with timing gate + higher threshold during playback |
| Stop-phrase hang-up | **PARTIALLY feasible adapter-side** — `voice.stop_phrases` lives in CLI voice mode (`speech/voice_mode_transcript.py`); the gateway platform path has NO stop-phrase hook (grep: zero gateway usages) | Option A (recommended v0.2): `quixi_end_call` tool + spoken hint at call start; agent decides. Option B: proper core hook (platform-level stop-phrase interception in `run_inbound_transcription`) — file as upstream feature request, out of plugin scope |
| Outbound file transfer | **FEASIBLE via `/sendSpixiMessage`** with hand-built binary (plugin already has the .NET-string writer) | URL-length probe (RISK-3); uid = GUID "N" hex; `fileFullyReceived` payload = 16 raw bytes (hex-decoded uid) |
| Inbound file receive | **FEASIBLE** — topics `FileHeader/FileData/...` arrive pre-mapped as JSON dicts (easier than raw!) | policy: allowlist-only auto-accept, size caps, sanitized filenames, `.ixipart` temp + atomic rename, timeouts, cleanup |
| Attachments as MessageEvents | **FEASIBLE** — map by extension/MIME to `MessageType.DOCUMENT/PHOTO/AUDIO/VIDEO`; reuse `cache_audio_from_bytes` for audio | caption/metadata conventions |
| Typing / read receipts / reactions / delete / avatar | **FEASIBLE, phase 3** — all reachable via inbound topics; outbound only where meaningful | low priority |
| chatStream (streamed chat text) | **FEASIBLE, phase 2** — REST endpoint exists with auto-sequencing | mirrors TTS clause cadence; peer must be a streaming-capable client |
| Group chats | **DEFER** — group fields exist on the wire (`groupAddress`/`groupSenderAddress`) and REST resolves Friends generally, but nick/reaction coordination and multi-party file semantics untested against QuIXI | phase 4+, needs live group test |
| Funds/transactions | **Notifications only** — hard rule | never sign/send; no REST exists for it anyway |
| Legacy call codes 14–17, createGroup, secureConnection, reserved range | **Unsupported** — document, ignore inbound, never emit | — |
