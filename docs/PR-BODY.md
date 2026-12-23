# PR: plugin-catalog: add quixi v0.3.2 (Spixi/Ixian chat + voice + files via QuIXI)

## What this PR does

Adds `plugin-catalog/quixi.yaml`, a catalog entry for **quixi** — a Hermes platform plugin
that bridges the Spixi messenger (Ixian S2 network) to Hermes Agent through a self-hosted
QuIXI node:

- **Text chat**: users message Hermes from the Spixi app on their phone; replies go back via
  the QuIXI REST API. Inbound events are deduplicated by message id; the adapter processes
  live MQTT events only — messages received while Hermes is offline are **not** replayed
  automatically. Recent history can be pulled on demand with `quixi_get_messages`.
- **Voice calls**: Spixi VoIP calls are answered by Hermes — inbound Opus audio is decoded,
  run through a VAD, transcribed by Hermes STT, and the TTS reply is Opus-encoded and streamed
  back into the call (requires `voice.auto_tts: true` or `/voice on` for spoken replies).
  v0.2 adds clause-by-clause **streaming TTS** (speech starts after the first clause) and
  **barge-in** interruption during playback (playback-VAD threshold + echo-guard window;
  headphones recommended — the link has no echo cancellation).
- **File transfer (v0.2)**: bidirectional Spixi file transfer via the native protocol
  (`quixi_send_file` / `quixi_accept_file` / `quixi_reject_file`; types 12/13/11/10/23).
  Inbound auto-accept is OFF by default and strangers are never auto-accepted.
- **Spixi parity (v0.2)**: streamed chat text (chatStream), typing indicators, read/received
  receipts, reactions, message delete, avatar caching, presence/leave handling — surfaced
  read-only via `quixi_message_events`; funds/transaction topics render as notifications
  ONLY (the plugin never constructs, signs or sends transactions).
- **Tools**: `quixi_status`, `quixi_contacts`, `quixi_send_message`, `quixi_get_messages`,
  `quixi_add_contact`, `quixi_accept_contact`, `quixi_remove_contact`, plus 12 v0.2/v0.3 tools:
  `quixi_call`, `quixi_end_call`, `quixi_send_file`, `quixi_accept_file`, `quixi_reject_file`,
  `quixi_react`, `quixi_delete_message`, `quixi_send_typing`, `quixi_mark_read`,
  `quixi_send_chat_stream`, `quixi_avatar`, `quixi_message_events`.

Repo: https://github.com/subsubl/hermes-quixi (pinned at SHA `50b017aca7a729ffdfdec89aa0fb95d2ffe64976`,
version 0.3.2, release tag `v0.3.2`). The plugin is a standalone platform adapter (`kind: platform`) plus a toolset,
built entirely on public Hermes surfaces — no core changes, no overrides.

## Hermes surfaces used

- `ctx.register_platform(...)` — platform adapter `quixi` (`QuixiAdapter` extends the public
  `BasePlatformAdapter`; `connect`/`disconnect`/`send`/`get_chat_info`/`send_voice`, plus the
  public gateway streaming-TTS seam `supports/begin/write/finish/abort_streaming_tts`).
- `ctx.register_tool(...)` — the eighteen `quixi_*` tools (toolset `quixi`), import-light
  `tools.py` using stdlib only (call/file/parity tools route through a queue-based service
  bridge the adapter registers at connect — `tools.py` imports no adapter code).
- Public imports only: `gateway.platforms.base`, `gateway.platforms.event`,
  `gateway.platforms.helpers`, `gateway.platforms._shared`, `gateway.config`,
  `agent.secret_scope.get_secret`. No `hermes_cli.*` or private core imports.
- No hooks, no middleware, no CLI commands, no skins, no desktop surface.

## Disclosures (rule 13)

- **Network**: outbound HTTP to the user-configured QuIXI REST API and an MQTT connection to
  the user-configured broker; both default to loopback (`127.0.0.1:8001` / `127.0.0.1:1883`).
  No third-party endpoints, no telemetry, no usage reporting, nothing sent to the plugin
  author.
- **Subprocess**: `ffmpeg` is invoked as a local subprocess (argv list, no shell) on TTS audio
  files to convert them to 16 kHz PCM for the voice-call path. Text chat never touches it.
- **Credentials**: only via `agent.secret_scope.get_secret` (`QUIXI_API_USER`,
  `QUIXI_API_PASSWORD`, …); never reads `.env`, `auth.json`, or other credential stores;
  secrets are never logged. The QuIXI wallet file (`ixian.wal`) is never read by the plugin.
- **Contact safety**: inbound contact requests are never auto-accepted (logged only);
  contact add/accept/remove and message-send tools are write actions gated by Hermes' normal
  tool approval.
- **Call safety**: Spixi VoIP calls are auto-answered only for explicitly allowlisted contacts
  (`QUIXI_ALLOWED_USERS`); all other callers are rejected. Without an allowlist, calls are
  rejected with a warning. Calls can be ended via the approval-gated `quixi_end_call` tool.
- **File transfer safety (v0.2)**: inbound offers are never silently accepted — acceptance
  requires the explicit `quixi_accept_file` tool, or `QUIXI_FILES_AUTO_ACCEPT=true` together
  with an allowlisted sender (default **false**; strangers are never auto-accepted even when
  it is true). Filenames are sanitized (basename-only, control chars stripped, ≤128 chars)
  and every resolved path is containment-checked under `QUIXI_FILES_DIR` (created mode 0700;
  symlinked directories refused). Size gates (default 25 MiB per direction, clamped 1–100)
  and preallocated `.ixipart` temps bound disk use; temps are deleted on every terminal state
  plus a connect-time orphan sweep (>24 h). Handlers match transfer uid AND sender address.
  Completed files are inert data (display-only media mapping; ≤64 KiB text attachments inline).
  No wallet interaction anywhere in this feature.
- **Funds (v0.2)**: payment/transaction topics (SentFunds/RequestFunds/transaction*) render
  as notifications only — the plugin never constructs, signs or broadcasts transactions, and
  no configuration enables sending (audit-tested).
- **Dependencies**: `httpx>=0.28.1,<0.30`, `paho-mqtt>=2.1,<3`, `opuslib>=3.0.1,<4` (bounded;
  `opuslib` is a pure-Python ctypes wrapper over the system `libopus`).
- **External requirements**: the plugin requires the user to run their own QuIXI node and MQTT
  broker; without them it degrades to "not connected" and fails cleanly.

## Verification

Results below were re-run on 2026-12-22 against the v0.3.2 checkout (v0.1 hardening slices +
v0.2 features; 0.2.1 live-gateway fixes + 0.2.2 Spixi packet-size/JSON-RPC POST fix + 0.2.3
voice-call envelope/keepalive/auto-TTS/streaming-resampler/pacing fixes + 0.2.4 pre-rendered
call greeting + 0.3.0 outgoing quixi_call, pre-rendered callback messages, continuous comfort noise and sustained-speech barge-in). Test fixtures and the mock
QuIXI node are vendored in-repo (`tests/fixtures/`, `tests/mock_quixi.py`) with portable,
`__file__`-relative paths, so a fresh clone plus a Hermes core checkout reproduces
everything except the live-node smoke. Full command outputs: `docs/VERIFICATION.md`.

The suite absorbed two hardening rounds since the first verification (both documented with
exact outputs in `docs/VERIFICATION.md`): **Talos G1/G2** — a 120 s idle-call timeout
(hangup after 120 s without inbound audio, suppressed while the agent thinks or TTS
streams) and corrupt-frame skips bounded to 3 consecutive frames before hanging up;
**Teto M1–M3 / L1–L6** — MQTT trust-boundary disclosure and non-loopback connect guards,
numeric-config clamps with warnings, global caps (4 concurrent calls, 1000-event inbound
queue, bounded caches), 16-byte session-id validation, ffmpeg argv hardening and
plain-http URL warnings — closed out by **Talos B2**, whose §8 failure-row tests cover
REST down, MQTT down and missing opuslib. The v0.2 feature round (streaming TTS + barge-in,
bidirectional file transfer, Spixi parity surface) added 115 more tests on top.

- [x] `hermes plugins validate <checkout> --install-deps` → **"Validation passed."**,
      exit 0 (manifest, declared capabilities, dependency bounds, security scan, no core
      overrides). One informational isolation note: the verification SCRIPTS register the
      platform via `gateway.platform_registry` directly so they can drive the adapter
      standalone (same pattern as the v0.1 e2e script); admission unaffected.
- [x] `hermes plugins doctor` → loads and registers: **`registrations: 18 tool(s), 0
      hook(s)`**, exit 0. Precise caveat: on a bare checkout whose Hermes CLI runtime lacks
      `paho-mqtt`/`opuslib`, doctor additionally prints `ERROR: Unsatisfied Python
      requirements in this runtime` until the plugin is installed/enabled so its deps land
      in that runtime (`hermes plugins validate <dir> --install-deps` or `hermes pm repair`,
      then restart Hermes); with the plugin's deps present in the runtime it prints **OK**.
      Not an unconditional OK on a bare checkout — though manifest/discovery/import/
      registration health is unaffected either way.
- [x] `python -m pytest -q` → **312 passed** (exit 0; re-run 2026-12-22) without a live
      QuIXI/broker: protocol/codec/VAD/resampler units, adapter tests with mocked REST and
      injected MQTT events (allowlist accept/reject, VOICE event mapping, Opus framing, VAD),
      the 66-test hardening suite (Talos G1/G2 + Teto M1–M3/L1–L6), the 17-test B2
      failure-row suite (REST down, MQTT down, opuslib missing) and the 115-test v0.2 suites
      (resample/streaming-TTS seam/barge-in, file-transfer state machines both directions,
      parity surface + all 19 tool schemas + stdlib-only import-graph audit).
- [x] `python scripts/verify_mock_e2e.py` → **22/22 checks passed** (exit 0): real
      mosquitto + mock QuIXI REST; full call lifecycle incl. type-28/29 signaling, Opus
      stream decoded back to PCM, contact-request no-auto-accept, disconnect hangup.
- [x] `python scripts/verify_v02_e2e.py` → **37/37 checks passed** (exit 0; new in v0.2):
      real-MQTT mock flow — provider-simulated streaming TTS decoded back to PCM (90 frames),
      live barge-in abort over published mic AppData (call stays alive, NO type 31, VOICE
      event with `quixi_barge_in=True`), outbound file drive with sequential pulls and
      byte-exact reconstruction, inbound offer → tool-bridge accept → packets → rename →
      type-23 receipt → PHOTO event, funds notification, end-call via tool bridge, clean
      disconnect.
- [x] Real testnet smoke `python scripts/smoke_real_node.py <pass>` → **4/4 SMOKE PASS**
      (exit 0): adapter connect/disconnect, `quixi_status`, `quixi_contacts` against a
      live qxc-0.9.4a testnet node. Caveat: the node was still syncing during
      verification (730000/988273 ≈ 74% at the recorded run; ~81% at the 2026-12-22
      re-run) with no peers connected, so full Spixi peer delivery (chat/VoIP end-to-end
      over testnet) cannot be exercised until sync completes — those paths rest on the
      mock e2e above. The smoke touched read-only endpoints only, with an empty allowlist
      and voice disabled so no call could ever be auto-answered.
- [x] `python -m py_compile` clean on all modules (re-run 2026-12-22).

## Tier request

Requesting **tier: community**. The plugin repo (`subsubl/hermes-quixi`) is a personal
integration repo, not owned by the QuIXI/Ixian vendor (ixian-platform), so we do not request
`verified` tier; Nous maintainers can upgrade the tier later if they judge it warranted.

## Notes

- Entry fields match `plugin-catalog/README.md` schema; `capabilities:` matches what the
  pinned code registers exactly (19 tools, no hooks/middleware/env requirements — all config is
  optional with safe loopback defaults).
- `sha` points at the v0.3.2 allowlist-hardening release commit
  `50b017aca7a729ffdfdec89aa0fb95d2ffe64976`; future updates are SHA-bump PRs.