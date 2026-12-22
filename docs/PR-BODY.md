# PR: plugin-catalog: add quixi (Spixi/Ixian chat + voice via QuIXI)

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
- **Tools**: `quixi_status`, `quixi_contacts`, `quixi_send_message`, `quixi_get_messages`,
  `quixi_add_contact`, `quixi_accept_contact`, `quixi_remove_contact`.

Repo: https://github.com/subsubl/hermes-quixi (pinned at SHA `a8162acf4c2e5c86bd4c04586f98219f7ff57acf`,
version 0.1.0). The plugin is a standalone platform adapter (`kind: platform`) plus a toolset,
built entirely on public Hermes surfaces — no core changes, no overrides.

## Hermes surfaces used

- `ctx.register_platform(...)` — platform adapter `quixi` (`QuixiAdapter` extends the public
  `BasePlatformAdapter`; `connect`/`disconnect`/`send`/`get_chat_info`/`send_voice`).
- `ctx.register_tool(...)` — the seven `quixi_*` tools (toolset `quixi`), import-light
  `tools.py` using stdlib only.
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
  rejected with a warning.
- **Dependencies**: `httpx>=0.28.1,<0.30`, `paho-mqtt>=2.1,<3`, `opuslib>=3.0.1,<4` (bounded;
  `opuslib` is a pure-Python ctypes wrapper over the system `libopus`).
- **External requirements**: the plugin requires the user to run their own QuIXI node and MQTT
  broker; without them it degrades to "not connected" and fails cleanly.

## Verification

Results below were re-run on 2026-12-22 against this checkout. Test fixtures and the mock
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
REST down, MQTT down and missing opuslib.

- [x] `hermes plugins validate <checkout> --install-deps` → **"Validation passed."**,
      exit 0 (manifest, declared capabilities, dependency bounds, security scan, no core
      overrides).
- [x] `hermes plugins doctor` → loads and registers: **`registrations: 7 tool(s), 0
      hook(s)`**, exit 0. Precise caveat: on a bare checkout whose Hermes CLI runtime lacks
      `paho-mqtt`/`opuslib`, doctor additionally prints `ERROR: Unsatisfied Python
      requirements in this runtime` until the plugin is installed/enabled so its deps land
      in that runtime (`hermes plugins validate <dir> --install-deps` or `hermes pm repair`,
      then restart Hermes); with the plugin's deps present in the runtime it prints **OK**.
      Not an unconditional OK on a bare checkout — though manifest/discovery/import/
      registration health is unaffected either way.
- [x] `python -m pytest -q` → **159 passed** (exit 0; re-run 2026-12-22) without a live
      QuIXI/broker: protocol/codec/VAD units plus adapter tests with mocked REST and
      injected MQTT events (allowlist accept/reject, VOICE event mapping, Opus framing,
      VAD), the 66-test hardening suite (Talos G1/G2 + Teto M1–M3/L1–L6) and the 17-test
      B2 failure-row suite (REST down, MQTT down, opuslib missing).
- [x] `python scripts/verify_mock_e2e.py` → **22/22 checks passed** (exit 0): real
      mosquitto + mock QuIXI REST; full call lifecycle incl. type-28/29 signaling, Opus
      stream decoded back to PCM, contact-request no-auto-accept, disconnect hangup.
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
  pinned code registers exactly (7 tools, no hooks/middleware/env requirements — all config is
  optional with safe loopback defaults).
- `sha` is pinned to commit `a8162acf4c2e5c86bd4c04586f98219f7ff57acf` (v0.1.0); future updates will be SHA-bump PRs.