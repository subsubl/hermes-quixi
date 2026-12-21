# VERIFICATION — hermes-quixi (follow-up pass)

Date: 2026-12-21 (CET) · Verifier: Cassandra · Hermes core:
`/home/hermes/.hermes/hermes-agent` (venv Python 3.11.15, pytest 9.2.0,
paho-mqtt 2.2.0, httpx 0.28.1, opuslib 3.0.1 + system libopus)

Scope: re-verification after Daedalus fixed the two production defects
isolated in the first pass. No production code was modified in this pass;
only `tests/`, `scripts/`, and this file were written.

## Summary

| Suite | Command | Result |
|---|---|---|
| Unit/integration (pytest) | `python -m pytest -q` | **76 passed** in 6.19s (exit 0) |
| Mock end-to-end | `python scripts/verify_mock_e2e.py` | **22/22 checks passed** (exit 0) |
| Real testnet smoke | `python scripts/smoke_real_node.py <pass>` | **4/4 SMOKE PASS** (exit 0) |

The two former `xfail(strict=True)` defect pins now run as ordinary passing
tests: `tests/test_adapter.py::test_allowed_users_list_form_works` and
`tests/test_voice.py::test_vad_blip_shorter_than_min_speech_is_discarded`.
The e2e script additionally uses the task-spec LIST form
`allowed_users=[PEER]` so bug #1's fix is exercised end-to-end through the
adapter's accept path.

## Exact commands & outputs

### 1. Pytest suite

```
$ cd /home/hermes/workspace/hermes-quixi && \
    /home/hermes/.hermes/hermes-agent/venv/bin/python -m pytest -q
........................................................................ [ 94%]
....                                                                     [100%]
76 passed in 6.19s
```

Coverage highlights: AppDataMessage encode/decode incl. `.NET` app_id and
exact wire bytes; `parse_app_data_message` both MQTT shapes; opus framing
roundtrip/truncation; SpixiOpusCodec roundtrip + corrupt-frame skip;
EnergyVad speech/silence/blip/max/buffering; pcm→WAV; ffmpeg mp3 decode;
adapter `_handle_event` with fake REST (chat+dedup, RequestAdd2 no-accept,
allowlist accept type 28 / reject type 29, AppData→VOICE+WAV, send_voice
type-21 frames decoding to PCM, session teardown, disconnect hangup).

### 2. Mock end-to-end (mosquitto :1885 + mock QuIXI REST :8101)

```
$ /home/hermes/.hermes/hermes-agent/venv/bin/python scripts/verify_mock_e2e.py
mock QuIXI REST on http://127.0.0.1:8101 (auth hermes:***)
PASS: adapter.connect() (REST /status + MQTT subscribe)
PASS: Chat MQTT event -> TEXT MessageEvent captured
PASS: TEXT reply simulated -> /sendChatMessage 'echo: <text>' recorded
PASS: allowlisted AppRequest (voip) -> /sendSpixiMessage type 28 accept AppDataMessage(session, b'opus')
PASS: call tracked as active
PASS: AppData (packed opus tone+silence) -> VOICE MessageEvent captured
PASS: VOICE event carries a valid 16 kHz mono WAV
PASS: VOICE reply simulated -> /sendChatMessage 'spoken reply' recorded
PASS: send_voice streamed /sendSpixiMessage type 21 frames (expected 40 packets)
PASS: type 21 output frames decode to PCM (40 packets, 25600 bytes, rms 2891)
PASS: non-allowlisted AppRequest -> /sendSpixiMessage type 29 reject
PASS: no call tracked for non-allowlisted sender
PASS: RequestAdd2 -> NO /acceptContact recorded
PASS: tool quixi_status -> success JSON
PASS: tool quixi_contacts -> success JSON
PASS: tool quixi_send_message -> success JSON
PASS: tool quixi_get_messages -> success JSON
PASS: tool quixi_add_contact -> success JSON
PASS: tool quixi_accept_contact -> success JSON
PASS: tool quixi_remove_contact -> success JSON
PASS: disconnect -> /sendSpixiMessage type 31 hangup recorded
PASS: adapter state cleared after disconnect

E2E RESULT: 22/22 checks passed
```

Real paho-published MQTT JSON (StreamMessage envelopes), real opus encode of
`tone_speech.wav` + 0.9 s silence, real ffmpeg TTS decode → opus stream,
real REST recordings asserted against the mock's request log.

### 3. Real testnet node smoke (read-only)

```
$ PW=$(sed -n 's/^AUTH = ("hermes", "\(.*\)")$/\1/p' \
      /home/hermes/workspace/ixian/runtime/harness/mock_quixi.py)
$ /home/hermes/.hermes/hermes-agent/venv/bin/python scripts/smoke_real_node.py "$PW"
SMOKE PASS: QuixiAdapter.connect() -> True (REST http://127.0.0.1:8001 + MQTT 127.0.0.1:1883)
SMOKE PASS: tool quixi_status -> success JSON node=qxc-0.9.4a sync=730000/988273
SMOKE PASS: tool quixi_contacts -> success JSON 1 contact(s)
SMOKE PASS: adapter disconnected cleanly
```

Credentials are passed via argv (never hardcoded); the adapter ran with an
empty allowlist and `voice_enabled=False` so a live VoIP call could never be
auto-answered; only read endpoints (`/status`, `/contacts`) were touched.

## Production bugs found (first pass) — now FIXED by Daedalus

1. **config.py — list-form `allowed_users` str()-coerced.**
   `QuixiSettings.from_config` did `str(read("allowed_users", ...))`; a YAML
   list `allowed_users: [addr]` became `"['addr']"` and never matched a
   sender, silently rejecting every inbound VoIP call (fail-closed but
   broken). Fix verified: list/tuple/set values are now joined element-wise;
   covered by `test_allowed_users_list_form_works` and the e2e's LIST-form
   config (type-28 accept passes).
2. **quixi_voice.py — VAD min_speech blip filter dead.**
   `EnergyVad._speech_ms` counted trailing-silence frames, so whenever
   `silence_ms >= min_speech_ms` (always, under documented defaults) the
   blip check could never fire and a 60 ms click finalized as a ~460 ms
   utterance. Fix verified: `_voiced_ms` now tracks voiced-only duration and
   gates finalization; covered by
   `test_vad_blip_shorter_than_min_speech_is_discarded`.

## Real-testnet limitation

Node A at `http://127.0.0.1:8001` (qxc-0.9.4a, test network) was **still
syncing** during the smoke: local block height 730,000 vs network height
988,273 (~74%), `Network Clients: []`. REST/MQTT plumbing, auth, tool
handlers and adapter connect/disconnect all verified live, but full Spixi
message delivery (peer chat/VoIP over the Ixian testnet) cannot be exercised
until the node completes sync and peers up. All functional Spixi-path
verification therefore rests on the mock harness (§2), which mirrors the
node's REST contract and MQTT envelope shapes.

## Environment notes

- `tests/conftest.py` prepends the Hermes core checkout to `sys.path` and
  appends the plugin root LAST so the plugin's `tools.py` can never shadow
  the Hermes `tools` package (guarded by an assertion); `QUIXI_*` env vars
  are stripped for hermetic config resolution; the `quixi` platform is
  registered like the plugin loader does. Core location is resolved
  portably (see Portability pass below) — no machine-specific hardcoding.
- mosquitto listeners confirmed on 127.0.0.1:1883 (real node broker) and
  :1885 (harness broker, anonymous, no persistence).
- Known cosmetic quirk (not fixed, production code untouched): the repo
  README's example env block contains a redacted `***` placeholder for
  `QUIXI_API_PASSWORD` — intentional secret hygiene, not a defect.

## Portability pass (repo going public — fixtures vendored)

Prepared the test/script surface for reproduction outside the original dev
machine. Scope: `tests/`, `scripts/`, this file only — no production code,
README, PR-BODY or diagram touched.

### What changed

1. **Fixtures vendored into the repo** (byte-identical copies, MD5-verified
   against the sources):
   - `tests/fixtures/tone_speech.wav` ← `ixian/runtime/harness/tone_speech.wav`
     (MD5 `30b63d36e27c3a8345b11ca135c8ec11`)
   - `tests/fixtures/tts_reply.mp3` ← `ixian/runtime/harness/tts_reply.mp3`
     (MD5 `3e5d6d3c05e9af5859fae1c073698032`)
   - `tests/mock_quixi.py` ← `ixian/runtime/harness/mock_quixi.py`
     (MD5 `51949a5d846ef0bce25936980450441d`)
   Provenance: locally authored integration-harness assets (synthetic tone +
   synthesized TTS reply), distributed under the repo's MIT license alongside
   it. The mock carries its own throwaway Basic-auth credential tuple
   (`hermes` / test-only password bound to 127.0.0.1) — not a real secret.
2. **All harness absolute paths replaced with `__file__`-relative paths**:
   `tests/test_adapter.py` (`FIXTURES` next to the test file),
   `tests/test_voice.py` (`TTS_MP3`), `scripts/verify_mock_e2e.py`
   (`TESTS_DIR`/`FIXTURES`/`MOCK_SRC`). Verification grep:
   `grep -rn '/home/hermes/workspace/ixian' tests scripts --include='*.py'`
   → **zero matches** (also zero `/home/hermes` references anywhere in
   `tests/`+`scripts/`; stale `__pycache__` cleared).
3. **Portable Hermes-core resolution** in `tests/conftest.py`,
   `scripts/verify_mock_e2e.py`, `scripts/smoke_real_node.py`:
   `$HERMES_AGENT_DIR` → `~/.hermes/hermes-agent` → `<repo>/../hermes-agent`
   → `/opt/hermes-agent`; candidate must contain `gateway/config.py`, else a
   clear error naming every tried location and the `HERMES_AGENT_DIR` fix.
   Docstrings updated (no more harness-path references).
4. Remaining external dependency is inherent and documented: the Hermes core
   checkout itself (gateway/tools packages) plus, for the voice tests and e2e,
   `opuslib` + system libopus and `ffmpeg`; the e2e needs a local mosquitto on
   :1885 (`allow_anonymous`, no persistence — see harness conf history above).

### Commands & results (re-run after vendoring)

```
$ cd /home/hermes/workspace/hermes-quixi && \
    <hermes-venv>/bin/python -m pytest -q
76 passed in 5.99s                                  (exit 0)

$ cd /home/hermes/workspace/hermes-quixi && \
    <hermes-venv>/bin/python scripts/verify_mock_e2e.py
E2E RESULT: 22/22 checks passed                     (exit 0)
```

Portability self-checks (same session):

```
# pytest from a foreign cwd still passes (paths are __file__/env-derived):
$ cd /tmp && <hermes-venv>/bin/python -m pytest -q \
    /home/hermes/workspace/hermes-quixi/tests -p no:cacheprovider
76 passed in 5.35s

# HERMES_AGENT_DIR override honored:
resolved: /home/hermes/.hermes/hermes-agent

# clean failure when no core exists anywhere (HOME faked, bad env dir):
Hermes core checkout not found. Tried:
  /nonexistent-dir
  /tmp/fakehome-quixi/.hermes/hermes-agent
  /home/hermes/workspace/hermes-agent
  /opt/hermes-agent
Set HERMES_AGENT_DIR to a Hermes Agent install directory ...
```

Historical note: earlier sections of this document were produced while the
fixtures/mock still lived at the external ixian runtime harness path; those
commands are kept verbatim for the record. All fixture data now ships inside
the repo (`tests/fixtures/`, `tests/mock_quixi.py`), so a fresh clone plus a
Hermes core checkout reproduces everything except the live-testnet smoke
(`scripts/smoke_real_node.py`), which by design requires a running QuIXI node.

## Final gate fixes (2026-12-22, pre-release)

- `plugin.yaml` `optional_env` now declares the two previously missing voice settings
  (`QUIXI_VOICE_MIN_SPEECH_MS`, `QUIXI_VOICE_MAX_UTTERANCE_S`) matching `config.py`.
- `adapter.py` (`paho`) and `quixi_client.py` (`httpx`) imports are guarded/lazy with clear
  runtime errors; `check_requirements()` still gates the platform when deps are absent.
- `docs/SPEC.md` precedence corrected (`QUIXI_*` env wins over `config.extra` via
  `extra_or_secret`), verified empirically against Hermes core.
- Final gates re-run:
  - `pytest -q` → **76 passed**
  - `scripts/verify_mock_e2e.py` → **22/22 checks passed**
  - `hermes plugins validate . --install-deps` → **Validation passed.**
  - `hermes plugins doctor .` → **OK: runtime discovery, manifest parsing, import, and
    registration passed — registrations: 7 tool(s), 0 hook(s)**
  - `py_compile` → clean.