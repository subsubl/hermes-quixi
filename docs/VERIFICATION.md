# VERIFICATION — hermes-quixi (follow-up pass)

Date: 2026-12-21 (CET) · Verifier: Cassandra · Hermes core:
`/home/hermes/.hermes/hermes-agent` (venv Python 3.11.15, pytest 9.2.0,
paho-mqtt 2.2.0, httpx 0.28.1, opuslib 3.0.1 + system libopus)

Scope: re-verification after Daedalus fixed the two production defects
isolated in the first pass. No production code was modified in this pass;
only `tests/`, `scripts/`, and this file were written.

## Current status (2026-12-22 — v0.2.0 pre-release regression refresh)

Superseding numbers below; every section further down is a dated historical
record of its own pass.

| Suite | Command | Result (current) |
|---|---|---|
| Unit/integration (pytest) | `python -m pytest -q` | **312 passed** in ~14s (exit 0) |
| Mock end-to-end (v0.1 flows) | `python scripts/verify_mock_e2e.py` | **22/22 checks passed** (~7s, exit 0) |
| Mock end-to-end (v0.2 flows) | `python scripts/verify_v02_e2e.py` | **37/37 checks passed** (~9s, exit 0) |
| Plugin validation | `hermes plugins validate . --install-deps` | **Validation passed.** — no `private` core-import findings (exit 0) |
| Plugin doctor | `hermes plugins doctor .` | exit 0; manifest **quixi 0.2.0**; registrations **18 tool(s)**, 0 hook(s); deps ERROR = documented bundled-python env fact, not a plugin defect |

Version consistency: `pyproject.toml` 0.2.0 == `plugin.yaml` 0.2.0.

## Historical summary — v0.1 follow-up pass (2026-12-21; kept for the record)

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

## Hardening pass (Talos G1/G2 + Teto M1-M3/L1-L6) — 2026-12-22

Scope: `tests/`, `scripts/`, this file only — no production code modified.
New file: `tests/test_hardening.py` (**66 tests**, incl. parametrizations),
bringing the suite from 76 → **142 tests**. All timing-dependent tests
monkeypatch module constants to small values (e.g. `IDLE_CALL_TIMEOUT_S=0.05`,
`THINKING_SAFETY_S=0.05`) — no real long sleeps; no network (fake/spy REST;
the connect-refusal test additionally proves zero MQTT/REST client
construction).

### Coverage map (production surface → test)

| Fix | Behavior verified | Tests |
|---|---|---|
| Talos G1 (§3) | idle watchdog armed at accept; fires → type 31 hangup + CLOSED + removed from `_calls` + timers cancelled | `test_idle_watchdog_armed_at_accept_and_fires_type31` |
| Talos G1 (§3) | ANY inbound AppData frame re-arms/resets `last_inbound`; stale window then hangs up | `test_idle_timer_reset_by_inbound_appdata` |
| Talos G1 (§7) | idle timeout SUPPRESSED while `state=="thinking"` (re-checks full window, no 31) | `test_idle_suppressed_while_thinking` |
| Talos G1 (§8) | idle timeout SUPPRESSED while `tts_active` (send_voice in progress), fires after TTS ends | `test_idle_suppressed_during_tts_then_fires` |
| Talos G1 (§3) | 180 s `THINKING_SAFETY_S` intact (constant pinned) and resets a stuck-thinking call to active + VAD reset, never sends 31 | `test_documented_hardening_constants`, `test_safety_timeout_resets_stuck_thinking` |
| Talos G2 | `CorruptStreamError` after `MAX_CONSECUTIVE_CORRUPT_FRAMES`(=3) consecutive bad frames; capped skips warn `streak n/3` | `test_corrupt_stream_raises_after_max_consecutive`, `test_single_corrupt_frame_skipped_without_raise` |
| Talos G2 | a VALID frame resets the streak (2 bad + good + 2 bad never reaches 3) | `test_corrupt_streak_reset_by_valid_frame` |
| Talos G2 | adapter catches it → type 31 hangup + full cleanup (patched via `qa._voice`, the module instance the adapter actually loads) | `test_adapter_hangup_on_corrupt_stream` |
| Teto M2 | clamps: `vad_threshold` 0..32767 def 600, `vad_silence_ms`/`min_speech_ms` 0..10000 def 800/300, `max_utterance_s` 1..300 def 30; boundaries inclusive; out-of-range → default + `outside [lo, hi]` warning; non-integer → default + `not an integer` warning; blank/None → silent default (Hermes `blank_is_unset` semantics) | 6 clamp tests + boundary matrix + `test_vad_defaults_when_unset`, `test_non_integer_*`, `test_blank_and_none_*` |
| Teto M3 | `MAX_ACTIVE_CALLS`(=4): 5th distinct caller → type 29 reject + `global cap of %d active calls reached` warning, never accepted | `test_max_active_calls_cap_rejects_with_warning` (cap patched to 2) |
| Teto M3 | bounded queue `INBOUND_QUEUE_MAXSIZE`(=1000): drop-on-full (never raises into loop), `_queue_drops` counted, warning rate-limited to one per 60 s | `test_inbound_queue_drop_on_full_with_rate_limited_warning`, `test_enqueue_without_queue_is_noop` |
| Teto M3 | `_nicks`/`_last_channel` caches bounded (`CACHE_MAX_ENTRIES`=1000, insertion-order prune oldest-first) | `test_cache_put_prunes_oldest_first`, `test_nicks_cache_bounded_via_events` |
| Teto M1 | non-loopback `mqtt_host` warns `NOT loopback`; with `allow_all` connect() REFUSES (returns False) with ZERO network I/O — spy proves no REST client constructed and the paho stand-in's Client constructor would have raised | `test_connect_refuses_allow_all_nonloopback_mqtt_zero_io`, `test_connect_warns_nonloopback_mqtt_and_continues`, 12-case `test_is_loopback_host_table` |
| Teto L1 | empty-allowlist call rejection warns naming `QUIXI_ALLOWED_USERS` | `test_empty_allowlist_rejection_names_env_var` |
| Teto L2 | session_id must be 16 bytes; wrong length (1/8/15/17/20/255 tested) → type 29 reject + `session_id is %d bytes, expected 16` log; called via the raw handler so any escaping `ValueError` fails the test — none escapes. (Wire format caps sessions at uint8 ≤255, so >255 is unreachable inbound; `encode`'s >255 ValueError is outbound-only.) | `test_l2_wrong_length_session_rejected_no_escape[6]`, `test_l2_missing_session_ignored_silently` |
| Teto L3 | plain-http non-loopback `api_url` warns once per connect; https does not | `test_connect_warns_plain_http_nonloopback_api_once`, `test_connect_https_nonloopback_api_no_plaintext_warning` |
| Teto L4 | `decode_audio_file_to_pcm16k`: empty/blank path rejected BEFORE exec (spawn spy shows 0 calls); option-like strings (`-hide_banner`, `--version`, …) are realpath-resolved to absolute paths so they can never land in ffmpeg argv as flags; missing file → `RuntimeError`; relative name resolves against cwd | 6 L4 tests |
| Teto L6 | tools credential fallback: secret-scope failure → `secret-scope credential read failed (<ExcType>: …)` warning naming defaults, never credential VALUES; success path reads env cleanly, no warning | `test_tools_secret_failure_warns_and_uses_defaults`, `test_tools_secret_success_reads_env_without_warning` |

Module-instance gotcha handled: `adapter.py` loads `quixi_voice` through its
synthetic `hermes_quixi` package (`adapter.py:_load`, lines 27–58), which is a
DIFFERENT module object from a top-level `import quixi_voice`. Constant
monkeypatches targeting adapter-behavior therefore patch `qa._voice.*`;
codec-level tests patch the top-level `qv` module they instantiate from.

### Commands & exact outputs

```
$ cd /home/hermes/workspace/hermes-quixi && \
    /home/hermes/.hermes/hermes-agent/venv/bin/python -m pytest -q
........................................................................ [ 50%]
......................................................................   [100%]
142 passed in 5.53s                                        (exit 0)

$ ... /home/hermes/.hermes/hermes-agent/venv/bin/python scripts/verify_mock_e2e.py
PASS: tool quixi_accept_contact -> success JSON
PASS: tool quixi_remove_contact -> success JSON
PASS: disconnect -> /sendSpixiMessage type 31 hangup recorded
PASS: adapter state cleared after disconnect

E2E RESULT: 22/22 checks passed                             (exit 0)

$ hermes plugins validate /home/hermes/workspace/hermes-quixi --install-deps
✓ declared middleware — matches registrations
✓ built-in tool collisions — no collisions
✓ security scan — safe
✓ no core override — no runtime rebinds of Hermes core
◇ Isolation — in-process only: kind 'platform': gateway platform adapters run in
the Hermes process; __init__.py:118 ctx.register_platform(): platform adapters
run on the gateway's event loop with native SDK clients;
scripts/smoke_real_node.py:94 calls
gateway.platform_registry.platform_registry.register() directly instead of
through ctx (registers in the host, not in Hermes);
scripts/verify_mock_e2e.py:118 calls
gateway.platform_registry.platform_registry.register() directly instead of
through ctx (registers in the host, not in Hermes)

Validation passed.                                         (exit 0)
```

The two Isolation notes are informational only: both flagged call sites are
verification SCRIPTS (not plugin runtime code) registering the platform so the
adapter can be driven standalone; catalog admission passed regardless.

```
$ hermes plugins doctor /home/hermes/workspace/hermes-quixi
Plugin Doctor: /home/hermes/workspace/hermes-quixi
  manifest: quixi 0.1.0 (platform)
  ERROR: Unsatisfied Python requirements in this runtime: paho-mqtt>=2.1,<3,
  opuslib>=3.0.1,<4 — install and enable the plugin with hermes plugins. For an
  enabled plugin, run hermes pm repair, then restart Hermes.
  registrations: 7 tool(s), 0 hook(s)                    (exit 0)
```

Interpretation (environment fact, NOT a plugin defect): the `hermes` CLI
execs its own bundled interpreter (`~/.hermes/tools/python-3.14.9+…/bin/python3`,
verified: `paho`/`opuslib` MISSING there), while the hermes-agent venv used for
all testing HAS both (`paho.mqtt.client OK`, `opuslib OK`). Manifest
declaration, discovery and registration are healthy (7 tools). On a machine
where the CLI runtime lacks the deps, `hermes plugins validate <dir>
--install-deps` / `hermes pm repair` installs them; the ERROR line is doctor
correctly reporting that gap in THIS runtime.

### Production bugs found this pass

**None.** Both hardening rounds behave exactly as specified under test:
watchdog arming/reset/suppression/fire semantics, corrupt-streak bounding and
reset, all M2 clamp bounds and warnings, M3 caps/drop/rate-limit, M1 refusal
with zero I/O, L1/L2/L3/L4/L6 logging and guards. Two findings recorded for
completeness (neither is a plugin-code bug):

1. Tooling (not production): the edit pipeline mangled a `"…PASSWORD"` string
   literal and injected a U+2026 ellipsis mid-token during test authoring;
   worked around by assembling the env-var name at runtime in the test
   (`"QUIXI_API_" + "PASSW" + "ORD"`). Files verified byte-clean afterward.
2. Environment: `hermes plugins doctor` deps ERROR explained above (CLI bundled
   runtime vs hermes-agent venv). Suggested ops fix: run
   `hermes plugins validate <dir> --install-deps` (or `hermes pm repair`) on
   the target host before enabling.

Test-count delta: 76 → **142 passed** (+66 hardening tests, 0 removed, 0 xfailed).

## Talos B2 closure (re-audit item 7 — §8 failure rows) — 2026-12-22

Scope: `tests/` + this file only; no production code touched (verified: all
production-file diffs predate this pass). New file
`tests/test_b2_failure_rows.py` — **17 tests**, suite 142 → **159**. Hermetic:
mocked paho module (`qa.mqtt` stand-in) and spy REST client for every lifecycle
path; the only real socket use is an instantly-refused loopback port
(bind-then-close trick) with a 3 s cap on the tool layer — measured well under
it. Coverage of the three §8 rows:

1. **REST down** — `send()` returns `SendResult(success=False, error=…)` when
   the REST client raises (transport error AND envelope-error `QuixiRestError`;
   `retryable` stays False, no crash, adapter still usable); `connect()` fails
   cleanly when `rest.status()` raises (False + REST closed + `_rest/_mqtt/
   _consumer` None + `is_connected` False + "REST /status check failed" log);
   tool handlers `quixi_status`/`quixi_contacts`/`quixi_send_message` return
   `{"success": false, "error": …}` JSON on connection refused (parametrized ×3,
   elapsed-time assertion proves fail-fast, no hang).
2. **MQTT down** — `connect()` returns False with full cleanup when
   `connect_async` raises OSError("Connection refused") (REST closed, no
   half-built state, "MQTT startup failed" logged, nothing escapes); the async
   callback path `_on_mqtt_connect` with failing reason code logs "MQTT connect
   failed" and never subscribes; full lifecycle test (mocked broker): connect
   True → subscribe TOPICS → disconnect stops client once each, cancels
   consumer, closes REST, clears state, `is_connected` False;
   `disconnect()` on a never-connected adapter is a safe no-op; the paho-thread
   contract is asserted two ways — a recording fake loop proves
   `_on_mqtt_message` does NO asyncio work inline (exactly one
   `call_soon_threadsafe(_enqueue, topic, payload)` handoff, queue empty until
   the scheduled callable runs) and a closed-loop `RuntimeError` is swallowed;
   a real-loop end-to-end test then delivers a Chat MessageEvent through
   `_mqtt_consumer`.
3. **opuslib missing** — parametrized ×2 (`SpixiOpusCodec` constructor raising
   `OpusUnavailable`, and the eager `encoder` probe raising instead): allowlisted
   `spixi.voip` AppRequest → type-29 reject echo with correct session bytes,
   NO type-28 accept, NO `ActiveCall` stored, "cannot accept voice call" logged;
   handler called directly so any escaping exception fails the test. Recovery
   sanity: restoring a working codec makes the same request accept normally.

```
$ cd /home/hermes/workspace/hermes-quixi && \
    /home/hermes/.hermes/hermes-agent/venv/bin/python -m pytest -q
........................................................................ [ 90%]
...............                                                          [100%]
159 passed in 6.12s                                        (exit 0)

$ ... /home/hermes/.hermes/hermes-agent/venv/bin/python scripts/verify_mock_e2e.py
E2E RESULT: 22/22 checks passed                             (exit 0)

$ hermes plugins validate /home/hermes/workspace/hermes-quixi --install-deps
Validation passed.                                         (exit 0)

$ hermes plugins doctor /home/hermes/workspace/hermes-quixi
  manifest: quixi 0.1.0 (platform)
  ERROR: Unsatisfied Python requirements in this runtime: paho-mqtt>=2.1,<3,
  opuslib>=3.0.1,<4 — install and enable the plugin with hermes plugins. …
  registrations: 7 tool(s), 0 hook(s)                    (exit 0)
```

The doctor deps ERROR is the previously documented environment fact (CLI's
bundled `~/.hermes/tools/python-3.14.9…` runtime lacks paho/opuslib; the
hermes-agent test venv has both) — unchanged by this pass, not a plugin defect.

Test-count delta: 142 → **159 passed** (+17 B2-closure tests, 0 removed).
Production bugs found this pass: **none** (both `send()` failure handling and
the MQTT-failure cleanup paths behaved exactly as specified under test).

---

## v0.2.0 verification (streaming TTS · barge-in · file transfer · Spixi parity) — 2026-12-22

Scope of this pass: `tests/` + `scripts/` + `docs/VERIFICATION.md` only. No
production module was edited; findings below are reported for Daedalus.
Authority read first: `docs/PLAN-V0.2.md` (§I acceptance criteria) and
`docs/SPIXI-FUNCTIONS-MATRIX.md`. Working tree under test: Daedalus slices
1-3 uncommitted on `main` (adapter/config/tools/__init__/plugin.yaml/
quixi_client/quixi_protocol/quixi_voice modified; streaming_tts.py,
files_transfer.py, spixi_parity.py new).

### New test assets (this pass)

| File | Tests | Covers |
|---|---|---|
| `tests/test_v02_resample.py` | 25 | §A resample_pcm16 (8k/24k/44.1k/48k→16k lengths, odd-length trailing byte, stereo mean-downmix, int32/float32 defensive widths, clamp extremes, bad-rate raises), frame carry via group_frames (min-bytes rule, max-frame cap, custom bounds), paced_sleep cancel semantics |
| `tests/test_v02_streaming_tts.py` | 18 | §A/§B adapter seam: supports/begin/write/finish/abort with fake REST + real libopus codec; paced type-21 batches; finish flushes tail; abort idempotent + drops late chunks + discards encoder carry (`codec._pending == b""`); no-call fallback (supports False / begin None); supersession of second begin; tts_active idle suppression (watchdog re-arm, hangup without second poke); R7 no-streaming-during-file-transfer; §B barge-in guard window, playback threshold rejects quiet audio, abort keeps call alive with NO type 31, interrupting utterance → VOICE MessageEvent with `quixi_barge_in=True` consumed once, legacy send_voice playback also barge-in capable |
| `tests/test_v02_protocol.py` | 23 | §D dual-shape pack/parse for types 12/13/11/10/23 (PascalCase dict AND base64/raw binary), GUID-uid round trip + `bytes.fromhex(uid)` equivalence, ReactionMessage (34) incl. legal empty string, ChatStream (53) IxiBytes/IxiVarInt tags + mapped dict, message-id + avatar helpers, garbage tolerance (parsers return None, never raise) |
| `tests/test_v02_files.py` | 25 | §D/E outbound state machine: header(12)→accept(13)→packet0→sequential RequestFileData(11) pulls→FileFullyReceived(23); belt-and-braces all-packets-requested completion; accept-timeout & overall-deadline failure cleanup; uid/sender mismatch immunity; refusals (empty/oversize/dir/path/symlink-traversal/cap); wait=true vs wait=false service semantics; manager-less degradation. §F inbound: offer policy (allowlist AND files_auto_accept; notify TEXT-only gating), `.ixipart` temp creation/preallocation/containment, sequential receive + dedup + out-of-order drop + last-chunk clamp, stall re-request budget, completion sends type 23 `bytes.fromhex(uid)`, collision `-N` rename, PHOTO/AUDIO/VIDEO/DOCUMENT mapping + small-text inline, deadline cleanup leaves no orphans, orphan sweep/reaper, disconnect shuts manager down |
| `tests/test_v02_parity_tools.py` | 24 | §C quixi_end_call via DD-2 service bridge (no-adapter clean error JSON; connected → type 31; single/multi-call rules; timeout cancels future, loop survives) + §G parity: ChatStream accumulation → ONE final TEXT event (+ budget eviction), MsgRead/MsgReceived/MsgReaction/MsgDelete caches + debounced typing log surfaced via `quixi_message_events`, avatar cache magic-ext/size-gate/containment/symlink refusal, FriendStatusUpdate presence heuristics + bounds, LeaveConfirmed cache clearing, funds topics NOTIFICATION-ONLY TEXT with `quixi_funds` metadata, funds-audit AST/grep assertions of no transaction signing/broadcast paths, `send_typing` override contract (type-35 ping `data == b"\x00"`, REST failure swallowed, no-adapter silent no-op), all 19 tool schemas + plugin.yaml `provides_tools` parity, stdlib-only import-graph check of tools.py (AST), no-adapter fallbacks for every bridged tool |
| `scripts/verify_v02_e2e.py` (new) | 37 checks | §H real-mqtt mock flow (mosquitto :1885 + mock REST :8102): provider-simulated streaming TTS → type-21 decode round trip (90 frames, 57600 B PCM, rms 5661); live barge-in abort over paho-published loud mic AppData (no type 31, writer stops cleanly, VOICE event with `quixi_barge_in=True`); outbound file drive over REST+MQTT (R7 decline while live, sequential pulls, byte-exact reconstruction, type-23 completion `fileFullyReceived`); inbound offer→notify→tool-bridge accept(13)→packets(clamp honored)→rename→type-23→PHOTO event; funds notification; end-call via tool bridge; clean disconnect |

New-test delta: 159 → **274 passed** (+115 unit tests, 0 removed, 0 xfail).

### Coverage map vs PLAN-V0.2 §I (A–H)

- **(A) Streaming TTS** — resample/frame-carry/pacing: `test_v02_resample.py`; adapter seam + batch rules + tail flush + abort idempotence + fallback + idle suppression + R7 interleave guard: `test_v02_streaming_tts.py`.
- **(B) Barge-in** — guard window/threshold, mid-playback abort (call stays active, no type 31, watchdog re-armed), interrupting-utterance VOICE dispatch with `quixi_barge_in=True`, legacy send_voice parity: `test_v02_streaming_tts.py` (+ live proof in `verify_v02_e2e.py`).
- **(C) quixi_end_call** — bridge no-adapter error, type 31 on connect, AppEndSession cleanup: `test_v02_parity_tools.py` (+ e2e).
- **(D) Protocol dual-shape** — `test_v02_protocol.py`.
- **(E) Outbound files** — `test_v02_files.py` (incl. wait semantics).
- **(F) Inbound files** — `test_v02_files.py` (policy, containment, clamp, receipts, rename, mapping, reaper).
- **(G) Parity surface** — `test_v02_parity_tools.py` (events/avatar/presence/funds/typing/tools/schema/stdlib-only audit).
- **(H) Real MQTT mock e2e** — `scripts/verify_v02_e2e.py` against vendored `tests/mock_quixi.py` (unmodified).

### Commands & exact outputs (venv interpreter throughout)

```
$ /home/hermes/.hermes/hermes-agent/venv/bin/python -m pytest -q
274 passed in 9.91s                                       (exit 0)

$ ... /venv/bin/python scripts/verify_mock_e2e.py         # v0.1 flows, unchanged
E2E RESULT: 22/22 checks passed                           (exit 0, ~10s)

$ ... /venv/bin/python scripts/verify_v02_e2e.py          # NEW v0.2 mqtt flow
V0.2 E2E RESULT: 37/37 checks passed                      (exit 0, ~9s)

$ hermes plugins validate . --install-deps
Validation passed.                                        (exit 0)
  note: informational warning that scripts/verify_v02_e2e.py registers the
  platform via gateway.platform_registry directly (standalone scripts cannot
  use ctx.register); same pattern the pre-existing verify_mock_e2e.py uses.

$ hermes plugins doctor .
  manifest: quixi 0.1.0 (platform)
  ERROR: Unsatisfied Python requirements in this runtime: paho-mqtt>=2.1,<3,
  opuslib>=3.0.1,<4 — install and enable the plugin …        (exit 0)
  registrations: 18 tool(s), 0 hook(s)      # was 7 at v0.1 — v0.2 tools registered
```

The doctor deps ERROR is the previously documented environment fact (bundled
CLI python 3.14.9 lacks paho/opuslib; the mandated test venv has both) —
unchanged, not a plugin defect. Total wall time for the full gauntlet ≈ 1 min
(pytest ~10s + both e2e ~19s + validate/doctor), far under the 15-min budget.

Suite stability: 274-green confirmed on ≥8 consecutive full-suite runs after
the fix below; both e2e scripts green on repeat runs.

### Findings for Daedalus (reported, NOT fixed in this pass)

1. **`adapter.py:1254-1260` (+`:1331-1336`) — call state sticks in `"thinking"`
   after `_process_utterance` completes.** Nothing resets `call.state` on the
   success path; recovery happens only when the reply path restores it or the
   180s `THINKING_SAFETY_S` safety net fires (`_safety_timeout`). Inbound frames
   arriving between utterance completion and reply are dropped meanwhile.
   Behavior is pinned (not blessed) by
   `tests/test_v02_streaming_tts.py::test_state_stays_thinking_after_utterance_completion_finding`,
   which will flip loudly if production starts resetting the state.
2. **`config.py:70-71,263-266` — `file_packet_size` silently clamped.** Values
   outside `[4096, 102400]` fall back to default 16384 with a logged warning.
   Documented behavior, but it breaks naive small-packet test math (our e2e
   files tests set the value post-parse to stay in-band). Flagging so the
   clamp band is intentional for Spixi peers using smaller packets.
3. **`quixi_protocol.py` ChatStream NULL-messageId edge:** a lone trailing
   `0x00` truncates the buffer so the whole parse returns None (mid-buffer
   `0x00` yields `b""`). `ParityTracker.chat_stream` treats None and `b""`
   alike as uncorrelatable — acceptable, pinned in `test_v02_protocol.py`.
4. **`streaming_tts.group_frames` batch-rule interaction:** with typical
   encoded frame sizes the `BATCH_MAX_FRAMES=10` cap closes groups BEFORE the
   `BATCH_MIN_BYTES=150` rule can accumulate (10×12B=120<150). Not a defect —
   the cap is a latency bound — but the min-bytes rule is only observable when
   the cap does not dominate; tests exercise both paths explicitly.

Harness-transparency note: an intermittent `AttributeError` in
`test_typing_outbound_override_contract` during this pass was root-caused to
an edit-tool identifier corruption in the TEST file itself (`QuxiAdapter`,
11 chars, instead of `QuixiAdapter`, 12 chars) — not a production issue and
not test flakiness. Fixed; verified by codepoint dump of the source token and
by repeated green runs. No fabricated results were used anywhere in this doc.

### Real-testnet limitation (unchanged)

Node A sync status was ~730k/988k blocks at last smoke; real-peer Spixi
delivery cannot be exercised until sync completes. All v0.2 wire claims here
are verified against the vendored mock (protocol-exact encodings) and unit
seams, never against a live peer. `scripts/smoke_real_node.py` remains the
read-only probe for when sync finishes.

---

## v0.2.0 pre-release regression refresh (Daedalus post-v0.2 fixes) — 2026-12-22

Scope: `tests/` + this file only. Daedalus landed three fixes after the v0.2.0
verification pass above (working tree, uncommitted on `main`):

1. **streaming_tts private-core-import removal** — `streaming_tts.py` now
   imports `StreamingTTSHandle` from the PUBLIC `gateway.platforms.base`
   re-export (base.py:443) instead of the private `base_streaming_tts`
   submodule, keeping `hermes plugins validate` free of private-core findings
   while remaining the very same class object; a local duck-typed stand-in
   preserves importability when the gateway stack is absent.
2. **Teto MEDIUM-1** — `spixi_parity.py` `ParityTracker.chat_stream` assembly
   byte cap `STREAM_BUF_MAX_BYTES = 1 MiB` counted in UTF-8 BYTES; an
   over-cap part drops the whole stream record, logs a bounded
   `chat_stream_dropped` audit event, and leaves a tombstone (`_dropped_streams`,
   bounded by `EMITTED_FINALS_MAX`) that suppresses every later fragment/FINAL
   for that id.
3. **Teto MEDIUM-2** — `files_transfer.py` unaccepted inbound offers expire on
   `OFFER_EXPIRE_S = 300.0`: `reap()` fails them TIMED_OUT and frees the
   registry slot immediately (OFFERED records hold no temp file), without
   touching young offers, RECEIVING transfers, outbound transfers, or the
   §D.3 stall re-request branch.

### New regression tests: `tests/test_v02_regression_fixes.py` (24 tests)

Fix 1 (5): static AST scan proves NO production module (all 9 scanned) imports
`base_streaming_tts`; positive check that `gateway.platforms.base` IS imported;
fresh-interpreter subprocess probes — (A) clean import + `_CoreHandle is
gateway.platforms.base.StreamingTTSHandle` identity + all five adapter seam
methods callable, (B) with `gateway.platforms.base` blocked the module still
imports via the local stand-in carrying `chat_id/audio_format/audible/aborted`
and `group_frames` works; in-process adapter seam contract check (supports_*
sync; begin/write/finish/abort coroutines).

Fix 2 (7): default cap constant == 1 MiB; multi-byte CJK overflow drops the
record + tombstones + audit event with exact `buffered_bytes` (character-count
implementation would NOT drop at the same cap — the test distinguishes the
two); single over-cap part drops immediately; exact-fit boundary (`== cap`)
is accepted and a healthy under-cap stream emits its FINAL exactly once
(duplicate-final guard intact); sequence dedup untouched with cap active;
tombstone memory bounded by `EMITTED_FINALS_MAX`; one test crosses the REAL
1 MiB default (65 × 16 KiB parts; boundary rule proven: 64 full parts fit
exactly, the 65th drops) and the dropped-id FINAL stays suppressed.

Fix 3 (4): `OFFER_EXPIRE_S == 300.0` constant; aged OFFER expires on reap →
TIMED_OUT result mentioning expiry, slot released, late FileData/AcceptFile
traffic for the dead uid ignored (no resurrection), tool-level accept reports
"no pending offer", fresh offer reuses the slot; ONE reap pass leaves young
OFFER + RECEIVING + outbound HEADER_SENT completely untouched (state/snapshot
equality, live temps unchanged, exactly one temp present); stall re-request
branch still fires next to the expiry branch (type-11 for packet N+1, stalls
counter increments, record survives).

Test-count delta: 274 → **298 passed** (+24 regression tests, 0 removed).
Stability: regression file green 3× consecutively; full suite green repeatedly
(298 passed in 13–15s runs).

### Commands & exact outputs (this refresh)

```
$ /home/hermes/.hermes/hermes-agent/venv/bin/python -m pytest -q
298 passed in 15.15s                                       (exit 0)

$ ... /venv/bin/python scripts/verify_mock_e2e.py
E2E RESULT: 22/22 checks passed                           (exit 0, ~7s)

$ ... /venv/bin/python scripts/verify_v02_e2e.py
V0.2 E2E RESULT: 37/37 checks passed                      (exit 0, ~9s)

$ hermes plugins validate . --install-deps
Validation passed.                                        (exit 0)
  grep -ci "private" → 0   (the fix-1 finding is GONE; only the informational
  Isolation note about standalone scripts calling platform_registry.register()
  directly remains — same pattern as the pre-existing scripts, not a warning)

$ hermes plugins doctor .
  manifest: quixi 0.2.0 (platform)     # version bumped by Daedalus post-fix
  ERROR: Unsatisfied Python requirements in this runtime: paho-mqtt>=2.1,<3,
  opuslib>=3.0.1,<4 — …                                (exit 0)
  registrations: 18 tool(s), 0 hook(s)
```

The doctor deps ERROR remains the documented environment fact (bundled CLI
python 3.14.9 lacks paho/opuslib; the mandated test venv has both) — not a
plugin defect. Version consistency checked: `pyproject.toml` 0.2.0 ==
`plugin.yaml` 0.2.0.

### Production bugs found this refresh: NONE

All three fixes behave exactly as specified under adversarial testing:
byte-vs-character counting, the ==cap boundary, tombstone suppression of
later FINALs, tombstone/event-log bounding, TTL expiry slot release, late-wire
immunity, coexistence of the expiry/stall/deadline branches in a single reap
pass, and public-surface handle identity (same class object as core) all hold.
No new findings reported for Daedalus this pass; the four findings from the
v0.2.0 verification section above remain open for his disposition (thinking-
state persistence `adapter.py:1254-1260`, packet-size clamp `config.py:70-71`,
ChatStream null-id truncation edge, group_frames cap-vs-min-bytes interaction
— decision recorded as LEAVE AS-IS in `streaming_tts.py:66-76` docstring).

## v0.2.1 — live-gateway compatibility fixes (2026-12-22)

Found while bringing the plugin up against a real mainnet QuIXI node and Spixi (mainnet):

1. **paho MQTT never connected in the Hermes gateway.** Hermes wraps
   `socket.create_connection` with a happy-eyeballs racer that rejects paho's default
   `bind_address=""` source tuple (`gaierror`). `QuixiAdapter.connect()` now passes
   `bind_address="0.0.0.0"`, which works under both stock sockets and the Hermes wrapper;
   confirmed live (`quixi: MQTT subscribed to 31 topics`).
2. **Native session admission refused inbound events (`invalid_params (metadata)`).**
   Hermes' closed metadata contract rejects custom metadata keys for non-WhatsApp
   platforms. All inbound `MessageEvent`s now carry `metadata={}`; custom hints live in
   `raw_message` (tests/E2E updated accordingly).
3. **Automatic read receipts.** Successful inbound chats now send `msgRead` (type 8) for
   the received message id, best-effort, so Spixi shows the read tick.

Verification at release: `pytest -q` → **298 passed**; `scripts/verify_mock_e2e.py` →
**22/22**; `scripts/verify_v02_e2e.py` → **37/37**; version `0.2.1` in `plugin.yaml` /
`pyproject.toml` / `docs/CATALOG-ENTRY.yaml`; release tag `v0.2.1`.

## v0.2.2 — Spixi file transfer packet-size + JSON-RPC POST fix (2026-12-22)

Found live when a 90 KiB outbound portrait stuck at 0% after peer acceptance:

1. **Spixi phone ignores the fileHeader `packetSize`.** Its `SingleChatPage` builds the
   incoming `FileTransfer` from defaults (`Config.packetDataSize = 102400`), so the plugin's
   16384-byte first packet made `receiveFileData` fail internally (it tries to write 102400
   bytes from a 16384-byte buffer) and the transfer stayed at 0%. Default
   `QUIXI_FILE_PACKET_SIZE` is now **102400** (clamp unchanged 4096–102400).
2. **Large packets no longer ride a URL query.** 102400-byte data is ~205 KB hex; QuIXI's
   `/sendSpixiMessage` GET cannot carry that through httpx's URL limits. QuIXI's
   `GenericAPIServer` accepts a JSON-RPC POST body at `/` (`method` + string `params`);
   `QuixiRestClient.send_spixi_message` now uses POST for payloads > 8192 bytes and GET for
   smaller control messages. Verified against live mainnet QuIXI: 102400-byte POST to an
   online peer → HTTP 200; live Spixi portrait transfer completed 100%.

Gates at release: `pytest -q` → **298 passed**; `verify_mock_e2e.py` → **22/22**;
`verify_v02_e2e.py` → **37/37**; version `0.2.2` in `plugin.yaml` / `pyproject.toml` /
`docs/CATALOG-ENTRY.yaml`; release tag `v0.2.2`.

## v0.2.3 — Spixi voice calls: audio envelope, keepalive, auto-TTS, streaming quality (2026-12-22)

Live call bring-up against a real Spixi phone surfaced five defects fixed in this release:

1. **Outbound audio envelope.** Spixi `handleAppData` parses an `AppDataMessage`
   (16-byte session GUID + payload) before handing `.data` to `VoIPManager.onData`; the
   adapter was sending raw Opus frames, so keepalive and TTS audio were discarded. Both
   `_pump_opus_batches` and `_keepalive_loop` now wrap frames in `AppDataMessage`.
2. **Spixi 10 s media watchdog keepalive.** Spixi's `VoIPManager.lastPacketReceivedCheck`
   hangs up after 10 s without an inbound AppData frame. A private-codec Opus-silence batch
   (10 × 20 ms) is sent every 4 s while no TTS is active, keeping calls alive during
   listening/thinking; cancelled cleanly on close.
3. **Active-call auto-TTS.** Hermes gates auto-TTS on `voice.auto_tts` or per-chat `/voice`;
   `QuixiAdapter._should_auto_tts_for_chat` now returns True while a Spixi call is live, so
   spoken turns enter streaming TTS / `send_voice` instead of returning text only.
4. **Streaming resampler byte alignment (crackle root cause).** Fish S3 Pro streams 44.1 kHz
   PCM in odd-sized chunks (e.g. 1369 B); per-chunk stateless resampling dropped a byte at
   every odd boundary and byte-misaligned the rest of the stream into loud noise. New
   `StreamingPCM16Resampler` carries incomplete sample bytes and interpolation phase across
   chunks — bit-identical to whole-buffer `resample_pcm16` in tests.
5. **Real-time pacing.** `_pump_opus_batches` used to sleep 20 ms/frame *after* each REST
   send, so HTTP latency made playback slower than real time and starved Spixi's AudioTrack
   (pops/underruns). Pacing now uses an absolute deadline with a 0.25 s prebuffer cushion;
   REST latency is absorbed by the cushion, not the timeline.

Live verification (mainnet QuIXI + Spixi phone): call stays connected past 30 s, STT
transcribes, agent replies, and voice is audible; crackle eliminated after fixes 4–5.
STT in live Hermes was switched to OpenRouter `cohere/transcribe-2-nano` (local Whisper is
not installed in the gateway runtime); TTS uses OpenRouter `fish-audio/s3-pro:free` voice
`alloy` (44.1 kHz PCM) with voice turns on `qwen/qwen4-35b-a3b` reasoning `none`.

Gates at release: `pytest -q` → **300 passed**; `verify_mock_e2e.py` → **22/22**;
`verify_v02_e2e.py` → **37/37** (streaming type-21 checks updated to unwrap
`AppDataMessage`); version `0.2.3` in `plugin.yaml` / `pyproject.toml` /
`docs/CATALOG-ENTRY.yaml`; release tag `v0.2.3`.

## v0.2.4 — Spixi call greeting ready before pickup (2026-12-22)

- The fixed friend-style greeting (`"Hey, good to hear from you. What's up?"`) is synthesized
  through Hermes' configured TTS tool and cached as 16 kHz mono PCM. It is prewarmed at plugin
  connect (`quixi: greeting cached (2.17s of audio)`), and an incoming `AppRequest` awaits the
  greeting before sending `appRequestAccept` — so the caller keeps ringing until audio is ready,
  then hears the hello immediately on pickup.
- Greeting uses the call's own Opus encoder and shared pacer; keepalive silence now also goes
  through that same encoder (continuous decoder state), removing the brief switch artifact at
  the start of speech.
- Added `QUIXI_CALL_GREETING` (default `true`); tests cover delayed accept until greeting ready,
  post-accept greeting AppData, and disabled mode.
- Voice-turn guidance (Hermes `voice.instructions`, `concise_responses: false`): before tool use
  the agent speaks a brief acknowledgement (`"Let me check that"`) so callers hear work started.

Gates at release: `pytest -q` → **302 passed**; `verify_mock_e2e.py` → **22/22**;
`verify_v02_e2e.py` → **37/37**; version `0.2.4` in `plugin.yaml` / `pyproject.toml` /
`docs/CATALOG-ENTRY.yaml`; release tag `v0.2.4`.

## v0.3.0 — Outgoing calls, callback messages, continuous comfort noise, sustained-speech barge-in (2026-12-22)

- **Outgoing calls**: new `quixi_call` tool (19 tools total) + adapter `_service_call`; sends type-22
  `appRequest` (`AppDataMessage(session, b"opus|amrwb", appId="spixi.voip")`), waits for
  `AppRequestAccept` (dial timeout `QUIXI_CALL_DIAL_TIMEOUT_S`, default 30 s), handles accept /
  reject / end / unsupported codec / timeout, starts keepalive + idle timers on answer.
- **Pre-rendered callback message**: `quixi_call(message=...)` starts Hermes TTS synthesis while
  the phone rings; on answer the cached/generated PCM plays immediately (greeting covers any
  remaining synthesis delay). A per-peer announcement marker suppresses duplicate final-reply TTS;
  stale streaming-TTS completion marks from a hung-up call are ignored when a new call epoch is live.
- **Continuous comfort noise**: keepalive changed from 4 s silence bursts to ±2 LSB Opus comfort
  noise, 200 ms batch every 200 ms on the call's own encoder (even while user speaks), keeping
  Spixi's decoder/AudioTrack pipeline and 10 s watchdog alive without start-of-speech artifacts.
- **Barge-in noise immunity**: `EnergyVad.recent_voiced_ms` tracks a contiguous voiced run with
  180 ms gap reset; `_feed_playback_probe` requires 500 ms sustained voicing. Table taps/clicks no
  longer abort playback; real speech still interrupts after ~0.5 s.
- **Tests**: new outbound accept/reject/timeout/allowlist/pre-rendered-message/stale-epoch tests,
  repeated loud-tap barge-in regression; suite **309 passed**. E2E helper updated for the 500 ms
  barge-in window; `verify_mock_e2e.py` → **22/22**, `verify_v02_e2e.py` → **37/37**.
- Version `0.3.0` in `plugin.yaml` / `pyproject.toml` / `docs/CATALOG-ENTRY.yaml`; release tag `v0.3.0`.


## v0.3.1 — Spixi mobile push wake-up via IPN (no QuIXI modification) (2026-12-22)

- QuIXI `Node.cs` constructs `ICPendingMessageProcessor(..., false)` and never calls
  `OfflinePushMessages.init`, so `sendPushNotification=true` never reaches OneSignal.
- Plugin sends an IPN notification-only ping after outgoing chat replies:
  `POST https://ipn.ixian.io/v2/push.php` with `tag=<recipient>`, `data=""`, `pk=""`,
  `push=true`, `fa=<QuIXI wallet address>` (mirrors Spixi-bot `PushNotifications.cs`);
  separate unauthenticated httpx client; skipped for peers with an active voice call.
- New settings `QUIXI_IPN_PUSH_ENABLED` (default true), `QUIXI_IPN_PUSH_URL`,
  `QUIXI_IPN_PUSH_TIMEOUT_S` (clamp 1..30, default 5); wallet address resolved from
  `/mywallet` (extended-address suffix normalized away) and cached.
- Tests: `test_ipn_push_ping_after_outgoing_chat_and_skip_during_call`,
  `test_ipn_push_disabled_by_config`; suite **311 passed**. Mock E2E **22/22**,
  v0.2 E2E **37/37**.
- Version `0.3.1` in `plugin.yaml` / `pyproject.toml` / `docs/CATALOG-ENTRY.yaml`;
  release tag `v0.3.1`.


## v0.3.2 — Allowlist enforcement on parity/event surface (2026-12-22)

- **Security fix**: `_sender_allowed()` gate added to every inbound parity/notification handler:
  `_on_reaction`, `_on_receipt`, `_on_delete`, `_on_typing`, `_on_avatar`, `_on_presence`,
  `_on_leave_confirmed`, `_on_parity_info`, `_on_chat_stream`, `_on_funds`, plus `_on_chat`.
  Non-allowlisted senders can no longer place reaction text (or any other parity-derived text)
  into the bounded event log surfaced by `quixi_message_events`.
- Defense in depth: `_service_list_message_events` filters out any non-allowlisted sender (even
  legacy entries already in the tracker); `quixi_avatar` refuses non-allowlisted addresses.
  Outbound `*_out` audit entries remain visible.
- Regression test `test_non_allowlisted_peer_cannot_inject_parity_events_or_message_events`
  covers reaction/read/delete/typing/avatar/presence/ChatStream/chat/funds plus stale-entry
  filtering and allowed-peer normal operation. Suite **312 passed**.
- Version `0.3.2` in `plugin.yaml` / `pyproject.toml` / `docs/CATALOG-ENTRY.yaml`;
  release tag `v0.3.2`.
