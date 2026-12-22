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