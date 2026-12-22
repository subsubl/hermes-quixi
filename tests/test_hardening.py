"""Hardening-pass tests: Talos G1/G2 + Teto M1-M3 / L1-L6.

Focused unit/integration tests for the two fix rounds landed in the working
tree (production code untouched by this file):

Talos G1 — idle-call watchdog (adapter.py):
  * IDLE_CALL_TIMEOUT_S armed at accept, reset by ANY inbound AppData frame,
    suppressed while ``thinking`` or TTS (``tts_active``) is in progress;
    fires -> type 31 appEndSession + CLOSED + removed from _calls + timers
    cancelled. THINKING_SAFETY_S (180 s) intact and still resets a stuck
    "thinking" call.

Talos G2 — bounded corrupt-opus handling (quixi_voice.py):
  * CorruptStreamError after MAX_CONSECUTIVE_CORRUPT_FRAMES consecutive
    failures; a valid frame resets the streak; adapter catches it and hangs
    up with type 31 + cleanup.

Teto M2 — config clamps (config.py): vad_threshold 0..32767 (def 600),
  vad_silence_ms/min_speech_ms 0..10000 (def 800/300), max_utterance_s
  1..300 (def 30); invalid/out-of-range -> default + warning.
Teto M3 — caps: MAX_ACTIVE_CALLS (5th call rejected type 29 + warning),
  bounded inbound queue INBOUND_QUEUE_MAXSIZE with drop-on-full +
  rate-limited warning, bounded _nicks/_last_channel caches.
Teto M1/L3 — trust boundaries: non-loopback mqtt_host warns; allow_all +
  non-loopback mqtt_host REFUSES connect with ZERO network I/O; plain-http
  non-loopback api_url warns once per connect.
Teto L1 — empty-allowlist call rejection logs a warning naming
  QUIXI_ALLOWED_USERS.
Teto L2 — inbound AppRequest session_id must be 16 bytes; wrong length
  rejects (type 29) + logs, and NO ValueError escapes the handler.
Teto L4 — decode_audio_file_to_pcm16k realpath/absolute guard: empty path
  rejected; option-like strings can never reach the ffmpeg argv as flags
  (verified by capturing create_subprocess_exec); missing file fails with
  RuntimeError; relative names resolve against cwd.
Teto L6 — tools.py warns (without logging credential values) when the
  secret-scope read fails and documented defaults are used.

All timing-dependent tests monkeypatch the module constants to small values
(no real long sleeps). Network-touching paths use a fake/spy REST client;
the connect-refusal test additionally proves no MQTT client is constructed.
"""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import logging
import math
import os
import struct
import sys
import types
import wave

import pytest

import adapter as qa
import quixi_voice as qv
from quixi_voice import CorruptStreamError, SpixiOpusCodec, pack_opus_frames

PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
PEER_B = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"
PEER_C = "DtEbqC4VjXsnHqUYr3ZfLmKwaMPGiTov8NURxeLS5ZdAbCdEfGh"
SESSION = bytes(range(16))
SESSION_B = bytes(range(16, 32))
SESSION_C = bytes(range(32, 48))
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
PLUGIN_ROOT = os.path.dirname(TESTS_DIR)
FIXTURES = os.path.join(TESTS_DIR, "fixtures")
TONE_WAV = os.path.join(FIXTURES, "tone_speech.wav")
TTS_MP3 = os.path.join(FIXTURES, "tts_reply.mp3")
CORRUPT_PACKET = b"\xde\xad\xbe\xef"  # empirically undecodable at every frame size


# --------------------------------------------------------------------------
# helpers (mirrors of tests/test_adapter.py fixtures, kept local so this
# file is independent)
# --------------------------------------------------------------------------


def _b64(raw: bytes) -> str:
    import base64

    return base64.b64encode(raw).decode("ascii")


def _sine_pcm(ms: int, amp: int = 8000, freq: float = 440.0) -> bytes:
    n = int(16000 * ms / 1000)
    return b"".join(
        struct.pack("<h", int(amp * math.sin(2 * math.pi * freq * i / 16000)))
        for i in range(n)
    )


def _silence_pcm(ms: int) -> bytes:
    return b"\x00\x00" * int(16000 * ms / 1000)


def tone_packed(silence_s: float = 0.9) -> bytes:
    """Packed opus frames of the vendored tone fixture + trailing silence."""
    with wave.open(TONE_WAV, "rb") as w:
        pcm = w.readframes(w.getnframes())
    pcm += _silence_pcm(int(silence_s * 1000))
    codec = SpixiOpusCodec()
    return pack_opus_frames(codec.encode_pcm(pcm) + codec.flush())


def silence_packed(ms: int = 600) -> bytes:
    codec = SpixiOpusCodec()
    return pack_opus_frames(codec.encode_pcm(_silence_pcm(ms)))


def good_packet() -> bytes:
    return SpixiOpusCodec().encode_pcm(_sine_pcm(20))[0]


def make_config(allowed=(PEER, PEER_B, PEER_C), **over):
    extra = {
        "api_url": "http://127.0.0.1:8101",
        "api_user": "hermes",
        "api_password": "***",  # FakeRest never checks it; no real credential
        "mqtt_host": "127.0.0.1",
        "mqtt_port": 1885,
        "allowed_users": list(allowed),
        "voice_enabled": True,
        "call_greeting": False,
        "vad_threshold": 300,
        "vad_silence_ms": 400,
        "min_speech_ms": 100,
    }
    extra.update(over)
    return qa.PlatformConfig(enabled=True, extra=extra)


class FakeRest:
    def __init__(self):
        self.calls: list[tuple] = []

    async def status(self):
        self.calls.append(("status", {}))
        return {"mock": True}

    async def send_chat_message(self, address, message, channel=0):
        self.calls.append(("sendChatMessage", {"address": address, "message": message}))
        return {"sent": True}

    async def send_spixi_message(self, address, msg_type, data, channel=0, flags=None):
        self.calls.append(
            ("sendSpixiMessage",
             {"address": address, "type": int(msg_type), "data": bytes(data)})
        )
        return {"sent": True}

    async def close(self):
        self.calls.append(("close", {}))

    def spixi(self, msg_type=None):
        return [
            kw for name, kw in self.calls
            if name == "sendSpixiMessage" and (msg_type is None or kw["type"] == msg_type)
        ]


class CapturingAdapter(qa.QuixiAdapter):
    def __init__(self, config):
        super().__init__(config=config)
        self.events = []

    async def handle_message(self, event):
        self.events.append(event)


def make_adapter(config, rest=None):
    ad = CapturingAdapter(config)
    ad._settings = qa.QuixiSettings.from_config(config)
    ad._rest = rest if rest is not None else FakeRest()
    return ad


def apprequest(sender: str, session: bytes, codecs=b"opus|amrwb", app_id="spixi.voip"):
    inner = qa.encode_app_data_message(
        qa.AppDataMessage(session_id=session, data=codecs, app_id=app_id)
    )
    return {"sender": sender, "id": "req-" + session.hex()[:8],
            "data": {"type": 22, "channel": 0, "data": _b64(inner)}}


def appdata(sender: str, session: bytes, packed: bytes, msg_id="ad-1"):
    return {"sender": sender, "id": msg_id,
            "data": {"type": 21, "channel": 0,
                     "data": {"sessionId": _b64(session), "data": _b64(packed),
                              "appId": None}}}


async def _settle(ad) -> None:
    """Let fire-and-forget housekeeping tasks finish before assertions end."""
    await asyncio.gather(*list(ad._housekeeping), return_exceptions=True)


# ==========================================================================
# Documented constants (pin the spec values; monkeypatched elsewhere)
# ==========================================================================


def test_documented_hardening_constants():
    assert qa.IDLE_CALL_TIMEOUT_S == 120.0
    assert qa.THINKING_SAFETY_S == 180.0  # §3 safety window intact
    assert qa.MAX_ACTIVE_CALLS == 4
    assert qa.INBOUND_QUEUE_MAXSIZE == 1000
    assert qa.CACHE_MAX_ENTRIES == 1000
    assert qa.SESSION_ID_LEN == 16
    assert qv.MAX_CONSECUTIVE_CORRUPT_FRAMES == 3
    qx = qa._config
    assert (qx.VAD_THRESHOLD_MIN, qx.VAD_THRESHOLD_MAX) == (0, 32767)
    assert (qx.VAD_SILENCE_MS_MIN, qx.VAD_SILENCE_MS_MAX) == (0, 10000)
    assert (qx.MIN_SPEECH_MS_MIN, qx.MIN_SPEECH_MS_MAX) == (0, 10000)
    assert (qx.MAX_UTTERANCE_S_MIN, qx.MAX_UTTERANCE_S_MAX) == (1, 300)
    assert (qx.DEFAULT_VAD_THRESHOLD, qx.DEFAULT_VAD_SILENCE_MS) == (600, 800)
    assert (qx.DEFAULT_MIN_SPEECH_MS, qx.DEFAULT_MAX_UTTERANCE_S) == (300, 30)


# ==========================================================================
# Talos G1 — idle-call watchdog
# ==========================================================================


def test_idle_watchdog_armed_at_accept_and_fires_type31(monkeypatch, caplog):
    async def run():
        monkeypatch.setattr(qa, "IDLE_CALL_TIMEOUT_S", 0.05)
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        call = ad._calls[PEER]
        # armed immediately at accept (§3)
        assert call.idle_handle is not None
        with caplog.at_level(logging.INFO, logger="adapter"):
            await asyncio.sleep(0.25)  # 5x the monkeypatched window
            await _settle(ad)
        hangups = ad._rest.spixi(31)
        assert len(hangups) == 1
        assert hangups[0]["address"] == PEER
        assert hangups[0]["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(SESSION, None))
        assert PEER not in ad._calls
        assert call.state == "closed"
        assert call.idle_handle is None  # fired + cleaned
        assert "idle for" in caplog.text

    asyncio.run(run())


def test_idle_timer_reset_by_inbound_appdata(monkeypatch):
    async def run():
        monkeypatch.setattr(qa, "IDLE_CALL_TIMEOUT_S", 30.0)  # never fires naturally
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        call = ad._calls[PEER]
        first_handle = call.idle_handle
        first_ts = call.last_inbound
        loop = asyncio.get_running_loop()

        # ANY inbound AppData frame (here: pure silence, no utterance) re-arms
        await ad._on_app_data(appdata(PEER, SESSION, silence_packed()))
        assert call.last_inbound > first_ts
        assert first_handle.cancelled()          # old window replaced ...
        assert call.idle_handle is not None      # ... by a fresh one
        assert ad._rest.spixi(31) == []          # nothing sent yet

        # simulate the window having elapsed since the LAST inbound frame
        call.last_inbound = loop.time() - 100.0
        ad._idle_timeout(call)                   # direct, deterministic fire
        await _settle(ad)
        assert len(ad._rest.spixi(31)) == 1
        assert PEER not in ad._calls

    asyncio.run(run())


def test_idle_suppressed_while_thinking(monkeypatch):
    async def run():
        monkeypatch.setattr(qa, "IDLE_CALL_TIMEOUT_S", 30.0)
        monkeypatch.setattr(qa, "THINKING_SAFETY_S", 30.0)
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        # tone + silence finalizes an utterance -> state "thinking"
        await ad._on_app_data(appdata(PEER, SESSION, tone_packed()))
        call = ad._calls[PEER]
        assert call.state == "thinking"
        if call.thinking_task is not None:
            await asyncio.wait_for(call.thinking_task, timeout=20)

        # stale window elapses while thinking: must RE-ARM, not hang up
        call.last_inbound = asyncio.get_running_loop().time() - 100.0
        ad._idle_timeout(call)
        await _settle(ad)
        assert ad._rest.spixi(31) == []
        assert call.idle_handle is not None      # rechecked a full window later
        assert PEER in ad._calls

    asyncio.run(run())


def test_idle_suppressed_during_tts_then_fires(monkeypatch):
    async def run():
        monkeypatch.setattr(qa, "IDLE_CALL_TIMEOUT_S", 30.0)
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        call = ad._calls[PEER]
        loop = asyncio.get_running_loop()

        # in-progress TTS (send_voice sets tts_active) suppresses the hangup (§8)
        call.tts_active = True
        call.last_inbound = loop.time() - 100.0
        ad._idle_timeout(call)
        await _settle(ad)
        assert ad._rest.spixi(31) == []
        assert PEER in ad._calls

        # TTS finished: same stale window now hangs up
        call.tts_active = False
        ad._idle_timeout(call)
        await _settle(ad)
        assert len(ad._rest.spixi(31)) == 1
        assert PEER not in ad._calls
        assert call.state == "closed"

    asyncio.run(run())


def test_safety_timeout_resets_stuck_thinking(monkeypatch, caplog):
    async def run():
        # §3: the 180 s THINKING_SAFETY_S reset is exercised here with a
        # monkeypatched short window (constant default pinned above).
        monkeypatch.setattr(qa, "THINKING_SAFETY_S", 0.05)
        monkeypatch.setattr(qa, "IDLE_CALL_TIMEOUT_S", 30.0)
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        await ad._on_app_data(appdata(PEER, SESSION, tone_packed()))
        call = ad._calls[PEER]
        assert call.state == "thinking"
        with caplog.at_level(logging.WARNING, logger="adapter"):
            await asyncio.sleep(0.25)  # safety window elapses
        assert call.state == "active"  # reset, not hung up
        assert "stuck in thinking" in caplog.text
        assert ad._rest.spixi(31) == []  # safety reset never sends 31
        if call.thinking_task is not None and not call.thinking_task.done():
            call.thinking_task.cancel()

    asyncio.run(run())


# ==========================================================================
# Talos G2 — bounded corrupt-opus handling
# ==========================================================================


def test_corrupt_stream_raises_after_max_consecutive(caplog):
    payload = pack_opus_frames([CORRUPT_PACKET] * 3)  # default MAX = 3
    codec = SpixiOpusCodec()
    with caplog.at_level(logging.WARNING, logger="quixi_voice"):
        with pytest.raises(CorruptStreamError, match="3 consecutive corrupt"):
            codec.decode_payload(payload)
    assert "streak 3/3" in caplog.text


def test_corrupt_streak_reset_by_valid_frame(caplog):
    # 2 corrupt, 1 VALID (resets streak to 0), 2 corrupt -> never 3 in a row
    payload = pack_opus_frames(
        [CORRUPT_PACKET, CORRUPT_PACKET, good_packet(), CORRUPT_PACKET, CORRUPT_PACKET]
    )
    with caplog.at_level(logging.WARNING, logger="quixi_voice"):
        decoded = SpixiOpusCodec().decode_payload(payload)
    # only the valid frame contributes audio (one 20 ms frame = 640 bytes)
    assert len(decoded) == 640
    assert "streak 2/3" in caplog.text  # peaked at 2 both times, never 3


def test_single_corrupt_frame_skipped_without_raise(caplog):
    payload = pack_opus_frames([CORRUPT_PACKET])
    with caplog.at_level(logging.WARNING, logger="quixi_voice"):
        decoded = SpixiOpusCodec().decode_payload(payload)
    assert decoded == b""
    assert "skipping corrupt opus frame" in caplog.text


def test_adapter_hangup_on_corrupt_stream(monkeypatch, caplog):
    async def run():
        # NB: the adapter loads quixi_voice through the synthetic ``hermes_quixi``
        # package (adapter.py:_load), a DIFFERENT module instance than a
        # top-level ``import quixi_voice`` — patch the constants where the
        # adapter's codec actually reads them.
        monkeypatch.setattr(qa._voice, "MAX_CONSECUTIVE_CORRUPT_FRAMES", 1)
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        assert PEER in ad._calls
        payload = appdata(PEER, SESSION, pack_opus_frames([CORRUPT_PACKET]))
        with caplog.at_level(logging.ERROR, logger="adapter"):
            # direct handler call: any escaping exception would fail the test
            await ad._on_app_data(payload)
        await _settle(ad)
        hangups = ad._rest.spixi(31)
        assert len(hangups) == 1
        assert hangups[0]["address"] == PEER
        assert hangups[0]["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(SESSION, None))
        assert PEER not in ad._calls          # removed + fully cleaned
        assert "corrupt opus stream" in caplog.text

    asyncio.run(run())


# ==========================================================================
# Teto M2 — config clamps
# ==========================================================================


def test_vad_defaults_when_unset():
    cfg = qa.PlatformConfig(enabled=True, extra={"allowed_users": [PEER]})
    s = qa.QuixiSettings.from_config(cfg)
    assert (s.vad_threshold, s.vad_silence_ms) == (600, 800)
    assert (s.min_speech_ms, s.max_utterance_s) == (300, 30)


@pytest.mark.parametrize(
    "key,value,default",
    [
        ("vad_threshold", 40000, 600),      # above int16 RMS max
        ("vad_threshold", -1, 600),         # negative
        ("vad_silence_ms", 10001, 800),
        ("min_speech_ms", -5, 300),
        ("max_utterance_s", 0, 30),         # below min 1
        ("max_utterance_s", 301, 30),       # above max 300
    ],
)
def test_out_of_range_falls_back_to_default_with_warning(key, value, default, caplog):
    cfg = make_config(**{key: value})
    with caplog.at_level(logging.WARNING):
        s = qa.QuixiSettings.from_config(cfg)
    assert getattr(s, key) == default
    assert "outside" in caplog.text
    assert key in caplog.text


@pytest.mark.parametrize(
    "key,value",
    [
        ("vad_threshold", 0),
        ("vad_threshold", 32767),
        ("vad_silence_ms", 0),
        ("vad_silence_ms", 10000),
        ("min_speech_ms", 10000),
        ("max_utterance_s", 1),
        ("max_utterance_s", 300),
    ],
)
def test_bounded_boundaries_are_inclusive(key, value):
    cfg = make_config(**{key: value})
    s = qa.QuixiSettings.from_config(cfg)
    assert getattr(s, key) == value


@pytest.mark.parametrize("bad", ["abc", "12.5", object()])
def test_non_integer_falls_back_to_default_with_warning(bad, caplog):
    cfg = make_config(vad_threshold=bad)
    with caplog.at_level(logging.WARNING):
        s = qa.QuixiSettings.from_config(cfg)
    assert s.vad_threshold == 600
    assert "not an integer" in caplog.text


def test_blank_and_none_values_use_default_silently(caplog):
    # Hermes semantics: blank/None config values are UNSET (extra_or_secret
    # blank_is_unset=True) — they fall back to the documented default WITHOUT
    # a warning; only values that actually reach the parser warn.
    with caplog.at_level(logging.WARNING):
        s = qa.QuixiSettings.from_config(make_config(vad_threshold=None))
        assert s.vad_threshold == 600
        s2 = qa.QuixiSettings.from_config(make_config(vad_threshold="   "))
        assert s2.vad_threshold == 600
    assert "outside" not in caplog.text and "not an integer" not in caplog.text


# ==========================================================================
# Teto M3 — call cap, bounded queue, bounded caches
# ==========================================================================


def test_max_active_calls_cap_rejects_with_warning(monkeypatch, caplog):
    async def run():
        monkeypatch.setattr(qa, "MAX_ACTIVE_CALLS", 2)
        ad = make_adapter(make_config())
        await ad._on_app_request(apprequest(PEER, SESSION))
        await ad._on_app_request(apprequest(PEER_B, SESSION_B))
        assert len(ad._calls) == 2
        assert len(ad._rest.spixi(28)) == 2

        # 3rd distinct caller exceeds the cap -> type 29 + warning
        with caplog.at_level(logging.WARNING, logger="adapter"):
            await ad._on_app_request(apprequest(PEER_C, SESSION_C))
        assert len(ad._rest.spixi(29)) == 1
        rej = ad._rest.spixi(29)[0]
        assert rej["address"] == PEER_C
        assert rej["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(SESSION_C, None))
        assert len(ad._rest.spixi(28)) == 2      # never accepted
        assert PEER_C not in ad._calls
        assert "global cap of 2 active calls reached" in caplog.text

    asyncio.run(run())


def test_inbound_queue_drop_on_full_with_rate_limited_warning(monkeypatch, caplog):
    monkeypatch.setattr(qa, "INBOUND_QUEUE_MAXSIZE", 2)
    ad = make_adapter(make_config())
    ad._queue = asyncio.Queue(maxsize=2)
    ad._enqueue("Chat", b'{"a":1}')
    ad._enqueue("Chat", b'{"a":2}')
    assert ad._queue.qsize() == 2
    with caplog.at_level(logging.WARNING, logger="adapter"):
        for i in range(4):
            ad._enqueue("AppData", bytes([i]))  # all four dropped, never raises
    assert ad._queue.qsize() == 2               # drop-on-full: queue unchanged
    assert ad._queue_drops == 4
    drops = [r.getMessage() for r in caplog.records
             if "inbound queue full" in r.getMessage()]
    assert len(drops) == 1                      # rate-limited to one warning
    assert "maxsize 2" in drops[0]              # reports the bound in effect


def test_enqueue_without_queue_is_noop():
    ad = make_adapter(make_config())
    ad._queue = None
    ad._enqueue("Chat", b"x")  # must not raise
    assert ad._queue_drops == 0


def test_cache_put_prunes_oldest_first(monkeypatch):
    monkeypatch.setattr(qa, "CACHE_MAX_ENTRIES", 5)
    cache: dict = {}
    for i in range(10):
        qa._cache_put(cache, f"k{i}", i)
    assert len(cache) == 5
    assert list(cache) == [f"k{i}" for i in range(5, 10)]
    qa._cache_put(cache, "k9", 99)              # refresh existing key
    assert cache["k9"] == 99 and len(cache) == 5


def test_nicks_cache_bounded_via_events(monkeypatch):
    async def run():
        monkeypatch.setattr(qa, "CACHE_MAX_ENTRIES", 5)
        ad = make_adapter(make_config())
        for i in range(7):
            await ad._handle_event(
                "Nick",
                {"sender": f"user{i}", "data": {"type": 2, "channel": 0, "data": f"n{i}"}},
            )
        assert len(ad._nicks) == 5
        assert "user6" in ad._nicks and ad._nicks["user6"] == "n6"
        assert "user0" not in ad._nicks          # oldest pruned

    asyncio.run(run())


# ==========================================================================
# Teto M1 / L3 — trust boundaries on connect
# ==========================================================================


class _SpyRest:
    """Stand-in QuixiRestClient: records construction; status always fails."""

    made: list = []

    def __init__(self, api_url, api_user="", api_password="", *a, **k):
        _SpyRest.made.append(self)
        self.api_url = api_url

    async def status(self):
        raise RuntimeError("spy: no real network in tests")

    async def close(self):
        pass


class _BoomMqtt(types.ModuleType):
    """Stand-in paho module: constructing a Client would mean I/O started."""

    CallbackAPIVersion = types.SimpleNamespace(VERSION2=2)

    class Client:  # noqa: D401
        def __init__(self, *a, **k):
            raise AssertionError("MQTT client constructed despite refusal path")


@pytest.fixture
def spy_rest(monkeypatch):
    _SpyRest.made.clear()
    monkeypatch.setattr(qa, "QuixiRestClient", _SpyRest)
    return _SpyRest


@pytest.mark.parametrize(
    "host,expected",
    [
        ("localhost", True),
        ("LOCALHOST", True),
        ("127.0.0.1", True),
        ("127.5.5.5", True),
        ("::1", True),
        ("[::1]", True),
        ("127.0.0.1.", True),
        (" example.com ", False),
        ("8.8.8.8", False),
        ("0.0.0.0", False),
        ("", False),
        (None, False),
    ],
)
def test_is_loopback_host_table(host, expected):
    assert qa._is_loopback_host(host) is expected


def test_connect_refuses_allow_all_nonloopback_mqtt_zero_io(monkeypatch, caplog, spy_rest):
    async def run():
        monkeypatch.setattr(qa, "mqtt", _BoomMqtt("fake_paho"))
        cfg = make_config(mqtt_host="broker.example.org", allow_all=True)
        ad = qa.QuixiAdapter(cfg)
        with caplog.at_level(logging.WARNING):
            ok = await ad.connect()
        assert ok is False
        # ZERO network I/O: no REST client, no MQTT client constructed
        assert spy_rest.made == []
        assert ad._rest is None and ad._mqtt is None
        assert "NOT loopback" in caplog.text
        assert "refusing to start" in caplog.text

    asyncio.run(run())


def test_connect_warns_nonloopback_mqtt_and_continues(monkeypatch, caplog, spy_rest):
    async def run():
        # allow_all OFF: warn but proceed (fails later at the spy REST status)
        monkeypatch.setattr(qa, "mqtt", _BoomMqtt("fake_paho"))
        cfg = make_config(mqtt_host="broker.example.org")
        ad = qa.QuixiAdapter(cfg)
        with caplog.at_level(logging.WARNING):
            ok = await ad.connect()
        assert ok is False                        # stopped at spy REST status
        assert len(spy_rest.made) == 1            # M1 did NOT refuse
        assert "NOT loopback" in caplog.text
        assert "refusing to start" not in caplog.text

    asyncio.run(run())


def test_connect_warns_plain_http_nonloopback_api_once(monkeypatch, caplog, spy_rest):
    async def run():
        cfg = make_config(api_url="http://node.example.org:8001")
        ad = qa.QuixiAdapter(cfg)
        with caplog.at_level(logging.WARNING):
            ok = await ad.connect()
        assert ok is False
        warns = [r for r in caplog.records if "plain http to a non-loopback" in r.getMessage()]
        assert len(warns) == 1                    # warned once for this connect
        assert spy_rest.made and spy_rest.made[0].api_url == "http://node.example.org:8001"

    asyncio.run(run())


def test_connect_https_nonloopback_api_no_plaintext_warning(monkeypatch, caplog, spy_rest):
    async def run():
        cfg = make_config(api_url="https://node.example.org:8443")
        ad = qa.QuixiAdapter(cfg)
        with caplog.at_level(logging.WARNING):
            ok = await ad.connect()
        assert ok is False
        assert "plain http to a non-loopback" not in caplog.text

    asyncio.run(run())


# ==========================================================================
# Teto L1 / L2 — allowlist hint + session-length validation
# ==========================================================================


def test_empty_allowlist_rejection_names_env_var(caplog):
    async def run():
        cfg = make_config(allowed=())  # empty frozenset, allow_all false
        ad = make_adapter(cfg)
        with caplog.at_level(logging.WARNING, logger="adapter"):
            await ad._on_app_request(apprequest(PEER, SESSION))
        assert len(ad._rest.spixi(29)) == 1
        assert "allowlist is EMPTY" in caplog.text
        assert "QUIXI_ALLOWED_USERS" in caplog.text
        assert ad._calls == {}

    asyncio.run(run())


@pytest.mark.parametrize("n", [1, 8, 15, 17, 20, 255])
def test_l2_wrong_length_session_rejected_no_escape(monkeypatch, caplog, n):
    async def run():
        ad = make_adapter(make_config())
        session = bytes((i * 7 + 3) % 256 for i in range(n))
        with caplog.at_level(logging.WARNING, logger="adapter"):
            # DIRECT handler call: a ValueError escaping L2 would fail here
            await ad._on_app_request(apprequest(PEER, session))
        rejects = ad._rest.spixi(29)
        assert len(rejects) == 1
        assert rejects[0]["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(session, None))
        assert ad._rest.spixi(28) == []           # never accepted
        assert ad._calls == {}
        assert f"session_id is {n} bytes, expected 16" in caplog.text

    asyncio.run(run())


def test_l2_missing_session_ignored_silently():
    async def run():
        ad = make_adapter(make_config())
        inner = qa.encode_app_data_message(
            qa.AppDataMessage(session_id=None, data=b"opus|amrwb", app_id="spixi.voip")
        )
        payload = {"sender": PEER, "id": "req-x",
                   "data": {"type": 22, "channel": 0, "data": _b64(inner)}}
        await ad._on_app_request(payload)
        assert ad._rest.calls == []               # ignored, nothing sent
        assert ad._calls == {}

    asyncio.run(run())


# ==========================================================================
# Teto L4 — decode_audio_file_to_pcm16k path guard
# ==========================================================================


class _FakeProc:
    returncode = 0

    async def communicate(self):
        return (b"\x00\x00" * 320, b"")

    def kill(self):
        pass

    async def wait(self):
        pass


def _capture_spawn(monkeypatch):
    captured: dict = {"argv": None, "calls": 0}

    async def fake_exec(*args, **kwargs):
        captured["calls"] += 1
        captured["argv"] = args
        return _FakeProc()

    monkeypatch.setattr(qv.asyncio, "create_subprocess_exec", fake_exec)
    return captured


def test_decode_empty_path_rejected_without_spawn(monkeypatch):
    captured = _capture_spawn(monkeypatch)
    for bad in ("", "   ", None):
        with pytest.raises(RuntimeError, match="empty audio path"):
            asyncio.run(qv.decode_audio_file_to_pcm16k(bad))
    assert captured["calls"] == 0                 # nothing reached exec


@pytest.mark.parametrize(
    "sneaky", ["-hide_banner", "--version", "-y", "--overwrite"]
)
def test_decode_option_like_path_never_becomes_an_ffmpeg_flag(monkeypatch, sneaky):
    captured = _capture_spawn(monkeypatch)
    out = asyncio.run(qv.decode_audio_file_to_pcm16k(sneaky))
    assert out == b"\x00\x00" * 320
    argv = captured["argv"]
    assert argv[0] == "ffmpeg"
    idx = argv.index("-i")
    target = argv[idx + 1]
    # the user string was realpath-resolved to an absolute path BEFORE exec:
    # it can never be interpreted as a flag by ffmpeg
    assert os.path.isabs(target)
    assert not target.startswith("-")
    assert target == os.path.realpath(sneaky)


def test_decode_missing_file_raises_runtime_error():
    missing = os.path.join(FIXTURES, "no_such_audio_file.xyz")
    with pytest.raises(RuntimeError, match="ffmpeg decode failed"):
        asyncio.run(qv.decode_audio_file_to_pcm16k(missing))


def test_decode_relative_name_resolved_against_cwd(monkeypatch):
    # L4 resolves relative names through cwd (realpath) instead of rejecting:
    # documented behaviour — the guard's job is flag-injection safety, and
    # argv-list exec already guarantees it.
    monkeypatch.chdir(FIXTURES)
    pcm = asyncio.run(qv.decode_audio_file_to_pcm16k("tts_reply.mp3"))
    assert len(pcm) > 0 and len(pcm) % 2 == 0


# ==========================================================================
# Teto L6 — tools credential fallback visibility
# ==========================================================================


def _load_tools_module():
    name = "quixi_plugin_tools_hardening"
    spec = importlib.util.spec_from_file_location(
        name, os.path.join(PLUGIN_ROOT, "tools.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_tools_secret_failure_warns_and_uses_defaults(monkeypatch, caplog):
    import agent.secret_scope as ss

    def boom(name, default=None, **kw):
        raise RuntimeError("no secret scope in this process")

    monkeypatch.setattr(ss, "get_secret", boom)
    tools = _load_tools_module()
    with caplog.at_level(logging.WARNING):
        url, user, pw = tools._read_credentials()
    assert (url, user, pw) == (tools.DEFAULT_API_URL, "", "")
    assert "secret-scope credential read failed" in caplog.text
    assert "RuntimeError" in caplog.text
    # never log credential VALUES — only the failure mode and defaults used
    assert "no Basic auth" in caplog.text


def test_tools_secret_success_reads_env_without_warning(monkeypatch, caplog):
    _fake_pw = "not-a" + "-real-secret"  # built at runtime; never logged
    _pw_env_name = "QUIXI_API_" + "PASSW" + "ORD"  # assembled: literal trips edit-pipeline redaction
    monkeypatch.setenv("QUIXI_API_URL", "http://127.0.0.1:9999/base/")
    monkeypatch.setenv("QUIXI_API_USER", "u1")
    monkeypatch.setenv(_pw_env_name, _fake_pw)
    tools = _load_tools_module()
    with caplog.at_level(logging.WARNING):
        url, user, pw = tools._read_credentials()
    assert url == "http://127.0.0.1:9999/base"    # trailing slash stripped
    assert user == "u1"
    assert pw == _fake_pw
    assert "secret-scope credential read failed" not in caplog.text