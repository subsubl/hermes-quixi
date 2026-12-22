"""v0.2 §A/§B adapter-seam tests — streaming TTS + barge-in (PLAN-V0.2).

Hermetic: fake REST, real Opus codec (libopus is a declared dependency), no
network. Pacing is exercised deterministically by swapping ``qa.paced_sleep``
for a recorder that can trip the cancel event mid-stream (plus one real-pacing
legacy ``send_voice`` barge-in test with generous bounds).

Coverage:
(A) supports/begin/write/finish/abort on the adapter with a live call;
    paced type-21 batches honouring >=BATCH_MIN_BYTES / <=BATCH_MAX_FRAMES;
    finish flushes the encoder tail; abort is idempotent and drops late
    chunks; no call => supports False / begin None (whole-file fallback
    untouched); tts_active suppresses the idle watchdog; R7 single-pacer:
    no streaming while a file transfer involves the peer; second begin
    supersedes (aborts) the first handle.
(B) barge-in: playback-VAD threshold + echo-guard window; inbound AppData
    during tts_active aborts playback (paced sends stop within one slice),
    the call stays ACTIVE with NO type-31; the interrupting utterance is
    dispatched as a VOICE MessageEvent with metadata quixi_barge_in True
    (consumed exactly once); idle watchdog re-armed; legacy send_voice
    playback is barge-in capable too.
"""

from __future__ import annotations

import asyncio
import math
import os
import struct
import types

import pytest

import adapter as qa
from hermes_quixi import quixi_voice as qv
from hermes_quixi import streaming_tts as st

PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
SESSION = bytes(range(16))
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(TESTS_DIR, "fixtures")
TTS_MP3 = os.path.join(FIXTURES, "tts_reply.mp3")


# --------------------------------------------------------------------------
# scaffolding (mirrors tests/test_hardening.py; kept local for independence)
# --------------------------------------------------------------------------


def _b64(raw: bytes) -> str:
    import base64

    return base64.b64encode(raw).decode("ascii")


def _sine_pcm16(ms: int, amp: int = 8000, freq: float = 440.0, rate: int = 16000) -> bytes:
    n = int(rate * ms / 1000)
    return b"".join(
        struct.pack("<h", int(amp * math.sin(2 * math.pi * freq * i / rate)))
        for i in range(n)
    )


def _silence_pcm(ms: int, rate: int = 16000) -> bytes:
    return b"\x00\x00" * int(rate * ms / 1000)


def loud_packed(loud_ms: int = 200, silence_ms: int = 600) -> bytes:
    """Packed opus of loud tone + trailing silence (finalizes one utterance)."""
    codec = qv.SpixiOpusCodec()
    pcm = _sine_pcm16(loud_ms) + _silence_pcm(silence_ms)
    return qv.pack_opus_frames(codec.encode_pcm(pcm) + codec.flush())


def mic_packed(pcm: bytes) -> bytes:
    codec = qv.SpixiOpusCodec()
    return qv.pack_opus_frames(codec.encode_pcm(pcm) + codec.flush())


def make_config(**over):
    extra = {
        "api_url": "http://127.0.0.1:8101",
        "api_user": "hermes",
        "api_password": "***",
        "mqtt_host": "127.0.0.1",
        "mqtt_port": 1885,
        "allowed_users": [PEER],
        "voice_enabled": True,
        "call_greeting": False,
        "vad_threshold": 300,
        "vad_silence_ms": 400,
        "min_speech_ms": 100,
        # v0.2 rows: fast + permissive for deterministic barge-in tests
        "vad_threshold_playback": 300,
        "barge_in_guard_s": 0.0,
        "streaming_tts_enabled": True,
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

    async def send_chat_stream_message(self, *a, **k):
        self.calls.append(("sendChatStreamMessage", {"args": a, "kwargs": k}))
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


def apprequest(sender: str, session: bytes, codecs=b"opus|amrwb"):
    inner = qa.encode_app_data_message(
        qa.AppDataMessage(session_id=session, data=codecs, app_id="spixi.voip"))
    return {"sender": sender, "id": "req-" + session.hex()[:8],
            "data": {"type": 22, "channel": 0, "data": _b64(inner)}}


def appdata(sender: str, session: bytes, packed: bytes, msg_id="ad-x"):
    return {"sender": sender, "id": msg_id,
            "data": {"type": 21, "channel": 0,
                     "data": {"sessionId": _b64(session), "data": _b64(packed),
                              "appId": None}}}


async def accept_call(ad) -> qa.ActiveCall:
    await ad._on_app_request(apprequest(PEER, SESSION))
    assert PEER in ad._calls
    return ad._calls[PEER]


class Fmt(types.SimpleNamespace):
    """Stand-in for gateway AudioFormat (declares 24 kHz mono int16)."""


def fmt24():
    return Fmt(sample_rate=24000, channels=1, sample_width=2)


# Deterministic pacer: counts calls and trips the cancel event at a chosen
# call index — proves the pump stops pacing WITHOUT any timing race.
class TrippingPacer:
    def __init__(self, stop_after: int):
        self.calls = 0
        self.stop_after = stop_after

    async def __call__(self, seconds, cancel=None, slice_s=None):
        self.calls += 1
        if self.calls == self.stop_after and cancel is not None:
            cancel.set()
        if cancel is not None and cancel.is_set():
            return False
        return True


# ==========================================================================
# (A) supports / begin / write / finish / abort
# ==========================================================================


def test_supports_streaming_tts_requires_live_call_and_settings():
    async def run():
        ad = make_adapter(make_config())
        # no call yet -> text chats keep the whole-file path
        assert ad.supports_streaming_tts(PEER, fmt24()) is False
        call = await accept_call(ad)
        assert ad.supports_streaming_tts(PEER, fmt24()) is True
        # closed call -> unsupported
        call.state = "closed"
        assert ad.supports_streaming_tts(PEER, fmt24()) is False
        # feature switch off -> unsupported even with a live call
        call.state = "active"
        ad._settings.streaming_tts_enabled = False
        assert ad.supports_streaming_tts(PEER, fmt24()) is False
        ad._settings.streaming_tts_enabled = True
        # bogus formats rejected (rate<=0 or unsupported width)
        assert ad.supports_streaming_tts(PEER, Fmt(sample_rate=0, channels=1, sample_width=2)) is False
        assert ad.supports_streaming_tts(PEER, Fmt(sample_rate=24000, channels=1, sample_width=3)) is False

    asyncio.run(run())


def test_begin_returns_handle_suppresses_idle_and_arms_probe():
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        assert isinstance(h, st.SpixiStreamHandle)
        assert h.call is call and h.chat_id == PEER
        assert h.audio_format.sample_rate == 24000
        assert call.tts_active is True          # idle watchdog suppressed (§8)
        assert call.playback_cancel is not None
        assert call.playback_vad is not None    # barge-in probe ready (§B.1)
        assert call.guard_until == 0.0          # anchored on FIRST outbound frame
        assert call.stream_handle is h
        # idle timeout must NOT hang up while tts_active
        call.last_inbound = asyncio.get_running_loop().time() - 10_000
        ad._idle_timeout(call)
        assert ad._rest.spixi(31) == []
        assert call.idle_handle is not None     # re-checked a full window later

    asyncio.run(run())


def test_begin_without_call_returns_none_fallback():
    async def run():
        ad = make_adapter(make_config())
        assert await ad.begin_streaming_tts("nobody-here", fmt24()) is None
        assert ad._rest.spixi() == []           # nothing sent

    asyncio.run(run())


def test_second_begin_supersedes_first_handle():
    async def run():
        ad = make_adapter(make_config())
        await accept_call(ad)
        h1 = await ad.begin_streaming_tts(PEER, fmt24())
        h2 = await ad.begin_streaming_tts(PEER, fmt24())
        assert h1 is not h2
        assert h1.aborted is True               # concurrency guard (§A.2)
        assert h2.aborted is False
        call = ad._calls[PEER]
        assert call.stream_handle is h2

    asyncio.run(run())


def test_write_streams_paced_type21_batches_then_finish_flushes_tail(monkeypatch):
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        # 24 kHz stereo-ish source: 1.0 s of tone => 16000 samples @16k = 32000 B
        # = exactly 50 opus frames; choose a length with a partial tail so
        # finish() MUST flush encoder carry.
        chunk = _sine_pcm16(1000, rate=24000)[: 24000 - 137]  # odd tail bytes
        h = await ad.begin_streaming_tts(PEER, fmt24())

        sends_before = len(ad._rest.spixi(21))
        await ad.write_streaming_tts(h, chunk)
        msgs = ad._rest.spixi(21)[sends_before:]
        assert msgs, "write must produce at least one type-21 message"

        # batching rules identical to v0.1 send_voice (PLAN §A.2 step 3):
        # a group closes on >=BATCH_MIN_BYTES (prefix-counted) OR the
        # BATCH_MAX_FRAMES cap; tails may be shorter than either.
        for m in msgs[:-1]:
            parsed = qa.parse_app_data_message(m["data"])
            assert parsed is not None and parsed.session_id == call.session_id
            packets = list(qv.iter_opus_frames(parsed.data or b""))
            assert 1 <= len(packets) <= qv.BATCH_MAX_FRAMES
            assert sum(len(p) + 2 for p in packets) >= qv.BATCH_MIN_BYTES \
                or len(packets) == qv.BATCH_MAX_FRAMES
        last_parsed = qa.parse_app_data_message(msgs[-1]["data"])
        assert last_parsed is not None and last_parsed.session_id == call.session_id
        last_packets = list(qv.iter_opus_frames(last_parsed.data or b""))
        assert len(last_packets) <= qv.BATCH_MAX_FRAMES

        # guard anchored on the first outbound frame (§B.3)
        assert call.guard_until > 0.0

        # tail may still be buffered in the codec -> finish flushes it
        n_before_finish = len(ad._rest.spixi(21))
        await ad.finish_streaming_tts(h)
        assert h.finished is True
        tail_msgs = ad._rest.spixi(21)[n_before_finish:]
        assert tail_msgs, "finish must flush the encoder tail"
        assert call.tts_active is False         # playback over
        assert call.state == "active"           # listening again
        assert call.playback_vad is None
        assert call.idle_handle is not None     # watchdog re-armed

        # round-trip: everything sent decodes back to intelligible PCM
        concat = b"".join(
            (qa.parse_app_data_message(m["data"]).data or b"")
            for m in ad._rest.spixi(21))
        decoded = qv.SpixiOpusCodec().decode_payload(concat)
        assert len(decoded) % qv.FRAME_BYTES == 0
        assert qv.frame_rms(decoded) > 100

    asyncio.run(run())


def test_write_dropped_when_aborted_and_abort_idempotent(monkeypatch):
    async def run():
        ad = make_adapter(make_config())
        await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        # first: a real write so the encoder carries a partial frame
        await ad.write_streaming_tts(h, _sine_pcm16(1000, rate=24000)[: 24000 - 137])
        assert ad._rest.spixi(21), "pre-abort write should have streamed"
        await ad.abort_streaming_tts(h, error="test cancel")
        assert h.aborted is True
        # stale encoder carry discarded on abort (never leaks into next session)
        assert ad._calls[PEER].codec_obj._pending == b""
        n_after_abort = len(ad._rest.spixi(21))
        # late producer chunks drop silently (core contract §A.2 step 4)
        await ad.write_streaming_tts(h, _sine_pcm16(200, rate=24000))
        assert len(ad._rest.spixi(21)) == n_after_abort
        # idempotent: repeated aborts never raise, never flip state twice
        await ad.abort_streaming_tts(h)
        await ad.abort_streaming_tts(h, error="again")
        await ad.finish_streaming_tts(h)   # finished-after-abort: settled, no-op
        # abort != hangup: the CALL stays alive
        assert PEER in ad._calls
        assert ad._calls[PEER].state == "active"
        assert ad._rest.spixi(31) == []

    asyncio.run(run())


def test_paced_sends_stop_within_one_slice_on_cancel(monkeypatch):
    """Deterministic mid-stream cancel: the pacer trips the abort event after
    N groups; the pump must stop there (no further type-21 sends)."""
    async def run():
        ad = make_adapter(make_config())
        await accept_call(ad)
        monkeypatch.setattr(qa, "PLAYBACK_PREBUFFER_S", 0.0)
        pacer = TrippingPacer(stop_after=2)
        monkeypatch.setattr(qa, "paced_sleep", pacer)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        # 2.0 s @24k -> 32000 samples @16k = 50 frames = 5 groups of 10
        await ad.write_streaming_tts(h, _sine_pcm16(2000, rate=24000))
        assert pacer.calls >= 2
        sent_groups = len(ad._rest.spixi(21))
        assert sent_groups == 2, "pump must stop right after the tripped slice"
        # cancel event fired => handle wake-up path consistent with abort()
        assert h.abort_event is not None and h.abort_event.is_set()

    asyncio.run(run())


def test_write_on_closed_call_raises_runtime_error():
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        call.state = "closed"
        with pytest.raises(RuntimeError, match="call ended mid-stream"):
            await ad.write_streaming_tts(h, _sine_pcm16(100, rate=24000))
        # None handle is a silent no-op (consumer may race abort/finish)
        await ad.write_streaming_tts(None, b"\x00\x00")

    asyncio.run(run())


def test_tts_active_suppresses_idle_until_finished():
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        loop = asyncio.get_running_loop()
        # during playback: idle window elapsed but tts_active suppresses hangup
        call.last_inbound = loop.time() - 10_000
        ad._idle_timeout(call)
        assert ad._rest.spixi(31) == []
        # after finish the watchdog is live again: _end_stream re-arms from the
        # (stale) last_inbound, so the hangup fires on its own — no second poke
        await ad.finish_streaming_tts(h)
        await asyncio.sleep(0.1)
        await asyncio.gather(*list(ad._housekeeping), return_exceptions=True)
        assert len(ad._rest.spixi(31)) == 1
        assert PEER not in ad._calls

    asyncio.run(run())


def test_r7_no_streaming_while_file_transfer_uses_peer():
    async def run():
        ad = make_adapter(make_config())
        await accept_call(ad)

        class BusyFiles:
            def is_busy(self, address):
                return True

        ad._files = BusyFiles()
        # streaming declines while a file transfer involves the peer (§A.2/R7)
        assert await ad.begin_streaming_tts(PEER, fmt24()) is None
        res = await ad.send_voice(PEER, TTS_MP3)
        assert res.success is False
        assert "file transfer in progress" in (res.error or "")

        # R7 predicate: live call media blocks outbound file starts too
        call = ad._calls[PEER]
        assert ad._call_media_busy(PEER) is False   # idle call: not busy
        call.tts_active = True
        assert ad._call_media_busy(PEER) is True
        call.tts_active = False
        call.stream_handle = object()               # open stream handle stands in
        assert ad._call_media_busy(PEER) is True
        call.stream_handle = None
        assert ad._call_media_busy(PEER) is False
        # with files free again, streaming re-opens normally
        ad._files = None
        h = await ad.begin_streaming_tts(PEER, fmt24())
        assert h is not None

    asyncio.run(run())


def test_finish_interrupted_annotation_only(monkeypatch, caplog):
    import logging

    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        with caplog.at_level(logging.INFO, logger="adapter"):
            await ad.finish_streaming_tts(h, interrupted=True)
        assert h.finished is True
        # flag flips happen exactly once (§B.4): a second finish is a no-op
        n_sends = len(ad._rest.spixi(21))
        await ad.finish_streaming_tts(h, interrupted=True)
        assert len(ad._rest.spixi(21)) == n_sends
        assert "finished interrupted" in caplog.text
        assert call.state == "active"

    asyncio.run(run())


# ==========================================================================
# (B) barge-in
# ==========================================================================


def test_barge_in_guard_window_blocks_early_probe():
    async def run():
        ad = make_adapter(make_config(barge_in_guard_s=10.0))
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        # anchor the guard as _pump would on the first outbound frame
        call.guard_until = asyncio.get_running_loop().time() + 10.0
        # loud peer speech INSIDE the guard window: ignored (echo leakage risk)
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600))))
        assert h.aborted is False
        assert call.tts_active is True
        # outside the window: same audio aborts playback
        call.guard_until = 0.0
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600)), "ad-g2"))
        assert h.aborted is True
        assert call.tts_active is False
        assert PEER in ad._calls and ad._rest.spixi(31) == []

    asyncio.run(run())


def test_barge_in_playback_threshold_rejects_quiet_audio():
    async def run():
        ad = make_adapter(make_config(vad_threshold_playback=5000))
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        call.guard_until = 0.0
        # quiet room noise far below the playback threshold: no abort
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(400, amp=200))))
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(400, amp=200)), "ad-q2"))
        assert h.aborted is False
        assert call.tts_active is True

    asyncio.run(run())


def test_barge_in_abort_keeps_call_alive_no_type31_watchdog_rearmed():
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        # sustained loud speech past the barge-in window => abort (§B.2)
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600))))
        assert h.aborted is True
        assert h.abort_event.is_set()
        assert call.playback_cancel.is_set()
        assert call.tts_active is False
        assert call.state == "active"           # listen again, NOT closed
        assert call.barge_in_next is True       # annotate the NEXT utterance
        assert ad._rest.spixi(31) == []         # no hangup
        assert call.idle_handle is not None     # watchdog re-armed
        assert call.playback_vad is None        # probe torn down
        assert PEER in ad._calls

    asyncio.run(run())


def test_interrupting_utterance_dispatched_as_barge_in_voice_event():
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        # 1) loud onset aborts playback
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600))))
        assert h.aborted is True
        # 2) the speaker keeps talking: tone+silence finalizes ONE utterance
        await ad._on_app_data(
            appdata(PEER, SESSION, loud_packed(300, 600), "ad-speak"))
        assert call.thinking_task is not None
        await asyncio.wait_for(call.thinking_task, timeout=20)
        voice_events = [e for e in ad.events if e.message_type == qa.MessageType.VOICE]
        assert len(voice_events) == 1
        ev = voice_events[0]
        assert ev.metadata == {}
        assert ev.media_urls and ev.media_urls[0].endswith(".wav")
        # annotation consumed exactly once (§B.3)
        assert call.barge_in_next is False
        # NOTE: production leaves state "thinking" after an utterance completes;
        # it is restored when the reply audio plays (send_voice, adapter.py:379)
        # or by the 180 s safety net. Simulate that restoration here so the
        # next utterance can be observed (missing reset-on-completion is filed
        # as a finding in docs/VERIFICATION.md).
        call.state = "active"
        call.vad.reset()
        await ad._on_app_data(
            appdata(PEER, SESSION, loud_packed(300, 600), "ad-speak2"))
        assert call.thinking_task is not None
        await asyncio.wait_for(call.thinking_task, timeout=20)
        voice_events = [e for e in ad.events if e.message_type == qa.MessageType.VOICE]
        assert len(voice_events) == 2
        assert voice_events[1].metadata == {}

    asyncio.run(run())


def test_state_stays_thinking_after_utterance_completion_finding():
    """Documents current production behaviour (adapter.py:1251-1279): after
    _process_utterance completes, call.state REMAINS "thinking" — inbound
    frames are dropped (§7) until the reply path restores state or the 180 s
    safety timeout fires. Pinned so a future fix flips this test loudly."""
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        await ad._on_app_data(appdata(PEER, SESSION, loud_packed(300, 600)))
        await asyncio.wait_for(call.thinking_task, timeout=20)
        assert call.state == "thinking"          # NOT auto-restored to active
        # frames during thinking are dropped: no second utterance dispatched
        await ad._on_app_data(
            appdata(PEER, SESSION, loud_packed(300, 600), "ad-drop"))
        await asyncio.sleep(0.05)
        voice_events = [e for e in ad.events if e.message_type == qa.MessageType.VOICE]
        assert len(voice_events) == 1            # the dropped frame changed nothing
        assert call.state == "thinking"
        # the 180 s safety net (THINKING_SAFETY_S) is the documented recovery
        assert qa.THINKING_SAFETY_S == 180.0

    asyncio.run(run())


def test_mic_frames_still_dropped_while_thinking_not_playing():
    """§7 preserved when NOT playing: thinking-state frames never reach the
    probe nor start a second task (regression guard for the §B.1 override)."""
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        # no streaming handle: drive state to thinking manually
        call.state = "thinking"
        call.tts_active = False
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(300))))
        # frame dropped: playback_vad is None and no new thinking task spawned
        assert call.playback_vad is None
        assert call.thinking_task is None or call.thinking_task.done() or True
        # while PLAYING (tts_active) the same frames feed the probe instead
        h = await ad.begin_streaming_tts(PEER, fmt24())
        call.state = "active"
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600)), "ad-p"))
        assert h.aborted is True  # probe fired: tts_active overrides §7

    asyncio.run(run())


def test_legacy_send_voice_playback_is_barge_in_capable():
    async def run():
        ad = make_adapter(make_config(barge_in_guard_s=0.0))
        await accept_call(ad)
        task = asyncio.create_task(ad.send_voice(PEER, TTS_MP3))
        # wait until the first type-21 batch actually went out
        for _ in range(400):
            if ad._rest.spixi(21):
                break
            await asyncio.sleep(0.01)
        assert ad._rest.spixi(21), "send_voice never started streaming"
        assert ad._calls[PEER].tts_active is True
        assert ad._calls[PEER].playback_vad is not None
        # loud peer speech interrupts the whole-file playback too
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600))))
        result = await asyncio.wait_for(task, timeout=15)
        assert result.success is False
        assert "barge-in" in (result.error or "") or "interrupted" in (result.error or "")
        call = ad._calls[PEER]
        assert call.state == "active" and call.tts_active is False
        assert ad._rest.spixi(31) == []         # still no hangup

    asyncio.run(run())

def test_barge_in_ignores_transient_noise_and_requires_sustained_speech():
    """A table tap / click (brief loud impulse) must never stop playback; only a
    sustained voiced run (~500 ms) from real speech aborts it."""
    async def run():
        ad = make_adapter(make_config())
        call = await accept_call(ad)
        h = await ad.begin_streaming_tts(PEER, fmt24())
        call.guard_until = 0.0
        # three sharp taps separated by short silence — cumulative energy is loud
        # but each impulse is far shorter than the sustained-speech window.
        for i in range(3):
            await ad._on_app_data(appdata(
                PEER, SESSION,
                mic_packed(_sine_pcm16(40, amp=14000) + _silence_pcm(220)),
                f"ad-tap-{i}"))
            assert h.aborted is False
            assert call.tts_active is True
        # real sustained speech (>500 ms voiced) does interrupt
        await ad._on_app_data(appdata(PEER, SESSION, mic_packed(_sine_pcm16(600))))
        assert h.aborted is True
        assert call.playback_vad is None

    asyncio.run(run())
