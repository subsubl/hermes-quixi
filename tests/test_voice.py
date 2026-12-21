"""Audio-layer tests for hermes-quixi (quixi_voice).

Covers (per verification task):
- SpixiOpusCodec roundtrip through real libopus (16 kHz mono, 20 ms frames,
  ``<h`` length prefixes), including partial-frame buffering and flush;
- EnergyVad: speech detection, pure silence, sub-minimum blips, forced
  max-utterance finalization, cross-feed frame buffering, reset;
- pcm_to_wav_bytes (RIFF/WAVE container validity);
- decode_audio_file_to_pcm16k on the vendored fixture tts_reply.mp3 (and error
  paths).

Runs against the Hermes venv (opuslib + system libopus present); voice tests
skip cleanly if the opus stack is unavailable.
"""

from __future__ import annotations

import asyncio
import io
import math
import os
import struct
import wave

import pytest

from quixi_voice import (
    FRAME_BYTES,
    FRAME_SAMPLES,
    SAMPLE_RATE,
    EnergyVad,
    SpixiOpusCodec,
    decode_audio_file_to_pcm16k,
    frame_rms,
    pcm_to_wav_bytes,
)

# Vendored fixture (repo-relative; no external harness needed):
TTS_MP3 = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "fixtures", "tts_reply.mp3"
)


def _sine_pcm(ms: int, amp: int = 8000, freq: float = 440.0, rate: int = SAMPLE_RATE) -> bytes:
    n = int(rate * ms / 1000)
    return b"".join(
        struct.pack("<h", int(amp * math.sin(2 * math.pi * freq * i / rate)))
        for i in range(n)
    )


def _silence_pcm(ms: int, rate: int = SAMPLE_RATE) -> bytes:
    return b"\x00\x00" * int(rate * ms / 1000)


def _opus_stack_available() -> bool:
    try:
        import opuslib  # noqa: F401
        import ctypes.util

        return ctypes.util.find_library("opus") is not None
    except Exception:
        return False


opus_required = pytest.mark.skipif(
    not _opus_stack_available(), reason="opuslib / libopus not available"
)


# --------------------------------------------------------------------------
# SpixiOpusCodec
# --------------------------------------------------------------------------


@opus_required
def test_codec_roundtrip_one_second():
    codec = SpixiOpusCodec()
    pcm = _sine_pcm(1000)  # 16000 samples = 32000 bytes = 50 frames
    assert len(pcm) == 50 * FRAME_BYTES
    frames = codec.encode_pcm(pcm)
    assert len(frames) == 50
    assert all(len(f) > 0 for f in frames)

    from quixi_voice import pack_opus_frames

    packed = pack_opus_frames(frames)
    decoded = codec.decode_payload(packed)
    assert len(decoded) == len(pcm)  # 20 ms frames decode to exactly 320 samples
    assert frame_rms(decoded) > 1000  # real audio energy, not silence/garbage


@opus_required
def test_codec_buffers_partial_frames_and_flush_pads():
    codec = SpixiOpusCodec()
    assert codec.encode_pcm(b"\x00" * (FRAME_BYTES - 1)) == []  # one byte short
    completed = codec.encode_pcm(b"\x00" * 1)
    # the buffered frame is emitted as exactly one non-empty opus packet
    assert len(completed) == 1 and len(completed[0]) > 0
    # partial frame pending -> flush zero-pads and emits it; buffer drains
    assert codec.encode_pcm(b"\x00" * 100) == []
    flushed = codec.flush()
    assert len(flushed) == 1 and len(flushed[0]) > 0
    assert codec.flush() == []  # buffer drained


@opus_required
def test_codec_decode_payload_skips_corrupt_frame(caplog):
    import logging

    codec = SpixiOpusCodec()
    pcm = _sine_pcm(20)  # exactly one good frame
    good = codec.encode_pcm(pcm)[0]
    from quixi_voice import pack_opus_frames

    payload = pack_opus_frames([good, b"\xde\xad\xbe\xef"])
    with caplog.at_level(logging.WARNING, logger="quixi_voice"):
        decoded = codec.decode_payload(payload)
    # opus is lossy: the good frame decodes to exactly 640 bytes with real
    # energy; the corrupt packet is either skipped (warning logged, total 640)
    # or tolerated by libopus (total 1280) — either way no crash, good frame first
    assert len(decoded) in (FRAME_BYTES, 2 * FRAME_BYTES)
    assert frame_rms(decoded[:FRAME_BYTES]) > 100
    if len(decoded) == FRAME_BYTES:
        assert any("skipping corrupt opus frame" in r.message for r in caplog.records)


@opus_required
def test_codec_decode_payload_empty():
    codec = SpixiOpusCodec()
    assert codec.decode_payload(b"") == b""


# --------------------------------------------------------------------------
# EnergyVad (task config: threshold=300, silence_ms=400, min_speech_ms=100)
# --------------------------------------------------------------------------

VAD_KW = dict(threshold=300, silence_ms=400, min_speech_ms=100)


def test_vad_speech_finalized_after_silence():
    vad = EnergyVad(**VAD_KW)
    out = vad.feed(_sine_pcm(300) + _silence_pcm(600))
    assert len(out) == 1
    utterance = out[0]
    # utterance spans the 300 ms of speech plus the 400 ms silence run that
    # finalized it (frames are 20 ms): between 300 and 700 ms of PCM
    assert 300 * 32 <= len(utterance) <= 700 * 32
    assert frame_rms(utterance) >= VAD_KW["threshold"]
    # nothing left pending
    assert vad.feed(_silence_pcm(200)) == []
    assert vad.flush() is None


def test_vad_pure_silence_no_utterance():
    vad = EnergyVad(**VAD_KW)
    assert vad.feed(_silence_pcm(1000)) == []
    assert vad.flush() is None


def test_vad_below_threshold_noise_ignored():
    """Loud-but-sub-threshold rumble never starts an utterance."""
    vad = EnergyVad(**VAD_KW)
    assert vad.feed(_sine_pcm(500, amp=100)) == []


def test_vad_blip_shorter_than_min_speech_is_discarded():
    """FIXED bug: a 60 ms blip (< min_speech_ms=100) followed by >= silence_ms
    of silence is now discarded — min_speech judges VOICED duration only
    (quixi_voice.py tracks _voiced_ms separately from _speech_ms)."""
    vad = EnergyVad(**VAD_KW)
    out = vad.feed(_sine_pcm(60) + _silence_pcm(500))
    assert out == []


def test_vad_max_utterance_force_finalizes():
    vad = EnergyVad(max_utterance_s=1, **VAD_KW)
    out = vad.feed(_sine_pcm(1300))  # continuous speech, no silence gap
    assert len(out) == 1
    assert len(out[0]) == 1000 * 32  # finalized at exactly max_utterance_s
    # the remaining 300 ms stays in-progress until flush()
    rest = vad.flush()
    assert rest is not None
    assert 280 * 32 <= len(rest) <= 320 * 32


def test_vad_frame_buffering_across_small_feeds():
    """PCM arriving in chunks smaller than one 20 ms frame is buffered and
    still produces the same single utterance."""
    vad = EnergyVad(**VAD_KW)
    pcm = _sine_pcm(300) + _silence_pcm(600)
    out: list[bytes] = []
    for i in range(0, len(pcm), 320):  # 10 ms chunks
        out += vad.feed(pcm[i : i + 320])
    assert len(out) == 1
    assert 300 * 32 <= len(out[0]) <= 700 * 32


def test_vad_reset_drops_state():
    vad = EnergyVad(**VAD_KW)
    vad.feed(_sine_pcm(300))  # mid-utterance
    vad.reset()
    assert vad.flush() is None
    assert vad.feed(_silence_pcm(600)) == []


def test_vad_two_separate_utterances():
    vad = EnergyVad(**VAD_KW)
    out = vad.feed(_sine_pcm(200) + _silence_pcm(500) + _sine_pcm(200) + _silence_pcm(500))
    assert len(out) == 2


# --------------------------------------------------------------------------
# frame_rms
# --------------------------------------------------------------------------


def test_frame_rms_basics():
    assert frame_rms(b"") == 0.0
    assert frame_rms(b"\x00" * 100) == 0.0
    assert frame_rms(b"\x01\x00") == 1.0  # single +1 sample
    # odd trailing byte is ignored
    assert frame_rms(b"\x01\x00\x05") == 1.0
    full = struct.pack("<h", 32767) * 10
    assert frame_rms(full) == pytest.approx(32767.0, rel=1e-3)


# --------------------------------------------------------------------------
# pcm_to_wav_bytes
# --------------------------------------------------------------------------


def test_pcm_to_wav_bytes_valid_container():
    pcm = _sine_pcm(100)
    wav_bytes = pcm_to_wav_bytes(pcm)
    assert wav_bytes[:4] == b"RIFF"
    assert b"WAVE" in wav_bytes[:16]
    with wave.open(io.BytesIO(wav_bytes), "rb") as w:
        assert w.getnchannels() == 1
        assert w.getsampwidth() == 2
        assert w.getframerate() == SAMPLE_RATE
        assert w.getnframes() == len(pcm) // 2
        assert w.readframes(w.getnframes()) == pcm


def test_pcm_to_wav_bytes_custom_rate_and_empty():
    wav_bytes = pcm_to_wav_bytes(b"", sample_rate=8000)
    with wave.open(io.BytesIO(wav_bytes), "rb") as w:
        assert w.getframerate() == 8000
        assert w.getnframes() == 0


# --------------------------------------------------------------------------
# decode_audio_file_to_pcm16k (ffmpeg subprocess)
# --------------------------------------------------------------------------


def test_decode_audio_file_mp3():
    pytest.importorskip("asyncio")
    pcm = asyncio.run(decode_audio_file_to_pcm16k(TTS_MP3))
    assert len(pcm) > 0
    assert len(pcm) % 2 == 0
    # vendored fixture is ~0.9 s of speech-like audio at 16 kHz mono s16le
    assert 20000 <= len(pcm) <= 32000
    assert frame_rms(pcm) > 100


def test_decode_audio_file_missing_raises_runtime_error(tmp_path):
    missing = str(tmp_path / "no_such_file.mp3")
    with pytest.raises(RuntimeError, match="ffmpeg decode failed"):
        asyncio.run(decode_audio_file_to_pcm16k(missing))


def test_decode_audio_file_nonaudio_raises_runtime_error(tmp_path):
    bogus = tmp_path / "notes.txt"
    bogus.write_text("this is not audio")
    with pytest.raises(RuntimeError, match="ffmpeg decode failed"):
        asyncio.run(decode_audio_file_to_pcm16k(str(bogus)))