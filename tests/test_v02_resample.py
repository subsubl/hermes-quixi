"""v0.2 §A unit tests — resample_pcm16, frame batching, cancellable pacing.

Pure-logic coverage (no libopus, no network, no sleeps beyond milliseconds):

- ``resample_pcm16``: 8k/24k/44.1k/48k -> 16k rates, odd input lengths,
  stereo mean-downmix, defensive 4-byte widths (int32 + float32 auto-detect),
  same-rate pass-through, refusal cases (bad rate/width, empty).
- ``streaming_tts.group_frames``: the EXACT v0.1 send_voice batching rules
  (>= BATCH_MIN_BYTES counting 2-byte prefixes, <= BATCH_MAX_FRAMES, short
  tail group) shared by whole-file and streaming sends.
- ``streaming_tts.paced_sleep``: full-duration elapse without cancel,
  instant False on pre-set cancel, mid-flight cancel bound (<= one slice).
"""

from __future__ import annotations

import array
import asyncio
import math
import struct
import time

import pytest

from hermes_quixi import quixi_voice as qv
from hermes_quixi import streaming_tts as st


def _sine_samples(n: int, freq: float = 440.0, amp: float = 0.8) -> list[float]:
    return [amp * math.sin(2 * math.pi * freq * i / 16000.0) for i in range(n)]


def _pcm16(samples) -> bytes:
    return struct.pack("<%dh" % len(samples), *(int(s * 32767) for s in samples))


# --------------------------------------------------------------------------
# resample_pcm16 — rates
# --------------------------------------------------------------------------


@pytest.mark.parametrize("src_rate,n_src", [
    (8000, 800),     # 0.1 s @ 8 kHz  -> upsample x2
    (24000, 2400),   # 0.1 s @ 24 kHz -> downsample x2/3
    (44100, 4410),   # 0.1 s @ 44.1 kHz
    (48000, 4800),   # 0.1 s @ 48 kHz
])
def test_resample_rates_produce_expected_16k_length(src_rate, n_src):
    pcm = _pcm16(_sine_samples(n_src, freq=src_rate / 8))
    out = qv.resample_pcm16(pcm, src_rate)
    n_dst = max(1, round(n_src * 16000 / src_rate))
    assert len(out) == n_dst * 2
    assert len(out) % 2 == 0
    # amplitude preserved approximately (linear interpolation, rounding)
    raw = array.array("h")
    raw.frombytes(out)
    peak = max(abs(s) for s in raw)
    assert peak > 20000  # sine amp 0.8 -> ~26000; interpolation keeps most


def test_resample_24k_to_16k_exact_frame_multiple():
    # 0.2 s @ 24 kHz = 4800 samples -> 3200 samples @ 16k = 6400 B = 10 frames
    pcm = _pcm16(_sine_samples(4800, freq=300.0))
    out = qv.resample_pcm16(pcm, 24000)
    assert len(out) == 6400


def test_resample_odd_length_trailing_byte_ignored():
    pcm = _pcm16(_sine_samples(500)) + b"\x2a"  # odd trailing byte
    out = qv.resample_pcm16(pcm, 24000)
    assert len(out) % 2 == 0
    expected = round(500 * 16000 / 24000) * 2
    assert abs(len(out) - expected) <= 2


def test_resample_same_rate_mono_int16_passthrough():
    pcm = _pcm16(_sine_samples(1000))
    assert qv.resample_pcm16(pcm, 16000) == pcm[: len(pcm) // 2 * 2]


def test_resample_empty_input():
    assert qv.resample_pcm16(b"", 24000) == b""
    assert qv.resample_pcm16(None, 24000) == b""


def test_resample_bad_rates_raise():
    with pytest.raises(ValueError, match="positive"):
        qv.resample_pcm16(b"\x00\x00", 0)
    with pytest.raises(ValueError, match="positive"):
        qv.resample_pcm16(b"\x00\x00", 24000, 0)


def test_resample_unsupported_width_raises():
    with pytest.raises(ValueError, match="unsupported sample_width"):
        qv.resample_pcm16(b"\x00" * 8, 24000, sample_width=3)


# --------------------------------------------------------------------------
# resample_pcm16 — downmix + defensive widths
# --------------------------------------------------------------------------


def test_resample_stereo_mean_downmix():
    # 0.1 s @ 24 kHz stereo: left = +A, right = -A every pair => mean ~0 DC,
    # but with a varying signal the mean tracks the average of channels.
    n = 2400
    left = _sine_samples(n, freq=400.0)
    right = [0.0] * n
    inter = array.array("h")
    for l, r in zip(left, right):
        inter.append(int(l * 32767))
        inter.append(int(r * 32767))
    out = qv.resample_pcm16(inter.tobytes(), 24000, channels=2)
    n_dst = round(n * 16000 / 24000)
    assert len(out) == n_dst * 2
    raw = array.array("h")
    raw.frombytes(out)
    # mean of (sin, 0) = sin/2 -> peak ~half of the mono case
    peak = max(abs(s) for s in raw)
    assert 10000 < peak < 20000


def test_resample_int32_width_defensive():
    n = 2400
    ints = array.array("i", [int(s * 2**31 * 0.5) for s in _sine_samples(n, 400.0)])
    out = qv.resample_pcm16(ints.tobytes(), 24000, sample_width=4,
                            sample_type="int")
    raw = array.array("h")
    raw.frombytes(out)
    assert max(abs(s) for s in raw) > 10000
    assert len(out) == round(n * 16000 / 24000) * 2


def test_resample_float32_auto_detected():
    n = 2400
    floats = array.array("f", _sine_samples(n, 400.0))
    out = qv.resample_pcm16(floats.tobytes(), 24000, sample_width=4)
    # auto => every value in [-1,1] treated as float audio
    raw = array.array("h")
    raw.frombytes(out)
    assert max(abs(s) for s in raw) > 20000


def test_resample_float32_large_values_fall_back_to_int():
    n = 100
    big = array.array("f", [50000.0 + i for i in range(n)])  # NOT in [-1,1]
    out = qv.resample_pcm16(big.tobytes(), 24000, sample_width=4)
    assert len(out) > 0  # decoded as int32 bits; must not raise or NaN-poison


def test_resample_clamps_extremes():
    pcm = struct.pack("<4h", -32768, 32767, -32768, 32767)
    out = qv.resample_pcm16(pcm, 48000)
    raw = array.array("h")
    raw.frombytes(out)
    assert all(-32768 <= s <= 32767 for s in raw)


# --------------------------------------------------------------------------
# group_frames — batching rules identical to v0.1 send_voice
# --------------------------------------------------------------------------


def test_group_frames_empty():
    assert st.group_frames([]) == []


def test_group_frames_single_large_frame_closes_immediately():
    frames = [b"\x01" * 200]
    groups = st.group_frames(frames)
    assert groups == [frames]


def test_group_frames_min_bytes_rule_counts_prefixes():
    # 10-byte frames: +2 prefix each => 12 B per frame. The BATCH_MAX_FRAMES
    # cap (10) trips first (10*12=120 < 150), so the first group is exactly
    # the cap — use min_bytes below the cap threshold to exercise the byte rule:
    frames = [bytes([i % 251]) * 10 for i in range(40)]
    groups = st.group_frames(frames, max_frames=99)
    assert len(groups[0]) == 13  # 13*12=156 >= 150 first
    # every non-tail group satisfies >= min bytes OR == max frames
    for g in groups[:-1]:
        assert sum(len(f) + 2 for f in g) >= qv.BATCH_MIN_BYTES \
            or len(g) >= qv.BATCH_MAX_FRAMES
    # concatenation preserves order/content exactly
    assert [f for g in groups for f in g] == frames


def test_group_frames_max_frames_cap():
    # tiny frames never reach min_bytes -> cap at BATCH_MAX_FRAMES per group
    frames = [b"\x02" * 3 for i in range(25)]
    groups = st.group_frames(frames)
    assert all(len(g) <= qv.BATCH_MAX_FRAMES for g in groups)
    assert len(groups[0]) == qv.BATCH_MAX_FRAMES
    assert len(groups[-1]) == 25 - 2 * qv.BATCH_MAX_FRAMES  # short tail


def test_group_frames_custom_bounds():
    frames = [b"\x03" * 20] * 5
    groups = st.group_frames(frames, min_bytes=42, max_frames=2)
    assert [len(g) for g in groups] == [2, 2, 1]


# --------------------------------------------------------------------------
# paced_sleep — cancellable slices
# --------------------------------------------------------------------------


def test_paced_sleep_full_duration_without_cancel():
    async def run():
        t0 = time.monotonic()
        done = await st.paced_sleep(0.06)
        elapsed = time.monotonic() - t0
        assert done is True
        assert elapsed >= 0.055
    asyncio.run(run())


def test_paced_sleep_zero_or_negative_returns_immediately():
    async def run():
        assert await st.paced_sleep(0.0) is True
        assert await st.paced_sleep(-1.0) is True
        ev = asyncio.Event()
        ev.set()
        assert await st.paced_sleep(0.0, ev) is False  # cancel already set
    asyncio.run(run())


def test_paced_sleep_preset_cancel_aborts_fast():
    async def run():
        ev = asyncio.Event()
        ev.set()
        t0 = time.monotonic()
        assert await st.paced_sleep(5.0, ev) is False
        assert time.monotonic() - t0 < 1.0
    asyncio.run(run())


def test_paced_sleep_midflight_cancel_within_one_slice():
    async def run():
        ev = asyncio.Event()

        async def trip():
            await asyncio.sleep(0.05)
            ev.set()

        task = asyncio.create_task(trip())
        t0 = time.monotonic()
        assert await st.paced_sleep(2.0, ev, slice_s=0.025) is False
        elapsed = time.monotonic() - t0
        await task
        # abort latency bound: one slice past the cancel, not the full budget
        assert elapsed < 0.5
    asyncio.run(run())


def test_pace_slice_constant_is_small():
    assert 0 < st.PACE_SLICE_S <= 0.05
    assert st.BARGE_IN_GUARD_S == 0.25

# --------------------------------------------------------------------------
# StreamingPCM16Resampler — phase/byte continuity across odd-sized chunks
# --------------------------------------------------------------------------


def test_streaming_resampler_matches_whole_buffer_on_odd_chunks():
    """Provider PCM chunks are arbitrary byte counts (often odd). The streaming
    resampler must carry the trailing byte AND interpolation phase so the result
    is bit-identical to resampling the concatenated buffer in one pass."""
    n_src = 4410  # 0.1 s @ 44.1 kHz
    pcm = _pcm16(_sine_samples(n_src, freq=440.0))
    whole = qv.resample_pcm16(pcm, 44100, 16000)
    rs = qv.StreamingPCM16Resampler(44100, 16000)
    # deliberately odd, varying chunk sizes (1178, 1369, 889, ... = real Fish chunks)
    chunks: list[bytes] = []
    sizes = [1178, 1369, 889, 1363, 1369, 1369, 373]
    pos, i = 0, 0
    while pos < len(pcm):
        size = sizes[i % len(sizes)]
        chunks.append(pcm[pos:pos + size])
        pos += size
        i += 1
    streamed = b"".join(rs.feed(c) for c in chunks)
    assert streamed == whole
    assert len(streamed) == len(whole)


def test_streaming_resampler_is_not_stateless_per_chunk():
    """Regression: per-chunk stateless resampling misaligns after the first odd
    chunk and turns speech into loud noise (observed as Spixi call crackle)."""
    n_src = 8820  # 0.2 s @ 44.1 kHz
    pcm = _pcm16(_sine_samples(n_src, freq=440.0, amp=0.5))
    # split into odd-sized chunks
    chunks = [pcm[i:i + 1369] for i in range(0, len(pcm), 1369)]
    rs = qv.StreamingPCM16Resampler(44100, 16000)
    streamed = b"".join(rs.feed(c) for c in chunks)
    whole = qv.resample_pcm16(pcm, 44100, 16000)
    assert streamed == whole
    # the stateless per-chunk path must NOT equal whole (this is the old bug);
    # verify our fix is actually doing cross-chunk alignment.
    stateless = b"".join(qv.resample_pcm16(c, 44100, 16000) for c in chunks)
    assert streamed == whole
    assert stateless != whole
