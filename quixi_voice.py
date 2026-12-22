"""Audio helpers for the QuIXI Spixi VoIP bridge.

Opus framing follows Spixi's ``VoIP/OpusEncoder.cs`` / ``OpusDecoder.cs`` and Android
recorder: 16 kHz mono, 16-bit PCM, 20 ms frames (320 samples = 640 PCM bytes), every
wire Opus packet prefixed with a 2-byte little-endian int16 length; senders batch
frames until >= 150 bytes accumulated.

``opuslib`` (a ctypes wrapper around the system ``libopus.so.0``) is imported LAZILY
inside the codec properties/functions; when it or libopus is missing, :class:`OpusUnavailable`
is raised with an actionable message so calls degrade to a clean reject while text chat
keeps working.

Pure-logic parts (framing, WAV, VAD, ffmpeg decode) need no third-party imports.
"""

from __future__ import annotations

import asyncio
import io
import logging
import math
import os
import struct
import sys
import wave
from array import array
from typing import Iterable, Iterator, Optional

logger = logging.getLogger(__name__)

SAMPLE_RATE = 16000
CHANNELS = 1
FRAME_SAMPLES = 320  # 20 ms at 16 kHz
FRAME_BYTES = FRAME_SAMPLES * 2  # 640 bytes of s16le PCM per 20 ms frame
BATCH_MIN_BYTES = 150  # Spixi flushes buffered frames once >= 150 bytes accumulated
BATCH_MAX_FRAMES = 10  # recommended cap per appData message to stay small
FRAME_PACING_S = 0.02  # 20 ms per frame, real time


class OpusUnavailable(RuntimeError):
    """opuslib or the system libopus is missing at call time."""


# §8 decoder-desync row: skip at most N consecutive corrupt frames on one stream,
# then declare the stream desynced so the caller can hang up (type 31).
MAX_CONSECUTIVE_CORRUPT_FRAMES = 3


class CorruptStreamError(RuntimeError):
    """Too many consecutive Opus packets failed to decode — the stream is desynced.

    Raised by :meth:`SpixiOpusCodec.decode_payload` (via ``_decode_frame``) once
    ``MAX_CONSECUTIVE_CORRUPT_FRAMES`` corrupt frames have been seen in a row;
    the streak resets on any frame that decodes successfully.
    """


def _opus():
    """Lazy ``import opuslib`` with an actionable failure message."""
    try:
        import opuslib
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise OpusUnavailable(
            "pip install opuslib and system libopus (e.g. apt install libopus0)"
        ) from exc
    return opuslib


def pack_opus_frames(frames: Iterable[bytes]) -> bytes:
    """Concatenate Opus packets, each prefixed with a 2-byte LE int16 length (Spixi wire form)."""
    out = bytearray()
    for frame in frames:
        out += struct.pack("<h", len(frame))
        out += frame
    return bytes(out)


def iter_opus_frames(payload: bytes) -> Iterator[bytes]:
    """Yield length-prefixed Opus packets from an appData payload.

    Mirrors Spixi's decoder loop: continue while ``offset + 2 <= len`` and
    ``offset + size <= len``; stop at the first truncated frame.
    """
    offset = 0
    total = len(payload)
    while offset + 2 <= total:
        (size,) = struct.unpack_from("<h", payload, offset)
        offset += 2
        if size <= 0 or offset + size > total:
            break
        yield payload[offset : offset + size]
        offset += size


def pcm_to_wav_bytes(pcm: bytes, sample_rate: int = SAMPLE_RATE) -> bytes:
    """Wrap s16le mono PCM in a minimal RIFF/WAVE container."""
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(CHANNELS)
        wav.setsampwidth(2)
        wav.setframerate(sample_rate)
        wav.writeframes(pcm)
    return buffer.getvalue()


def frame_rms(pcm: bytes) -> float:
    """RMS energy of s16le little-endian PCM (int16 samples)."""
    count = len(pcm) // 2
    if count <= 0:
        return 0.0
    samples = array("h")
    samples.frombytes(pcm[: count * 2])
    if sys.byteorder == "big":
        samples.byteswap()
    return math.sqrt(sum(sample * sample for sample in samples) / count)


def resample_pcm16(pcm: bytes, src_rate: int, dst_rate: int = SAMPLE_RATE, *,
                   channels: int = 1, sample_width: int = 2,
                   sample_type: str = "auto") -> bytes:
    """Convert provider PCM to ``dst_rate`` Hz mono s16le for the Spixi VoIP downlink
    (PLAN-V0.2 §A.3; pure Python — no numpy, import-light stays).

    Defensive width handling even though ``AudioFormat`` normally declares int16:
    ``sample_width`` 2 => int16 LE; 4 => int32 LE or float32 (``sample_type="auto"``
    picks float32 only when every value, reinterpreted from the raw bytes, looks like
    normalized audio in [-1, 1] — otherwise int32). Stereo-or-wider input is mean-
    downmixed to mono. Resampling is linear interpolation with rounding; an odd
    trailing byte is ignored, and ``src_rate == dst_rate`` mono int16 passes through.
    """
    text_len = len(pcm or b"")
    if text_len == 0:
        return b""
    src_rate = int(src_rate or 0)
    dst_rate = int(dst_rate or 0)
    if src_rate <= 0 or dst_rate <= 0:
        raise ValueError("resample_pcm16: sample rates must be positive")
    width = int(sample_width or 2)
    chans = max(1, int(channels or 1))

    # -- decode to a normalized float list in [-1, 1] -------------------------------
    floats: list[float] = []
    if width == 2:
        raw = array("h")
        raw.frombytes(pcm[: text_len // 2 * 2])
        if sys.byteorder == "big":
            raw.byteswap()
        floats = [s / 32768.0 for s in raw]
    elif width == 4:
        ints = array("i")
        floats_f = array("f")
        ints.frombytes(pcm[: text_len // 4 * 4])
        floats_f.frombytes(pcm[: text_len // 4 * 4])
        if sys.byteorder == "big":
            ints.byteswap()
            floats_f.byteswap()
        kind = sample_type
        if kind == "auto":
            kind = ("float" if floats_f
                    and all(-1.0 <= f <= 1.0 for f in floats_f) else "int")
        if kind == "float":
            floats = [max(-1.0, min(1.0, f)) for f in floats_f]
        else:
            floats = [i / 2147483648.0 for i in ints]
    else:
        raise ValueError(f"resample_pcm16: unsupported sample_width {width}")

    # -- mean downmix to mono --------------------------------------------------------
    if chans > 1:
        mono = []
        for j in range(len(floats) // chans):
            group = floats[j * chans:(j + 1) * chans]
            mono.append(sum(group) / len(group))
        floats = mono
    if not floats:
        return b""

    # -- fast path: nothing to do ----------------------------------------------------
    if src_rate == dst_rate and width == 2 and chans == 1:
        return pcm[: text_len // 2 * 2]

    # -- linear-interpolation resample with rounding ----------------------------------
    n_src = len(floats)
    n_dst = max(1, int(round(n_src * dst_rate / src_rate)))
    scale = src_rate / dst_rate
    out = array("h", bytes(2 * n_dst))  # n_dst zeroed int16 slots
    last = n_src - 1
    for i in range(n_dst):
        pos = i * scale
        i0 = int(pos)
        if i0 > last:
            i0 = last
        i1 = i0 + 1 if i0 < last else last
        frac = pos - i0
        value = floats[i0] + (floats[i1] - floats[i0]) * frac
        iv = int(round(value * 32767.0))
        out[i] = max(-32768, min(32767, iv))
    if sys.byteorder == "big":
        out.byteswap()
    return out.tobytes()


class StreamingPCM16Resampler:
    """Stateful streaming resampler for provider PCM chunks → 16 kHz mono s16le.

    ``resample_pcm16`` is stateless: it ignores an odd trailing byte and rounds each
    chunk's output length independently. Provider streaming chunks are arbitrary byte
    counts (Fish S3 Pro emits mostly odd-sized 44.1 kHz chunks like 1369 bytes), so a
    per-chunk stateless resample drops one byte at every odd chunk boundary and byte-
    misaligns the entire rest of the stream — producing loud crackle/noise. This class
    carries the incomplete sample bytes AND the fractional interpolation position across
    chunks, so chunk boundaries are inaudible and sample-rate conversion stays phase-
    continuous.
    """

    def __init__(self, src_rate: int, dst_rate: int = SAMPLE_RATE, *,
                 channels: int = 1, sample_width: int = 2,
                 sample_type: str = "auto") -> None:
        self.src_rate = int(src_rate or 0)
        self.dst_rate = int(dst_rate or 0)
        if self.src_rate <= 0 or self.dst_rate <= 0:
            raise ValueError("StreamingPCM16Resampler: sample rates must be positive")
        self.channels = max(1, int(channels or 1))
        self.width = int(sample_width or 2)
        self.sample_type = sample_type
        self._frame_bytes = self.width * self.channels
        self._passthrough = (self.src_rate == self.dst_rate and self.width == 2
                             and self.channels == 1)
        self._scale = self.src_rate / self.dst_rate
        self._carry = b""
        self._buf: list[float] = []
        self._buf_start = 0
        self._prev = 0.0
        self._total = 0
        self._out_i = 0

    def _decode(self, raw: bytes) -> list[float]:
        if self.width == 2:
            arr = array("h")
            arr.frombytes(raw)
            if sys.byteorder == "big":
                arr.byteswap()
            floats = [s / 32768.0 for s in arr]
        elif self.width == 4:
            ints = array("i")
            fs = array("f")
            ints.frombytes(raw)
            fs.frombytes(raw)
            if sys.byteorder == "big":
                ints.byteswap()
                fs.byteswap()
            kind = self.sample_type
            if kind == "auto":
                kind = "float" if fs and all(-1.0 <= f <= 1.0 for f in fs) else "int"
            floats = ([max(-1.0, min(1.0, f)) for f in fs] if kind == "float"
                      else [i / 2147483648.0 for i in ints])
        else:
            raise ValueError(f"StreamingPCM16Resampler: unsupported sample_width {self.width}")
        if self.channels > 1:
            mono = []
            for j in range(len(floats) // self.channels):
                grp = floats[j * self.channels:(j + 1) * self.channels]
                mono.append(sum(grp) / len(grp))
            floats = mono
        return floats

    def _sample_at(self, idx: int) -> float:
        if idx < self._buf_start:
            return self._prev if idx == self._buf_start - 1 else 0.0
        j = idx - self._buf_start
        return self._buf[j] if 0 <= j < len(self._buf) else 0.0

    def feed(self, chunk: bytes) -> bytes:
        if not chunk:
            return b""
        data = self._carry + bytes(chunk)
        usable = len(data) - (len(data) % self._frame_bytes)
        self._carry = data[usable:]
        if usable <= 0:
            return b""
        body = data[:usable]
        if self._passthrough:
            return body
        samples = self._decode(body)
        if not samples:
            return b""
        self._buf.extend(samples)
        self._total += len(samples)
        out = array("h")
        scale = self._scale
        while True:
            pos = self._out_i * scale
            i0 = int(pos)
            i1 = i0 + 1
            if i1 >= self._total:
                break
            x0 = self._sample_at(i0)
            x1 = self._sample_at(i1)
            value = x0 + (x1 - x0) * (pos - i0)
            iv = int(round(value * 32767.0))
            out.append(max(-32768, min(32767, iv)))
            self._out_i += 1
        # Drop input samples no longer needed by future interpolation positions;
        # keep the sample just before the window as the interpolation anchor.
        keep_global = max(0, int(self._out_i * scale))
        drop = keep_global - self._buf_start
        if drop > 0 and drop < len(self._buf):
            self._prev = self._buf[drop - 1]
            del self._buf[:drop]
            self._buf_start += drop
        if sys.byteorder == "big":
            out.byteswap()
        return out.tobytes()


class EnergyVad:
    """Energy-threshold voice activity detector over s16le mono PCM.

    Speech starts when a frame's RMS >= ``threshold``; it ends when the RMS stays below
    the threshold for ``silence_ms`` AND the utterance lasted at least ``min_speech_ms``
    (shorter blips are discarded). ``max_utterance_s`` force-finalizes a long utterance.
    :meth:`feed` returns the list of finalized utterance PCM blobs (usually empty).
    """

    def __init__(
        self,
        threshold: int = 600,
        silence_ms: int = 800,
        min_speech_ms: int = 300,
        max_utterance_s: int = 30,
        frame_ms: int = 20,
        sample_rate: int = SAMPLE_RATE,
        barge_in_gap_ms: int = 180,
    ) -> None:
        self.threshold = int(threshold)
        self.silence_ms = int(silence_ms)
        self.min_speech_ms = int(min_speech_ms)
        self.max_ms = int(max_utterance_s) * 1000
        self.sample_rate = int(sample_rate)
        self.frame_ms = int(frame_ms)
        self.frame_bytes = int(sample_rate * frame_ms / 1000) * 2
        self.barge_in_gap_ms = int(barge_in_gap_ms)
        self._buffer = b""
        self._in_speech = False
        self._speech_pcm = b""
        self._speech_ms = 0
        self._voiced_ms = 0
        self._silence_run_ms = 0
        # Contiguous-speech tracking for barge-in: short noise impulses
        # (table taps, clicks, taps on the phone) reset after a brief gap instead
        # of accumulating toward the barge-in threshold over time.
        self._recent_voiced_ms = 0
        self._recent_gap_ms = 0

    @property
    def voiced_ms(self) -> float:
        """Voiced duration accumulated so far in the CURRENT utterance attempt.

        Exposed for the barge-in playback probe (PLAN-V0.2 §B.1): sustained peer
        speech is ``voiced_ms >= min_speech_ms`` without waiting for end-of-speech."""
        return float(self._voiced_ms)

    @property
    def recent_voiced_ms(self) -> float:
        """Voiced duration in the current CONTIGUOUS speech run (gaps up to
        ``barge_in_gap_ms`` tolerated, longer silence resets it). Used by the
        barge-in probe so a transient tap/click can never accumulate into an
        interrupt — real speech must stay voiced for the full barge-in window."""
        return float(self._recent_voiced_ms)

    def feed(self, pcm: bytes) -> list[bytes]:
        """Feed decoded PCM; returns finalized utterances (each a s16le PCM blob)."""
        self._buffer += pcm
        finalized: list[bytes] = []
        while len(self._buffer) >= self.frame_bytes:
            frame = self._buffer[: self.frame_bytes]
            self._buffer = self._buffer[self.frame_bytes :]
            utterance = self._feed_frame(frame)
            if utterance:
                finalized.append(utterance)
        return finalized

    def _feed_frame(self, frame: bytes) -> Optional[bytes]:
        frame_ms = int(len(frame) * 1000 / (self.sample_rate * 2))
        rms = frame_rms(frame)
        if rms >= self.threshold:
            self._recent_voiced_ms += frame_ms
            self._recent_gap_ms = 0
        else:
            self._recent_gap_ms += frame_ms
            if self._recent_gap_ms >= self.barge_in_gap_ms:
                self._recent_voiced_ms = 0
        if not self._in_speech:
            if rms >= self.threshold:
                self._in_speech = True
                self._speech_pcm = frame
                self._speech_ms = frame_ms
                self._voiced_ms = frame_ms
                self._silence_run_ms = 0
            return None
        self._speech_pcm += frame
        self._speech_ms += frame_ms
        if rms >= self.threshold:
            self._voiced_ms += frame_ms
            self._silence_run_ms = 0
        else:
            self._silence_run_ms += frame_ms
        if self._speech_ms >= self.max_ms:
            return self._finalize()
        if self._silence_run_ms >= self.silence_ms:
            # min_speech_ms must judge VOICED duration only: _speech_ms includes
            # the trailing silence run, which would always outgrow the threshold
            # (silence_ms >= min_speech_ms) and let short blips through.
            if self._voiced_ms >= self.min_speech_ms:
                return self._finalize()
            self._discard()
        return None

    def _finalize(self) -> Optional[bytes]:
        pcm = self._speech_pcm
        self._discard()
        return pcm or None

    def _discard(self) -> None:
        self._in_speech = False
        self._speech_pcm = b""
        self._speech_ms = 0
        self._voiced_ms = 0
        self._silence_run_ms = 0
        self._recent_voiced_ms = 0
        self._recent_gap_ms = 0

    def flush(self) -> Optional[bytes]:
        """Finalize the in-progress utterance (if speech started); otherwise None."""
        if self._in_speech and self._speech_pcm:
            pcm = self._speech_pcm
            self._discard()
            return pcm
        self._discard()
        return None

    def reset(self) -> None:
        """Drop any buffered/partial state (used between spoken turns)."""
        self._buffer = b""
        self._discard()


class SpixiOpusCodec:
    """Spixi-compatible Opus encoder/decoder: 16 kHz mono, 20 ms frames, ``<h`` length prefixes."""

    def __init__(self) -> None:
        self._encoder = None
        self._decoder = None
        self._pending = b""
        self._corrupt_streak = 0

    @property
    def encoder(self):
        if self._encoder is None:
            opuslib = _opus()
            encoder = opuslib.Encoder(SAMPLE_RATE, CHANNELS, opuslib.APPLICATION_VOIP)
            try:
                encoder.bitrate = 24000
            except Exception:
                pass  # opuslib builds differ; bitrate is an optimization, not a requirement
            self._encoder = encoder
        return self._encoder

    @property
    def decoder(self):
        if self._decoder is None:
            opuslib = _opus()
            self._decoder = opuslib.Decoder(SAMPLE_RATE, CHANNELS)
        return self._decoder

    def encode_pcm(self, pcm: bytes) -> list[bytes]:
        """Buffer partial chunks; return one Opus packet per complete 20 ms (640-byte) frame."""
        self._pending += pcm
        packets: list[bytes] = []
        while len(self._pending) >= FRAME_BYTES:
            frame = self._pending[:FRAME_BYTES]
            self._pending = self._pending[FRAME_BYTES:]
            packets.append(self.encoder.encode(frame, FRAME_SAMPLES))
        return packets

    def flush(self) -> list[bytes]:
        """Zero-pad the pending partial frame, encode it, and clear the buffer."""
        if not self._pending:
            return []
        frame = self._pending + b"\x00" * (FRAME_BYTES - len(self._pending))
        self._pending = b""
        return [self.encoder.encode(frame, FRAME_SAMPLES)]

    def discard_pending(self) -> None:
        """Drop the buffered partial-frame carry WITHOUT encoding it.

        Used on abort/barge-in (PLAN-V0.2 §A.2/§B.2): stale tail audio must never
        leak into the next playback session."""
        self._pending = b""

    def decode_payload(self, payload: bytes) -> bytes:
        """Decode a Spixi appData payload (concatenated ``<h``-prefixed Opus packets) to s16le PCM.

        Raises :class:`CorruptStreamError` after ``MAX_CONSECUTIVE_CORRUPT_FRAMES``
        consecutive frames fail to decode (bounded skip per ARCH-CONTRACT §8).
        """
        out = bytearray()
        for frame in iter_opus_frames(payload):
            out += self._decode_frame(frame)
        return bytes(out)

    def _decode_frame(self, frame: bytes) -> bytes:
        for frame_samples in (FRAME_SAMPLES, 160, 480, 960):
            try:
                decoded = self.decoder.decode(frame, frame_samples)
            except Exception:
                continue
            if decoded:
                self._corrupt_streak = 0  # any valid frame resets the desync streak
                return decoded
        self._corrupt_streak += 1
        logger.warning("quixi: skipping corrupt opus frame (%d bytes, streak %d/%d)",
                       len(frame), self._corrupt_streak, MAX_CONSECUTIVE_CORRUPT_FRAMES)
        if self._corrupt_streak >= MAX_CONSECUTIVE_CORRUPT_FRAMES:
            raise CorruptStreamError(
                f"{self._corrupt_streak} consecutive corrupt opus frames — stream desynced"
            )
        return b""


async def decode_audio_file_to_pcm16k(path: str) -> bytes:
    """Decode any audio file to 16 kHz mono s16le PCM via an ffmpeg subprocess.

    Raises ``RuntimeError`` on a nonzero ffmpeg exit; kills the process on the 60 s timeout.

    L4 hardening: the path is resolved through ``os.path.realpath`` and must come
    out absolute and option-like-free (no leading ``-``) before it reaches the
    exec argv — arg-list only, never a shell, so user-controlled strings can
    never be interpreted as ffmpeg flags.
    """
    text = str(path or "").strip()
    if not text:
        raise RuntimeError("decode_audio_file_to_pcm16k: empty audio path")
    resolved = os.path.realpath(text)
    if not os.path.isabs(resolved) or resolved.startswith("-"):
        raise RuntimeError(
            f"decode_audio_file_to_pcm16k: an absolute filesystem path is required, got {text!r}")
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg",
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-i",
        resolved,
        "-f",
        "s16le",
        "-acodec",
        "pcm_s16le",
        "-ar",
        "16000",
        "-ac",
        "1",
        "pipe:1",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=60)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise RuntimeError(f"ffmpeg decode timed out after 60s: {path}")
    if proc.returncode != 0:
        detail = (stderr or b"").decode("utf-8", "replace").strip()
        raise RuntimeError(f"ffmpeg decode failed (exit {proc.returncode}): {detail or path}")
    return stdout