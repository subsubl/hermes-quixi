"""Streaming-TTS plumbing for the QuIXI adapter (PLAN-V0.2 §A).

Kept out of ``adapter.py`` on purpose: the Spixi stream handle (interop-compatible
with the gateway's ``StreamingTTSHandle`` contract — the consumer only ever touches
``.audible`` / ``.aborted`` and passes the handle back opaquely), the frame batching
rules shared with the v0.1 whole-file path (``>=BATCH_MIN_BYTES`` / ``<=BATCH_MAX_FRAMES``)
and the cancellable 20 ms-per-frame pacing sleep used by BOTH ``send_voice`` and
``write_streaming_tts`` (PLAN T3: one pacing implementation, one cadence discipline).
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Iterable, Optional

from .quixi_voice import BATCH_MAX_FRAMES, BATCH_MIN_BYTES

logger = logging.getLogger(__name__)

# Barge-in echo-guard default (PLAN §B.3): detection is suppressed for this long after
# our first outbound audio frame — our own speech can leak into the peer's mic and back
# (the Spixi link has NO echo cancellation). Configurable via QUIXI_VOICE_BARGE_IN_GUARD_S.
BARGE_IN_GUARD_S = 0.25

# Pacing sleep granularity: the abort/barge-in latency bound is one slice, so a cancel
# never waits out a full multi-second playback stretch (§A.2 "cancelable slices").
PACE_SLICE_S = 0.025

# Slight send-ahead target so the Spixi phone's AudioTrack always has queued PCM:
# REST latency is paid from this cushion instead of stretching the 20 ms-per-frame
# timeline (sleeping *after* each send made arrival slower than real time → crackle).
PLAYBACK_PREBUFFER_S = 0.25


try:  # production: inherit the real core handle so any isinstance/type checks interop
    # Public core surface: gateway.platforms.base RE-EXPORTS StreamingTTSHandle (verified
    # base.py:443), so we import from there instead of the private base_streaming_tts
    # submodule (Metis validator caution — keeps 'hermes plugins validate' free of
    # private-core-import findings while remaining the very same class object).
    from gateway.platforms.base import StreamingTTSHandle as _CoreHandle
except Exception:  # bare checkout / CLI discovery without the gateway stack importable
    @dataclass
    class _CoreHandle:  # stand-in mirroring gateway.platforms.base.StreamingTTSHandle
        """Opaque handle fields the gateway consumer relies on (chat_id/audio_format/
        audible/aborted); redefined locally when the core module is not importable."""

        chat_id: str = ""
        audio_format: Any = None
        audible: bool = False
        aborted: bool = False


@dataclass
class SpixiStreamHandle(_CoreHandle):
    """One open streaming-TTS session for a Spixi VoIP call (PLUGIN-side state).

    ``call`` is the adapter's ``ActiveCall`` (duck-typed to keep this module
    import-light); ``abort_event`` wakes any in-flight pacing slice immediately so
    abort/barge-in stops audio within one slice. ``finished`` makes
    finish/abort idempotent (§B.4: flag flips happen exactly once).
    """

    call: Any = None
    abort_event: Optional[asyncio.Event] = None
    finished: bool = False
    metadata: Any = None
    resampler: Any = None  # StreamingPCM16Resampler (phase-continuous across chunks)


def group_frames(frames: Iterable[bytes], *, min_bytes: int = BATCH_MIN_BYTES,
                 max_frames: int = BATCH_MAX_FRAMES) -> list[list[bytes]]:
    """Batch encoded Opus packets EXACTLY like the v0.1 ``send_voice`` loop did:
    accumulate until a group reaches ``min_bytes`` (counting each packet's 2-byte
    length prefix) OR ``max_frames`` packets; a shorter tail group closes the list.
    The two rules are DISJUNCTIVE per PLAN §A (batch ≥150 B / ≤10 frames) and verified
    against tests/test_v02_resample.py: with typical 20 ms Opus payloads (~40–100 B)
    the SIZE rule dominates (flush at 2–4 frames), while the COUNT cap only binds tiny
    frames — it is the intentional latency/silence bound, not a bug (verification
    finding 4 decision: LEAVE AS-IS). Shared by whole-file and streaming sends so
    Spixi's jitter buffer sees one cadence discipline on both paths."""
    batches: list[list[bytes]] = []
    batch: list[bytes] = []
    size = 0
    for frame in frames:
        batch.append(frame)
        size += len(frame) + 2  # 2-byte length prefix per packet
        if size >= min_bytes or len(batch) >= max_frames:
            batches.append(batch)
            batch, size = [], 0
    if batch:
        batches.append(batch)
    return batches


async def paced_sleep(seconds: float, cancel: Optional[asyncio.Event] = None,
                      slice_s: float = PACE_SLICE_S) -> bool:
    """Sleep ``seconds`` in cancellable slices at the 20 ms/frame playback cadence.

    Returns True when the full duration elapsed, False as soon as ``cancel`` fires
    (checked every ``slice_s``; an unset event with no timeout budget simply sleeps).
    Never blocks longer than one slice past a cancel — abort stays fast (§A.2)."""
    remaining = float(seconds)
    if remaining <= 0.0:
        return cancel is None or not cancel.is_set()
    while remaining > 1e-9:
        step = min(remaining, slice_s if slice_s > 0 else remaining)
        if cancel is not None:
            try:
                await asyncio.wait_for(cancel.wait(), timeout=step)
                return False  # cancelled mid-slice
            except asyncio.TimeoutError:
                pass  # slice elapsed without a cancel — continue pacing
        else:
            await asyncio.sleep(step)
        remaining -= step
    return True
