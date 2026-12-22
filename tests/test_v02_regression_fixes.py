"""v0.2.0 pre-release regression tests for the three Daedalus fixes landed after
the v0.2.0 verification pass. Hermetic: no network, no long sleeps, module
constants monkeypatched where a real-sized bound would otherwise dominate.

Fix 1 — streaming_tts.py no private core import (Metis validator caution):
  * static AST scan: NO ``base_streaming_tts`` import anywhere in the plugin's
    production modules; the public re-export ``gateway.platforms.base`` is used
  * subprocess probe A: fresh-interpreter import of streaming_tts + adapter
    succeeds and ``_CoreHandle`` IS ``gateway.platforms.base.StreamingTTSHandle``
    (the very same class object, via the public surface)
  * subprocess probe B: with ``gateway.platforms.base`` blocked, the module
    still imports (local duck-typed stand-in keeps chat_id/audio_format/
    audible/aborted) and the adapter seam methods remain present/callable

Fix 2 — Teto MEDIUM-1: ParityTracker.chat_stream assembly byte cap
  (STREAM_BUF_MAX_BYTES = 1 MiB, UTF-8 BYTES not characters):
  * overflow drops the whole stream record, logs a bounded audit event, and
    leaves a tombstone that suppresses every later fragment/FINAL for that id
  * multi-byte UTF-8 counted by encoded length (CJK chunk proves it)
  * exact-fit boundary (== cap) is NOT dropped; a healthy stream just under
    the cap still assembles and emits its FINAL exactly once
  * sequence dedup and the emitted-finals guard remain intact with the cap
    active; tombstone memory bounded by EMITTED_FINALS_MAX
  * one real-1-MiB test crosses the actual default cap (65 x 16 KiB parts)

Fix 3 — Teto MEDIUM-2: files_transfer unaccepted-offer TTL (OFFER_EXPIRE_S=***
  * reap() expires an OFFERED inbound offer past the TTL: TIMED_OUT result,
    registry slot released, no temp file ever created, late wire messages for
    the expired uid ignored, quixi_accept_file reports "no pending offer"
  * ONE reap() pass leaves a young OFFER, a RECEIVING transfer and an outbound
    HEADER_SENT transfer completely untouched (branches coexist)
  * the inbound stall re-request branch (§D.3 retry budget) still fires next
    to the new expiry branch
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import os
import subprocess
import sys
import time
import uuid

import pytest

import adapter as qa
from hermes_quixi import files_transfer as ft
from hermes_quixi import quixi_protocol as qp
from hermes_quixi import spixi_parity as sp
from hermes_quixi import streaming_tts as st

PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
PLUGIN_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _hermes_core() -> str:
    cand = os.environ.get("HERMES_AGENT_DIR") or os.path.expanduser(
        "~/.hermes/hermes-agent")
    if os.path.isfile(os.path.join(cand, "gateway", "config.py")):
        return cand
    raise RuntimeError(f"hermes core not found at {cand}")


CORE = _hermes_core()


# ---------------------------------------------------------------------------
# Fix 1 — no private core import in streaming_tts
# ---------------------------------------------------------------------------


def _import_nodes(path: str):
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    mods = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods.extend(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                mods.append(node.module)
    return mods


@pytest.mark.parametrize("rel", ["streaming_tts.py", "adapter.py", "files_transfer.py",
                                 "spixi_parity.py", "tools.py", "quixi_voice.py",
                                 "quixi_protocol.py", "quixi_client.py", "config.py"])
def test_no_private_core_imports_static(rel):
    """Validator rule: no production module imports the PRIVATE core submodule
    gateway.platforms.base_streaming_tts (comments mentioning it are fine —
    only actual import statements are scanned)."""
    mods = _import_nodes(os.path.join(PLUGIN_ROOT, rel))
    bad = [m for m in mods if "base_streaming_tts" in m]
    assert not bad, f"{rel} imports private core module(s): {bad}"


def test_streaming_tts_uses_public_reexport():
    """The positive counterpart: streaming_tts.py imports StreamingTTSHandle
    from the PUBLIC gateway.platforms.base surface (inside its guarded try)."""
    mods = _import_nodes(os.path.join(PLUGIN_ROOT, "streaming_tts.py"))
    assert "gateway.platforms.base" in mods


def _probe(script: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True,
        timeout=180, cwd=PLUGIN_ROOT,
        env={**os.environ, "PYTHONPATH": ""})


_PROBE_HEADER = f"""
import os, sys, types
CORE = {CORE!r}
ROOT = {PLUGIN_ROOT!r}
sys.path[:] = [p for p in sys.path
               if os.path.realpath(p or os.getcwd()) not in (os.path.realpath(CORE), os.path.realpath(ROOT))]
sys.path.insert(0, CORE)
sys.path.append(ROOT)
pkg = types.ModuleType("hermes_quixi")
pkg.__path__ = [ROOT]
sys.modules["hermes_quixi"] = pkg
"""


def test_clean_import_and_public_identity_subprocess():
    """Fresh interpreter: streaming_tts + adapter import cleanly (this is what
    the Metis validator/import scan exercises) and the handle base class is
    the SAME object the public core surface re-exports."""
    r = _probe(_PROBE_HEADER + """
import hermes_quixi.streaming_tts as st
import gateway.platforms.base as gb
assert st._CoreHandle is gb.StreamingTTSHandle, "not the public re-export object"
h = st.SpixiStreamHandle(chat_id="c", audio_format=None, audible=True)
assert isinstance(h, gb.StreamingTTSHandle)
import adapter
for m in ("supports_streaming_tts", "begin_streaming_tts", "write_streaming_tts",
          "finish_streaming_tts", "abort_streaming_tts"):
    assert callable(getattr(adapter.QuixiAdapter, m)), m
print("PROBE-A-OK")
""")
    assert r.returncode == 0 and "PROBE-A-OK" in r.stdout, r.stderr[-2000:]


def test_fallback_without_core_subprocess(monkeypatch):
    """With gateway.platforms.base made unimportable, streaming_tts still
    imports: the local duck-typed stand-in carries the consumer-visible fields
    and the abort flag flips (consumer only ever touches .audible/.aborted)."""
    r = _probe(_PROBE_HEADER + """
sys.modules["gateway.platforms.base"] = None   # forces ImportError on import-from
import hermes_quixi.streaming_tts as st
assert st._CoreHandle.__module__ == "hermes_quixi.streaming_tts", st._CoreHandle.__module__
h = st.SpixiStreamHandle(chat_id="peer-x")
assert (h.chat_id, h.audio_format, h.audible, h.aborted) == ("peer-x", None, False, False)
h.aborted = True
assert h.aborted is True
g = st.group_frames([b"\\x01\\x02\\x03\\x04"], min_bytes=2, max_frames=10)
assert g == [[b"\\x01\\x02\\x03\\x04"]]
print("PROBE-B-OK")
""")
    assert r.returncode == 0 and "PROBE-B-OK" in r.stdout, r.stderr[-2000:]


def test_adapter_streaming_seam_contract_in_process():
    """The five adapter streaming-seam hooks exist with the right sync/async
    shapes (supports_* is sync; begin/write/finish/abort are coroutines)."""
    cls = qa.QuixiAdapter
    assert inspect.isroutine(cls.supports_streaming_tts)
    for name in ("begin_streaming_tts", "write_streaming_tts",
                 "finish_streaming_tts", "abort_streaming_tts"):
        fn = getattr(cls, name, None)
        assert callable(fn), name
        assert inspect.iscoroutinefunction(fn), f"{name} must be async"


# ---------------------------------------------------------------------------
# Fix 2 — ParityTracker.chat_stream byte cap (Teto MEDIUM-1)
# ---------------------------------------------------------------------------


def _tracker(tmp_path) -> sp.ParityTracker:
    return sp.ParityTracker(files_dir=str(tmp_path))


def _cs(mid: bytes, text: str, seq: int, final: bool) -> qp.ChatStreamInfo:
    return qp.ChatStreamInfo(message_id=mid, message=text, sequence=seq,
                             is_stream=not final)


def _kinds(t: sp.ParityTracker, kind: str) -> list[dict]:
    return [e for e in t.list_events(limit=200) if e["kind"] == kind]


def test_stream_buf_cap_default_is_one_mib():
    assert sp.STREAM_BUF_MAX_BYTES == 1024 * 1024


def test_multibyte_overflow_drops_record_warns_and_tombstones(tmp_path, monkeypatch):
    """Cap counted in UTF-8 BYTES: 3-char CJK chunks are 9 bytes each. With a
    12-byte cap the first fits, the second must DROP the whole record."""
    monkeypatch.setattr(sp, "STREAM_BUF_MAX_BYTES", 12)
    t = _tracker(tmp_path)
    mid = uuid.uuid4().bytes[:8]
    key = (qp.normalize_address(PEER), 0, mid.hex())
    # part 1: 9 bytes -> buffered, no event yet
    assert t.chat_stream(PEER, 0, _cs(mid, "你好世", 1, final=False)) is None
    assert key in t._streams and t._streams[key]["nbytes"] == 9
    assert _kinds(t, "chat_stream_dropped") == []
    # part 2: 9 more bytes -> 18 > 12 => drop. (Character counting would have
    # seen 3+3=6 <= 12 and kept buffering — this distinguishes the two.)
    assert t.chat_stream(PEER, 0, _cs(mid, "再见了", 2, final=False)) is None
    assert key not in t._streams, "overflow must release the assembly slot"
    assert key in t._dropped_streams, "tombstone required"
    dropped = _kinds(t, "chat_stream_dropped")
    assert len(dropped) == 1
    assert dropped[0]["buffered_bytes"] == 9
    assert dropped[0]["message_id"] == mid.hex()
    # tombstone suppresses EVERY later fragment and the FINAL for the same id
    assert t.chat_stream(PEER, 0, _cs(mid, "更多", 3, final=False)) is None
    assert t.chat_stream(PEER, 0, _cs(mid, "", 4, final=True)) is None
    assert key not in t._streams and key not in t._emitted_finals
    assert _kinds(t, "chat_stream_final") == []
    # a DIFFERENT stream id is unaffected
    mid2 = uuid.uuid4().bytes[:8]
    assert t.chat_stream(PEER, 0, _cs(mid2, "ok", 1, final=False)) is None
    assert t.chat_stream(PEER, 0, _cs(mid2, "", 2, final=True)) is not None


def test_single_multibyte_chunk_over_cap_drops_immediately(tmp_path, monkeypatch):
    monkeypatch.setattr(sp, "STREAM_BUF_MAX_BYTES", 5)
    t = _tracker(tmp_path)
    mid = uuid.uuid4().bytes[:8]
    # "你好" = 6 UTF-8 bytes > 5-byte cap on the FIRST part
    assert t.chat_stream(PEER, 0, _cs(mid, "你好", 1, final=False)) is None
    key = (qp.normalize_address(PEER), 0, mid.hex())
    assert key not in t._streams and key in t._dropped_streams
    assert len(_kinds(t, "chat_stream_dropped")) == 1


def test_exact_fit_boundary_not_dropped_and_healthy_final_emits_once(
        tmp_path, monkeypatch):
    """Boundary: nbytes + chunk == cap is ACCEPTED (strict >). A healthy stream
    just under the cap still assembles and emits its FINAL exactly once."""
    monkeypatch.setattr(sp, "STREAM_BUF_MAX_BYTES", 10)
    t = _tracker(tmp_path)
    mid = uuid.uuid4().bytes[:8]
    assert t.chat_stream(PEER, 0, _cs(mid, "abcde", 1, final=False)) is None
    assert t.chat_stream(PEER, 0, _cs(mid, "fghij", 2, final=False)) is None  # == cap, kept
    key = (qp.normalize_address(PEER), 0, mid.hex())
    assert key in t._streams and t._streams[key]["nbytes"] == 10
    out = t.chat_stream(PEER, 0, _cs(mid, "", 3, final=True))
    assert out is not None and out["text"] == "abcdefghij"
    assert out["meta"]["quixi_chat_stream"] is True and out["meta"]["parts"] == 3
    assert key not in t._streams and key in t._emitted_finals
    assert len(_kinds(t, "chat_stream_final")) == 1
    # duplicate final suppressed by the emitted-finals guard (unchanged behavior)
    assert t.chat_stream(PEER, 0, _cs(mid, "", 3, final=True)) is None
    assert len(_kinds(t, "chat_stream_final")) == 1


def test_sequence_dedup_intact_with_cap_active(tmp_path, monkeypatch):
    monkeypatch.setattr(sp, "STREAM_BUF_MAX_BYTES", 64)
    t = _tracker(tmp_path)
    mid = uuid.uuid4().bytes[:8]
    key = (qp.normalize_address(PEER), 0, mid.hex())
    assert t.chat_stream(PEER, 0, _cs(mid, "aa", 1, final=False)) is None
    # replayed/stale sequences: skipped, buffer + counters untouched
    t.chat_stream(PEER, 0, _cs(mid, "aa", 1, final=False))
    t.chat_stream(PEER, 0, _cs(mid, "stale", 0, final=False))
    assert t._streams[key]["nbytes"] == 2 and t._streams[key]["parts"] == 1
    assert t.chat_stream(PEER, 0, _cs(mid, "bb", 2, final=False)) is None
    out = t.chat_stream(PEER, 0, _cs(mid, "", 3, final=True))
    assert out is not None and out["text"] == "aabb"
    assert out["meta"]["sequence"] == 3 and out["meta"]["parts"] == 3


def test_tombstone_memory_bounded_by_emitted_finals_max(tmp_path, monkeypatch):
    monkeypatch.setattr(sp, "STREAM_BUF_MAX_BYTES", 1)
    monkeypatch.setattr(sp, "EMITTED_FINALS_MAX", 3)
    t = _tracker(tmp_path)
    for i in range(6):
        mid = uuid.uuid4().bytes[:8]
        # every part is 1 byte; cap=1 means ANY second byte drops, and even a
        # lone 2-byte first part drops immediately
        t.chat_stream(PEER, 0, _cs(mid, "xy", i + 1, final=False))
    assert len(t._dropped_streams) <= 3
    assert len(_kinds(t, "chat_stream_dropped")) >= 4  # audit events still recorded


def test_real_one_mib_cap_crossed_then_final_suppressed(tmp_path):
    """No monkeypatching: cross the REAL 1 MiB default with 16 KiB parts."""
    t = _tracker(tmp_path)
    mid = uuid.uuid4().bytes[:8]
    key = (qp.normalize_address(PEER), 0, mid.hex())
    chunk = "x" * (16 * 1024)  # 16384 bytes; 64 parts == exactly 1 MiB
    for seq in range(1, 66):
        t.chat_stream(PEER, 0, _cs(mid, chunk, seq, final=False))
        if key not in t._streams:
            break
    assert key not in t._streams, "real cap must drop the stream"
    assert key in t._dropped_streams
    dropped = _kinds(t, "chat_stream_dropped")
    assert len(dropped) == 1
    # 64 full parts fit exactly (boundary rule: == cap accepted); the 65th drops
    assert dropped[0]["buffered_bytes"] == 64 * 16 * 1024
    # later FINAL for the dropped id is suppressed by the tombstone
    assert t.chat_stream(PEER, 0, _cs(mid, "", 66, final=True)) is None
    assert _kinds(t, "chat_stream_final") == []


# ---------------------------------------------------------------------------
# Fix 3 — inbound OFFERED TTL in reap() (Teto MEDIUM-2)
# ---------------------------------------------------------------------------


def _settings(files_dir: str, **over):
    cfg = qa.PlatformConfig(enabled=True, extra={
        "api_url": "http://127.0.0.1:8101",
        "allowed_users": [PEER],
        "voice_enabled": True,
        "call_greeting": False,
        "files_dir": files_dir,
        "vad_threshold": 300, "vad_silence_ms": 400, "min_speech_ms": 100,
    })
    s = qa.QuixiSettings.from_config(cfg)
    for k, v in over.items():
        setattr(s, k, v)
    return s


class Recorder:
    def __init__(self):
        self.sends: list[tuple[str, int, bytes]] = []
        self.emits: list[tuple[str, str, dict]] = []

    async def send(self, address, msg_type, data):
        self.sends.append((address, int(msg_type), bytes(data)))
        return {"sent": True}

    async def send_spixi_message(self, address, msg_type, data, channel=0, flags=None):
        return await self.send(address, msg_type, data)

    async def emit(self, kind, rec, extra):
        self.emits.append((kind, rec.uid, dict(extra)))

    def of_type(self, msg_type: int):
        return [(a, d) for a, t, d in self.sends if t == msg_type]


def _manager(files_dir, rec: Recorder, **over) -> ft.FileTransferManager:
    mgr = ft.FileTransferManager(
        send_fn=rec.send, emit_fn=rec.emit,
        settings_view=_settings(str(files_dir), **over),
        files_dir=str(files_dir),
    )
    mgr.prepare()
    return mgr


def _b64(raw: bytes) -> str:
    import base64
    return base64.b64encode(raw).decode("ascii")


def _header_env(uid: str, name: str = "note.txt", size: int = 3000,
                packet_size: int = 1024) -> dict:
    return {"data": {"type": 12, "channel": 0, "data": {
        "Uid": uid, "FileName": name, "FileSize": size, "Preview": None,
        "PacketSize": packet_size, "Channel": 0}}}


def _data_env(uid: str, packet: int, chunk: bytes) -> dict:
    return {"data": {"type": 10, "channel": 0, "data": {
        "Uid": uid, "PacketNumber": packet, "Data": _b64(chunk)}}}


def test_offer_expire_constant_is_300():
    assert ft.OFFER_EXPIRE_S == 300.0


def test_reap_expires_stale_offer_frees_slot_and_ignores_late_traffic(tmp_path):
    async def run():
        rec = Recorder()
        mgr = _manager(tmp_path / "dl", rec, file_packet_size=1024,
                       file_stall_timeout_s=0.05)
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, _header_env(uid))
        r = mgr._transfers[uid]
        assert r.state == "OFFERED" and r.direction == "in"
        # an OFFERED record parks NO temp file (registry entry IS the metadata)
        assert not [n for n in os.listdir(str(tmp_path / "dl"))
                    if n.endswith(ft.TEMP_SUFFIX)]
        # age past the TTL and reap
        r.started_mono -= ft.OFFER_EXPIRE_S + 1
        await mgr.reap()
        assert uid not in mgr._transfers, "expired offer must free its slot"
        assert r.state == "TIMED_OUT"
        assert r.result["success"] is False
        assert "expired" in r.result["error"] or "OFFER_EXPIRE_S" in r.result["error"]
        # late wire traffic for the expired uid is ignored, never resurrects it
        await mgr.handle_file_data(PEER, _data_env(uid, 0, b"a" * 1024))
        await mgr.handle_accept_file(PEER, {"data": {"type": 13, "channel": 0,
                                                     "data": {"Uid": uid}}})
        assert uid not in mgr._transfers
        # the tool sees no pending offer anymore
        out = await mgr.accept_offer(PEER, uid)
        assert out["success"] is False and "no pending offer" in out["error"]
        # slot reuse: a fresh offer registers fine afterwards
        uid2 = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, _header_env(uid2))
        assert uid2 in mgr._transfers and mgr._transfers[uid2].state == "OFFERED"
        await mgr.shutdown()

    asyncio.run(run())


def test_single_reap_pass_leaves_young_offer_receiving_and_outbound_untouched(
        tmp_path):
    async def run():
        rec = Recorder()
        dl = tmp_path / "dl"
        mgr = _manager(dl, rec, file_packet_size=1024, file_stall_timeout_s=60,
                       file_accept_timeout_s=120)
        # (a) young inbound OFFER
        young = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, _header_env(young))
        # (b) inbound RECEIVING transfer, freshly active
        recv_uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, _header_env(recv_uid, "recv.bin"))
        acc = await mgr.accept_offer(PEER, recv_uid)
        assert acc["success"] is True
        await mgr.handle_file_data(PEER, _data_env(recv_uid, 0, b"p" * 1024))
        r_recv = mgr._transfers[recv_uid]
        assert r_recv.state == "RECEIVING"
        # (c) outbound transfer parked at HEADER_SENT awaiting peer accept
        src = tmp_path / "src.bin"
        src.write_bytes(bytes((i * 7 + 3) % 256 for i in range(2500)))
        out_uid = uuid.uuid4().hex
        drive = asyncio.create_task(
            mgr.start_outbound(PEER, str(src), 0, uid=out_uid))
        deadline = time.monotonic() + 5
        while out_uid not in mgr._transfers and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        r_out = mgr._transfers[out_uid]
        assert r_out.state == "HEADER_SENT" and r_out.direction == "out"
        assert rec.of_type(12), "outbound header must be on the wire"

        # ONE reap pass: nothing but the (nonexistent) expired offer may change
        snap_before = {u: (r.state, r.started_mono) for u, r in mgr._transfers.items()}
        temps_before = sorted(n for n in os.listdir(str(dl)) if n.endswith(ft.TEMP_SUFFIX))
        await mgr.reap()
        snap_after = {u: (r.state, r.started_mono) for u, r in mgr._transfers.items()}
        assert snap_before == snap_after, "young/receiving/outbound must survive reap"
        assert mgr._transfers[young].state == "OFFERED"
        assert mgr._transfers[recv_uid].state == "RECEIVING"
        assert mgr._transfers[out_uid].state == "HEADER_SENT"
        temps_after = sorted(n for n in os.listdir(str(dl)) if n.endswith(ft.TEMP_SUFFIX))
        assert temps_after == temps_before, "reap must not touch live temps"
        assert len(temps_after) == 1, "exactly the RECEIVING transfer's temp exists"

        # cleanup: cancel the parked outbound drive, then tear down
        drive.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await drive
        await mgr.shutdown()

    asyncio.run(run())


def test_stall_branch_intact_alongside_offer_expiry(tmp_path):
    """The §D.3 stall re-request branch still fires (retry budget) when a
    RECEIVING transfer goes quiet — evaluated in the SAME reap() pass shape
    the new expiry branch lives in."""
    async def run():
        rec = Recorder()
        mgr = _manager(tmp_path / "dl", rec, file_packet_size=1024,
                       file_stall_timeout_s=0.05)
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, _header_env(uid, "s.bin", size=3000))
        assert (await mgr.accept_offer(PEER, uid))["success"] is True
        await mgr.handle_file_data(PEER, _data_env(uid, 0, b"a" * 1024))
        r = mgr._transfers[uid]
        assert r.state == "RECEIVING" and r.last_packet == 0
        rec.sends.clear()
        r.last_activity_mono -= 1  # pretend the wire went quiet past stall timeout
        await mgr.reap()
        reqs = rec.of_type(11)
        assert len(reqs) == 1, "stall branch must re-request the next packet"
        parsed = qp.parse_request_file_data(reqs[0][1])
        assert parsed is not None and parsed.uid == uid and parsed.packet_number == 1
        assert r.stalls == 1 and r.state == "RECEIVING"
        # and the OFFERED-TTL branch did NOT touch this RECEIVING record
        assert uid in mgr._transfers
        await mgr.shutdown()

    asyncio.run(run())