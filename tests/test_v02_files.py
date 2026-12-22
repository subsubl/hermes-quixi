"""v0.2 §D/§E file-transfer tests — outbound + inbound state machines (PLAN T5).

Hermetic: FileTransferManager driven with recording send/emit fakes over
``tmp_path`` files dirs; no network, no MQTT, no libopus. Wire payloads use
the REAL parsers/packers from quixi_protocol in the StreamMessage envelope
shape QuIXI publishes ({"data": {"type": T, "channel": 0, "data": MODEL}}),
so the tests exercise the production parse path end to end.

Covers acceptance criteria 7-9 (+ the DD-2 service layer):
- outbound: header -> accept -> sequential packets -> completion (both the
  fileFullyReceived path and the belt-and-braces all-packets-requested path),
  result JSON {success, uid, bytes, packets, duration_s}, chunk-content
  round trip, accept-timeout + overall-deadline failures with cleanup,
  uid/sender mismatch immunity, registry caps, empty/oversize/refusal
  paths, wait=true vs wait=false service semantics, shutdown cancellation.
- inbound: offer policy (allowlist AND files_auto_accept; notify gating),
  accept tool sends type 13, temp .ixipart creation/preallocation/containment,
  sequential receive + dedup + out-of-order drop + last-chunk clamp, stall
  re-request with retry budget -> FAILED + temp removal, completion renames
  collision-free + sends type 23 with bytes.fromhex(uid), MEDIA/text mapping,
  failed/timed-out cleanup leaves no orphans, orphan sweep, shutdown teardown.
- security refusals (AC#9): traversal filenames sanitized/contained,
  symlinked files dir refused, mode 0700, malformed uid ignored,
  insane declared packetSize refused, strangers never auto-accepted.
"""

from __future__ import annotations

import asyncio
import base64
import os
import stat
import time
import uuid

import pytest

import adapter as qa
from hermes_quixi import files_transfer as ft
from hermes_quixi import quixi_protocol as qp

PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
STRANGER = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"


# --------------------------------------------------------------------------
# scaffolding
# --------------------------------------------------------------------------


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def env(model, msg_type: int) -> dict:
    """StreamMessage-envelope payload as published by QuIXI on MQTT."""
    return {"data": {"type": msg_type, "channel": 0, "data": model}}


def make_settings(files_dir: str, **over):
    cfg = qa.PlatformConfig(enabled=True, extra={
        "api_url": "http://127.0.0.1:8101",
        "allowed_users": [PEER],
        "voice_enabled": True,
        "files_dir": files_dir,
        "vad_threshold": 300, "vad_silence_ms": 400, "min_speech_ms": 100,
    })
    s = qa.QuixiSettings.from_config(cfg)
    for k, v in over.items():
        setattr(s, k, v)
    return s


class Recorder:
    """send_fn/emit_fn stand-ins recording every wire byte + event."""

    def __init__(self):
        self.sends: list[tuple[str, int, bytes]] = []
        self.emits: list[tuple[str, str, dict]] = []  # (kind, uid, extra)

    async def send(self, address, msg_type, data):
        self.sends.append((address, int(msg_type), bytes(data)))
        return {"sent": True}

    async def send_spixi_message(self, address, msg_type, data, channel=0, flags=None):
        """Alias matching QuixiRestClient's signature (adapter._files_send)."""
        return await self.send(address, msg_type, data)

    async def emit(self, kind, rec, extra):
        self.emits.append((kind, rec.uid, dict(extra)))

    def of_type(self, msg_type: int):
        return [(a, d) for a, t, d in self.sends if t == msg_type]

    def spixi(self, msg_type=None):
        """Data payloads of every recorded send (optionally type-filtered)."""
        return [d for _, t, d in self.sends if msg_type is None or t == int(msg_type)]


def make_manager(files_dir, rec: Recorder, **settings_over):
    mgr = ft.FileTransferManager(
        send_fn=rec.send, emit_fn=rec.emit,
        settings_view=make_settings(str(files_dir), **settings_over),
        files_dir=str(files_dir),
    )
    mgr.prepare()
    return mgr


def src_file(tmp_path, name: str = "payload.bin", size: int = 3000,
             content: bytes | None = None) -> str:
    p = tmp_path / name
    data = content if content is not None else bytes(
        (i * 37 + 11) % 256 for i in range(size))
    p.write_bytes(data)
    return str(p)


async def wait_until(pred, timeout: float = 5.0, interval: float = 0.01) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return bool(pred())


async def wait_packet0(rec: Recorder, timeout: float = 2.0) -> bool:
    """Yield loop ticks until the drive wakes from accept_event and pushes
    packet 0 (handle_accept_file only SETS the event; the drive resumes on a
    later tick — assertions must not run synchronously after it)."""
    return await wait_until(lambda: any(t == 10 for _, t, _ in rec.sends),
                            timeout=timeout)


def list_files(d) -> list[str]:
    return sorted(os.listdir(str(d)))


class CapturingAdapter(qa.QuixiAdapter):
    def __init__(self, config):
        super().__init__(config=config)
        self.events = []

    async def handle_message(self, event):
        self.events.append(event)


def inbound_header(uid: str, name: str = "note.txt", size: int = 3000,
                   packet_size: int = 1024, channel: int = 0) -> dict:
    return env({"Uid": uid, "FileName": name, "FileSize": size,
                "Preview": None, "PacketSize": packet_size, "Channel": channel}, 12)


def file_data_env(uid: str, packet: int, chunk: bytes) -> dict:
    return env({"Uid": uid, "PacketNumber": packet, "Data": _b64(chunk)}, 10)


# ==========================================================================
# (E) outbound transfer
# ==========================================================================


def test_outbound_full_flow_completes_via_fully_received(tmp_path):
    async def run():
        files_dir = tmp_path / "dl"
        rec = Recorder()
        mgr = make_manager(files_dir, rec, file_packet_size=1024,
                           file_accept_timeout_s=5, file_transfer_timeout_s=30)
        content = bytes((i * 37 + 11) % 256 for i in range(3000))
        path = src_file(tmp_path, size=3000, content=content)

        drive = asyncio.create_task(mgr.start_outbound(PEER, path, 0))
        assert await wait_until(lambda: rec.of_type(qp.SpixiMessageCode.FILE_HEADER)), \
            "header never sent"
        hdr = qp.parse_file_header(rec.of_type(qp.SpixiMessageCode.FILE_HEADER)[0][1])
        assert hdr is not None
        assert hdr.file_name == "payload.bin" and hdr.file_size == 3000
        assert hdr.packet_size == 1024
        uid = hdr.uid
        assert ft.UID_RE.fullmatch(uid)

        # peer accepts -> packet 0 is pushed immediately (mirror Spixi);
        # the drive resumes on a later loop tick, so WAIT for it
        await mgr.handle_accept_file(PEER, env({"Uid": uid}, 13))
        assert await wait_packet0(rec), "packet 0 never served after accept"
        p0 = rec.of_type(qp.SpixiMessageCode.FILE_DATA)
        assert len(p0) == 1
        chunk0 = qp.parse_file_data(p0[0][1])
        assert chunk0.packet_number == 0 and chunk0.chunk == content[:1024]

        # premature / bogus requests ignored (§D.2.4 sequential pull only)
        await mgr.handle_request_file_data(
            PEER, env({"Uid": uid, "PacketNumber": 9}, 11))   # beyond total
        await mgr.handle_request_file_data(
            PEER, env({"Uid": uid, "PacketNumber": -1}, 11))  # negative/unparsable
        assert len(rec.of_type(qp.SpixiMessageCode.FILE_DATA)) == 1  # nothing served

        # receiver finished => type-23 receipt completes the drive WITHOUT the
        # belt rule (only 1 of 3 packets was pulled; sent < total)
        await mgr.handle_file_fully_received(
            PEER, env(_b64(bytes.fromhex(uid)), 23))
        result = await asyncio.wait_for(drive, timeout=5)
        assert result["success"] is True
        assert result["uid"] == uid
        assert result["bytes"] == 3000
        assert result["completed_via"] == "fileFullyReceived"
        assert result["duration_s"] >= 0.0
        # registry cleaned, source handle disposed
        assert uid not in mgr._transfers
        assert len(rec.of_type(qp.SpixiMessageCode.FILE_DATA)) == 1

    asyncio.run(run())


def test_outbound_sequential_pulls_roundtrip_content(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024,
                           file_accept_timeout_s=5, file_transfer_timeout_s=30)
        content = bytes((i * 37 + 11) % 256 for i in range(3000))
        path = src_file(tmp_path, size=3000, content=content)
        drive = asyncio.create_task(mgr.start_outbound(PEER, path, 0))
        assert await wait_until(lambda: rec.of_type(12))
        uid = qp.parse_file_header(rec.of_type(12)[0][1]).uid
        await mgr.handle_accept_file(PEER, env({"Uid": uid}, 13))
        assert await wait_packet0(rec)  # drive wakes on a later tick
        for n in (1, 2):
            await mgr.handle_request_file_data(
                PEER, env({"Uid": uid, "PacketNumber": n}, 11))
        result = await asyncio.wait_for(drive, timeout=5)
        assert result["success"] is True
        # every packet's chunk reconstructs the original file exactly
        got = b"".join(qp.parse_file_data(d).chunk
                       for _, d in rec.of_type(qp.SpixiMessageCode.FILE_DATA))
        assert got == content
        assert [qp.parse_file_data(d).packet_number
                for _, d in rec.of_type(qp.SpixiMessageCode.FILE_DATA)] == [0, 1, 2]

    asyncio.run(run())


def test_outbound_belt_rule_completes_when_all_packets_requested(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024,
                           file_accept_timeout_s=5, file_transfer_timeout_s=10)
        path = src_file(tmp_path, size=2500)  # 3 packets: 1024+1024+452
        drive = asyncio.create_task(mgr.start_outbound(PEER, path, 0))
        assert await wait_until(lambda: rec.of_type(12))
        uid = qp.parse_file_header(rec.of_type(12)[0][1]).uid
        await mgr.handle_accept_file(PEER, env({"Uid": uid}, 13))
        assert await wait_packet0(rec)  # drive wakes on a later tick
        for n in (1, 2):
            await mgr.handle_request_file_data(
                PEER, env({"Uid": uid, "PacketNumber": n}, 11))
        # NO type-23 needed: receiver requested everything => belt-and-braces DONE
        result = await asyncio.wait_for(drive, timeout=5)
        assert result["success"] is True
        assert result["completed_via"] == "all_packets_requested"
        assert result["packets"] == 3
        assert uid not in mgr._transfers

    asyncio.run(run())


def test_outbound_accept_timeout_fails_clean(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=4096,
                           file_accept_timeout_s=0.05, file_transfer_timeout_s=30)
        path = src_file(tmp_path, size=100)
        result = await asyncio.wait_for(
            mgr.start_outbound(PEER, path, 0), timeout=5)
        assert result["success"] is False
        assert "did not accept" in result["error"]
        assert len(rec.of_type(12)) == 1          # header went out, nothing else
        assert rec.of_type(10) == []              # no data packets
        assert not mgr._transfers                 # registry cleaned

    asyncio.run(run())


def test_outbound_overall_deadline_fails_and_cleans(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024,
                           file_accept_timeout_s=5, file_transfer_timeout_s=0.2)
        path = src_file(tmp_path, size=3000)
        drive = asyncio.create_task(mgr.start_outbound(PEER, path, 0))
        assert await wait_until(lambda: rec.of_type(12))
        uid = qp.parse_file_header(rec.of_type(12)[0][1]).uid
        await mgr.handle_accept_file(PEER, env({"Uid": uid}, 13))
        result = await asyncio.wait_for(drive, timeout=5)
        assert result["success"] is False
        assert "deadline" in result["error"]
        assert uid not in mgr._transfers

    asyncio.run(run())


def test_outbound_uid_sender_mismatch_immunity(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024,
                           file_accept_timeout_s=0.3, file_transfer_timeout_s=3)
        path = src_file(tmp_path, size=100)
        drive = asyncio.create_task(mgr.start_outbound(PEER, path, 0))
        assert await wait_until(lambda: rec.of_type(12))
        uid = qp.parse_file_header(rec.of_type(12)[0][1]).uid
        # wrong SENDER tries to accept/steer the transfer
        await mgr.handle_accept_file(STRANGER, env({"Uid": uid}, 13))
        await mgr.handle_file_fully_received(STRANGER, env(_b64(bytes.fromhex(uid)), 23))
        await mgr.handle_request_file_data(STRANGER, env({"Uid": uid, "PacketNumber": 0}, 11))
        # wrong UID from the right sender
        await mgr.handle_accept_file(PEER, env({"Uid": uuid.uuid4().hex}, 13))
        assert rec.of_type(10) == []              # NOTHING was served
        result = await asyncio.wait_for(drive, timeout=5)
        assert result["success"] is False         # timed out un-accepted (§D.5)

    asyncio.run(run())


def test_outbound_refusals_empty_oversize_paths_and_cap(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=4096,
                           file_accept_timeout_s=0.05, max_active_transfers=1,
                           max_outbound_file_mb=25)
        # empty file refused
        empty = src_file(tmp_path, "empty.bin", size=0, content=b"")
        r = await mgr.start_outbound(PEER, empty)
        assert r["success"] is False and "empty" in r["error"]
        # missing / non-file paths refused
        r = await mgr.start_outbound(PEER, str(tmp_path / "nope.bin"))
        assert r["success"] is False and "not a regular file" in r["error"]
        r = await mgr.start_outbound(PEER, str(tmp_path))
        assert r["success"] is False
        # missing address refused
        r = await mgr.start_outbound("", src_file(tmp_path, "a.bin", size=10))
        assert r["success"] is False and "address" in r["error"]
        # invalid pre-generated uid refused
        r = await mgr.start_outbound(PEER, src_file(tmp_path, "b.bin", size=10),
                                     uid="not-a-uuid")
        assert r["success"] is False and "uid" in r["error"]
        # oversize refused (2 MiB file vs 1 MiB gate)
        mgr._s.max_outbound_file_mb = 1
        big = src_file(tmp_path, "big.bin", size=2 * 1024 * 1024,
                       content=b"\x00" * 2 * 1024 * 1024)
        r = await mgr.start_outbound(PEER, big)
        assert r["success"] is False and "QUIXI_MAX_OUTBOUND_FILE_MB" in r["error"]

        # registry cap: a LIVE outbound blocks the next start (separate manager
        # with a long accept window so the first record is guaranteed active)
        rec2 = Recorder()
        mgr2 = make_manager(tmp_path / "dl2", rec2, file_packet_size=4096,
                            file_accept_timeout_s=30, file_transfer_timeout_s=60,
                            max_active_transfers=1)
        small = src_file(tmp_path, "small.bin", size=50)
        drive = asyncio.create_task(mgr2.start_outbound(PEER, small))
        assert await wait_until(lambda: rec2.of_type(12))
        r = await mgr2.start_outbound(PEER, small)
        assert r["success"] is False and "registry full" in r["error"]
        await mgr2.shutdown()
        await asyncio.wait_for(drive, timeout=5)

    asyncio.run(run())


def test_outbound_shutdown_cancels_live_drive(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=4096,
                           file_accept_timeout_s=30, file_transfer_timeout_s=60)
        path = src_file(tmp_path, size=50)
        drive = asyncio.create_task(mgr.start_outbound(PEER, path, 0))
        assert await wait_until(lambda: rec.of_type(12))
        await mgr.shutdown()
        result = await asyncio.wait_for(drive, timeout=5)
        assert result["success"] is False
        assert "disconnected" in result["error"]
        assert not mgr._transfers
        # post-shutdown starts refuse
        r = await mgr.start_outbound(PEER, path)
        assert r["success"] is False and "shutting down" in r["error"]

    asyncio.run(run())


def test_service_send_file_wait_semantics(tmp_path):
    """Adapter DD-2 service: wait=False returns the uid immediately (background
    drive); wait=True blocks the caller until the exchange completes."""
    async def run():
        rec = Recorder()
        dl = str(tmp_path / "dl")
        cfg = qa.PlatformConfig(enabled=True, extra={
            "api_url": "http://127.0.0.1:8101", "allowed_users": [PEER],
            "files_dir": dl,
        })
        ad = CapturingAdapter(cfg)
        ad._settings = qa.QuixiSettings.from_config(cfg)
        ad._settings.file_packet_size = 4096  # within the config clamp band
        ad._rest = rec  # duck-typed: _files_send goes through _rest.send_spixi_message
        # build the manager the way connect() does, wired to the recorder
        ad._files = ft.FileTransferManager(
            send_fn=lambda addr, t, d: ad._files_send(addr, t, d),
            emit_fn=rec.emit, settings_view=ad._settings, files_dir=dl)
        ad._files.prepare()
        path = src_file(tmp_path, size=9000)  # 3 packets @4096 (4096+4096+808)

        async def drive_peer(expect_uid: str | None):
            """Act as the remote Spixi client for whichever transfer is live."""
            assert await wait_until(lambda: rec.spixi(12))
            uid = qp.parse_file_header(rec.spixi(12)[-1]).uid
            if expect_uid is not None:
                assert uid == expect_uid
            await ad._files.handle_accept_file(PEER, env({"Uid": uid}, 13))
            assert await wait_packet0(rec)  # drive must reach SENDING first
            for n in (1, 2):
                await ad._files.handle_request_file_data(
                    PEER, env({"Uid": uid, "PacketNumber": n}, 11))

        # wait=False: immediate 'started' with a pre-generated uid
        started = await ad._service_send_file(PEER, path, 0, wait=False)
        assert started["success"] is True and started["status"] == "started"
        uid = started["uid"]
        assert ft.UID_RE.fullmatch(uid)
        await drive_peer(uid)
        assert await wait_until(lambda: not ad._files._transfers)

        # wait=True: blocks the caller until completion, full §E.1 result JSON
        rec.sends.clear()
        svc2 = asyncio.create_task(ad._service_send_file(PEER, path, 0, wait=True))
        _, done = await asyncio.wait_for(
            asyncio.gather(asyncio.create_task(drive_peer(None)), svc2),
            timeout=15)
        assert done["success"] is True and done["uid"]
        assert done["bytes"] == 9000 and done["packets"] == 3
        assert done["completed_via"] == "all_packets_requested"

        # manager-less degradation: files unavailable => clean error
        ad._files = None
        err = await ad._service_send_file(PEER, path)
        assert err["success"] is False and "unavailable" in err["error"]

    asyncio.run(run())


# ==========================================================================
# (F) inbound transfer
# ==========================================================================


def test_inbound_offer_policy_and_accept_tool_flow(tmp_path):
    async def run():
        files_dir = tmp_path / "dl"
        rec = Recorder()
        mgr = make_manager(files_dir, rec, files_auto_accept=False,
                           files_notify_offers=True, file_packet_size=1024,
                           file_accept_timeout_s=5, file_transfer_timeout_s=30)
        uid = uuid.uuid4().hex
        content = bytes((i * 13 + 5) % 256 for i in range(3000))

        # offer from allowlisted peer, auto-accept OFF => notify only, no temp yet
        await mgr.handle_file_header(PEER, inbound_header(uid, size=3000))
        assert [k for k, u, _ in rec.emits] == ["offer"]
        assert rec.sends == []                      # nothing on the wire yet
        rec_rec = mgr._transfers[uid]
        assert rec_rec.state == "OFFERED" and rec_rec.temp_path is None
        assert not list_files(files_dir)            # no disk writes before accept

        # STRANGER offer with auto_accept ON would still NOT auto-accept:
        # policy requires allowlist AND the flag (§E.1)
        mgr._s.files_auto_accept = True
        stranger_uid = uuid.uuid4().hex
        await mgr.handle_file_header(STRANGER, inbound_header(stranger_uid))
        assert stranger_uid in mgr._transfers       # recorded as OFFERED ...
        assert mgr._transfers[stranger_uid].state == "OFFERED"  # ... never RECEIVING
        assert rec.of_type(13) == []                # no acceptFile for strangers

        # accept via the tool path => type 13 out + temp preallocated
        mgr._s.files_auto_accept = False
        accepted = await mgr.accept_offer(PEER, uid)
        assert accepted["success"] is True and accepted["state"] == "RECEIVING"
        acc = rec.of_type(qp.SpixiMessageCode.ACCEPT_FILE)
        assert len(acc) == 1
        assert qp.parse_accept_file(acc[0][1]) == uid
        temps = [n for n in list_files(files_dir) if n.endswith(".ixipart")]
        assert len(temps) == 1 and temps[0].startswith("note.txt.")
        assert os.path.getsize(files_dir / temps[0]) == 3000  # preallocated

        # sequential receive: p0 written + next requested; dedup; out-of-order drop
        await mgr.handle_file_data(PEER, file_data_env(uid, 0, content[:1024]))
        reqs = rec.of_type(qp.SpixiMessageCode.REQUEST_FILE_DATA)
        assert len(reqs) == 1
        assert qp.parse_request_file_data(reqs[0][1]).packet_number == 1
        await mgr.handle_file_data(PEER, file_data_env(uid, 0, content[:1024]))  # dup
        await mgr.handle_file_data(PEER, file_data_env(uid, 2, content[2048:3000]))  # OOO
        r = mgr._transfers[uid]
        assert r.last_packet == 0 and 2 not in r.received
        # stranger packets ignored (uid+sender match, §D.5)
        await mgr.handle_file_data(STRANGER, file_data_env(uid, 1, content[1024:2048]))
        assert mgr._transfers[uid].last_packet == 0

        # finish the sequence: p1, then clamped last chunk p2 => COMPLETE
        await mgr.handle_file_data(PEER, file_data_env(uid, 1, content[1024:2048]))
        await mgr.handle_file_data(PEER, file_data_env(uid, 2, content[2048:3000] + b"ZZZZ"))
        assert uid not in mgr._transfers            # pruned on completion
        finals = list_files(files_dir)
        assert "note.txt" in finals
        assert (files_dir / "note.txt").read_bytes() == content  # clamp honored
        assert not [n for n in finals if n.endswith(".ixipart")]  # temp consumed
        done23 = rec.of_type(qp.SpixiMessageCode.FILE_FULLY_RECEIVED)
        assert len(done23) == 1
        assert qp.parse_file_fully_received(done23[0][1]) == bytes.fromhex(uid)
        comp = [e for e in rec.emits if e[0] == "complete"]
        assert comp and comp[0][1] == uid
        assert comp[0][2]["packets"] == 3 and comp[0][2]["is_text"] is True
        assert "snippet" in comp[0][2]

    asyncio.run(run())


def test_inbound_auto_accept_with_allowlist(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, files_auto_accept=True,
                           file_packet_size=4096)
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(uid, "auto.bin", size=100))
        assert mgr._transfers[uid].state == "RECEIVING"   # allowlist + flag => begin
        assert len(rec.of_type(13)) == 1                  # acceptFile auto-sent
        assert [n for n in list_files(tmp_path / "dl") if n.endswith(".ixipart")]

    asyncio.run(run())


def test_inbound_decline_and_accept_error_paths(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, files_auto_accept=False)
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(uid))
        # wrong address / unknown uid => helpful error listing pending offers
        bad = await mgr.accept_offer(STRANGER, uid)
        assert bad["success"] is False and "pending_offers" in bad
        assert bad["pending_offers"][0]["uid"] == uid
        # decline works locally (no wire reject exists — matrix §2.4), no temp
        d = await mgr.decline_offer(PEER, uid)
        assert d["success"] is True and d["declined"] is True
        assert uid not in mgr._transfers
        # double decline / unknown => clean error
        assert (await mgr.decline_offer(PEER, uid))["success"] is False
        # accepting a declined/unknown offer => clean error
        assert (await mgr.accept_offer(PEER, uid))["success"] is False

    asyncio.run(run())


def test_inbound_collision_suffix_rename(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024)
        (tmp_path / "dl" / "dup.txt").write_text("original peer file")
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(uid, "dup.txt", size=13))
        await mgr.accept_offer(PEER, uid)
        await mgr.handle_file_data(PEER, file_data_env(uid, 0, b"new content!!"))
        assert uid not in mgr._transfers
        assert (tmp_path / "dl" / "dup.txt").read_text() == "original peer file"
        assert (tmp_path / "dl" / "dup-1.txt").read_bytes() == b"new content!!"

    asyncio.run(run())


def test_inbound_empty_file_finalizes_immediately(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024)
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(uid, "zero.bin", size=0))
        await mgr.accept_offer(PEER, uid)
        assert uid not in mgr._transfers           # finalized during accept
        assert (tmp_path / "dl" / "zero.bin").read_bytes() == b""
        assert len(rec.of_type(23)) == 1

    asyncio.run(run())


def test_inbound_security_refusals(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, files_auto_accept=False,
                           files_notify_offers=True, max_inbound_file_mb=1)
        # traversal filename sanitized to basename, contained under files dir
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(uid, "../../evil.txt", size=10))
        r = mgr._transfers[uid]
        assert r.file_name == "evil.txt"
        await mgr.accept_offer(PEER, uid)
        await mgr.handle_file_data(PEER, file_data_env(uid, 0, b"0123456789ABC"))
        assert uid not in mgr._transfers           # finalized
        final = tmp_path / "dl" / "evil.txt"
        assert final.read_bytes() == b"0123456789"  # clamped to declared size
        assert os.path.realpath(final).startswith(os.path.realpath(tmp_path / "dl"))
        # "." and ".." and empty and oversize names refused outright
        for bad_name in (".", "..", "", "x" * 200):
            bad_uid = uuid.uuid4().hex
            await mgr.handle_file_header(PEER, inbound_header(bad_uid, bad_name, size=10))
            assert bad_uid not in mgr._transfers
            assert rec.emits[-1][0] == "declined"   # refusal notified
        # malformed uid ignored silently (no record, no crash)
        await mgr.handle_file_header(PEER, inbound_header("zzz-not-guid", "ok.txt", size=10))
        assert "zzz-not-guid" not in mgr._transfers
        # insane declared packetSize refused
        bad_ps = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(bad_ps, "p.bin", size=10,
                                                          packet_size=0))
        assert bad_ps not in mgr._transfers
        huge_ps = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(huge_ps, "p.bin", size=10,
                                                          packet_size=ft.MAX_PEER_PACKET_SIZE + 1))
        assert huge_ps not in mgr._transfers
        # oversize declared file refused (gate 1 MiB)
        big = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(big, "big.bin",
                                                          size=2 * 1024 * 1024))
        assert big not in mgr._transfers
        assert rec.emits[-1][2]["reason"].startswith("file exceeds")

    asyncio.run(run())


def test_inbound_bad_packet_drop_and_stall_retry_budget(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024,
                           file_stall_timeout_s=0.05)
        old_budget = ft.MAX_STALL_RETRIES
        ft.MAX_STALL_RETRIES = 2
        try:
            uid = uuid.uuid4().hex
            await mgr.handle_file_header(PEER, inbound_header(uid, "s.bin", size=3000))
            await mgr.accept_offer(PEER, uid)
            r = mgr._transfers[uid]
            # a packet that is neither next-in-sequence nor valid is dropped
            # with state untouched (dedup / out-of-order / bogus-number guards)
            await mgr.handle_file_data(PEER, file_data_env(uid, 5, b"x" * 1024))
            assert r.last_packet == -1 and r.state == "RECEIVING"
            # legit p0, then artificial stall: reap re-requests within budget
            await mgr.handle_file_data(PEER, file_data_env(uid, 0, b"a" * 1024))
            rec.sends.clear()
            r.last_activity_mono -= 10  # pretend the wire went quiet
            await mgr.reap()
            assert len(rec.of_type(11)) == 1 and r.stalls == 1
            r.last_activity_mono -= 10
            await mgr.reap()
            assert r.stalls == 2
            r.last_activity_mono -= 10
            await mgr.reap()             # budget exhausted => FAILED + cleanup
            assert uid not in mgr._transfers
            assert r.state == "FAILED"
            assert not [n for n in list_files(tmp_path / "dl")
                        if n.endswith(".ixipart")]   # NO orphan temp (AC#9)
        finally:
            ft.MAX_STALL_RETRIES = old_budget

    asyncio.run(run())


def test_inbound_deadline_cleanup_leaves_no_orphans(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024,
                           file_transfer_timeout_s=0.1)
        uid = uuid.uuid4().hex
        await mgr.handle_file_header(PEER, inbound_header(uid, "t.bin", size=5000))
        await mgr.accept_offer(PEER, uid)
        assert any(n.endswith(".ixipart") for n in list_files(tmp_path / "dl"))
        # idle past the overall deadline => reap kills it and removes the temp
        await asyncio.sleep(0.15)
        await mgr.reap()
        assert uid not in mgr._transfers
        assert not [n for n in list_files(tmp_path / "dl") if n.endswith(".ixipart")]
        # shutdown is clean afterwards too
        await mgr.shutdown()
        assert not mgr._transfers

    asyncio.run(run())


def test_orphan_temp_sweep(tmp_path):
    async def run():
        rec = Recorder()
        mgr = make_manager(tmp_path / "dl", rec, file_packet_size=1024)
        past = time.time() - (ft.ORPHAN_MAX_AGE_S + 60)
        old = tmp_path / "dl" / "old.name12345678.ixipart"   # uid frag NOT live
        old.write_bytes(b"x")
        os.utime(old, (past, past))
        fresh = tmp_path / "dl" / "fresh.name99999999.ixipart"
        fresh.write_bytes(b"y")                              # recent: kept
        uid = uuid.uuid4().hex
        # live-fragment temp must survive even when old
        live_temp = tmp_path / "dl" / f"live.{uid[:12]}{ft.TEMP_SUFFIX}"
        live_temp.write_bytes(b"z")
        os.utime(live_temp, (past, past))
        mgr._transfers[uid] = ft.TransferRecord(
            uid=uid, direction="in", address=PEER, file_name="live.bin",
            file_size=10, packet_size=1024, state="RECEIVING")
        removed = mgr.sweep_orphan_temps()
        assert removed == 1
        assert not old.exists()          # swept
        assert fresh.exists()            # recent: kept
        assert live_temp.exists()        # live registry fragment: kept

    asyncio.run(run())


def test_files_dir_hardening_symlink_and_mode(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        ft.ensure_files_dir(str(link))
    resolved = ft.ensure_files_dir(str(tmp_path / "created"))
    assert os.path.isdir(resolved)
    assert stat.S_IMODE(os.stat(resolved).st_mode) & 0o077 == 0  # 0700-ish
    # containment: interior symlink escaping the dir is refused
    inner_link = os.path.join(resolved, "esc")
    os.symlink(str(tmp_path), inner_link)
    assert ft.contained_path(resolved, "esc/anything") is None
    assert ft.contained_path(resolved, "../outside.txt") is None
    assert ft.contained_path(resolved, "good.txt") == os.path.join(resolved, "good.txt")


def test_sanitizer_matrix():
    assert ft.sanitize_file_name("../../etc/passwd") == "passwd"
    assert ft.sanitize_file_name("C:\\Users\\x\\report.pdf") == "report.pdf"
    assert ft.sanitize_file_name("..") is None
    assert ft.sanitize_file_name(".") is None
    assert ft.sanitize_file_name("") is None
    assert ft.sanitize_file_name("   ") is None
    assert ft.sanitize_file_name("x" * (ft.NAME_MAX_LEN + 1)) is None
    assert ft.sanitize_file_name("ok\x00name\u001b.txt") == "okname.txt"  # controls dropped
    assert ft.sanitize_file_name(None) is None
    assert ft.sanitize_file_name(123) is None


def test_sniff_media_kind_magic_then_extension(tmp_path):
    png = tmp_path / "a.png"; png.write_bytes(b"\x89PNG\r\n\x1a\n" + b"0" * 32)
    assert ft.sniff_media_kind(str(png)) == ("image/png", "PHOTO")
    jpg = tmp_path / "b.jpg"; jpg.write_bytes(b"\xff\xd8\xff\xe0" + b"0" * 32)
    assert ft.sniff_media_kind(str(jpg))[1] == "PHOTO"
    mp4 = tmp_path / "c.dat"; mp4.write_bytes(b"\x00\x00\x00\x20ftypisom" + b"0" * 16)
    assert ft.sniff_media_kind(str(mp4)) == ("video/mp4", "VIDEO")
    ogg = tmp_path / "d.ogg"; ogg.write_bytes(b"OggS" + b"0" * 32)
    assert ft.sniff_media_kind(str(ogg))[1] == "AUDIO"
    wav = tmp_path / "e.wav"; wav.write_bytes(b"RIFF\x00\x00\x00\x00WAVEfmt " + b"0" * 8)
    assert ft.sniff_media_kind(str(wav))[1] == "AUDIO"
    txt = tmp_path / "f.unknownext"; txt.write_bytes(b"hello world")
    assert ft.sniff_media_kind(str(txt)) == ("application/octet-stream", "DOCUMENT")
    pdf = tmp_path / "g.pdf"; pdf.write_bytes(b"%PDF-1.4" + b"0" * 16)
    assert ft.sniff_media_kind(str(pdf)) == ("application/pdf", "DOCUMENT")
    # extension fallback when no magic matches
    jpeg_ext = tmp_path / "h.jpeg"; jpeg_ext.write_bytes(b"not jpeg magic at all!!")
    assert ft.sniff_media_kind(str(jpeg_ext))[1] == "PHOTO"


def test_human_size_formatting():
    assert ft.human_size(0) == "0 B"
    assert ft.human_size(2048) == "2.0 KiB"
    assert ft.human_size(5 * 1024 * 1024) == "5.0 MiB"


# ==========================================================================
# adapter-level event mapping (§E.2) + dispatch + teardown
# ==========================================================================


def _fake_rec(uid="f" * 32, name="clip.png", size=1234, addr=PEER,
              final=None, chan=0, state="COMPLETE"):
    return ft.TransferRecord(uid=uid, direction="in", address=addr,
                             file_name=name, file_size=size, packet_size=1024,
                             channel=chan, state=state, final_path=final)


def test_files_emit_maps_offers_declines_and_media_kinds(tmp_path):
    async def run():
        cfg = qa.PlatformConfig(enabled=True, extra={
            "api_url": "http://127.0.0.1:8101", "allowed_users": [PEER],
            "files_dir": str(tmp_path),
        })
        ad = CapturingAdapter(cfg)
        ad._settings = qa.QuixiSettings.from_config(cfg)
        ad._nicks[PEER] = "Alice"

        # offer => TEXT instruction event with uid/address guidance
        rec = _fake_rec(name="doc.pdf", size=2048)
        await ad._files_emit("offer", rec, {})
        ev = ad.events[-1]
        assert ev.message_type == qa.MessageType.TEXT
        assert "incoming file offer from Alice" in ev.text
        assert rec.uid in ev.text and PEER in ev.text
        assert ev.metadata["quixi_file_offer"] is True and ev.metadata["uid"] == rec.uid

        # declined => informational TEXT
        await ad._files_emit("declined", rec, {"reason": "too big"})
        ev = ad.events[-1]
        assert ev.message_type == qa.MessageType.TEXT and "declined" in ev.text
        assert ev.metadata["quixi_file_declined"] is True

        # completions => MEDIA events by sniffed kind + metadata verbatim
        cases = [
            ("PHOTO", b"\x89PNG\r\n\x1a\n" + b"0" * 32, "pic.png", qa.MessageType.PHOTO),
            ("VIDEO", b"\x00\x00\x00\x20ftypisom" + b"0" * 16, "clip.mp4", qa.MessageType.VIDEO),
            ("AUDIO", b"OggS" + b"0" * 32, "song.ogg", qa.MessageType.AUDIO),
            ("VOICE", b"OggS" + b"0" * 32, "voicenote.ogg", qa.MessageType.VOICE),
            ("DOCUMENT", b"%PDF-1.5" + b"0" * 16, "paper.pdf", qa.MessageType.DOCUMENT),
        ]
        for kind, blob, fname, want_mt in cases:
            f = tmp_path / fname
            f.write_bytes(blob)
            r = _fake_rec(uid=uuid.uuid4().hex, name=fname, size=len(blob),
                          final=str(f))
            await ad._files_emit("complete", r,
                                 {"kind": kind, "mime": "audio/ogg" if kind in ("AUDIO", "VOICE") else "x/y",
                                  "is_text": False, "snippet": "", "packets": 2})
            ev = ad.events[-1]
            assert ev.message_type == want_mt, f"{fname}: {ev.message_type}"
            assert ev.media_urls == [str(f)]
            md = ev.metadata
            assert md["quixi_file_complete"] is True and md["packets"] == 2
            assert md["file_name"] == fname and md["size"] == len(blob)

        # small text file => contents attached inline (labeled)
        tf = tmp_path / "notes.txt"
        tf.write_text("quarterly numbers: 42")
        r = _fake_rec(uid=uuid.uuid4().hex, name="notes.txt", size=22, final=str(tf))
        await ad._files_emit("complete", r, {"kind": "DOCUMENT",
                                             "mime": "text/plain", "is_text": True,
                                             "snippet": "quarterly numbers: 42",
                                             "packets": 1})
        ev = ad.events[-1]
        assert "[received file notes.txt]" in ev.text
        assert "quarterly numbers: 42" in ev.text

    asyncio.run(run())


def test_handle_event_routes_file_topics_to_manager(tmp_path):
    """_handle_event dispatch table: file topics reach the manager; degraded
    mode (manager None) ignores them without raising."""
    async def run():
        rec = Recorder()
        cfg = qa.PlatformConfig(enabled=True, extra={
            "api_url": "http://127.0.0.1:8101", "allowed_users": [PEER],
            "files_dir": str(tmp_path / "dl"), "files_auto_accept": False,
        })
        ad = CapturingAdapter(cfg)
        ad._settings = qa.QuixiSettings.from_config(cfg)
        ad._files = ft.FileTransferManager(send_fn=rec.send, emit_fn=rec.emit,
                                           settings_view=ad._settings,
                                           files_dir=str(tmp_path / "dl"))
        ad._files.prepare()
        uid = uuid.uuid4().hex
        payload = inbound_header(uid)
        payload["sender"] = PEER
        await ad._handle_event("FileHeader", payload)
        assert uid in ad._files._transfers
        # degraded mode: no manager => topic ignored, no exception
        ad._files = None
        await ad._handle_event("FileHeader", payload)
        await ad._handle_event("AcceptFile", {"sender": PEER, "data": {"data": {"Uid": uid}}})
        await ad._handle_event("FileData", {"sender": PEER, "data": {"data": {}}})
        await ad._handle_event("RequestFileData", {"sender": PEER, "data": {"data": {}}})
        await ad._handle_event("FileFullyReceived", {"sender": PEER, "data": {"data": {}}})

    asyncio.run(run())


def test_disconnect_shuts_down_files_manager(tmp_path):
    """disconnect() cancels housekeeping AND tears the manager down (temps
    removed, registry cleared) — the reaper task dies with it."""
    async def run():
        cfg = qa.PlatformConfig(enabled=True, extra={
            "api_url": "http://127.0.0.1:8101", "allowed_users": [PEER],
            "files_dir": str(tmp_path / "dl"),
        })
        ad = qa.QuixiAdapter(cfg)
        ad._settings = qa.QuixiSettings.from_config(cfg)

        class FakeRest:
            def __init__(self):
                self.sent = []

            async def status(self):
                return {}

            async def send_spixi_message(self, *a, **k):
                self.sent.append(a)

            async def close(self):
                pass

        ad._rest = FakeRest()
        ad._files = ft.FileTransferManager(
            send_fn=lambda *a: ad._files_send(*a), emit_fn=lambda *a: None,
            settings_view=ad._settings, files_dir=str(tmp_path / "dl"))
        ad._files.prepare()
        uid = uuid.uuid4().hex
        await ad._files.handle_file_header(PEER, inbound_header(uid, "d.bin", size=10))
        await ad._files.accept_offer(PEER, uid)
        assert any(n.endswith(".ixipart") for n in list_files(tmp_path / "dl"))
        await ad.disconnect()
        assert ad._files is None
        assert not [n for n in list_files(tmp_path / "dl") if n.endswith(".ixipart")]

    asyncio.run(run())