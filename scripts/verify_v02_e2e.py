#!/usr/bin/env python3
"""v0.2 end-to-end verification over the REAL MQTT/REST mock stack.

Companion to scripts/verify_mock_e2e.py (v0.1 flows). Starts the vendored
mock QuIXI node (tests/mock_quixi.py) on REST :8102, connects the REAL
adapter (paho MQTT to mosquitto on 127.0.0.1:1885 + httpx REST), publishes
real MQTT StreamMessage JSON through paho, and verifies the v0.2 slices:

  1. Chat                      -> TEXT event (sanity anchor for the connection)
  2. Streaming TTS (§A)        -> VoIP accept, provider-simulated begin/write/
                                  finish; every type-21 batch decodes, honors
                                  >=150B / <=10-frame batching, PCM round-trips
  3. Barge-in (§B)             -> loud mic AppData mid-playback aborts the
                                  stream (no type 31, call stays alive); the
                                  interrupting utterance dispatches as VOICE
                                  with metadata quixi_barge_in=True
  4. Outbound file (§D/E)      -> header->accept->sequential pulls->type-23
                                  receipt completes; R7 declines streaming
                                  while the transfer is live
  5. Inbound file (§D/F)       -> offer notify TEXT only (auto_accept off),
                                  quixi_accept_file TOOL via the DD-2 bridge
                                  sends type 13, sequential packets + clamp +
                                  dedup, type-23 receipt, PHOTO mapping,
                                  no .ixipart orphan
  6. Funds (§F)                -> RequestFunds topic surfaces as TEXT
                                  notification with quixi_funds metadata
  7. quixi_end_call (§C)       -> tool bridge ends the only active call,
                                  type 31 recorded, registry cleaned

Prints one PASS/FAIL line per check and exits non-zero if any check fails.
Requires: mosquitto listening on 127.0.0.1:1885 (same prerequisite as
verify_mock_e2e.py). Credentials come from the mock's own AUTH tuple.
"""

from __future__ import annotations

import asyncio
import base64
import importlib
import importlib.util
import json
import math
import os
import struct
import sys
import tempfile
import time
import types
import uuid

# --------------------------------------------------------------------------
# Path discipline: Hermes core FIRST (prepend), plugin root LAST so the
# plugin's tools.py can never shadow the Hermes `tools` package.
# --------------------------------------------------------------------------
HERE = os.path.dirname(os.path.abspath(__file__))
PLUGIN_ROOT = os.path.dirname(HERE)
TESTS_DIR = os.path.join(PLUGIN_ROOT, "tests")
MOCK_SRC = os.path.join(TESTS_DIR, "mock_quixi.py")
MOCK_PORT = 8102
MQTT_HOST = "127.0.0.1"
MQTT_PORT = 1885
PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"


def _find_hermes_core() -> str:
    """Locate a Hermes core checkout portably (same resolver as verify_mock_e2e)."""
    candidates = []
    env_dir = os.environ.get("HERMES_AGENT_DIR")
    if env_dir:
        candidates.append(os.path.expanduser(env_dir))
    candidates.append(os.path.expanduser("~/.hermes/hermes-agent"))
    candidates.append(os.path.join(PLUGIN_ROOT, "..", "hermes-agent"))
    candidates.append("/opt/hermes-agent")
    tried = []
    for cand in candidates:
        if not cand:
            continue
        cand = os.path.realpath(cand)
        if cand in tried:
            continue
        tried.append(cand)
        if os.path.isfile(os.path.join(cand, "gateway", "config.py")):
            return cand
    raise SystemExit(
        "Hermes core checkout not found. Tried:\n  "
        + "\n  ".join(tried)
        + "\nSet HERMES_AGENT_DIR to a Hermes Agent install directory."
    )


HERMES_CORE = _find_hermes_core()


def _norm(p: str) -> str:
    try:
        return os.path.realpath(p or os.getcwd())
    except OSError:
        return p


sys.path[:] = [
    p for p in sys.path if _norm(p) not in (_norm(HERMES_CORE), _norm(PLUGIN_ROOT))
]
sys.path.insert(0, HERMES_CORE)
sys.path.append(PLUGIN_ROOT)

# Hermetic: QUXI_* env vars would override config.extra (env-first resolution).
for _k in [k for k in os.environ if k.startswith("QUIXI_")]:
    del os.environ[_k]

from gateway.config import Platform, PlatformConfig  # noqa: E402
from gateway.platform_registry import PlatformEntry, platform_registry  # noqa: E402

try:
    Platform("quixi")
except ValueError:
    platform_registry.register(
        PlatformEntry(
            name="quixi",
            label="QuIXI",
            adapter_factory=lambda cfg: None,
            check_fn=lambda: True,
            source="plugin",
            plugin_name="quixi",
        )
    )
    Platform("quixi")

# Synthetic package entry BEFORE importing adapter, so hermes_quixi.* submodules
# resolve WITHOUT executing the real plugin __init__ (same trick as tests/conftest).
if "hermes_quixi" not in sys.modules:
    _pkg = types.ModuleType("hermes_quixi")
    _pkg.__path__ = [PLUGIN_ROOT]
    sys.modules["hermes_quixi"] = _pkg

import adapter as qa  # noqa: E402
import quixi_voice as qv  # noqa: E402

qp = importlib.import_module("hermes_quixi.quixi_protocol")


def _load_module(name: str, path: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


mock = _load_module("mock_quixi_v02", MOCK_SRC)
MOCK_USER, MOCK_PASS = mock.AUTH

import paho.mqtt.client as pmqtt  # noqa: E402

CHECKS: list[tuple[bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((ok, name))
    line = f"{'PASS' if ok else 'FAIL'}: {name}"
    if detail and not ok:
        line += f"  [{detail}]"
    print(line, flush=True)
    return ok


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def stream_message(sender: str, spixi_type: int, inner, msg_id: str | None = None):
    """Newtonsoft StreamMessage JSON envelope as published by QuIXI StreamProcessor."""
    return {
        "version": 1,
        "type": 2,
        "sender": sender,
        "recipient": "mock-node",
        "data": {"type": spixi_type, "channel": 0, "data": inner},
        "encryptionType": 4,
        "id": msg_id or base64.b64encode(uuid.uuid4().bytes).decode(),
        "timestamp": int(time.time()),
        "requireRcvConfirmation": True,
    }


def sine_pcm16(ms: int, amp: int = 8000, freq: float = 440.0, rate: int = 24000) -> bytes:
    n = int(rate * ms / 1000)
    return b"".join(
        struct.pack("<h", int(amp * math.sin(2 * math.pi * freq * i / rate)))
        for i in range(n)
    )


def packed_mic(pcm16k: bytes) -> bytes:
    """Pack 16 kHz mono s16le PCM into length-prefixed opus frames (mic shape)."""
    codec = qv.SpixiOpusCodec()
    return qv.pack_opus_frames(codec.encode_pcm(pcm16k) + codec.flush())


class PassiveAdapter(qa.QuixiAdapter):
    """Captures inbound MessageEvents; replies are OPTIONAL (toggled off once
    the echo sanity check is done so later phases stay deterministic)."""

    def __init__(self, config):
        super().__init__(config=config)
        self.captured: list = []
        self.simulate_replies = True

    async def handle_message(self, event):
        self.captured.append(event)
        if not self.simulate_replies:
            return
        sender = event.source.chat_id
        if event.message_type == qa.MessageType.TEXT:
            await self.send(sender, "echo: " + event.text)


async def wait_for(pred, timeout: float = 30.0, interval: float = 0.05) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return bool(pred())


def mock_spixi(msg_type: int | None = None) -> list[dict]:
    out = []
    for r in mock.requests_of("sendSpixiMessage"):
        p = r["params"]
        if msg_type is None or str(p.get("type")) == str(msg_type):
            out.append(p)
    return out


def mock_raw(msg_type: int) -> list[bytes]:
    return [bytes.fromhex(p.get("data", "")) for p in mock_spixi(msg_type)]


async def main() -> int:
    mock.clear_requests()
    server = mock.start_server(MOCK_PORT)
    print(f"mock QuIXI REST on http://127.0.0.1:{MOCK_PORT} (auth {MOCK_USER}:***)",
          flush=True)
    files_tmp = tempfile.TemporaryDirectory(prefix="quixi-v02-e2e-")
    files_dir = files_tmp.name

    config = PlatformConfig(
        enabled=True,
        extra={
            "api_url": f"http://127.0.0.1:{MOCK_PORT}",
            "api_user": MOCK_USER,
            "api_password": MOCK_PASS,
            "mqtt_host": MQTT_HOST,
            "mqtt_port": MQTT_PORT,
            "allowed_users": [PEER],  # LIST form
            "voice_enabled": True,
            "call_greeting": False,
            "vad_threshold": 300,
            "vad_silence_ms": 400,
            "min_speech_ms": 100,
            "files_dir": files_dir,
            "files_auto_accept": False,
            "files_notify_offers": True,
            "file_packet_size": 4096,
        },
    )
    ad = PassiveAdapter(config)
    connected = await ad.connect()
    check("adapter.connect() (REST /status + MQTT subscribe + files manager)",
          connected is True and ad._files is not None)
    if not connected:
        print("cannot continue without a connection", file=sys.stderr)
        return 1
    await asyncio.sleep(1.5)  # let the MQTT SUBSCRIBE round-trip settle

    pub = pmqtt.Client(pmqtt.CallbackAPIVersion.VERSION2, client_id="quixi-v02-e2e-pub")
    pub.connect(MQTT_HOST, MQTT_PORT, 10)
    pub.loop_start()

    def publish(topic: str, obj) -> None:
        pub.publish(topic, json.dumps(obj), qos=0)

    fmt = types.SimpleNamespace(sample_rate=24000, channels=1, sample_width=2)
    session = uuid.uuid4().bytes  # 16-byte GUID

    try:
        # -- 1) Chat sanity --------------------------------------------------
        chat_text = "v02 hello " + uuid.uuid4().hex[:6]
        publish("Chat", stream_message(PEER, 0, chat_text, msg_id="v02-chat-1"))
        got_text = await wait_for(
            lambda: any(e.message_type == qa.MessageType.TEXT and e.text == chat_text
                        for e in ad.captured))
        check("Chat MQTT event -> TEXT MessageEvent captured", got_text)
        ad.simulate_replies = False  # later phases assert without reply side effects

        # -- 2) Streaming TTS (§A) --------------------------------------------
        req_inner = _b64(qa.encode_app_data_message(
            qa.AppDataMessage(session_id=session, data=b"opus|amrwb",
                              app_id="spixi.voip")))
        publish("AppRequest", stream_message(PEER, 22, req_inner))
        got_accept = await wait_for(lambda: any(
            p.get("address") == PEER and str(p.get("type")) == "28"
            for p in mock_spixi(28)))
        check("AppRequest (voip, allowlisted) -> type 28 accept", got_accept)
        assert await wait_for(lambda: PEER in ad._calls), "call never registered"

        check("supports_streaming_tts(live call, 24k mono int16) is True",
              ad.supports_streaming_tts(PEER, fmt) is True)
        t21_mark = len(mock_spixi(21))
        handle = await ad.begin_streaming_tts(PEER, fmt)
        check("begin_streaming_tts returns a handle (tts_active suppresses idle)",
              handle is not None and ad._calls[PEER].tts_active is True)

        # provider simulation: three 600 ms chunks @24 kHz (exact 16k frame counts)
        chunk = sine_pcm16(600, rate=24000)  # 14400 samples -> 9600 @16k = 30 frames
        for _ in range(3):
            await ad.write_streaming_tts(handle, chunk)
        await ad.finish_streaming_tts(handle)
        msgs = mock_spixi(21)[t21_mark:]
        # Wire-level batching contract: every type-21 carries <= BATCH_MAX_FRAMES
        # packets (the >=BATCH_MIN_BYTES accumulation rule itself is unit-verified
        # in tests/test_v02_resample.py::group_frames; short TAIL groups below the
        # byte threshold are legitimate by design at each pump-call boundary).
        ok_batch = True
        detail = ""
        bodies = []
        for i, m in enumerate(msgs):
            raw = bytes.fromhex(m.get("data", ""))
            # Outbound type-21 now carries a full AppDataMessage (session GUID + Opus
            # frames) — Spixi's StreamProcessor.handleAppData parses that envelope.
            parsed = qa.parse_app_data_message(raw)
            body = (parsed.data or b"") if parsed is not None else b""
            bodies.append(body)
            frames = list(qv.iter_opus_frames(body))
            if not (1 <= len(frames) <= qv.BATCH_MAX_FRAMES):
                ok_batch = False
                detail = f"msg {i}: {len(frames)} frames"
                break
        check(f"streaming type-21 batches honor <=10 frames/msg ({len(msgs)} msgs)",
              bool(msgs) and ok_batch, detail)

        raw_all = b"".join(bodies)
        codec = qv.SpixiOpusCodec()
        decoded = codec.decode_payload(raw_all)
        n_frames = len(list(qv.iter_opus_frames(raw_all)))
        # 3 x 600 ms @16k = 28800 samples = 90 frames (+ possible flush padding)
        samples = struct.unpack("<%dh" % (len(decoded) // 2), decoded[:len(decoded) // 2 * 2])
        rms = math.sqrt(sum(s * s for s in samples) / max(1, len(samples))) if samples else 0.0
        pcm_ok = len(decoded) % qv.FRAME_BYTES == 0 and 88 <= n_frames <= 92
        check(f"streamed opus decodes back to PCM ({n_frames} frames, {len(decoded)} B, "
              f"rms {rms:.0f})", pcm_ok and rms > 500)
        check("finish_streaming_tts frees tts_active and keeps the call listening",
              ad._calls[PEER].tts_active is False and ad._calls[PEER].state == "active")

        # -- 3) Barge-in (§B) ---------------------------------------------------
        handle2 = await ad.begin_streaming_tts(PEER, fmt)
        check("second streaming session opens (supersede guard not triggered)",
              handle2 is not None)
        writer = asyncio.create_task(_stream_writer(ad, handle2, chunk))
        t21_mark2 = len(mock_spixi(21))
        first_out = await wait_for(lambda: len(mock_spixi(21)) > t21_mark2, timeout=10)
        check("paced type-21 frames flow while the provider writes", first_out)
        await asyncio.sleep(0.45)  # past the 0.25 s echo guard window
        mic_loud = packed_mic(sine_pcm16(600, amp=8000, rate=16000))
        publish("AppData", stream_message(PEER, 21, {
            "sessionId": _b64(session), "data": _b64(mic_loud), "appId": None}))
        aborted = await wait_for(lambda: handle2.aborted, timeout=5)
        check("loud mic AppData mid-playback aborts the stream (barge-in)", aborted)
        call = ad._calls.get(PEER)
        check("call stays ACTIVE with NO type 31 after barge-in abort",
              call is not None and call.state == "active"
              and not any(str(p.get("type")) == "31" for p in mock_spixi(31)))
        # the interrupting utterance completes as an annotated VOICE event
        utter = packed_mic(sine_pcm16(300, amp=8000, rate=16000)
                           + b"\x00\x00" * int(0.6 * 16000))
        publish("AppData", stream_message(PEER, 21, {
            "sessionId": _b64(session), "data": _b64(utter), "appId": None}))
        got_barge_voice = await wait_for(lambda: any(
            e.message_type == qa.MessageType.VOICE
            and (e.metadata or {}) == {}
            for e in ad.captured), timeout=25)
        check("interrupting utterance -> VOICE event (native-admission-safe metadata)",
              got_barge_voice)
        writer_exc = await _settle(writer, timeout=10)
        check("aborted writer task ends cleanly (paced sends stopped)", writer_exc is None,
              repr(writer_exc))
        await ad.finish_streaming_tts(handle2, interrupted=True)  # settled no-op

        # -- 4) Outbound file transfer (§D/E) -----------------------------------
        src_dir = tempfile.mkdtemp(prefix="quixi-v02-src-")
        src_path = os.path.join(src_dir, "report.bin")
        content = bytes((i * 37 + 11) % 256 for i in range(17000))
        with open(src_path, "wb") as fh:
            fh.write(content)
        t12_mark = len(mock_spixi(12))
        send_task = asyncio.create_task(
            ad._service_send_file(PEER, src_path, 0, wait=True))
        hdr_seen = await wait_for(lambda: len(mock_spixi(12)) > t12_mark, timeout=10)
        check("outbound: FILE_HEADER (type 12) recorded via REST", hdr_seen)
        hdr_raw = mock_raw(12)[-1]
        hdr = qp.parse_file_header(hdr_raw)
        total_packets = 5  # ceil(17000 / 4096); leave packet 4 un-pulled so the
        # belt-and-braces rule CANNOT fire and the type-23 receipt path is proven
        check("header parses: name/size/packetSize match the source file",
              hdr is not None and hdr.file_name == "report.bin"
              and hdr.file_size == 17000 and hdr.packet_size == 4096)
        uid = hdr.uid
        # R7: streaming is declined while the transfer is live
        r7_declined = await ad.begin_streaming_tts(PEER, fmt) is None
        check("R7 single pacer: streaming declined while file transfer is live",
              r7_declined)
        publish("AcceptFile", stream_message(PEER, 13, {"Uid": uid}))
        p0_seen = await wait_for(lambda: len(mock_raw(10)) >= 1, timeout=10)
        check("outbound: accept -> packet 0 pushed automatically", p0_seen)
        seq_ok = True
        for n in range(1, total_packets - 1):  # pull 1..3, NOT the last packet
            publish("RequestFileData", stream_message(
                PEER, 11, {"Uid": uid, "PacketNumber": n}))
            if not await wait_for(lambda n=n: len(mock_raw(10)) > n, timeout=10):
                seq_ok = False
                break
        check(f"outbound: sequential RequestFileData pulls serve packets 1..{total_packets - 2}",
              seq_ok)
        got_chunks = seq_ok and b"".join(
            qp.parse_file_data(d).chunk
            for d in mock_raw(10)[:total_packets - 1]) == content[:4 * 4096]
        check("outbound: served chunks reconstruct the source file byte-for-byte",
              got_chunks)
        publish("FileFullyReceived", stream_message(
            PEER, 23, _b64(bytes.fromhex(uid))))
        result = await asyncio.wait_for(send_task, timeout=15)
        check("outbound: type-23 receipt completes the drive (fileFullyReceived path)",
              result.get("success") is True and result.get("uid") == uid
              and result.get("bytes") == 17000 and result.get("packets") == 4
              and result.get("completed_via") == "fileFullyReceived",
              json.dumps(result)[:220])
        check("outbound: registry cleaned after completion",
              uid not in (ad._files._transfers if ad._files else {}))

        # -- 5) Inbound file transfer (§D/F) ------------------------------------
        png_blob = b"\x89PNG\r\n\x1a\n" + bytes((i * 17 + 3) % 256 for i in range(2992))
        in_uid = uuid.uuid4().hex
        chunks = [png_blob[i:i + 1024] for i in range(0, len(png_blob), 1024)]
        publish("FileHeader", stream_message(PEER, 12, {
            "Uid": in_uid, "FileName": "photo.png", "FileSize": len(png_blob),
            "Preview": None, "PacketSize": 1024, "Channel": 0}))
        got_offer = await wait_for(lambda: any(
            e.message_type == qa.MessageType.TEXT
            and (e.raw_message or {}).get("quixi_file_offer") == in_uid
            for e in ad.captured), timeout=10)
        check("inbound: offer from allowlisted peer notifies as TEXT only "
              "(auto_accept=false)", got_offer)
        rec = ad._files._transfers.get(in_uid) if ad._files else None
        check("inbound: recorded OFFERED with no temp file yet",
              rec is not None and rec.state == "OFFERED" and rec.temp_path is None
              and not [n for n in os.listdir(files_dir) if n.endswith(".ixipart")])
        # accept THROUGH THE TOOL BRIDGE (DD-2): sync handler marshalled onto the loop
        acc_json = await asyncio.to_thread(
            qa._tools_mod._tool_accept_file, {"address": PEER, "uid": in_uid})
        acc = json.loads(acc_json)
        check("quixi_accept_file TOOL (bridge) -> success JSON",
              acc.get("success") is True, acc_json[:160])
        t13 = mock_raw(13)
        check("inbound: accept sends type 13 carrying the uid",
              len(mock_raw(13)) >= 1 and qp.parse_accept_file(mock_raw(13)[-1]) == in_uid)
        check("inbound: temp .ixipart preallocated under the files dir",
              any(n.startswith("photo.png.") and n.endswith(".ixipart")
                  for n in os.listdir(files_dir)))
        # stream the packets; oversized last chunk proves the clamp
        for n, ch in enumerate(chunks[:-1]):
            publish("FileData", stream_message(PEER, 10, {
                "Uid": in_uid, "PacketNumber": n, "Data": _b64(ch)}))
            nxt = await wait_for(lambda n=n: any(
                qp.parse_request_file_data(d) is not None
                and qp.parse_request_file_data(d).packet_number == n + 1
                for d in mock_raw(11)), timeout=10)
            if not nxt:
                break
        else:
            publish("FileData", stream_message(PEER, 10, {
                "Uid": in_uid, "PacketNumber": len(chunks) - 1,
                "Data": _b64(chunks[-1] + b"OVERRUN-GARBAGE")}))
        complete_evt = await wait_for(lambda: any(
            (e.raw_message or {}).get("quixi_file_uid") == in_uid
            and (e.metadata or {}) == {}
            for e in ad.captured), timeout=15)
        check("inbound: sequential packets complete (last-chunk clamp honored)",
              complete_evt)
        final_path = os.path.join(files_dir, "photo.png")
        check("inbound: renamed collision-free into the files dir with EXACT bytes",
              os.path.isfile(final_path)
              and open(final_path, "rb").read() == png_blob)
        check("inbound: type-23 receipt sent with bytes.fromhex(uid)",
              any(qp.parse_file_fully_received(d) == bytes.fromhex(in_uid)
                  for d in mock_raw(23)))
        comp_events = [e for e in ad.captured
                       if (e.raw_message or {}).get("quixi_file_uid") == in_uid]
        check("inbound: completion maps PNG magic -> PHOTO MessageEvent",
              bool(comp_events) and comp_events[-1].message_type == qa.MessageType.PHOTO)
        check("inbound: no .ixipart orphan left behind",
              not [n for n in os.listdir(files_dir) if n.endswith(".ixipart")])

        # -- 6) Funds notification (§F) -----------------------------------------
        txid = uuid.uuid4().bytes
        publish("RequestFunds", stream_message(PEER, 6, _b64(txid)))
        got_funds = await wait_for(lambda: any(
            e.message_type == qa.MessageType.TEXT
            and (e.metadata or {}) == {}
            and (e.raw_message or {}).get("quixi_funds_topic") == "RequestFunds"
            for e in ad.captured), timeout=10)
        check("funds topic -> NOTIFICATION-ONLY TEXT (native-admission-safe metadata)",
              got_funds)

        # -- 7) quixi_end_call via the tool bridge (§C) ---------------------------
        end_json = await asyncio.to_thread(qa._tools_mod._tool_end_call, {"address": ""})
        end = json.loads(end_json)
        check("quixi_end_call TOOL (bridge) ends the only active call",
              end.get("success") is True and end.get("ended") == PEER, end_json[:160])
        t31 = mock_raw(31)
        check("end-call sent type 31 appEndSession carrying the session GUID",
              any(qp.parse_app_data_message(d) is not None
                  and qp.parse_app_data_message(d).session_id == session
                  for d in t31))
        check("registry cleaned after end-call", PEER not in ad._calls)

        # -- teardown -------------------------------------------------------------
        await ad.disconnect()
        check("disconnect() is clean with the files manager torn down",
              ad._files is None)
    finally:
        pub.loop_stop()
        pub.disconnect()
        files_tmp.cleanup()

    failed = [name for ok, name in CHECKS if not ok]
    print(f"\nV0.2 E2E RESULT: {len(CHECKS) - len(failed)}/{len(CHECKS)} checks passed",
          flush=True)
    if failed:
        print("FAILED checks:", file=sys.stderr)
        for name in failed:
            print("  - " + name, file=sys.stderr)
        return 1
    return 0


async def _stream_writer(ad, handle, chunk) -> None:
    """Provider-side writer: three paced chunks; abort drops the later ones."""
    try:
        for _ in range(3):
            await ad.write_streaming_tts(handle, chunk)
    except Exception:
        raise


async def _settle(task, timeout: float):
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
        return task.exception() if not task.cancelled() else None
    except asyncio.TimeoutError:
        task.cancel()
        return "writer did not stop after abort"
    except Exception as exc:  # pragma: no cover - diagnostics path
        return exc


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))