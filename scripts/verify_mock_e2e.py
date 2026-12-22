#!/usr/bin/env python3
"""End-to-end verification of the hermes-quixi plugin.

Starts the vendored mock QuIXI node (tests/mock_quixi.py; REST :8101 with
basic auth taken from the mock's own AUTH tuple), connects the REAL adapter
(paho MQTT to mosquitto on 127.0.0.1:1885 + httpx REST), then
publishes real MQTT JSON through paho and asserts the full Spixi call/chat
flow, including the simulated Hermes replies:

  1. Chat                      -> TEXT event + 'echo: <text>' /sendChatMessage
  2. AppRequest (voip, allow)  -> type 28 accept, AppDataMessage(session, b"opus")
  3. AppData (mapped dict,     -> VOICE event with WAV, 'spoken reply',
     packed opus tone+silence)    and type 21 opus frames decoding to PCM
  4. AppRequest (not allowed)  -> type 29 reject
  5. RequestAdd2               -> NO /acceptContact (never auto-accepted)
  6. tools handlers (env       -> success JSON for all seven quixi tools
     QUIXI_API_URL=:8101)
  7. disconnect                -> type 31 hangup recorded

Prints one PASS/FAIL line per check and exits non-zero if any check fails.

Config note: the task spec writes ``allowed_users=[PEER]`` (list form). The
first verification pass found production str()-coerced list values (bug #1,
config.py); Daedalus has since fixed it. This script now uses the LIST form
directly, exercising the fix end-to-end through the adapter's accept path.
"""

from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import os
import sys
import time
import uuid
import wave

# --------------------------------------------------------------------------
# Path discipline: Hermes core FIRST (prepend), plugin root LAST so the
# plugin's tools.py can never shadow the Hermes `tools` package.
# --------------------------------------------------------------------------
HERE = os.path.dirname(os.path.abspath(__file__))
PLUGIN_ROOT = os.path.dirname(HERE)
TESTS_DIR = os.path.join(PLUGIN_ROOT, "tests")
FIXTURES = os.path.join(TESTS_DIR, "fixtures")
MOCK_PORT = 8101
MQTT_HOST = "127.0.0.1"
MQTT_PORT = 1885
PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
OTHER = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"
# Vendored assets (repo-relative; nothing outside the repo is required):
MOCK_SRC = os.path.join(TESTS_DIR, "mock_quixi.py")
TTS_MP3 = os.path.join(FIXTURES, "tts_reply.mp3")
TONE_WAV = os.path.join(FIXTURES, "tone_speech.wav")


def _find_hermes_core() -> str:
    """Locate a Hermes core checkout portably.

    Order: ``$HERMES_AGENT_DIR`` -> ``~/.hermes/hermes-agent`` ->
    ``<repo>/../hermes-agent`` -> ``/opt/hermes-agent``. A candidate must
    contain ``gateway/config.py``; otherwise exit with a clear message
    naming every location tried.
    """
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
        + "\nSet HERMES_AGENT_DIR to a Hermes Agent install directory "
        "(the one containing gateway/config.py), e.g. ~/.hermes/hermes-agent."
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

import adapter as qa  # noqa: E402
import quixi_voice as qv  # noqa: E402  (pure helpers: iter_opus_frames/frame_rms)


def _load_module(name: str, path: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


mock = _load_module("mock_quixi", MOCK_SRC)
quixi_tools = _load_module("quixi_plugin_tools", os.path.join(PLUGIN_ROOT, "tools.py"))

# The mock's own AUTH tuple is the single source of truth for the test
# credentials (avoids hardcoding a secret-looking literal in this file).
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


def tone_packed_opus(silence_s: float = 0.9) -> bytes:
    """Packed <h-length-prefixed opus frames of tone_speech.wav + silence."""
    with wave.open(TONE_WAV, "rb") as w:
        pcm = w.readframes(w.getnframes())
    pcm += b"\x00\x00" * int(silence_s * 16000)
    codec = qa.SpixiOpusCodec()
    return qa.pack_opus_frames(codec.encode_pcm(pcm))


class SimulatingAdapter(qa.QuixiAdapter):
    """Captures inbound events and simulates the Hermes side of a conversation."""

    def __init__(self, config):
        super().__init__(config=config)
        self.captured: list = []

    async def handle_message(self, event):
        self.captured.append(event)
        sender = (event.metadata or {}).get("ixian_sender") or event.source.chat_id
        if event.message_type == qa.MessageType.TEXT:
            await self.send(sender, "echo: " + event.text)
        elif event.message_type == qa.MessageType.VOICE:
            await self.send(sender, "spoken reply")
            await self.send_voice(sender, TTS_MP3)


async def wait_for(pred, timeout: float = 30.0, interval: float = 0.1) -> bool:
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


def mock_chat() -> list[dict]:
    return [r["params"] for r in mock.requests_of("sendChatMessage")]


async def main() -> int:
    mock.clear_requests()
    server = mock.start_server(MOCK_PORT)
    print(f"mock QuIXI REST on http://127.0.0.1:{MOCK_PORT} (auth {MOCK_USER}:***)", flush=True)

    config = PlatformConfig(
        enabled=True,
        extra={
            "api_url": f"http://127.0.0.1:{MOCK_PORT}",
            "api_user": MOCK_USER,
            "api_password": MOCK_PASS,
            "mqtt_host": MQTT_HOST,
            "mqtt_port": MQTT_PORT,
            "allowed_users": [PEER],  # LIST form (task spec); fix verified here
            "voice_enabled": True,
            "call_greeting": False,
            "vad_threshold": 300,
            "vad_silence_ms": 400,
            "min_speech_ms": 100,
        },
    )
    ad = SimulatingAdapter(config)
    connected = await ad.connect()
    check("adapter.connect() (REST /status + MQTT subscribe)", connected is True)
    if not connected:
        print("cannot continue without a connection", file=sys.stderr)
        return 1
    await asyncio.sleep(1.5)  # let the MQTT SUBSCRIBE round-trip settle

    pub = pmqtt.Client(pmqtt.CallbackAPIVersion.VERSION2, client_id="quixi-e2e-pub")
    pub.connect(MQTT_HOST, MQTT_PORT, 10)
    pub.loop_start()

    def publish(topic: str, obj) -> None:
        pub.publish(topic, json.dumps(obj), qos=0)

    try:
        # -- 1) Chat -> TEXT event + simulated echo reply -------------------
        chat_text = "hello e2e " + uuid.uuid4().hex[:6]
        publish("Chat", stream_message(PEER, 0, chat_text, msg_id="e2e-chat-1"))
        got_text = await wait_for(
            lambda: any(
                e.message_type == qa.MessageType.TEXT and e.text == chat_text
                for e in ad.captured
            )
        )
        check("Chat MQTT event -> TEXT MessageEvent captured", got_text)
        got_echo = await wait_for(
            lambda: any(
                p.get("address") == PEER and p.get("message") == "echo: " + chat_text
                for p in mock_chat()
            )
        )
        check("TEXT reply simulated -> /sendChatMessage 'echo: <text>' recorded", got_echo)

        # -- 2) allowlisted VoIP AppRequest -> type 28 accept ---------------
        session = uuid.uuid4().bytes  # 16-byte GUID
        req_inner = _b64(
            qa.encode_app_data_message(
                qa.AppDataMessage(session_id=session, data=b"opus|amrwb", app_id="spixi.voip")
            )
        )
        publish("AppRequest", stream_message(PEER, 22, req_inner))
        got_accept = await wait_for(
            lambda: any(
                p.get("address") == PEER
                and str(p.get("type")) == "28"
                and bytes.fromhex(p.get("data", ""))
                == qa.encode_app_data_message(qa.AppDataMessage(session_id=session, data=b"opus"))
                for p in mock_spixi(28)
            )
        )
        check(
            "allowlisted AppRequest (voip) -> /sendSpixiMessage type 28 accept "
            "AppDataMessage(session, b'opus')",
            got_accept,
        )
        check("call tracked as active", PEER in ad._calls and ad._calls[PEER].state == "active")

        # -- 3) AppData mapped dict -> VOICE + spoken reply + type 21 -------
        packed = tone_packed_opus(0.9)
        publish(
            "AppData",
            stream_message(
                PEER,
                21,
                {"sessionId": _b64(session), "data": _b64(packed), "appId": None},
            ),
        )
        got_voice = await wait_for(
            lambda: any(e.message_type == qa.MessageType.VOICE for e in ad.captured),
            timeout=40,
        )
        check("AppData (packed opus tone+silence) -> VOICE MessageEvent captured", got_voice)
        # expected outbound packet count: send_voice encodes the whole TTS decode
        # (len must be a multiple of FRAME_BYTES; every packet is counted once)
        tts_pcm = await qv.decode_audio_file_to_pcm16k(TTS_MP3)
        expected_packets = max(1, len(tts_pcm) // qv.FRAME_BYTES)

        def t21_payloads():
            bodies = []
            for p in mock_spixi(21):
                parsed = qa.parse_app_data_message(bytes.fromhex(p.get("data", "")))
                if parsed is not None:
                    bodies.append(parsed.data or b"")
            return bodies

        def t21_concat():
            return b"".join(t21_payloads())

        voice_events = [e for e in ad.captured if e.message_type == qa.MessageType.VOICE]
        if voice_events:
            ev = voice_events[0]
            wav_ok = False
            wav_detail = ""
            try:
                path = ev.media_urls[0]
                with wave.open(path, "rb") as w:
                    wav_ok = (
                        w.getframerate() == 16000
                        and w.getnchannels() == 1
                        and w.getsampwidth() == 2
                        and w.getnframes() > 0
                    )
                    wav_detail = f"{w.getnframes()} frames @ {path}"
            except Exception as exc:  # noqa: BLE001
                wav_detail = str(exc)
            check("VOICE event carries a valid 16 kHz mono WAV", wav_ok, wav_detail)
        got_spoken = await wait_for(
            lambda: any(
                p.get("address") == PEER and p.get("message") == "spoken reply"
                for p in mock_chat()
            ),
            timeout=40,
        )
        check("VOICE reply simulated -> /sendChatMessage 'spoken reply' recorded", got_spoken)
        # wait for the FULL paced stream (send_voice batches with 20 ms pacing),
        # not just the first frame batch
        got_t21 = await wait_for(
            lambda: len(list(qv.iter_opus_frames(t21_concat()))) >= expected_packets,
            timeout=60,
        )
        check(
            f"send_voice streamed /sendSpixiMessage type 21 frames "
            f"(expected {expected_packets} packets)",
            got_t21,
        )
        if got_t21:
            concatenated = t21_concat()
            packets = list(qv.iter_opus_frames(concatenated))
            decoded = qv.SpixiOpusCodec().decode_payload(concatenated)
            ok_frames = (
                len(packets) > 0
                and len(decoded) > 0
                and len(decoded) % 640 == 0
                and qv.frame_rms(decoded) > 0
            )
            check(
                f"type 21 output frames decode to PCM "
                f"({len(packets)} packets, {len(decoded)} bytes, rms {qv.frame_rms(decoded):.0f})",
                ok_frames,
            )

        # -- 4) non-allowlisted call -> type 29 reject ----------------------
        session2 = uuid.uuid4().bytes
        publish(
            "AppRequest",
            stream_message(
                OTHER,
                22,
                _b64(
                    qa.encode_app_data_message(
                        qa.AppDataMessage(session_id=session2, data=b"opus|amrwb", app_id="spixi.voip")
                    )
                ),
            ),
        )
        got_reject = await wait_for(
            lambda: any(
                p.get("address") == OTHER
                and str(p.get("type")) == "29"
                and bytes.fromhex(p.get("data", ""))
                == qa.encode_app_data_message(qa.AppDataMessage(session_id=session2, data=None))
                for p in mock_spixi(29)
            )
        )
        check("non-allowlisted AppRequest -> /sendSpixiMessage type 29 reject", got_reject)
        check("no call tracked for non-allowlisted sender", OTHER not in ad._calls)

        # -- 5) RequestAdd2 -> never auto-accepted --------------------------
        publish("RequestAdd2", stream_message(PEER, 40, "contact request"))
        await asyncio.sleep(1.5)
        check(
            "RequestAdd2 -> NO /acceptContact recorded",
            mock.requests_of("acceptContact") == [],
            f"records={mock.requests_of('acceptContact')}",
        )

        # -- 6) tools handlers against the mock (env-driven) ----------------
        os.environ["QUIXI_API_URL"] = f"http://127.0.0.1:{MOCK_PORT}"
        os.environ["QUIXI_API_USER"] = MOCK_USER
        os.environ["QUIXI_API_PASSWORD"] = MOCK_PASS
        tool_specs = {name: handler for name, _desc, _schema, handler in quixi_tools._TOOL_SPECS}
        tool_calls = [
            ("quixi_status", tool_specs["quixi_status"], {}),
            ("quixi_contacts", tool_specs["quixi_contacts"], {}),
            ("quixi_send_message", tool_specs["quixi_send_message"], {"address": PEER, "message": "e2e tools"}),
            ("quixi_get_messages", tool_specs["quixi_get_messages"], {"address": PEER}),
            ("quixi_add_contact", tool_specs["quixi_add_contact"], {"address": PEER}),
            ("quixi_accept_contact", tool_specs["quixi_accept_contact"], {"address": PEER}),
            ("quixi_remove_contact", tool_specs["quixi_remove_contact"], {"address": PEER}),
        ]
        for name, handler, args in tool_calls:
            try:
                out = json.loads(handler(args))
                ok = out.get("success") is True
                detail = "" if ok else json.dumps(out)[:200]
            except Exception as exc:  # noqa: BLE001
                ok, detail = False, str(exc)[:200]
            check(f"tool {name} -> success JSON", ok, detail)
        for k in ("QUIXI_API_URL", "QUIXI_API_USER", "QUIXI_API_PASSWORD"):
            os.environ.pop(k, None)

        # -- 7) disconnect -> hangup ----------------------------------------
        await ad.disconnect()
        got_hangup = await wait_for(
            lambda: any(
                p.get("address") == PEER
                and str(p.get("type")) == "31"
                and bytes.fromhex(p.get("data", ""))
                == qa.encode_app_data_message(qa.AppDataMessage(session_id=session, data=None))
                for p in mock_spixi(31)
            ),
            timeout=10,
        )
        check("disconnect -> /sendSpixiMessage type 31 hangup recorded", got_hangup)
        check("adapter state cleared after disconnect", ad._calls == {} and ad._rest is None)
    finally:
        pub.loop_stop()
        pub.disconnect()
        server.shutdown()

    passed = sum(1 for ok, _ in CHECKS if ok)
    total = len(CHECKS)
    print(f"\nE2E RESULT: {passed}/{total} checks passed", flush=True)
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))