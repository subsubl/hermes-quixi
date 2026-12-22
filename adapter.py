"""QuIXI platform adapter: Spixi text chat + VoIP voice calls bridged to Hermes."""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
import sys
import time
import types
import urllib.parse
from dataclasses import dataclass
from typing import Any, Optional
from uuid import uuid4

try:
    import paho.mqtt.client as mqtt
except ImportError:  # bare checkout / doctor probe: degrade cleanly, never crash registration
    mqtt = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)
_HERE = os.path.dirname(os.path.abspath(__file__))


def _load(name: str):
    """Import *name* with the plugin dir hidden from sys.path: its ``tools.py``
    would otherwise shadow hermes's ``tools`` package in the gateway chain."""
    stripped = [p for p in sys.path if os.path.abspath(p or ".") != _HERE]
    if stripped == sys.path:
        return importlib.import_module(name)
    saved, sys.path = sys.path, stripped
    try:
        return importlib.import_module(name)
    finally:
        sys.path = saved


_gc, _pb = _load("gateway.config"), _load("gateway.platforms.base")
_pe, _ph = _load("gateway.platforms.event"), _load("gateway.platforms.helpers")
Platform, PlatformConfig = _gc.Platform, _gc.PlatformConfig
BasePlatformAdapter, SendResult = _pb.BasePlatformAdapter, _pb.SendResult
cache_audio_from_bytes = _pb.cache_audio_from_bytes
MessageEvent, MessageType = _pe.MessageEvent, _pe.MessageType
MessageDeduplicator = _ph.MessageDeduplicator

# Siblings use relative imports; when imported top-level (tests, `import adapter`)
# expose the plugin directory as a synthetic package first.
_pkg = __package__ or "hermes_quixi"
if _pkg not in sys.modules:
    _m = types.ModuleType(_pkg)
    _m.__path__ = [_HERE]
    sys.modules[_pkg] = _m
_config = importlib.import_module(_pkg + ".config")
_protocol = importlib.import_module(_pkg + ".quixi_protocol")
_client = importlib.import_module(_pkg + ".quixi_client")
_voice = importlib.import_module(_pkg + ".quixi_voice")
QuixiSettings, QuixiRestClient = _config.QuixiSettings, _client.QuixiRestClient
AppDataMessage, SpixiMessageCode = _protocol.AppDataMessage, _protocol.SpixiMessageCode
encode_app_data_message, normalize_address = (
    _protocol.encode_app_data_message, _protocol.normalize_address)
parse_app_data_message = _protocol.parse_app_data_message
EnergyVad, OpusUnavailable, CorruptStreamError = (
    _voice.EnergyVad, _voice.OpusUnavailable, _voice.CorruptStreamError)
SpixiOpusCodec, decode_audio_file_to_pcm16k = _voice.SpixiOpusCodec, _voice.decode_audio_file_to_pcm16k
pack_opus_frames, pcm_to_wav_bytes = _voice.pack_opus_frames, _voice.pcm_to_wav_bytes
BATCH_MIN_BYTES, BATCH_MAX_FRAMES = _voice.BATCH_MIN_BYTES, _voice.BATCH_MAX_FRAMES
FRAME_PACING_S = _voice.FRAME_PACING_S

TOPICS = ("Chat", "AppRequest", "AppData", "AppRequestAccept", "AppRequestReject",
          "AppEndSession", "RequestAdd2", "AcceptAdd2", "Nick", "FriendStatusUpdate")
THINKING_SAFETY_S = 180.0
# §3 idle-call timeout: ACTIVE with no inbound AppData for this long => send 31, CLOSED.
IDLE_CALL_TIMEOUT_S = 120.0

# Hardening constants (module-level for testability; tests may monkeypatch).
MAX_ACTIVE_CALLS = 4  # M3: global concurrent-call cap; excess AppRequests get type-29 rejects
INBOUND_QUEUE_MAXSIZE = 1000  # M3: bounded MQTT->loop queue; drop-on-full, never blocks paho/loop
QUEUE_DROP_WARN_INTERVAL_S = 60.0  # M3: rate limit for inbound queue-full warnings
CACHE_MAX_ENTRIES = 1000  # M3: _nicks / _last_channel cap (insertion-order prune, oldest first)
SESSION_ID_LEN = 16  # L2: Spixi VoIP session GUID size; wrong-length sessions are rejected
LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})  # M1/L3 trust-boundary checks


@dataclass
class ActiveCall:
    """One inbound Spixi VoIP call (``app_id == "spixi.voip"``) with one peer."""

    session_id: bytes
    peer: str
    nickname: str
    state: str = "active"  # active | thinking | closed
    codec_name: str = "opus"
    codec_obj: Any = None
    vad: Any = None
    thinking_task: Optional[asyncio.Task] = None
    safety_handle: Optional[asyncio.TimerHandle] = None
    idle_handle: Optional[asyncio.TimerHandle] = None
    last_inbound: float = 0.0  # loop.time() of the last inbound AppData frame (idle watchdog)
    tts_active: bool = False  # send_voice/TTS in progress suppresses the idle timeout (§8)


def _spixi_payload(payload: Any) -> dict:
    """The ``data`` (SpixiMessage) dict of an MQTT payload, or ``{}``."""
    data = payload.get("data") if isinstance(payload, dict) else None
    return data if isinstance(data, dict) else {}


def _cancel_timer(call: ActiveCall) -> None:
    if call.safety_handle is not None:
        call.safety_handle.cancel()
        call.safety_handle = None


def _cancel_thinking(call: ActiveCall) -> None:
    if call.thinking_task is not None and not call.thinking_task.done():
        call.thinking_task.cancel()
    call.thinking_task = None


def _cancel_idle_timer(call: ActiveCall) -> None:
    if call.idle_handle is not None:
        call.idle_handle.cancel()
        call.idle_handle = None


def _is_loopback_host(host: Any) -> bool:
    """True for localhost / 127.0.0.0-8 / ::1 spellings (bracketed IPv6 and trailing dot tolerated)."""
    text = str(host or "").strip().lower().rstrip(".")
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    return text in LOOPBACK_HOSTS or text.startswith("127.")


def _cache_put(cache: dict, key: Any, value: Any) -> None:
    """Bounded cache write (M3): dicts iterate in insertion order, so entries
    beyond ``CACHE_MAX_ENTRIES`` prune oldest-first."""
    cache[key] = value
    overflow = len(cache) - CACHE_MAX_ENTRIES
    if overflow > 0:
        for stale_key in list(cache)[:overflow]:
            del cache[stale_key]


class QuixiAdapter(BasePlatformAdapter):
    def __init__(self, config: PlatformConfig):
        super().__init__(config=config, platform=Platform("quixi"))
        self._settings: Optional[QuixiSettings] = None
        self._rest: Optional[QuixiRestClient] = None
        self._mqtt: Optional[mqtt.Client] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._queue: Optional[asyncio.Queue] = None
        self._consumer: Optional[asyncio.Task] = None
        self._calls: dict[str, ActiveCall] = {}
        self._nicks: dict[str, str] = {}
        self._last_channel: dict[str, int] = {}
        self._dedup = MessageDeduplicator()
        self._housekeeping: set[asyncio.Task] = set()  # fire-and-forget tasks; cancelled on disconnect
        self._queue_drops = 0
        self._last_drop_warn = 0.0

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if mqtt is None:
            logger.error(
                "quixi: paho-mqtt is not installed — cannot start the MQTT transport "
                "(pip install paho-mqtt, or: hermes plugins validate <plugin-dir> --install-deps)"
            )
            return False
        settings = QuixiSettings.from_config(self.config)
        self._settings = settings
        # M1 hardening: MQTT is unauthenticated plaintext — warn off-loopback and
        # REFUSE allow-all mode there (any sender would be admitted over an untrusted channel).
        mqtt_loopback = _is_loopback_host(settings.mqtt_host)
        if not mqtt_loopback:
            logger.warning(
                "quixi: MQTT broker %s:%s is NOT loopback — the connection is unauthenticated "
                "plaintext; treat the broker host as a trust boundary",
                settings.mqtt_host, settings.mqtt_port)
            if settings.allow_all:
                logger.error(
                    "quixi: refusing to start — QUIXI_ALLOW_ALL_USERS=true with a non-loopback "
                    "MQTT broker would admit ANY sender over an untrusted plaintext channel")
                return False
        # L3 hardening: warn once per connect when Basic auth / queries ride plain http
        # to a non-loopback host.
        api_split = urllib.parse.urlsplit(settings.api_url)
        if api_split.scheme == "http" and not _is_loopback_host(api_split.hostname or ""):
            logger.warning(
                "quixi: REST API URL %s is plain http to a non-loopback host — Basic-auth "
                "credentials and query parameters travel in clear", settings.api_url)
        rest = QuixiRestClient(settings.api_url, settings.api_user, settings.api_password)
        try:
            await rest.status()
        except Exception as exc:
            logger.error("quixi: REST /status check failed: %s", exc)
            await rest.close()
            return False
        self._rest = rest
        self._loop = asyncio.get_running_loop()
        self._queue = asyncio.Queue(maxsize=INBOUND_QUEUE_MAXSIZE)
        self._queue_drops = 0
        self._last_drop_warn = 0.0
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id="hermes-quixi-" + uuid4().hex[:8])
        client.on_connect = self._on_mqtt_connect
        client.on_message = self._on_mqtt_message
        try:
            client.connect_async(settings.mqtt_host, settings.mqtt_port, 60)
            client.loop_start()
        except Exception as exc:
            logger.error("quixi: MQTT startup failed: %s", exc)
            await rest.close()
            self._rest = None
            return False
        self._mqtt = client
        self._consumer = asyncio.create_task(self._mqtt_consumer())
        self._mark_connected()
        logger.info("quixi: connected (api %s, mqtt %s:%s)",
                    settings.api_url, settings.mqtt_host, settings.mqtt_port)
        return True

    async def disconnect(self) -> None:
        for task in list(self._housekeeping):  # no ghost hangup tasks after teardown
            task.cancel()
        self._housekeeping.clear()
        for call in list(self._calls.values()):
            try:
                await self._rest.send_spixi_message(
                    call.peer, int(SpixiMessageCode.APP_END_SESSION),
                    encode_app_data_message(AppDataMessage(call.session_id, None)))
            except Exception as exc:
                logger.warning("quixi: failed to end session for %s: %s", call.peer, exc)
            self._close_call(call)
        self._calls.clear()
        if self._consumer is not None:
            self._consumer.cancel()
            self._consumer = None
        if self._mqtt is not None:
            for stop in (self._mqtt.disconnect, self._mqtt.loop_stop):
                try:
                    stop()
                except Exception:
                    pass
            self._mqtt = None
        if self._rest is not None:
            await self._rest.close()
            self._rest = None
        self._loop = None
        self._mark_disconnected()

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: Optional[dict] = None) -> SendResult:
        channel = int((metadata or {}).get("channel", 0))
        try:
            await self._rest.send_chat_message(chat_id, content, channel)
        except Exception as exc:
            return SendResult(success=False, error=str(exc))
        return SendResult(success=True, message_id=uuid4().hex)

    async def get_chat_info(self, chat_id: str) -> dict:
        return {"name": self._nicks.get(chat_id, chat_id), "type": "dm"}

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: Optional[dict] = None,
                         **kwargs: Any) -> SendResult:
        call = self._calls.get(chat_id)
        if call is None:
            return SendResult(success=False, error="no active Spixi voice call")
        call.tts_active = True  # §8 Long TTS row: in-progress TTS suppresses the idle watchdog
        try:
            pcm = await decode_audio_file_to_pcm16k(audio_path)
            frames: list[bytes] = call.codec_obj.encode_pcm(pcm) + call.codec_obj.flush()
            batches: list[list[bytes]] = []
            batch: list[bytes] = []
            size = 0
            for frame in frames:
                batch.append(frame)
                size += len(frame) + 2  # 2-byte length prefix per packet
                if size >= BATCH_MIN_BYTES or len(batch) >= BATCH_MAX_FRAMES:
                    batches.append(batch)
                    batch, size = [], 0
            if batch:
                batches.append(batch)
            for group in batches:
                if call.state == "closed":
                    break
                await self._rest.send_spixi_message(
                    chat_id, int(SpixiMessageCode.APP_DATA), pack_opus_frames(group))
                await asyncio.sleep(FRAME_PACING_S * len(group))
            if call.state != "closed":
                call.state = "active"
                call.vad.reset()
            _cancel_timer(call)
            return SendResult(success=True)
        except Exception as exc:
            logger.exception("quixi: send_voice to %s failed", chat_id)
            return SendResult(success=False, error=str(exc))
        finally:
            call.tts_active = False

    def _on_mqtt_connect(self, client, userdata, connect_flags, reason_code, properties):
        if reason_code.is_failure:
            logger.error("quixi: MQTT connect failed: %s", reason_code)
            return
        client.subscribe([(topic, 0) for topic in TOPICS])
        logger.info("quixi: MQTT subscribed to %d topics", len(TOPICS))

    def _on_mqtt_message(self, client, userdata, message):
        loop = self._loop
        if loop is None:
            return
        try:
            # Hand off to the loop thread: the bounded put happens THERE (_enqueue),
            # so the paho network thread never blocks on a full queue (§2 contract).
            loop.call_soon_threadsafe(self._enqueue, message.topic, message.payload)
        except RuntimeError:
            pass  # event loop already closed during shutdown

    def _enqueue(self, topic: str, raw) -> None:
        """Loop-side bounded enqueue (M3): drop-on-full, never raises into the loop,
        queue-full warnings rate-limited to one per QUEUE_DROP_WARN_INTERVAL_S."""
        queue = self._queue
        if queue is None:
            return
        try:
            queue.put_nowait((topic, raw))
        except asyncio.QueueFull:
            self._queue_drops += 1
            now = time.monotonic()
            if now - self._last_drop_warn >= QUEUE_DROP_WARN_INTERVAL_S:
                self._last_drop_warn = now
                logger.warning(
                    "quixi: inbound queue full (maxsize %d) — dropped MQTT message on topic %s "
                    "(total drops %d; further warnings rate-limited to one per %gs)",
                    INBOUND_QUEUE_MAXSIZE, topic, self._queue_drops, QUEUE_DROP_WARN_INTERVAL_S)

    async def _mqtt_consumer(self):
        while True:
            topic, raw = await self._queue.get()
            try:
                payload_obj = json.loads(raw)
            except Exception:
                logger.warning("quixi: unparsable MQTT payload on topic %s", topic)
                continue
            await self._handle_event(topic, payload_obj)

    async def _handle_event(self, topic: str, payload_obj: Any) -> None:
        if not isinstance(payload_obj, dict):
            return
        try:
            if topic == "Chat":
                await self._on_chat(payload_obj)
            elif topic == "Nick":
                self._on_nick(payload_obj)
            elif topic == "AppRequest":
                await self._on_app_request(payload_obj)
            elif topic == "AppData":
                await self._on_app_data(payload_obj)
            elif topic in ("AppRequestAccept", "AppRequestReject", "AppEndSession"):
                await self._on_session_event(payload_obj, topic)
            elif topic == "RequestAdd2":
                logger.warning("quixi: inbound contact request from %s — not auto-accepting",
                               normalize_address(payload_obj.get("sender")))
            elif topic == "AcceptAdd2":
                logger.info("quixi: contact add accepted by %s",
                            normalize_address(payload_obj.get("sender")))
            # FriendStatusUpdate: presence is ignored on purpose.
        except Exception:
            logger.exception("quixi: error handling MQTT topic %s", topic)

    async def _on_chat(self, payload: dict) -> None:
        outer = _spixi_payload(payload)
        if outer.get("type") != 0:  # SpixiMessageCode.CHAT
            return
        text = outer.get("data")
        if not isinstance(text, str):
            return
        sender = normalize_address(payload.get("sender"))
        if not sender:
            return
        raw_id = payload.get("id")
        msg_id = str(raw_id) if raw_id is not None else None
        if msg_id is not None and self._dedup.is_duplicate(msg_id):
            return
        channel = int(outer.get("channel") or 0)
        nick = self._nicks.get(sender, sender)
        source = self.build_source(chat_id=sender, chat_name=nick, chat_type="dm",
                                   user_id=sender, user_name=nick, message_id=msg_id)
        _cache_put(self._last_channel, sender, channel)
        await self.handle_message(MessageEvent(
            text=text, message_type=MessageType.TEXT, source=source, message_id=msg_id,
            raw_message=payload, metadata={"channel": channel, "ixian_sender": sender}))

    def _on_nick(self, payload: dict) -> None:
        nick = _spixi_payload(payload).get("data")
        sender = normalize_address(payload.get("sender"))
        if isinstance(nick, str) and nick and sender:
            _cache_put(self._nicks, sender, nick)

    async def _on_app_request(self, payload: dict) -> None:
        settings = self._settings
        app = parse_app_data_message(_spixi_payload(payload).get("data"))
        if app is None or app.app_id != "spixi.voip" or app.session_id is None:
            return
        session = app.session_id
        sender = normalize_address(payload.get("sender"))
        if not sender:
            return
        # M3: global concurrent-call cap — excess requests are rejected with a warning.
        if len(self._calls) >= MAX_ACTIVE_CALLS:
            logger.warning("quixi: rejecting call from %s — global cap of %d active calls reached",
                           sender, MAX_ACTIVE_CALLS)
            await self._reject_call(sender, session)
            return
        # L2: a VoIP session GUID is exactly 16 bytes; wrong length is malformed —
        # reject + log, and never let an encode/parse ValueError escape this path.
        if len(session) != SESSION_ID_LEN:
            logger.warning(
                "quixi: rejecting AppRequest from %s — session_id is %d bytes, expected %d",
                sender, len(session), SESSION_ID_LEN)
            await self._reject_call(sender, session)  # best-effort echo; encode guarded inside
            return
        codecs = (app.data or b"").decode("utf-8", "replace").split("|")
        nick = self._nicks.get(sender, sender)
        # L1: empty allowlist with allow-all off — name the env var that fixes it.
        if (settings is not None and not settings.is_sender_allowed(sender)
                and not settings.allow_all and not settings.allowed_users):
            logger.warning(
                "quixi: rejecting call from %s — the allowlist is EMPTY and allow_all is false; "
                "set QUIXI_ALLOWED_USERS (comma-separated base58 addresses) to admit callers",
                sender)
        if (settings is None or not settings.voice_enabled
                or not settings.is_sender_allowed(sender)
                or "opus" not in codecs or sender in self._calls):
            await self._reject_call(sender, session)
            return
        try:
            codec_obj = SpixiOpusCodec()
            codec_obj.encoder  # probe libopus eagerly so calls reject cleanly
        except OpusUnavailable as exc:
            logger.error("quixi: cannot accept voice call from %s: %s", sender, exc)
            await self._reject_call(sender, session)
            return
        call = ActiveCall(session_id=session, peer=sender, nickname=nick, state="active",
                          codec_name="opus", codec_obj=codec_obj,
                          vad=EnergyVad(threshold=settings.vad_threshold,
                                        silence_ms=settings.vad_silence_ms,
                                        min_speech_ms=settings.min_speech_ms,
                                        max_utterance_s=settings.max_utterance_s))
        await self._rest.send_spixi_message(
            sender, int(SpixiMessageCode.APP_REQUEST_ACCEPT),
            encode_app_data_message(AppDataMessage(session, b"opus")),
            flags=(True, False, False, False))
        self._calls[sender] = call
        call.last_inbound = asyncio.get_running_loop().time()  # idle watchdog starts at accept (§3)
        self._arm_idle_timer(call)
        logger.info("quixi: voice call accepted from %s (%s)", nick, sender)

    async def _reject_call(self, peer: str, session: bytes) -> None:
        logger.info("quixi: rejecting voice call from %s (session %s)", peer, session.hex())
        try:
            await self._rest.send_spixi_message(
                peer, int(SpixiMessageCode.APP_REQUEST_REJECT),
                encode_app_data_message(AppDataMessage(session, None)))
        except Exception as exc:
            logger.warning("quixi: failed to send call reject to %s: %s", peer, exc)

    async def _on_app_data(self, payload: dict) -> None:
        app = parse_app_data_message(_spixi_payload(payload).get("data"))
        sender = normalize_address(payload.get("sender"))
        call = self._calls.get(sender)
        if call is None or app is None or app.session_id != call.session_id:
            return
        # ANY inbound AppData frame for this call resets the idle watchdog (§3: the
        # timeout is measured from the last inbound frame), even while "thinking".
        call.last_inbound = asyncio.get_running_loop().time()
        self._arm_idle_timer(call)
        if call.state != "active":
            return  # mic frames during "thinking" are dropped (§7)
        try:
            pcm = call.codec_obj.decode_payload(app.data or b"")
        except CorruptStreamError as exc:
            # §8 decoder-desync row: bounded skip exhausted -> hang up with type 31.
            logger.error("quixi: corrupt opus stream from %s (%s) — hanging up", sender, exc)
            await self._hangup_call(call, reason="corrupt opus stream")
            return
        if not pcm:
            return
        for utterance in call.vad.feed(pcm):
            call.state = "thinking"
            call.thinking_task = asyncio.create_task(
                self._process_utterance(call, utterance, payload))
            _cancel_timer(call)
            call.safety_handle = asyncio.get_running_loop().call_later(
                THINKING_SAFETY_S, self._safety_timeout, call)

    async def _process_utterance(self, call: ActiveCall, pcm: bytes, payload: dict) -> None:
        try:
            wav = pcm_to_wav_bytes(pcm)
            path = await asyncio.to_thread(cache_audio_from_bytes, wav, ".wav")
            msg_id = "voice-" + uuid4().hex
            source = self.build_source(chat_id=call.peer, chat_name=call.nickname,
                                       chat_type="dm", user_id=call.peer,
                                       user_name=call.nickname, message_id=msg_id)
            await self.handle_message(MessageEvent(
                text="", message_type=MessageType.VOICE, source=source, message_id=msg_id,
                raw_message=payload, media_urls=[path], media_types=["audio/wav"],
                metadata={"channel": 0, "ixian_sender": call.peer,
                          "quixi_voice_call": True,
                          "quixi_session_id": call.session_id.hex()}))
        except Exception:
            logger.exception("quixi: failed to process voice utterance from %s", call.peer)

    def _spawn(self, coro) -> asyncio.Task:
        """Fire-and-forget task kept referenced until done (never GC'd, cancellable at disconnect)."""
        task = asyncio.get_running_loop().create_task(coro)
        self._housekeeping.add(task)
        task.add_done_callback(self._housekeeping.discard)
        return task

    def _arm_idle_timer(self, call: ActiveCall) -> None:
        """(Re-)arm the §3 idle watchdog: fires IDLE_CALL_TIMEOUT_S after the last
        inbound frame (or 'now' when first armed at accept)."""
        _cancel_idle_timer(call)
        loop = asyncio.get_running_loop()
        now = loop.time()
        if call.last_inbound <= 0.0:
            call.last_inbound = now
        delay = max(0.0, call.last_inbound + IDLE_CALL_TIMEOUT_S - now)
        call.idle_handle = loop.call_later(delay, self._idle_timeout, call)

    def _idle_timeout(self, call: ActiveCall) -> None:
        """Timer callback (§3): state ACTIVE with no inbound AppData for
        IDLE_CALL_TIMEOUT_S => send appEndSession (31) and go CLOSED."""
        call.idle_handle = None
        if call.state == "closed" or self._calls.get(call.peer) is not call:
            return
        if call.state != "active" or call.tts_active:
            # "thinking" is governed by the 180 s safety reset (§3); an in-progress
            # TTS/send_voice SUPPRESSES the idle timeout (§8 Long TTS row) — recheck
            # a full window later instead of hanging up mid-stream.
            loop = asyncio.get_running_loop()
            call.idle_handle = loop.call_later(IDLE_CALL_TIMEOUT_S, self._idle_timeout, call)
            return
        logger.info("quixi: call with %s idle for %.0fs (no inbound media); ending session",
                    call.peer, IDLE_CALL_TIMEOUT_S)
        self._spawn(self._hangup_call(call, reason=f"idle {IDLE_CALL_TIMEOUT_S:g}s"))

    async def _hangup_call(self, call: ActiveCall, *, reason: str) -> None:
        """Best-effort appEndSession (type 31, same flags as the disconnect hangup),
        then full cleanup: state CLOSED, timers cancelled, removed from _calls."""
        logger.info("quixi: ending call with %s (%s)", call.peer, reason)
        if self._rest is not None:
            try:
                await self._rest.send_spixi_message(
                    call.peer, int(SpixiMessageCode.APP_END_SESSION),
                    encode_app_data_message(AppDataMessage(call.session_id, None)))
            except Exception as exc:
                logger.warning("quixi: failed to end session for %s: %s", call.peer, exc)
        self._close_call(call)
        if self._calls.get(call.peer) is call:
            self._calls.pop(call.peer, None)

    def _safety_timeout(self, call: ActiveCall) -> None:
        call.safety_handle = None
        if call.state == "thinking":
            logger.warning("quixi: call with %s stuck in thinking; resetting to active",
                           call.peer)
            call.state = "active"
            call.vad.reset()

    async def _on_session_event(self, payload: dict, topic: str) -> None:
        app = parse_app_data_message(_spixi_payload(payload).get("data"))
        sender = normalize_address(payload.get("sender"))
        call = self._calls.get(sender)
        if call is None or app is None or app.session_id != call.session_id:
            return
        if topic == "AppRequestAccept":
            logger.info("quixi: peer %s accepted the call (session %s)",
                        sender, call.session_id.hex())
            return
        self._close_call(call)
        self._calls.pop(sender, None)
        logger.info("quixi: voice call with %s ended (%s)", sender, topic)

    def _close_call(self, call: ActiveCall) -> None:
        _cancel_thinking(call)
        _cancel_timer(call)
        _cancel_idle_timer(call)
        call.state = "closed"