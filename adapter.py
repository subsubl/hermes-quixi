"""QuIXI platform adapter: Spixi text chat + VoIP voice calls bridged to Hermes."""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
import random
import struct
import sys
import tempfile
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
pack_reaction = _protocol.pack_reaction
pack_app_protocols = _protocol.pack_app_protocols
parse_chat_stream = _protocol.parse_chat_stream
parse_reaction = _protocol.parse_reaction
parse_message_id = _protocol.parse_message_id
parse_avatar_bytes = _protocol.parse_avatar_bytes
EnergyVad, OpusUnavailable, CorruptStreamError = (
    _voice.EnergyVad, _voice.OpusUnavailable, _voice.CorruptStreamError)
SpixiOpusCodec, decode_audio_file_to_pcm16k = _voice.SpixiOpusCodec, _voice.decode_audio_file_to_pcm16k
pack_opus_frames, pcm_to_wav_bytes = _voice.pack_opus_frames, _voice.pcm_to_wav_bytes
BATCH_MIN_BYTES, BATCH_MAX_FRAMES = _voice.BATCH_MIN_BYTES, _voice.BATCH_MAX_FRAMES
FRAME_PACING_S = _voice.FRAME_PACING_S
resample_pcm16 = _voice.resample_pcm16
StreamingPCM16Resampler = _voice.StreamingPCM16Resampler
TARGET_SAMPLE_RATE = _voice.SAMPLE_RATE  # Spixi VoIP is fixed 16 kHz mono
# Streaming-TTS plumbing (handle/batching/pacing) and the DD-2 tools service bridge
# (PLAN-V0.2 §A.2/§E.1a). tools.py is stdlib-only; importing it here shares ONE
# registry instance with __init__.register's `from .tools import register_tools`.
_streaming = importlib.import_module(_pkg + ".streaming_tts")
_tools_mod = importlib.import_module(_pkg + ".tools")
_files_mod = importlib.import_module(_pkg + ".files_transfer")
_parity_mod = importlib.import_module(_pkg + ".spixi_parity")
SpixiStreamHandle = _streaming.SpixiStreamHandle
group_frames, paced_sleep = _streaming.group_frames, _streaming.paced_sleep
BARGE_IN_GUARD_DEFAULT = _streaming.BARGE_IN_GUARD_S  # config overrides (barge_in_guard_s)
# Barge-in requires a sustained voiced run: transient noises (table taps, clicks,
# bumps) are far shorter, while real speech that should interrupt keeps voicing.
PLAYBACK_BARGE_IN_MIN_MS = 500
PLAYBACK_PREBUFFER_S = _streaming.PLAYBACK_PREBUFFER_S
FileTransferManager = _files_mod.FileTransferManager
human_size = _files_mod.human_size
ParityTracker = _parity_mod.ParityTracker
FUNDS_TOPICS = _parity_mod.FUNDS_TOPICS
funds_notice = _parity_mod.funds_notice

TOPICS = ("Chat", "AppRequest", "AppData", "AppRequestAccept", "AppRequestReject",
          "AppEndSession", "RequestAdd2", "AcceptAdd2", "Nick", "FriendStatusUpdate",
          # v0.2 file transfer (§D.3 step 3 / matrix §2.4 inbound topics)
          "FileHeader", "AcceptFile", "RequestFileData", "FileData", "FileFullyReceived",
          # v0.2 slice 3 — Spixi parity (matrix §2.1/§2.5; high-volume BlockHeader/
          # BlockReorg/Transaction/TransactionStatusUpdate deliberately NOT subscribed)
          "ChatStream", "MsgRead", "MsgReceived", "MsgTyping", "MsgReaction", "MsgDelete",
          "Avatar", "LeaveConfirmed", "AppRequestError", "AcceptAddBot",
          "RequestFunds", "SentFunds", "RequestFundsResponse",
          "TransactionRequest", "TransactionSendRequest", "TransactionSendResponse",
          "GetAppProtocols")
THINKING_SAFETY_S = 180.0
# Verification finding 1: after an utterance dispatch COMPLETES, the call must return
# to 'active' promptly instead of staying stuck in 'thinking' until the reply path or
# the 180 s safety net. A short grace window lets the reply pipeline claim the call
# first (streaming handle / tts_active => settle abstains, existing flows restore);
# pinned tests exercise sub-second post-dispatch windows, so 2.0 s keeps every state
# contract intact while capping real recovery at ~2 s (90x below the old net).
UTTERANCE_SETTLE_GRACE_S = 2.0
# §3 idle-call timeout: ACTIVE with no inbound AppData for this long => send 31, CLOSED.
IDLE_CALL_TIMEOUT_S = 120.0
CALL_GREETING_TEXT = "Hey, good to hear from you. What's up?"
# Spixi phone's VoIPManager hangs up after 10 s without an inbound AppData packet
# (lastPacketReceivedCheck: lastPacketReceivedTime + 10 <= now). Send a small batch
# of Opus comfort-noise (10 x 20 ms) CONTINUOUSLY at real-time cadence (every 200 ms)
# while no TTS is active: this keeps both the Spixi decoder/audio pipeline and the
# 10 s watchdog alive, and removes the start-of-speech garble caused by pipeline gaps.
KEEPALIVE_INTERVAL_S = 0.2
KEEPALIVE_SILENCE_FRAMES = 10  # 10 x 20 ms = 200 ms per comfort batch
COMFORT_NOISE_AMPLITUDE = 2  # ±2 LSB (~ -84 dBFS) — inaudible, keeps codec non-DTX

# Hardening constants (module-level for testability; tests may monkeypatch).
MAX_ACTIVE_CALLS = 4  # M3: global concurrent-call cap; excess AppRequests get type-29 rejects
INBOUND_QUEUE_MAXSIZE = 1000  # M3: bounded MQTT->loop queue; drop-on-full, never blocks paho/loop
QUEUE_DROP_WARN_INTERVAL_S = 60.0  # M3: rate limit for inbound queue-full warnings
CACHE_MAX_ENTRIES = 1000  # M3: _nicks / _last_channel cap (insertion-order prune, oldest first)
AGENT_PROTOCOL_ID = "spixi.agent.1"  # appProtocols id that tells Spixi "I am an agent"
AGENT_TAG_INTERVAL_S = 60.0  # at most one appProtocols answer per sender in this window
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
    settle_handle: Optional[asyncio.TimerHandle] = None  # post-dispatch grace settle (finding 1)
    last_inbound: float = 0.0  # loop.time() of the last inbound AppData frame (idle watchdog)
    tts_active: bool = False  # send_voice/TTS in progress suppresses the idle watchdog (§8)
    keepalive_task: Any = None  # periodic Opus-silence task (Spixi 10 s receive timeout)
    outbound: bool = False  # true while/after we dialled this call (quixi_call)
    dial_event: Any = None  # asyncio.Event set when a dialling call is answered/rejected/ended
    dial_result: str = ""  # accepted | rejected | ended | timeout | unsupported_codec
    outbound_message: str = ""  # quixi_call message to speak on answer
    pending_announcement: Any = None  # asyncio.Task synthesizing outbound_message while ringing
    pace_deadline: float = 0.0  # loop.time() anchor for outbound audio pacing (0 = re-anchor)
    stream_handle: Any = None  # open SpixiStreamHandle (streaming TTS §A), else None
    playback_vad: Any = None  # barge-in playback probe VAD (§B.1); created with playback
    playback_cancel: Optional[asyncio.Event] = None  # set => pacing loops stop (barge-in/abort)
    barge_in_next: bool = False  # annotate the NEXT finalized utterance as barge-in (§B.3)
    guard_until: float = 0.0  # echo-guard window end (loop.time()); 0 = not anchored yet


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


def _cancel_settle(call: ActiveCall) -> None:
    """Cancel a pending post-dispatch grace settle (finding 1 hygiene)."""
    if call.settle_handle is not None:
        call.settle_handle.cancel()
        call.settle_handle = None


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
        self._agent_tag_sent: dict[str, float] = {}  # sender -> monotonic time of the last answer
        self._dedup = MessageDeduplicator()
        self._housekeeping: set[asyncio.Task] = set()  # fire-and-forget tasks; cancelled on disconnect
        self._queue_drops = 0
        self._last_drop_warn = 0.0
        self._files: Any = None  # FileTransferManager (built in connect(); None => degraded)
        # Parity caches exist from construction (direct-injection tests never connect);
        # connect() reconfigures them with the profile's settings.
        self._parity: Any = ParityTracker()
        self._greeting_pcm: Optional[bytes] = None  # cached TTS greeting (16 kHz mono s16le)
        self._greeting_task: Optional[asyncio.Task] = None
        self._call_epoch: int = 0  # increments whenever a new call becomes active
        self._stream_call_epoch: Optional[int] = None  # call epoch of the last streaming-TTS handle
        self._announcement_peers: set[str] = set()  # outbound message already spoken; suppress duplicate reply TTS
        self._wallet_address: Optional[str] = None  # cached primary QuIXI address for IPN push fa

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
        # DD-2 service bridge (§E.1a): tools stay stdlib-only; call-control AND file
        # operations marshal onto this loop through the registered handlers.
        _tools_mod.register_quixi_service(
            self._loop, end_call=self._service_end_call, call=self._service_call,
            send_file=self._service_send_file, accept_file=self._service_accept_file,
            reject_file=self._service_reject_file,
            react_message=self._service_react_message,
            delete_message=self._service_delete_message,
            send_typing=self._service_send_typing,
            mark_read=self._service_mark_read,
            send_chat_stream=self._service_send_chat_stream,
            get_avatar=self._service_get_avatar,
            list_message_events=self._service_list_message_events)
        # Parity caches (slice 3): settings-driven event log bound + avatar dir.
        self._parity.reconfigure(
            max_events=int(getattr(settings, "spixi_events_max", 200)),
            files_dir=getattr(settings, "files_dir", ""))
        # File-transfer manager (§D): degrade cleanly (chat/voice unaffected) when the
        # files dir is unusable — symlinked dir, permissions, etc. (§D.5).
        try:
            self._files = FileTransferManager(
                send_fn=self._files_send, emit_fn=self._files_emit,
                settings_view=settings, files_dir=settings.files_dir,
                media_busy=self._call_media_busy)
            self._files.prepare()
            orphans = self._files.sweep_orphan_temps()
            if orphans:
                logger.info("quixi: swept %d orphaned .ixipart temp file(s)", orphans)
            self._spawn(self._files_reap_loop())
        except Exception as exc:
            logger.warning("quixi: files dir unusable (%s) — file transfers disabled", exc)
            self._files = None
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id="hermes-quixi-" + uuid4().hex[:8])
        client.on_connect = self._on_mqtt_connect
        client.on_message = self._on_mqtt_message
        try:
            # Hermes installs a happy-eyeballs socket.create_connection wrapper that
            # rejects a literal empty source address; paho's default bind_address=""
            # would therefore never connect in the gateway. An explicit wildcard IPv4
            # bind works under both stock Python sockets and the Hermes wrapper.
            client.connect_async(settings.mqtt_host, settings.mqtt_port, 60,
                                 bind_address="0.0.0.0")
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
        if settings is not None and getattr(settings, "call_greeting", True):
            # Pre-render the one-line hello in the background so the next incoming
            # call can be answered with audio already in hand (no dead air).
            self._spawn(self._prewarm_greeting())
        return True

    async def disconnect(self) -> None:
        # Deterministic housekeeping drain: cancel AND await completion (incl. nested
        # wait_for unwinds) so no cancelled-task residue or half-cleaned state survives
        # teardown — hangs, the file reaper loop and background file drives included.
        housekeeping = list(self._housekeeping)
        self._housekeeping.clear()
        for task in housekeeping:
            task.cancel()
        if housekeeping:
            await asyncio.gather(*housekeeping, return_exceptions=True)
        if self._greeting_task is not None and not self._greeting_task.done():
            self._greeting_task.cancel()
        self._greeting_task = None
        _tools_mod.clear_quixi_service()  # DD-2 bridge: tools error cleanly after teardown
        if self._files is not None:
            try:
                await self._files.shutdown()  # cancels actives, removes *.ixipart temps
            except Exception:
                logger.debug("quixi: file-manager shutdown issue", exc_info=True)
            self._files = None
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
        await self._ipn_push_ping(chat_id)
        return SendResult(success=True, message_id=uuid4().hex)

    async def _get_wallet_address(self) -> str:
        """Primary QuIXI wallet address (sender 'fa' for IPN pushes); cached."""
        if self._wallet_address:
            return self._wallet_address
        if self._rest is None:
            return ""
        try:
            wallet = await self._rest.my_wallet()
        except Exception as exc:
            logger.debug("quixi: could not resolve wallet address for IPN push: %s", exc)
            return ""
        candidates: list[str] = []
        if isinstance(wallet, dict):
            candidates = [str(k) for k in wallet.keys()]
        elif isinstance(wallet, list):
            for item in wallet:
                if isinstance(item, dict):
                    for key in ("address", "walletAddress", "addressWithChecksum"):
                        if item.get(key):
                            candidates.append(str(item[key]))
                elif isinstance(item, str):
                    candidates.append(item)
        for cand in candidates:
            addr = normalize_address(cand)
            if addr:
                self._wallet_address = addr
                return addr
        return ""

    async def _ipn_push_ping(self, address: str) -> None:
        """Wake an offline/backgrounded Spixi phone via Ixian's IPN push server.

        QuIXI's own pending processor never calls OfflinePushMessages (push service
        disabled in QuIXI), so outgoing text would otherwise sit in QuIXI's pending
        queue silently while the Spixi app is closed. The push is notification-only:
        tapping it opens the chat (fa = our wallet address) and the app reconnects,
        at which point QuIXI delivers the queued message over the Ixian stream.
        """
        settings = self._settings
        if settings is None or not getattr(settings, "ipn_push_enabled", True):
            return
        peer = normalize_address(address)
        if not peer or peer in self._calls:
            return  # active call: caller is already hearing us, no push needed
        rest = self._rest
        push = getattr(rest, "send_ipn_push", None)
        if push is None:
            return
        fa = await self._get_wallet_address()
        try:
            ok = await push(
                peer, fa,
                url=getattr(settings, "ipn_push_url", "https://ipn.ixian.io/v2/push.php"),
                timeout=float(getattr(settings, "ipn_push_timeout_s", 5) or 5))
        except Exception as exc:
            logger.debug("quixi: IPN push ping to %s failed: %s", peer, exc)
            return
        if ok:
            logger.info("quixi: IPN push ping sent to %s", peer)
        else:
            logger.debug("quixi: IPN push ping to %s was not accepted", peer)

    async def get_chat_info(self, chat_id: str) -> dict:
        return {"name": self._nicks.get(chat_id, chat_id), "type": "dm"}

    def _should_auto_tts_for_chat(self, chat_id: str) -> bool:
        """A live Spixi voice call is a voice conversation: replies must be spoken.

        Hermes gates auto-TTS (and therefore the streaming-TTS consumer / send_voice
        reply path) on ``voice.auto_tts`` or per-chat ``/voice`` mode. Spixi calls
        should not depend on a persisted chat toggle — force it on for the peer that
        currently has an active call and defer to the base adapter otherwise.
        """
        if str(chat_id) in self._announcement_peers:
            # quixi_call already spoke the agent's report from its message=
            # argument; don't synthesize/speak a duplicate final reply.
            return False
        if self._live_call_for(str(chat_id)) is not None:
            return True
        return super()._should_auto_tts_for_chat(chat_id)

    def _mark_streaming_tts_completed_turn(self, session_key=None, turn_marker=None,
                                           *, event=None) -> None:
        """Do not let a stale streaming-TTS completion suppress the spoken reply.

        Callback scenario: the user hangs up mid-turn while streaming TTS was audible
        (consumer aborts, suppress_whole_file=True); the same turn then calls
        ``quixi_call`` and a NEW call is answered. The final response must still be
        spoken on the new call via the whole-file fallback — ignore the mark left by
        the previous call's aborted stream whenever the call epoch has advanced and a
        call is live now.
        """
        if (self._stream_call_epoch is not None
                and self._stream_call_epoch != self._call_epoch and self._calls):
            logger.info("quixi: ignoring stale streaming-TTS completion from an earlier "
                        "call — new call is active, speaking reply via whole-file TTS")
            return
        return super()._mark_streaming_tts_completed_turn(session_key, turn_marker, event=event)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: Optional[dict] = None,
                         **kwargs: Any) -> SendResult:
        call = self._calls.get(chat_id)
        if call is None:
            return SendResult(success=False, error="no active Spixi voice call")
        # R7 single-pacer guard: whole-file voice yields to an active file transfer
        # with the same peer (streaming begin already declined for the same reason).
        if self._files is not None and self._files.is_busy(call.peer):
            return SendResult(
                success=False,
                error="file transfer in progress with this peer (R7 single pacer); "
                      "retry after it completes")
        call.tts_active = True  # §8 Long TTS row: in-progress TTS suppresses the idle watchdog
        call.pace_deadline = 0.0  # fresh playback anchor (prebuffer from now)
        # Barge-in readiness (PLAN §B): playback probe + cancellable pacing. Incoming mic
        # frames during this playback feed the PROBE, never a thinking task mid-speech.
        settings = self._settings
        call.playback_cancel = asyncio.Event()
        call.guard_until = 0.0  # echo-guard anchors on the first outbound frame (§B.3)
        if settings is not None:
            call.playback_vad = EnergyVad(
                threshold=settings.vad_threshold_playback,
                silence_ms=settings.vad_silence_ms,
                min_speech_ms=settings.min_speech_ms,
                max_utterance_s=settings.max_utterance_s)
        cancel = call.playback_cancel
        try:
            pcm = await decode_audio_file_to_pcm16k(audio_path)
            frames: list[bytes] = call.codec_obj.encode_pcm(pcm) + call.codec_obj.flush()
            sent_all = await self._pump_opus_batches(call, frames, cancel=cancel)
            if call.state != "closed":
                call.state = "active"
                call.vad.reset()
            _cancel_timer(call)
            if not sent_all and cancel is not None and cancel.is_set():
                return SendResult(success=False, error="playback interrupted (barge-in)")
            return SendResult(success=True)
        except Exception as exc:
            logger.exception("quixi: send_voice to %s failed", chat_id)
            return SendResult(success=False, error=str(exc))
        finally:
            call.tts_active = False
            call.playback_vad = None

    # -- Streaming TTS seam (PLAN-V0.2 §A; core contract verified in -----------------
    # gateway/streaming_tts_consumer.py: the consumer owns audible/suppress_whole_file,
    # abort must be idempotent, late chunks drop silently, begin=None => whole-file). --

    def _live_call_for(self, chat_id: str):
        call = self._calls.get(str(chat_id))
        if call is None:
            call = self._calls.get(normalize_address(chat_id))
        if call is not None and (call.state == "closed" or call.codec_obj is None):
            return None
        return call

    def supports_streaming_tts(self, chat_id: str, audio_format: Any) -> bool:
        """True iff *chat_id* is a LIVE call whose PCM format we can convert (§A.2:
        any rate/channels/width — resample_pcm16 handles it). Text chats keep the
        whole-file fallback untouched because lookup is call-keyed."""
        settings = self._settings
        if settings is None or not settings.streaming_tts_enabled:
            return False
        if self._live_call_for(chat_id) is None:
            return False
        try:
            rate = int(getattr(audio_format, "sample_rate", 0) or 0)
            width = int(getattr(audio_format, "sample_width", 2) or 2)
        except (TypeError, ValueError):
            return False
        return rate > 0 and width in (2, 4)

    async def begin_streaming_tts(self, chat_id: str, audio_format: Any,
                                  metadata: Optional[dict] = None) -> Optional[Any]:
        """Open ONE streaming session for the call (None => clean whole-file fallback,
        §A.5 invariant 1). A second begin while one is open aborts the previous handle
        first (§A.2 concurrency guard: two pacing loops would interleave frames)."""
        settings = self._settings
        call = self._live_call_for(chat_id)
        if call is None or settings is None or not settings.streaming_tts_enabled:
            return None
        # R7 single-pacer guard (§D/PLAN): no streaming voice while a file transfer
        # involves this peer — two pacers on one peer would interleave destructively.
        if self._files is not None and self._files.is_busy(call.peer):
            logger.warning("quixi: streaming TTS declined for %s — file transfer in "
                           "progress (R7 single pacer); whole-file fallback also declines",
                           call.peer)
            return None
        prior = call.stream_handle
        if prior is not None and not prior.finished and not prior.aborted:
            await self.abort_streaming_tts(prior, error="superseded by a newer stream")
        handle = SpixiStreamHandle(chat_id=str(chat_id), audio_format=audio_format,
                                   call=call, abort_event=asyncio.Event(), metadata=metadata)
        handle.resampler = StreamingPCM16Resampler(
            int(getattr(audio_format, "sample_rate", 24000) or 24000), TARGET_SAMPLE_RATE,
            channels=int(getattr(audio_format, "channels", 1) or 1),
            sample_width=int(getattr(audio_format, "sample_width", 2) or 2))
        handle.call_epoch = self._call_epoch
        self._stream_call_epoch = self._call_epoch
        call.stream_handle = handle
        call.tts_active = True  # suppresses the idle watchdog exactly like send_voice (§8)
        call.pace_deadline = 0.0  # fresh streaming playback anchor
        call.playback_cancel = asyncio.Event()
        call.guard_until = 0.0  # anchored on the first outbound frame (§B.3)
        call.playback_vad = EnergyVad(
            threshold=settings.vad_threshold_playback,
            silence_ms=settings.vad_silence_ms,
            min_speech_ms=settings.min_speech_ms,
            max_utterance_s=settings.max_utterance_s)
        logger.info("quixi: streaming TTS opened for call with %s (%s Hz/%s ch/%s B)",
                    call.peer, getattr(audio_format, "sample_rate", "?"),
                    getattr(audio_format, "channels", "?"),
                    getattr(audio_format, "sample_width", "?"))
        return handle

    async def write_streaming_tts(self, handle: Any, chunk: bytes) -> None:
        """Resample one provider PCM chunk to 16 kHz mono s16le (§A.3), cut 20 ms Opus
        frames (the codec carries partial frames), batch >=150B / <=10 frames and pace
        them 20 ms/frame — the SAME discipline as v0.1 send_voice via _pump_opus_batches.
        Aborted/finished handles drop chunks silently (core contract). Raising here
        ends the stream as partial+suppress (already-audible audio is never replayed)."""
        if handle is None or handle.aborted or handle.finished:
            return  # late producer chunks: dropped silently
        call = handle.call
        if call is None or call.state == "closed" or self._rest is None:
            raise RuntimeError("streaming TTS: the Spixi call ended mid-stream")
        fmt = handle.audio_format
        resampler = getattr(handle, "resampler", None)
        if resampler is not None:
            # Phase-continuous across provider chunks (odd-sized 44.1 kHz chunks MUST
            # not drop trailing bytes or the stream byte-misaligns into loud noise).
            pcm16 = resampler.feed(chunk or b"")
        else:
            pcm16 = resample_pcm16(
                chunk or b"",
                int(getattr(fmt, "sample_rate", 24000) or 24000), TARGET_SAMPLE_RATE,
                channels=int(getattr(fmt, "channels", 1) or 1),
                sample_width=int(getattr(fmt, "sample_width", 2) or 2))
        if not pcm16:
            return
        packets = call.codec_obj.encode_pcm(pcm16)
        if not packets:
            return
        cancel = handle.abort_event if handle.abort_event is not None else call.playback_cancel
        await self._pump_opus_batches(call, packets, cancel=cancel)
        # audible/suppress_whole_file flips are owned by the consumer after this returns.

    async def finish_streaming_tts(self, handle: Any, *, interrupted: bool = False) -> None:
        """Normal end (§A.2): flush the encoder tail, send the remaining batch, then
        return the call to listening. ``interrupted=True`` only annotates (§B.4: flag
        flips happen once, call state never altered twice)."""
        if handle is None or handle.finished:
            return
        handle.finished = True
        if interrupted:
            logger.info("quixi: streaming TTS finished interrupted (annotation only)")
        call = handle.call
        if call is not None and call.state != "closed" and self._rest is not None \
                and not handle.aborted:
            try:
                tail = call.codec_obj.flush()  # zero-pad the partial carry, encode it
                if tail:
                    await self._pump_opus_batches(call, tail)
            except Exception as exc:
                logger.warning("quixi: streaming tail flush failed for %s: %s", call.peer, exc)
        self._end_stream(call, handle, discard_tail=False)

    async def abort_streaming_tts(self, handle: Any, error: Optional[str] = None) -> None:
        """Idempotent abort (§A.2): stops pacing within one slice, drops late chunks,
        frees tts_active — and LEAVES THE CALL ALIVE (abort != hangup; only type 31
        ends a call). Safe to call repeatedly from racing paths (§B.4)."""
        if handle is None:
            return
        handle.aborted = True
        if handle.finished:
            return  # already settled — never flip state twice
        self._end_stream(handle.call, handle, discard_tail=True)
        logger.info("quixi: streaming TTS aborted (%s); the call stays alive",
                    error or "cancelled")

    def _end_stream(self, call: Any, handle: Any, *, discard_tail: bool) -> None:
        """Shared post-stream cleanup (finish/abort/barge-in): close the handle out,
        wake any pacing slice, free tts_active, discard stale encoder carry on abort,
        and put a still-alive call back to listening (§B.3 'listen again')."""
        if handle is not None:
            if handle.abort_event is not None:
                handle.abort_event.set()
            if call is not None and call.stream_handle is handle:
                call.stream_handle = None
        if call is None:
            return
        if call.playback_cancel is not None:
            call.playback_cancel.set()
        call.tts_active = False
        call.playback_vad = None
        if discard_tail:
            try:
                call.codec_obj.discard_pending()  # stale tail audio must never leak out
            except Exception:
                pass
        if call.state != "closed" and self._calls.get(call.peer) is call:
            call.state = "active"
            call.vad.reset()
            self._arm_idle_timer(call)  # re-arm from the last inbound frame (§3)

    async def _pump_opus_batches(self, call: ActiveCall, frames: list,
                                 *, cancel: Optional[asyncio.Event] = None) -> bool:
        """THE shared pacer (PLAN T3): send Opus frames in >=BATCH_MIN_BYTES /
        <=BATCH_MAX_FRAMES batches — one type-21 AppData message per batch — paced at
        FRAME_PACING_S per frame in cancellable slices. Anchors the barge-in echo
        guard on the first outbound frame. Returns False when cancelled (barge-in /
        abort / hangup) before the last frame went out."""
        rest = self._rest
        if rest is None:
            return False
        guard_s = float(getattr(self._settings, "barge_in_guard_s", BARGE_IN_GUARD_DEFAULT))
        loop = asyncio.get_running_loop()
        now = loop.time()
        # Absolute-deadline pacing: REST latency comes out of the prebuffer instead of
        # being added to every frame interval. The old sleep-after-send loop ran slower
        # than real time whenever a request took >0 ms, starving Spixi's decoder into
        # constant underruns (the crackle/pops on the first live calls).
        if call.pace_deadline <= 0.0 or now - call.pace_deadline > 1.5:
            call.pace_deadline = now - PLAYBACK_PREBUFFER_S
        for group in group_frames(frames):
            if call.state == "closed":
                return False
            if cancel is not None and cancel.is_set():
                return False
            delay = call.pace_deadline - loop.time()
            if delay > 0.0:
                if not await paced_sleep(delay, cancel):
                    return False
                if call.state == "closed" or (cancel is not None and cancel.is_set()):
                    return False
            if call.guard_until <= 0.0:
                call.guard_until = loop.time() + max(0.0, guard_s)
            payload = encode_app_data_message(AppDataMessage(call.session_id, pack_opus_frames(group)))
            await rest.send_spixi_message(call.peer, int(SpixiMessageCode.APP_DATA), payload)
            call.pace_deadline += FRAME_PACING_S * len(group)
        return True

    def _abort_playback(self, call: ActiveCall, reason: str) -> None:
        """Barge-in fast path (§B.2, synchronous): mark the handle aborted, wake the
        pacing slice (<= one PACE_SLICE_S), free tts_active, reset VADs, keep the call
        ACTIVE and re-arm the idle watchdog. The interrupting speech then completes a
        normal VAD utterance which dispatches annotated quixi_barge_in=True (§B.3);
        the gateway's pending-message monitor owns agent.interrupt — we never call it."""
        handle = call.stream_handle
        if handle is not None:
            handle.aborted = True
            if handle.abort_event is not None:
                handle.abort_event.set()
            call.stream_handle = None
        if call.playback_cancel is not None:
            call.playback_cancel.set()
        call.tts_active = False
        call.playback_vad = None
        call.barge_in_next = True  # annotate the completed interrupting utterance (§B.3)
        try:
            call.codec_obj.discard_pending()
        except Exception:
            pass
        call.vad.reset()
        if call.state != "closed":
            call.state = "active"
            self._arm_idle_timer(call)
        logger.info("quixi: barge-in (%s) — playback stopped for %s, listening again",
                    reason, call.peer)

    def _feed_playback_probe(self, call: ActiveCall, pcm: bytes) -> None:
        """Route inbound mic frames during OUR playback (§B.1): sustained peer speech
        above the playback threshold, outside the echo-guard window, aborts playback.
        No thinking task is started mid-playback — the completed utterance is handled
        after the abort like any other inbound voice message."""
        probe = call.playback_vad
        if probe is None:
            return
        now = asyncio.get_running_loop().time()
        if call.guard_until > 0.0 and now < call.guard_until:
            return  # first BARGE_IN_GUARD_S after our audio: our own speech can leak back
        probe.feed(pcm)
        barge_min_ms = max(float(probe.min_speech_ms), float(PLAYBACK_BARGE_IN_MIN_MS))
        if probe.recent_voiced_ms >= barge_min_ms:
            self._abort_playback(call, reason="sustained speech onset during playback")

    async def _service_call(self, address: Optional[str] = None,
                            message: Optional[str] = None) -> dict:
        """DD-2 bridge target (quixi_call tool): place an outgoing Spixi VoIP call.

        Sends appRequest (type 22, app id spixi.voip, codecs opus|amrwb) to an allowed
        contact, then waits up to call_dial_timeout_s for AppRequestAccept. On answer
        the call becomes the active call and its keepalive/idle timers start; the
        agent's following reply is then spoken over it by the normal auto-TTS path.
        """
        settings = self._settings
        if self._rest is None or settings is None:
            return {"success": False, "error": "quixi platform is not connected"}
        if not settings.voice_enabled:
            return {"success": False, "error": "voice calls are disabled (QUIXI_VOICE_ENABLED=false)"}
        peer = normalize_address(address or "")
        if not peer:
            home = normalize_address(getattr(settings, "home_channel", "") or "")
            if home:
                peer = home
            elif len(settings.allowed_users) == 1:
                peer = next(iter(settings.allowed_users))
            else:
                return {"success": False,
                        "error": "address is required (set QUIXI_HOME_CHANNEL or pass an allowed contact address)"}
        if not settings.is_sender_allowed(peer):
            return {"success": False, "error": f"contact {peer} is not in the voice allowlist"}
        if peer in self._calls:
            return {"success": False, "error": f"a call with {peer} is already active or ringing"}
        if len(self._calls) >= MAX_ACTIVE_CALLS:
            return {"success": False, "error": f"active-call cap of {MAX_ACTIVE_CALLS} reached"}
        if self._files is not None and self._files.is_busy(peer):
            return {"success": False,
                    "error": "file transfer in progress with this peer (single pacer); retry after it completes"}
        message_text = (message or "").strip()
        if len(message_text) > 6000:
            return {"success": False, "error": "message is too long (max 6000 characters)"}
        try:
            codec_obj = SpixiOpusCodec()
            codec_obj.encoder
        except OpusUnavailable as exc:
            return {"success": False, "error": f"cannot place call: {exc}"}
        session = uuid4().bytes
        call = ActiveCall(
            session_id=session, peer=peer, nickname=self._nicks.get(peer, peer),
            state="dialing", codec_name="opus", codec_obj=codec_obj, outbound=True,
            outbound_message=message_text, dial_event=asyncio.Event(),
            vad=EnergyVad(threshold=settings.vad_threshold,
                          silence_ms=settings.vad_silence_ms,
                          min_speech_ms=settings.min_speech_ms,
                          max_utterance_s=settings.max_utterance_s))
        self._calls[peer] = call
        if message_text:
            # Synthesize the callback message WHILE THE PHONE RINGS so that when the
            # user answers it plays immediately (~0.1–2 s) instead of after a silent
            # agent-generation + TTS round trip.
            call.pending_announcement = asyncio.get_running_loop().create_task(
                self._synthesize_text_pcm(message_text))
            def _consume_announcement_exc(t: asyncio.Task) -> None:
                if not t.cancelled():
                    try:
                        t.exception()
                    except Exception:
                        pass
            call.pending_announcement.add_done_callback(_consume_announcement_exc)
            logger.info("quixi: synthesizing callback message (%d chars) while ringing %s",
                        len(message_text), peer)
        request_payload = encode_app_data_message(
            AppDataMessage(session, b"opus|amrwb", app_id="spixi.voip"))
        try:
            await self._rest.send_spixi_message(
                peer, int(SpixiMessageCode.APP_REQUEST), request_payload,
                flags=(True, True, True, False))
        except Exception as exc:
            self._calls.pop(peer, None)
            self._close_call(call)
            return {"success": False, "error": f"failed to send call request: {exc}"}
        timeout = float(getattr(settings, "call_dial_timeout_s", 30) or 30)
        logger.info("quixi: outgoing call to %s (session %s) — ringing", peer, session.hex())
        try:
            await asyncio.wait_for(call.dial_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            if self._calls.get(peer) is call:
                logger.info("quixi: outgoing call to %s not answered in %.0fs — ending", peer, timeout)
                await self._hangup_call(call, reason=f"dial timeout {timeout:g}s")
            return {"success": False, "error": f"no answer from {peer} within {timeout:g}s"}
        except asyncio.CancelledError:
            if self._calls.get(peer) is call:
                await self._hangup_call(call, reason="outgoing call cancelled")
            raise
        if call.state == "active" and call.dial_result == "accepted":
            logger.info("quixi: outgoing call to %s answered — line open", peer)
            return {"success": True, "address": peer, "state": "active",
                    "session_id": call.session_id.hex(),
                    "message_queued": bool(message_text)}
        reason = call.dial_result or call.state
        return {"success": False, "error": f"call to {peer} was not answered ({reason})"}

    async def _service_end_call(self, address: Optional[str] = None) -> dict:
        """DD-2 bridge target (registered into tools.py at connect(), §E.1a): hang up
        an active call. Type 31 appEndSession goes out over the adapter's REST client;
        local cleanup mirrors _hangup_call. With no address: exactly-one-active-call
        rule, else a listing error. Tools never touch the adapter instance directly."""
        calls = list(self._calls.values())
        if address:
            target = normalize_address(address)
            call = self._calls.get(target)
            if call is None:
                return {"success": False, "error": f"no active call with {target}",
                        "active_calls": [c.peer for c in calls]}
        elif len(calls) == 1:
            call = calls[0]
        elif not calls:
            return {"success": False, "error": "no active Spixi calls"}
        else:
            listing = ", ".join(sorted(c.peer for c in calls))
            return {"success": False,
                    "error": f"multiple active calls — pass address (one of: {listing})",
                    "active_calls": [c.peer for c in calls]}
        await self._hangup_call(call, reason="quixi_end_call tool")
        return {"success": True, "ended": call.peer, "session_id": call.session_id.hex()}

    # -- File-transfer services (DD-2 bridge targets + event mapper, PLAN §D/§E) -----

    async def _files_send(self, address: str, msg_type: int, data: bytes) -> Any:
        """Manager transport hook: every wire byte leaves through the ADAPTER's REST
        client (tools never see it). Raises when torn down so drives fail cleanly."""
        if self._rest is None:
            raise RuntimeError("quixi REST client is gone (adapter disconnected)")
        return await self._rest.send_spixi_message(address, msg_type, data)

    def _call_media_busy(self, address: str) -> bool:
        """R7 predicate for outbound starts: a peer with live call media (TTS streaming
        or an open stream handle) must not share a pacer with a file send."""
        target = normalize_address(address)
        for call in self._calls.values():
            if call.peer == target and call.state != "closed" \
                    and (call.tts_active or call.stream_handle is not None):
                return True
        return False

    async def _files_reap_loop(self) -> None:
        """Housekeeping cadence (§D.2 step 6 / D.3): deadlines, stall re-requests,
        terminal pruning. Cancelled with the rest of housekeeping at disconnect."""
        interval = float(getattr(_files_mod, "REAP_INTERVAL_S", 30.0))
        while True:
            await asyncio.sleep(interval)
            if self._files is None:
                return
            try:
                await self._files.reap()
            except Exception:
                logger.debug("quixi: file reap pass failed", exc_info=True)

    async def _files_emit(self, kind: str, rec: Any, extra: dict) -> None:
        """Map manager events to MessageEvents (§E.2): offers as TEXT instructions,
        completions as sniffed-kind MEDIA events (final path, text snippet attached),
        declines as informational TEXT. Metadata carries the §E.1 fields verbatim."""
        nick = self._nicks.get(rec.address, rec.address)
        msg_id = "file-" + uuid4().hex
        source = self.build_source(chat_id=rec.address, chat_name=nick, chat_type="dm",
                                   user_id=rec.address, user_name=nick, message_id=msg_id)
        meta: dict = {"quixi_file": True, "uid": rec.uid, "sender": rec.address,
                      "ixian_sender": rec.address, "channel": rec.channel,
                      "file_name": rec.file_name, "size": rec.file_size}
        if kind == "offer":
            text = (f"incoming file offer from {nick}: {rec.file_name} "
                    f"({human_size(rec.file_size)}); ask me to accept it and I will use "
                    f"the quixi_accept_file tool (address={rec.address}, uid={rec.uid}) "
                    f"— I never auto-accept offers from strangers.")
            await self.handle_message(MessageEvent(
                text=text, message_type=MessageType.TEXT, source=source,
                message_id=msg_id, raw_message={"quixi_file_offer": rec.uid},
                metadata={}))
        elif kind == "declined":
            await self.handle_message(MessageEvent(
                text=f"file offer from {nick} was declined: {extra.get('reason', '')}",
                message_type=MessageType.TEXT, source=source, message_id=msg_id,
                raw_message=None,
                metadata={}))
        elif kind == "complete":
            mt = {"PHOTO": MessageType.PHOTO, "VIDEO": MessageType.VIDEO,
                  "AUDIO": MessageType.AUDIO, "VOICE": MessageType.VOICE,
                  }.get(extra.get("kind"), MessageType.DOCUMENT)
            meta.update({"packets": extra.get("packets", 0),
                         "mime": extra.get("mime"), "quixi_file_complete": True})
            text = ""
            if extra.get("is_text"):
                text = f"[received file {rec.file_name}]\n{extra.get('snippet', '')}"
            await self.handle_message(MessageEvent(
                text=text, message_type=mt, source=source, message_id=msg_id,
                raw_message={"quixi_file_uid": rec.uid},
                media_urls=[rec.final_path] if rec.final_path else [],
                media_types=[extra.get("mime") or "application/octet-stream"],
                metadata={}))

    async def _service_send_file(self, address: str, path: str, channel: int = 0,
                                 wait: bool = False) -> dict:
        """``quixi_send_file`` bridge target. wait=False (default) returns immediately
        with the pre-generated uid (drive tracked by housekeeping); wait=True blocks
        the TOOL WORKER (not the loop) until completion and returns the full §E.1
        result JSON {success, uid, bytes, packets, duration_s}."""
        if self._files is None:
            return {"success": False,
                    "error": "file transfers unavailable (files dir unusable on this host)"}
        uid = uuid4().hex
        if not wait:
            self._spawn(self._files.start_outbound(address, path, channel, uid=uid))
            return {"success": True, "status": "started", "uid": uid,
                    "address": normalize_address(address), "path": str(path),
                    "note": "transfer running in background; completion arrives as a "
                            "file event/log summary"}
        return await self._files.start_outbound(address, path, channel, uid=uid)

    async def _service_accept_file(self, address: str, uid: str) -> dict:
        """``quixi_accept_file`` bridge target: OFFERED -> RECEIVING (type 13 out,
        inbound state machine takes over; non-blocking per §E.1)."""
        if self._files is None:
            return {"success": False,
                    "error": "file transfers unavailable (files dir unusable on this host)"}
        return await self._files.accept_offer(address, uid)

    async def _service_reject_file(self, address: str, uid: str) -> dict:
        """``quixi_reject_file`` bridge target: local decline record (no wire reject
        exists — matrix §2.4)."""
        if self._files is None:
            return {"success": False,
                    "error": "file transfers unavailable (files dir unusable on this host)"}
        return await self._files.decline_offer(address, uid)

    # -- Spixi-parity inbound handlers (slice 3; caches only unless noted) -------------

    def _sender_of(self, payload_obj: Any) -> str:
        return normalize_address(payload_obj.get("sender")) \
            if isinstance(payload_obj, dict) else ""

    def _sender_allowed(self, sender: Any) -> bool:
        """True only for allowlisted inbound peers (QUIXI_ALLOWED_USERS / allow-all)."""
        settings = self._settings
        if settings is None:
            return False
        addr = normalize_address(sender)
        return bool(addr) and settings.is_sender_allowed(addr)

    def _parity_model(self, payload_obj: Any) -> Any:
        return _spixi_payload(payload_obj).get("data")

    async def _on_chat_stream(self, payload_obj: Any) -> None:
        """ChatStream (53): accumulate partials in the tracker; on the FINAL part
        (IsStream=false) emit ONE assembled TEXT MessageEvent (dedup-guarded)."""
        info = parse_chat_stream(self._parity_model(payload_obj))
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            logger.debug("quixi: dropping ChatStream from non-allowlisted sender %s", sender or "?")
            return
        if info is None:
            logger.warning("quixi: unparsable ChatStream payload from %s ignored", sender)
            return
        channel = _spixi_payload(payload_obj).get("channel")
        finalized = self._parity.chat_stream(sender, channel, info)
        if finalized is None:
            return
        nick = self._nicks.get(sender, sender)
        meta = finalized["meta"]
        msg_id = "cs-" + uuid4().hex
        source = self.build_source(chat_id=sender, chat_name=nick, chat_type="dm",
                                   user_id=sender, user_name=nick, message_id=msg_id)
        await self.handle_message(MessageEvent(
            text=finalized["text"], message_type=MessageType.TEXT, source=source,
            message_id=msg_id, raw_message={"quixi_chat_stream": meta["message_id"]},
            metadata={}))
        logger.info("quixi: assembled streamed chat message from %s (%d parts, %d chars)",
                    sender, meta["parts"], len(finalized["text"]))

    def _on_receipt(self, topic: str, payload_obj: Any) -> None:
        """MsgRead/MsgReceived: receipt-status bookkeeping keyed by the observed id
        (cache + event log only — NO MessageEvent spam). Outbound correlation caveat
        documented in ParityTracker.note_receipt."""
        kind = "read" if topic == "MsgRead" else "received"
        mid = parse_message_id(self._parity_model(payload_obj))
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        self._parity.note_receipt(sender, kind, mid)
        logger.debug("quixi: %s receipt for msg %s from %s", kind,
                     mid.hex()[:16] if mid else "?", sender)

    def _on_reaction(self, payload_obj: Any) -> None:
        info = parse_reaction(self._parity_model(payload_obj))
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            logger.debug("quixi: dropping reaction from non-allowlisted sender %s", sender or "?")
            return
        if info is None:
            logger.warning("quixi: unparsable MsgReaction payload from %s ignored", sender)
            return
        self._parity.note_reaction(sender, info.msg_id, info.reaction)
        logger.debug("quixi: reaction %r on msg %s… from %s", info.reaction[:24],
                     info.msg_id.hex()[:16], sender)

    def _on_delete(self, payload_obj: Any) -> None:
        mid = parse_message_id(self._parity_model(payload_obj))
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        self._parity.note_delete(sender, mid)
        logger.debug("quixi: msg delete observed from %s (id %s)", sender,
                     mid.hex()[:16] if mid else "?")

    def _on_typing(self, payload_obj: Any) -> None:
        """MsgTyping (35): timestamp bookkeeping ONLY — data is null/0x00 'typing ping'
        (matrix §2.1); never a MessageEvent."""
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        self._parity.note_typing(sender)

    def _on_avatar(self, payload_obj: Any) -> None:
        raw = parse_avatar_bytes(self._parity_model(payload_obj))
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        info = self._parity.save_avatar(sender, raw)
        if info is not None:
            logger.info("quixi: avatar cached for %s (%s, %s B)", sender, info["ext"],
                        info["size"])

    def _on_presence(self, payload_obj: Any) -> None:
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        info = self._parity.on_presence(sender, self._parity_model(payload_obj))
        logger.debug("quixi: presence update from %s (online=%s)", sender, info.get("online"))

    def _on_leave_confirmed(self, payload_obj: Any) -> None:
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        self._parity.on_leave_confirmed(sender)
        self._nicks.pop(sender, None)  # peer gone confirmed: drop cached identity too
        logger.info("quixi: leave-confirmed from %s — per-peer caches cleared", sender)

    def _on_parity_info(self, topic: str, payload_obj: Any) -> None:
        """AppRequestError / AcceptAddBot: informational log + bounded cache entry."""
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            return
        detail = str(_spixi_payload(payload_obj) or payload_obj)[:200]
        logger.info("quixi: %s from %s (informational) — %s", topic, sender, detail)
        self._parity.record(topic.lower(), sender=sender, detail=detail)

    async def _on_get_app_protocols(self, payload_obj: Any) -> None:
        """GetAppProtocols (43): tell an allowlisted peer's Spixi that this contact is an
        agent (type 44). Never a MessageEvent; log lines above debug carry no address."""
        sender = self._sender_of(payload_obj)
        if self._rest is None or not self._sender_allowed(sender) \
                or not self._settings.agent_tag:
            return
        now = time.monotonic()
        last = self._agent_tag_sent.pop(sender, None)
        if last is not None and now - last < AGENT_TAG_INTERVAL_S:
            _cache_put(self._agent_tag_sent, sender, last)
            return
        # Claimed before the send: a timed-out request may still have gone out.
        _cache_put(self._agent_tag_sent, sender, now)
        try:
            await self._rest.send_spixi_message(
                sender, int(SpixiMessageCode.APP_PROTOCOLS),
                pack_app_protocols([AGENT_PROTOCOL_ID]))
        except Exception as exc:
            logger.warning("quixi: agent tag answer failed (%s)", type(exc).__name__)
            logger.debug("quixi: agent tag answer to %s failed: %s", sender, exc)

    async def _on_funds(self, topic: str, payload_obj: Any) -> None:
        """Funds/transaction topics: NEUTRAL notification-only TEXT events (§2.5 hard
        invariant — display only; nothing here can pay/sign/broadcast)."""
        sender = self._sender_of(payload_obj)
        if not self._sender_allowed(sender):
            logger.debug("quixi: dropping funds topic %s from non-allowlisted sender %s",
                         topic, sender or "?")
            return
        nick = self._nicks.get(sender, sender)
        model = self._parity_model(payload_obj)
        if topic in ("RequestFunds", "SentFunds") and isinstance(model, str):
            # Those two carry RAW tx-id bytes on the wire => base64 strings in JSON.
            decoded = parse_message_id(model)
            if decoded is not None:
                model = decoded
        notice = funds_notice(topic, sender, model, nick=nick)
        logger.info("quixi: funds notification (%s) from %s — surfaced as TEXT only "
                    "(notification-only invariant)", topic, sender)
        msg_id = "funds-" + uuid4().hex
        source = self.build_source(chat_id=sender, chat_name=nick, chat_type="dm",
                                   user_id=sender, user_name=nick, message_id=msg_id)
        await self.handle_message(MessageEvent(
            text=notice["text"], message_type=MessageType.TEXT, source=source,
            message_id=msg_id, raw_message={"quixi_funds_topic": topic},
            metadata={}))
        self._parity.record("funds_notice", topic=topic, sender=sender,
                            ref=notice["metadata"].get("ref"),
                            amount=notice["metadata"].get("amount"))

    # -- Spixi-parity tool services (DD-2 bridge targets, slice 3) ----------------------

    async def _service_react_message(self, address: str, message_id: Any,
                                     reaction: str) -> dict:
        """``quixi_react``: hand-built ReactionMessage bytes (type 34) via REST."""
        if self._rest is None:
            return {"success": False, "error": "quixi platform is not connected"}
        target = normalize_address(address)
        if not target:
            return {"success": False, "error": "address is required"}
        mid = parse_message_id(message_id)
        if mid is None:
            return {"success": False,
                    "error": "message_id unreadable — pass hex or base64 of the raw id bytes"}
        reaction_s = str(reaction or "").strip()
        if not reaction_s:
            return {"success": False, "error": "reaction is required"}
        try:
            await self._rest.send_spixi_message(
                target, int(SpixiMessageCode.MSG_REACTION), pack_reaction(mid, reaction_s))
        except Exception as exc:
            return {"success": False, "error": f"reaction send failed: {exc}"}
        self._parity.record("reaction_out", sender=target, msg_id=mid.hex(),
                            reaction=reaction_s[:120])
        return {"success": True, "msg_id": mid.hex(), "reaction": reaction_s}

    async def _service_delete_message(self, address: str, message_id: Any) -> dict:
        """``quixi_delete_message``: type 33 with the raw message-id bytes (mirrors the
        MsgRead shape — the exact delete wire expectation is not pinned by any verified
        source; best-effort per matrix §2.1 'hand-built bytes')."""
        if self._rest is None:
            return {"success": False, "error": "quixi platform is not connected"}
        target = normalize_address(address)
        if not target:
            return {"success": False, "error": "address is required"}
        mid = parse_message_id(message_id)
        if mid is None:
            return {"success": False,
                    "error": "message_id unreadable — pass hex or base64 of the raw id bytes"}
        try:
            await self._rest.send_spixi_message(
                target, int(SpixiMessageCode.MSG_DELETE), mid)
        except Exception as exc:
            return {"success": False, "error": f"delete request failed: {exc}"}
        self._parity.record("delete_out", sender=target, msg_id=mid.hex())
        return {"success": True, "msg_id": mid.hex()}

    async def _service_send_typing(self, address: str) -> dict:
        """``quixi_send_typing``: one-shot typing ping (type 35, data 0x00 — matrix
        §2.1 accepts the empty/single-byte forms; receivers show typing ~5 s)."""
        if self._rest is None:
            return {"success": False, "error": "quixi platform is not connected"}
        target = normalize_address(address)
        if not target:
            return {"success": False, "error": "address is required"}
        try:
            await self._rest.send_spixi_message(
                target, int(SpixiMessageCode.MSG_TYPING), b"\x00")
        except Exception as exc:
            return {"success": False, "error": f"typing ping failed: {exc}"}
        self._parity.record("typing_out", sender=target)
        return {"success": True, "typing_ping": True}

    async def _service_mark_read(self, address: str, message_id: Any) -> dict:
        """``quixi_mark_read``: type 8 (MsgRead shape) with the raw message-id bytes."""
        if self._rest is None:
            return {"success": False, "error": "quixi platform is not connected"}
        target = normalize_address(address)
        if not target:
            return {"success": False, "error": "address is required"}
        mid = parse_message_id(message_id)
        if mid is None:
            return {"success": False,
                    "error": "message_id unreadable — pass hex or base64 of the raw id bytes"}
        try:
            await self._rest.send_spixi_message(
                target, int(SpixiMessageCode.MSG_READ), mid)
        except Exception as exc:
            return {"success": False, "error": f"mark-read failed: {exc}"}
        self._parity.record("read_out", sender=target, msg_id=mid.hex())
        return {"success": True, "msg_id": mid.hex()}

    async def _service_send_chat_stream(self, address: str, message: str, channel: int = 0,
                                        message_id: Any = None, sequence: Any = None,
                                        is_stream: bool = False) -> dict:
        """``quixi_send_chat_stream``: /sendChatStreamMessage via the client (QuIXI
        builds the binary server-side; auto-sequences when ``sequence`` omitted)."""
        if self._rest is None:
            return {"success": False, "error": "quixi platform is not connected"}
        target = normalize_address(address)
        if not target:
            return {"success": False, "error": "address is required"}
        text = str(message or "")
        if not text:
            return {"success": False, "error": "message is required"}
        mid = None
        if message_id not in (None, ""):
            mid = parse_message_id(message_id)
            if mid is None:
                return {"success": False,
                        "error": "message_id unreadable — pass hex or base64 of raw bytes"}
        seq = None
        if sequence not in (None, ""):
            try:
                seq = int(sequence)
            except (TypeError, ValueError):
                return {"success": False, "error": f"sequence must be an integer: {sequence!r}"}
        try:
            result = await self._rest.send_chat_stream_message(
                target, text, int(channel or 0), mid, seq, bool(is_stream))
        except Exception as exc:
            return {"success": False, "error": f"chat stream send failed: {exc}"}
        return {"success": True, "result": result, "channel": int(channel or 0),
                "is_stream": bool(is_stream), "sequence": seq,
                "message_id": mid.hex() if mid else None}

    async def _service_get_avatar(self, address: str) -> dict:
        """``quixi_avatar``: locally-cached avatar info for a peer (peers publish
        avatars over MQTT; there is no REST fetch endpoint — matrix gap analysis)."""
        info = self._parity.avatar_info(address) if address else None
        if info is not None and not self._sender_allowed(address):
            info = None
        if info is None:
            return {"success": False,
                    "error": f"no cached avatar for {normalize_address(address) or address!r} "
                             "(avatars arrive via the peer's client over MQTT)"}
        return {"success": True, **info}

    async def _service_list_message_events(self, address: Any = None,
                                           limit: Any = 20) -> dict:
        """``quixi_message_events``: bounded read-only view of the parity cache
        (receipts/reactions/deletes/typing/presence/avatars/funds/chat-stream finals)."""
        target = str(address).strip() if address else None
        try:
            want = int(limit)
        except (TypeError, ValueError):
            want = 20
        events = self._parity.list_events(target or None, max(1, min(200, want)))
        # Defense in depth: never surface parity events from non-allowlisted senders
        # (reaction/typing/funds text would otherwise be an allowlist-bypass prompt-
        # injection channel into quixi_message_events). Our own *_out audit entries
        # remain visible.
        events = [
            e for e in events
            if str(e.get("kind", "")).endswith("_out")
            or self._sender_allowed(e.get("sender"))
        ]
        if target and not self._sender_allowed(target):
            events = []
        return {"success": True, "events": events, "count": len(events),
                "log_max": getattr(self._parity, "max_events", None)}

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        """Override (base contract verified: ``send_typing(chat_id, metadata=None)``):
        one-shot Spixi typing ping via type 35 — Spixi has no persistent typing loop,
        so ``stop_typing`` deliberately stays the base no-op. Signature match also
        flips the core's typing-lifecycle feature detection (session_producer_lifecycle)."""
        if self._rest is None:
            return
        target = normalize_address(chat_id)
        if not target:
            return
        try:
            await self._rest.send_spixi_message(
                target, int(SpixiMessageCode.MSG_TYPING), b"\x00")
        except Exception as exc:
            logger.debug("quixi: typing ping to %s failed: %s", target, exc)
            return
        if self._parity is not None:
            self._parity.record("typing_out", sender=target)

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
            elif topic in ("FileHeader", "AcceptFile", "RequestFileData", "FileData",
                           "FileFullyReceived"):
                # v0.2 file transfer (§D.3): every handler re-matches uid AND sender
                # against its registry record (§D.5 uid-spoof defense).
                if self._files is None:
                    logger.debug("quixi: %s ignored — file transfers unavailable", topic)
                    return
                sender = normalize_address(payload_obj.get("sender"))
                handler = {
                    "FileHeader": self._files.handle_file_header,
                    "AcceptFile": self._files.handle_accept_file,
                    "RequestFileData": self._files.handle_request_file_data,
                    "FileData": self._files.handle_file_data,
                    "FileFullyReceived": self._files.handle_file_fully_received,
                }[topic]
                await handler(sender, payload_obj)
            elif topic == "ChatStream":
                await self._on_chat_stream(payload_obj)
            elif topic in ("MsgRead", "MsgReceived"):
                self._on_receipt(topic, payload_obj)
            elif topic == "MsgReaction":
                self._on_reaction(payload_obj)
            elif topic == "MsgDelete":
                self._on_delete(payload_obj)
            elif topic == "MsgTyping":
                self._on_typing(payload_obj)
            elif topic == "Avatar":
                self._on_avatar(payload_obj)
            elif topic == "FriendStatusUpdate":
                self._on_presence(payload_obj)
            elif topic == "LeaveConfirmed":
                self._on_leave_confirmed(payload_obj)
            elif topic in ("AppRequestError", "AcceptAddBot"):
                self._on_parity_info(topic, payload_obj)
            elif topic == "GetAppProtocols":
                await self._on_get_app_protocols(payload_obj)
            elif topic in FUNDS_TOPICS:
                # NOTIFICATION ONLY (matrix §2.5 hard rule): TEXT events, never signed,
                # never broadcast, no funds-send capability anywhere in this plugin.
                await self._on_funds(topic, payload_obj)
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
        if not sender or not self._sender_allowed(sender):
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
            raw_message=payload, metadata={}))
        # Automatic read receipt (msgRead type 8) once the message is handed to Hermes,
        # so the peer's Spixi client shows the read tick. Best-effort; never blocks chat.
        if raw_id is not None and self._rest is not None:
            mid = parse_message_id(raw_id)
            if mid:
                try:
                    await self._rest.send_spixi_message(
                        sender, int(SpixiMessageCode.MSG_READ), mid, channel)
                    self._parity.record("read_out", sender=sender, msg_id=mid.hex())
                except Exception as exc:
                    logger.debug("quixi: auto read receipt to %s failed: %s", sender, exc)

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
        # Humans expect a hello when a friend picks up: prepare the greeting BEFORE
        # sending appRequestAccept, so the caller keeps hearing ringback instead of
        # connecting into 7 s of silence. Cached after the first synthesis.
        greeting_pcm: Optional[bytes] = None
        if settings is not None and getattr(settings, "call_greeting", True):
            try:
                greeting_pcm = await self._get_greeting_pcm()
            except Exception as exc:
                logger.warning("quixi: call greeting synthesis failed — answering without one: %s", exc)
        call = ActiveCall(session_id=session, peer=sender, nickname=nick,
                          state="active", codec_name="opus", codec_obj=codec_obj,
                          vad=EnergyVad(threshold=settings.vad_threshold,
                                        silence_ms=settings.vad_silence_ms,
                                        min_speech_ms=settings.min_speech_ms,
                                        max_utterance_s=settings.max_utterance_s))
        await self._rest.send_spixi_message(
            sender, int(SpixiMessageCode.APP_REQUEST_ACCEPT),
            encode_app_data_message(AppDataMessage(session, b"opus")),
            flags=(True, False, False, False))
        self._calls[sender] = call
        self._call_epoch += 1
        call.last_inbound = asyncio.get_running_loop().time()  # idle watchdog starts at accept (§3)
        self._arm_idle_timer(call)
        # NOT via _spawn: the keepalive loop lives until the call closes, so it must
        # not sit in _housekeeping (which helpers/tests gather to settle short tasks).
        call.keepalive_task = asyncio.get_running_loop().create_task(self._keepalive_loop(call))
        if greeting_pcm:
            self._spawn(self._play_call_greeting(call, greeting_pcm))
        logger.info("quixi: voice call accepted from %s (%s)%s", nick, sender,
                    " — greeting ready" if greeting_pcm else "")
        # Stop-phrase Option A (PLAN §C): the gateway path has NO stop-phrase hook, so the
        # agent hangs up via quixi_end_call when the caller says goodbye/"hang up"/"stop".
        logger.info("quixi: hint — the caller can end this call by saying \"hang up\" or "
                    "\"goodbye\"; the agent may then invoke the quixi_end_call tool")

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
        if call.state != "active" and not call.tts_active:
            return  # mic frames during "thinking" are dropped (§7) — UNLESS we are
            # playing audio: then they feed the barge-in probe (§B.1 overrides §7
            # while tts_active, e.g. a reply streaming after an utterance dispatch).
        try:
            pcm = call.codec_obj.decode_payload(app.data or b"")
        except CorruptStreamError as exc:
            # §8 decoder-desync row: bounded skip exhausted -> hang up with type 31.
            logger.error("quixi: corrupt opus stream from %s (%s) — hanging up", sender, exc)
            await self._hangup_call(call, reason="corrupt opus stream")
            return
        if not pcm:
            return
        if call.tts_active:
            # §B.1: while OUR audio plays (streaming TTS or legacy send_voice), mic frames
            # feed the dedicated PLAYBACK probe — never start a thinking task mid-playback.
            # Sustained peer speech past the echo guard => fast barge-in abort (§B.2).
            self._feed_playback_probe(call, pcm)
            return
        for utterance in call.vad.feed(pcm):
            barge = call.barge_in_next  # consume the barge-in annotation exactly once (§B.3)
            call.barge_in_next = False
            call.state = "thinking"
            call.thinking_task = asyncio.create_task(
                self._process_utterance(call, utterance, payload, barge_in=barge))
            _cancel_timer(call)
            call.safety_handle = asyncio.get_running_loop().call_later(
                THINKING_SAFETY_S, self._safety_timeout, call)

    async def _process_utterance(self, call: ActiveCall, pcm: bytes, payload: dict,
                                 *, barge_in: bool = False) -> None:
        # A new user turn starts: quixi_call's pre-spoken report no longer applies,
        # so the reply to this utterance should use normal auto-TTS again.
        self._announcement_peers.discard(call.peer)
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
                metadata={}))
        except Exception:
            logger.exception("quixi: failed to process voice utterance from %s", call.peer)
        finally:
            # Verification finding 1: dispatch finished (event delivered OR raised) —
            # schedule the grace settle bound to THIS task; a newer dispatch or a live
            # reply makes it abstain (see _settle_after_dispatch). Recovery is then
            # ~UTTERANCE_SETTLE_GRACE_S instead of the 180 s THINKING_SAFETY_S net.
            me = asyncio.current_task()
            _cancel_settle(call)
            call.settle_handle = asyncio.get_running_loop().call_later(
                UTTERANCE_SETTLE_GRACE_S, self._settle_after_dispatch, call, me)

    def _settle_after_dispatch(self, call: ActiveCall, task: Any) -> None:
        """Prompt post-dispatch state recovery (verification finding 1).

        Fires UTTERANCE_SETTLE_GRACE_S after an utterance dispatch completed. Restores
        'active', resets the VAD for the next turn, cancels the thinking safety timer
        and re-arms the idle watchdog — UNLESS the reply pipeline owns the call now
        (streaming handle open / tts_active: existing finish/abort flows restore), a
        newer utterance superseded this dispatch, or the call closed/moved on. Every
        abstention leaves the pre-existing recovery paths (reply restoration, the 180 s
        safety net) exactly as they were."""
        call.settle_handle = None
        if call.state == "closed" or self._calls.get(call.peer) is not call:
            return
        if task is not None and call.thinking_task is not task:
            return  # superseded by a newer utterance dispatch — its own settle governs
        if call.tts_active or call.stream_handle is not None:
            return  # reply audio active/pending ownership: finish/abort flows restore
        if call.state != "thinking":
            return  # already restored (reply path or safety net) — nothing to do
        call.state = "active"
        call.vad.reset()
        _cancel_timer(call)          # thinking safety net no longer needed
        self._arm_idle_timer(call)   # §3 watchdog measured from the last inbound frame
        logger.debug("quixi: call with %s settled back to active after utterance dispatch",
                     call.peer)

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

    async def _prewarm_greeting(self) -> None:
        """Background: pre-render the cached greeting so an incoming call can be
        answered immediately with the hello already in hand."""
        try:
            await self._get_greeting_pcm()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("quixi: greeting prewarm failed (will retry at call time): %s", exc)

    async def _get_greeting_pcm(self) -> bytes:
        if self._greeting_pcm is not None:
            return self._greeting_pcm
        if self._greeting_task is None or self._greeting_task.done():
            self._greeting_task = asyncio.get_running_loop().create_task(
                self._synthesize_greeting_pcm())
        self._greeting_pcm = await self._greeting_task
        return self._greeting_pcm

    async def _synthesize_greeting_pcm(self) -> bytes:
        """Synthesize the fixed friend-style hello through Hermes' public TTS tool
        (configured provider/voice) and decode to 16 kHz mono s16le PCM."""
        pcm = await self._synthesize_text_pcm(CALL_GREETING_TEXT)
        if not pcm:
            raise RuntimeError("greeting decoded to empty PCM")
        logger.info("quixi: greeting cached (%.2fs of audio)", len(pcm) / 2 / TARGET_SAMPLE_RATE)
        return pcm

    async def _synthesize_text_pcm(self, text: str) -> bytes:
        """Synthesize arbitrary text through Hermes' configured TTS provider and
        decode all output parts to 16 kHz mono s16le PCM (used for the greeting and
        for pre-rendering a quixi_call callback message while the phone rings)."""
        from tools.tts_tool import text_to_speech_tool

        path = os.path.join(tempfile.gettempdir(), f"quixi-speech-{uuid4().hex}.mp3")
        raw = await asyncio.to_thread(
            text_to_speech_tool, text=text, output_path=path)
        try:
            result = json.loads(raw) if isinstance(raw, str) else (raw or {})
        except Exception:
            result = {}
        if not result.get("success"):
            raise RuntimeError(result.get("error") or "TTS returned no speech")
        files = [str(p) for p in (result.get("file_paths") or [result.get("file_path")]) if p]
        if not files or not os.path.isfile(files[0]):
            raise RuntimeError("TTS wrote no speech audio file")
        try:
            parts = []
            for f in files:
                parts.append(await decode_audio_file_to_pcm16k(f))
            pcm = b"".join(p for p in parts if p)
        finally:
            for p in files:
                try:
                    os.remove(p)
                except OSError:
                    pass
        if not pcm:
            raise RuntimeError("speech decoded to empty PCM")
        return pcm

    async def _play_outbound_opening(self, call: ActiveCall) -> None:
        """Speak immediately when an outgoing call is answered.

        Preferred path: quixi_call(message=...) pre-rendered the callback report while
        the phone rang — if it is ready, play it the instant the callee answers. If
        synthesis is still finishing, cover the gap with the cached greeting, then play
        the report. With no message, just greet. The spoken report marks this peer so
        the agent's final text reply is not synthesized a second time.
        """
        if call.state == "closed" or self._calls.get(call.peer) is not call:
            return
        settings = self._settings
        greeting_enabled = settings is None or getattr(settings, "call_greeting", True)
        greeting_played = False
        pcm: Optional[bytes] = None
        task = call.pending_announcement
        if task is not None:
            if not task.done() and greeting_enabled and self._greeting_pcm:
                greeting_played = True
                await self._play_call_greeting(call, self._greeting_pcm)
                if call.state == "closed" or self._calls.get(call.peer) is not call:
                    return
            try:
                pcm = await task
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("quixi: callback message synthesis failed for %s: %s",
                               call.peer, exc)
                if not greeting_played and greeting_enabled and self._greeting_pcm:
                    await self._play_call_greeting(call, self._greeting_pcm)
                return
        elif greeting_enabled and self._greeting_pcm:
            await self._play_call_greeting(call, self._greeting_pcm)
            return
        if not pcm:
            return
        if call.state == "closed" or self._calls.get(call.peer) is not call:
            return
        self._announcement_peers.add(call.peer)
        logger.info("quixi: playing callback message to %s (%.1fs audio)",
                    call.peer, len(pcm) / 2 / TARGET_SAMPLE_RATE)
        await self._play_call_greeting(call, pcm)

    async def _play_call_greeting(self, call: ActiveCall, pcm: bytes) -> None:
        """Play the pre-rendered greeting immediately after accepting the call.

        Uses the call's own Opus encoder (continuous stream state for Spixi's
        decoder) and the shared paced pacer, then hands the line back to listening.
        """
        if call.state == "closed" or self._calls.get(call.peer) is not call:
            return
        settings = self._settings
        call.tts_active = True
        call.pace_deadline = 0.0
        call.playback_cancel = asyncio.Event()
        call.guard_until = 0.0
        if settings is not None:
            call.playback_vad = EnergyVad(
                threshold=settings.vad_threshold_playback,
                silence_ms=settings.vad_silence_ms,
                min_speech_ms=settings.min_speech_ms,
                max_utterance_s=settings.max_utterance_s)
        try:
            frames = call.codec_obj.encode_pcm(pcm) + call.codec_obj.flush()
            await self._pump_opus_batches(call, frames, cancel=call.playback_cancel)
            if call.state != "closed":
                call.state = "active"
                call.vad.reset()
                self._arm_idle_timer(call)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("quixi: greeting playback failed for %s", call.peer)
        finally:
            if self._calls.get(call.peer) is call:
                call.tts_active = False
                call.playback_vad = None

    async def _keepalive_loop(self, call: ActiveCall) -> None:
        """Continuously feed Spixi's audio pipeline + 10 s media watchdog.

        Spixi's VoIPManager hangs up unless it receives at least one AppData packet
        every 10 s, and its AudioTrack/Opus decoder produces a brief artifact when the
        pipeline is idle and then speech suddenly starts. So while no TTS is playing
        (listening, thinking, or while the user is speaking) we stream inaudible
        ±COMFORT_NOISE_AMPLITUDE-LSB Opus comfort noise as 200 ms batches at a true
        real-time cadence with the CALL's own Opus encoder. When TTS starts, the same
        encoder/pipeline keeps running — no gap, no restart glitch.
        """
        frames_per_batch = KEEPALIVE_SILENCE_FRAMES
        samples = int(TARGET_SAMPLE_RATE * 0.02) * frames_per_batch
        rng = random.Random(0x51A1)  # deterministic, ultra-low-level dither/noise
        amp = COMFORT_NOISE_AMPLITUDE
        comfort_pcm = b"".join(
            struct.pack("<h", rng.randint(-amp, amp)) for _ in range(samples))
        loop = asyncio.get_running_loop()
        next_due = loop.time()
        try:
            while call.state != "closed" and self._calls.get(call.peer) is call:
                if call.state == "closed" or self._calls.get(call.peer) is not call:
                    break
                if call.tts_active or self._rest is None or call.codec_obj is None:
                    # Playback owns the stream; re-anchor when it finishes so the
                    # comfort stream resumes immediately without any burst.
                    next_due = loop.time()
                    await asyncio.sleep(0.02)
                    continue
                now = loop.time()
                if next_due > now:
                    await asyncio.sleep(min(0.05, next_due - now))
                    continue
                if now - next_due > 1.0:
                    next_due = now  # after an idle pause, start fresh — never burst
                try:
                    frames = call.codec_obj.encode_pcm(comfort_pcm)
                    if frames:
                        payload = encode_app_data_message(
                            AppDataMessage(call.session_id, pack_opus_frames(frames)))
                        await self._rest.send_spixi_message(
                            call.peer, int(SpixiMessageCode.APP_DATA), payload)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("quixi: comfort-noise keepalive to %s failed: %s",
                               call.peer, exc)
                next_due += KEEPALIVE_INTERVAL_S
        except asyncio.CancelledError:
            pass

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
            if call.outbound and call.state == "dialing":
                codec_name = (app.data or b"").decode("utf-8", "replace").strip()
                if "opus" not in codec_name:
                    logger.warning("quixi: outgoing call to %s answered with unsupported codec %r",
                                   sender, codec_name)
                    call.dial_result = "unsupported_codec"
                    self._close_call(call)
                    self._calls.pop(sender, None)
                    return
                call.codec_name = codec_name or "opus"
                call.state = "active"
                call.dial_result = "accepted"
                self._call_epoch += 1
                call.last_inbound = asyncio.get_running_loop().time()
                self._arm_idle_timer(call)
                if call.keepalive_task is None or call.keepalive_task.done():
                    call.keepalive_task = asyncio.get_running_loop().create_task(
                        self._keepalive_loop(call))
                if (call.pending_announcement is not None
                        or (self._settings is not None
                            and getattr(self._settings, "call_greeting", True)
                            and self._greeting_pcm)):
                    self._spawn(self._play_outbound_opening(call))
                if call.dial_event is not None:
                    call.dial_event.set()
                logger.info("quixi: outgoing call answered by %s (codec %s)",
                            sender, call.codec_name)
                return
            logger.info("quixi: peer %s accepted the call (session %s)",
                        sender, call.session_id.hex())
            return
        if topic == "AppRequestReject":
            call.dial_result = "rejected"
        elif not call.dial_result:
            call.dial_result = "ended"
        self._close_call(call)
        self._calls.pop(sender, None)
        logger.info("quixi: voice call with %s ended (%s)", sender, topic)

    def _close_call(self, call: ActiveCall) -> None:
        _cancel_thinking(call)
        if call.keepalive_task is not None and not call.keepalive_task.done():
            call.keepalive_task.cancel()
        call.keepalive_task = None
        _cancel_timer(call)
        _cancel_idle_timer(call)
        _cancel_settle(call)
        call.state = "closed"
        self._announcement_peers.discard(call.peer)
        if call.pending_announcement is not None and not call.pending_announcement.done():
            call.pending_announcement.cancel()
        if call.dial_event is not None and not call.dial_event.is_set():
            if not call.dial_result:
                call.dial_result = "ended"
            call.dial_event.set()