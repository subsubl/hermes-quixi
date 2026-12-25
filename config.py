"""Configuration resolution for the QuIXI platform.

Defaults (spec): ``QUIXI_API_URL=http://127.0.0.1:8001``, ``QUIXI_API_USER=""``,
``QUIXI_API_PASSWORD=""``, ``QUIXI_MQTT_HOST=127.0.0.1``, ``QUIXI_MQTT_PORT=1883``,
``QUIXI_ALLOWED_USERS=""`` (comma-separated base58 addresses), ``QUIXI_ALLOW_ALL_USERS=false``,
``QUIXI_VOICE_ENABLED=true``, ``QUIXI_VOICE_VAD_THRESHOLD=600`` (int16 RMS),
``QUIXI_VOICE_VAD_SILENCE_MS=800``, ``QUIXI_VOICE_MIN_SPEECH_MS=300``,
``QUIXI_VOICE_MAX_UTTERANCE_S=30``, ``QUIXI_HOME_CHANNEL=""``.
v0.2 voice rows: ``QUIXI_VOICE_VAD_THRESHOLD_PLAYBACK=900`` (barge-in playback probe),
``QUIXI_VOICE_BARGE_IN_GUARD_S=0.25`` (echo-guard window), ``QUIXI_VOICE_STREAMING_TTS=true``
(clause-by-clause streaming TTS during calls; false => whole-file replies only).
v0.2 file-transfer rows: ``QUIXI_FILES_DIR`` (default <hermes home>/quixi-files),
``QUIXI_FILES_AUTO_ACCEPT=false``, ``QUIXI_FILES_NOTIFY_OFFERS=true``,
``QUIXI_MAX_INBOUND/OUTBOUND_FILE_MB=25`` (clamp 1..100), ``QUIXI_FILE_PACKET_SIZE=102400``
(clamp 4096..102400), ``QUIXI_FILE_ACCEPT_TIMEOUT_S=120``,
``QUIXI_FILE_TRANSFER_TIMEOUT_S=1800``, ``QUIXI_FILE_STALL_TIMEOUT_S=60``,
``QUIXI_MAX_ACTIVE_TRANSFERS=4``, ``QUIXI_SPIXI_EVENTS_MAX=200`` (clamp 10..10000;
size of the parity event log behind ``quixi_message_events``).
``QUIXI_AGENT_TAG=true`` tells Spixi that this contact is an agent.

Resolution uses the public ``extra_or_secret`` helper: profile ``config.extra`` keys and the
``QUIXI_*`` env vars feed one value per key, with guarded bool/int parsing.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Any

from .quixi_protocol import normalize_address

logger = logging.getLogger(__name__)

DEFAULT_API_URL = "http://127.0.0.1:8001"
DEFAULT_MQTT_HOST = "127.0.0.1"
DEFAULT_MQTT_PORT = 1883
DEFAULT_VAD_THRESHOLD = 600
DEFAULT_VAD_SILENCE_MS = 800
DEFAULT_MIN_SPEECH_MS = 300
DEFAULT_MAX_UTTERANCE_S = 30

# M2 hardening bounds (module-level for testability; out-of-range or invalid values
# fall back to the documented defaults with a logger.warning).
VAD_THRESHOLD_MIN, VAD_THRESHOLD_MAX = 0, 32767
VAD_SILENCE_MS_MIN, VAD_SILENCE_MS_MAX = 0, 10000
MIN_SPEECH_MS_MIN, MIN_SPEECH_MS_MAX = 0, 10000
MAX_UTTERANCE_S_MIN, MAX_UTTERANCE_S_MAX = 1, 300

# v0.2 real-time-voice settings (PLAN-V0.2 §A/§B; same M2-row bounded parsing).
DEFAULT_VAD_THRESHOLD_PLAYBACK = 900  # higher than the utterance VAD: resists echo leakage
VAD_THRESHOLD_PLAYBACK_MIN, VAD_THRESHOLD_PLAYBACK_MAX = 0, 32767
DEFAULT_BARGE_IN_GUARD_S = 0.25  # suppress barge-in this long after our first outbound frame
BARGE_IN_GUARD_S_MIN, BARGE_IN_GUARD_S_MAX = 0.0, 10.0
DEFAULT_STREAMING_TTS_ENABLED = True  # streaming stays on whenever a call + provider allow it
DEFAULT_CALL_GREETING = True  # speak a short friend-style hello right after answering a call
DEFAULT_CALL_DIAL_TIMEOUT_S = 30  # outgoing call rings this long before auto-cancel
CALL_DIAL_TIMEOUT_MIN, CALL_DIAL_TIMEOUT_MAX = 5, 120
# Spixi mobile push: QuIXI does not emit IPN pushes (its pending processor is
# constructed with push disabled), so the plugin pings Ixian's public IPN server
# after outgoing chat replies; the phone's OneSignal tag ("ixi" = wallet address)
# wakes the app. data is empty (notification-only wake-up, like Spixi-bot).
DEFAULT_IPN_PUSH_ENABLED = True
DEFAULT_IPN_PUSH_URL = "https://ipn.ixian.io/v2/push.php"
DEFAULT_IPN_PUSH_TIMEOUT_S = 5
IPN_PUSH_TIMEOUT_MIN, IPN_PUSH_TIMEOUT_MAX = 1, 30

# v0.2 file-transfer settings (PLAN-V0.2 §D; M2-row bounded parsing + warnings).
def _default_files_dir() -> str:
    """``<hermes home>/quixi-files`` — HERMES_HOME when set, else ~/.hermes (stdlib-only;
    mirrors gateway.config's get_hermes_home convention without importing hermes_cli)."""
    home = os.environ.get("HERMES_HOME") or os.path.join(os.path.expanduser("~"), ".hermes")
    return os.path.join(home, "quixi-files")


DEFAULT_FILES_DIR = _default_files_dir()
DEFAULT_FILES_AUTO_ACCEPT = False  # NEVER silent-auto-accept from strangers (policy gate)
DEFAULT_FILES_NOTIFY_OFFERS = True
FILE_MB_MIN, FILE_MB_MAX = 1, 100  # size-gate bounds (MiB) for both directions
DEFAULT_MAX_FILE_MB = 25
FILE_PACKET_SIZE_MIN, FILE_PACKET_SIZE_MAX = 4096, 102400  # Spixi Config.packetDataSize = 102400
DEFAULT_FILE_PACKET_SIZE = 102400
FILE_ACCEPT_TIMEOUT_MIN, FILE_ACCEPT_TIMEOUT_MAX = 1, 86400
DEFAULT_FILE_ACCEPT_TIMEOUT_S = 120
FILE_TRANSFER_TIMEOUT_MIN, FILE_TRANSFER_TIMEOUT_MAX = 30, 86400
DEFAULT_FILE_TRANSFER_TIMEOUT_S = 1800
FILE_STALL_TIMEOUT_MIN, FILE_STALL_TIMEOUT_MAX = 5, 3600
DEFAULT_FILE_STALL_TIMEOUT_S = 60
MAX_ACTIVE_TRANSFERS_MIN, MAX_ACTIVE_TRANSFERS_MAX = 1, 64
DEFAULT_MAX_ACTIVE_TRANSFERS = 4  # per-direction registry cap (PLAN D.2.6 / D.3.5 unified)

# v0.2 slice 3 (Spixi parity): bounded event-log size for receipts/reactions/typing/
# presence/funds notifications surfaced by quixi_message_events (M2-row parsing).
DEFAULT_SPIXI_EVENTS_MAX = 200
SPIXI_EVENTS_MAX_MIN, SPIXI_EVENTS_MAX_MAX = 10, 10000

DEFAULT_AGENT_TAG = True  # answer Spixi's GetAppProtocols question with spixi.agent.1

_TRUTHY = frozenset({"1", "true", "yes", "on"})
_FALSY = frozenset({"0", "false", "no", "off"})


def as_bool(value: Any, default: bool = False) -> bool:
    """Parse a config value as bool; truthy set {"1","true","yes","on"} (case-insensitive)."""
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    text = str(value).strip().lower()
    if not text:
        return default
    if text in _TRUTHY:
        return True
    if text in _FALSY:
        return False
    return default


def as_int(value: Any, default: int) -> int:
    """Parse a config value as int; fall back to ``default`` when unparseable."""
    try:
        return int(str(value).strip())
    except (TypeError, ValueError, OverflowError):
        return default


def as_bounded_int(value: Any, default: int, low: int, high: int, label: str) -> int:
    """Parse an int config value within ``[low, high]``; anything invalid or
    out-of-range falls back to ``default`` and logs a warning (M2 hardening)."""
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError, OverflowError):
        logger.warning("quixi: %s=%r is not an integer — using default %d", label, value, default)
        return default
    if not low <= parsed <= high:
        logger.warning("quixi: %s=%d outside [%d, %d] — using default %d",
                       label, parsed, low, high, default)
        return default
    return parsed


def as_bounded_float(value: Any, default: float, low: float, high: float, label: str) -> float:
    """Float twin of :func:`as_bounded_int`: invalid/out-of-range => ``default`` + warning."""
    try:
        parsed = float(str(value).strip())
    except (TypeError, ValueError, OverflowError):
        logger.warning("quixi: %s=%r is not a number — using default %g", label, value, default)
        return default
    if not low <= parsed <= high:
        logger.warning("quixi: %s=%g outside [%g, %g] — using default %g",
                       label, parsed, low, high, default)
        return default
    return parsed


@dataclass
class QuixiSettings:
    """Fully resolved QuIXI platform settings."""

    api_url: str = DEFAULT_API_URL
    api_user: str = ""
    api_password: str = ""
    mqtt_host: str = DEFAULT_MQTT_HOST
    mqtt_port: int = DEFAULT_MQTT_PORT
    allowed_users: frozenset[str] = frozenset()
    allow_all: bool = False
    voice_enabled: bool = True
    vad_threshold: int = DEFAULT_VAD_THRESHOLD
    vad_silence_ms: int = DEFAULT_VAD_SILENCE_MS
    min_speech_ms: int = DEFAULT_MIN_SPEECH_MS
    max_utterance_s: int = DEFAULT_MAX_UTTERANCE_S
    vad_threshold_playback: int = DEFAULT_VAD_THRESHOLD_PLAYBACK
    barge_in_guard_s: float = DEFAULT_BARGE_IN_GUARD_S
    streaming_tts_enabled: bool = DEFAULT_STREAMING_TTS_ENABLED
    call_greeting: bool = DEFAULT_CALL_GREETING
    call_dial_timeout_s: int = DEFAULT_CALL_DIAL_TIMEOUT_S
    ipn_push_enabled: bool = DEFAULT_IPN_PUSH_ENABLED
    ipn_push_url: str = DEFAULT_IPN_PUSH_URL
    ipn_push_timeout_s: int = DEFAULT_IPN_PUSH_TIMEOUT_S
    files_dir: str = DEFAULT_FILES_DIR
    files_auto_accept: bool = DEFAULT_FILES_AUTO_ACCEPT
    files_notify_offers: bool = DEFAULT_FILES_NOTIFY_OFFERS
    max_inbound_file_mb: int = DEFAULT_MAX_FILE_MB
    max_outbound_file_mb: int = DEFAULT_MAX_FILE_MB
    file_packet_size: int = DEFAULT_FILE_PACKET_SIZE
    file_accept_timeout_s: int = DEFAULT_FILE_ACCEPT_TIMEOUT_S
    file_transfer_timeout_s: int = DEFAULT_FILE_TRANSFER_TIMEOUT_S
    file_stall_timeout_s: int = DEFAULT_FILE_STALL_TIMEOUT_S
    max_active_transfers: int = DEFAULT_MAX_ACTIVE_TRANSFERS
    spixi_events_max: int = DEFAULT_SPIXI_EVENTS_MAX
    agent_tag: bool = DEFAULT_AGENT_TAG
    home_channel: str = ""

    @classmethod
    def from_config(cls, config: Any) -> "QuixiSettings":
        """Resolve settings from a ``PlatformConfig`` (``config.extra`` + ``QUIXI_*`` env)."""
        from gateway.platforms._shared import extra_or_secret

        extra = getattr(config, "extra", None) or {}

        def read(key: str, env: str, default: Any) -> Any:
            try:
                return extra_or_secret(extra, key, env, default)
            except Exception:
                return default

        api_url = (
            str(read("api_url", "QUIXI_API_URL", DEFAULT_API_URL) or "").strip().rstrip("/")
            or DEFAULT_API_URL
        )
        api_user = str(read("api_user", "QUIXI_API_USER", "") or "").strip()
        api_password = str(read("api_password", "QUIXI_API_PASSWORD", "") or "")
        mqtt_host = (
            str(read("mqtt_host", "QUIXI_MQTT_HOST", DEFAULT_MQTT_HOST) or "").strip()
            or DEFAULT_MQTT_HOST
        )
        mqtt_port = as_int(
            read("mqtt_port", "QUIXI_MQTT_PORT", DEFAULT_MQTT_PORT), DEFAULT_MQTT_PORT
        )
        allowed_raw = read("allowed_users", "QUIXI_ALLOWED_USERS", "")
        if isinstance(allowed_raw, (list, tuple, set)):
            # config.yaml list form: join the elements instead of stringifying
            # the container (str(["a"]) -> "['a']" would never match a sender).
            allowed_parts = [str(item) for item in allowed_raw]
        else:
            allowed_parts = str(allowed_raw or "").split(",")
        allowed_users = frozenset(
            filter(None, (normalize_address(part) for part in allowed_parts))
        )
        allow_all = as_bool(read("allow_all", "QUIXI_ALLOW_ALL_USERS", False), False)
        voice_enabled = as_bool(read("voice_enabled", "QUIXI_VOICE_ENABLED", True), True)
        vad_threshold = as_bounded_int(
            read("vad_threshold", "QUIXI_VOICE_VAD_THRESHOLD", DEFAULT_VAD_THRESHOLD),
            DEFAULT_VAD_THRESHOLD, VAD_THRESHOLD_MIN, VAD_THRESHOLD_MAX, "vad_threshold",
        )
        vad_silence_ms = as_bounded_int(
            read("vad_silence_ms", "QUIXI_VOICE_VAD_SILENCE_MS", DEFAULT_VAD_SILENCE_MS),
            DEFAULT_VAD_SILENCE_MS, VAD_SILENCE_MS_MIN, VAD_SILENCE_MS_MAX, "vad_silence_ms",
        )
        min_speech_ms = as_bounded_int(
            read("min_speech_ms", "QUIXI_VOICE_MIN_SPEECH_MS", DEFAULT_MIN_SPEECH_MS),
            DEFAULT_MIN_SPEECH_MS, MIN_SPEECH_MS_MIN, MIN_SPEECH_MS_MAX, "min_speech_ms",
        )
        max_utterance_s = as_bounded_int(
            read("max_utterance_s", "QUIXI_VOICE_MAX_UTTERANCE_S", DEFAULT_MAX_UTTERANCE_S),
            DEFAULT_MAX_UTTERANCE_S, MAX_UTTERANCE_S_MIN, MAX_UTTERANCE_S_MAX, "max_utterance_s",
        )
        vad_threshold_playback = as_bounded_int(
            read("vad_threshold_playback", "QUIXI_VOICE_VAD_THRESHOLD_PLAYBACK",
                 DEFAULT_VAD_THRESHOLD_PLAYBACK),
            DEFAULT_VAD_THRESHOLD_PLAYBACK, VAD_THRESHOLD_PLAYBACK_MIN,
            VAD_THRESHOLD_PLAYBACK_MAX, "vad_threshold_playback",
        )
        barge_in_guard_s = as_bounded_float(
            read("barge_in_guard_s", "QUIXI_VOICE_BARGE_IN_GUARD_S", DEFAULT_BARGE_IN_GUARD_S),
            DEFAULT_BARGE_IN_GUARD_S, BARGE_IN_GUARD_S_MIN, BARGE_IN_GUARD_S_MAX,
            "barge_in_guard_s",
        )
        streaming_tts_enabled = as_bool(
            read("streaming_tts_enabled", "QUIXI_VOICE_STREAMING_TTS",
                 DEFAULT_STREAMING_TTS_ENABLED),
            DEFAULT_STREAMING_TTS_ENABLED,
        )
        call_greeting = as_bool(
            read("call_greeting", "QUIXI_CALL_GREETING", DEFAULT_CALL_GREETING),
            DEFAULT_CALL_GREETING,
        )
        call_dial_timeout_s = as_bounded_int(
            read("call_dial_timeout_s", "QUIXI_CALL_DIAL_TIMEOUT_S",
                 DEFAULT_CALL_DIAL_TIMEOUT_S),
            DEFAULT_CALL_DIAL_TIMEOUT_S, CALL_DIAL_TIMEOUT_MIN, CALL_DIAL_TIMEOUT_MAX,
            "call_dial_timeout_s",
        )
        ipn_push_enabled = as_bool(
            read("ipn_push_enabled", "QUIXI_IPN_PUSH_ENABLED", DEFAULT_IPN_PUSH_ENABLED),
            DEFAULT_IPN_PUSH_ENABLED,
        )
        ipn_push_url = (
            str(read("ipn_push_url", "QUIXI_IPN_PUSH_URL", DEFAULT_IPN_PUSH_URL) or "").strip()
            or DEFAULT_IPN_PUSH_URL
        )
        ipn_push_timeout_s = as_bounded_int(
            read("ipn_push_timeout_s", "QUIXI_IPN_PUSH_TIMEOUT_S",
                 DEFAULT_IPN_PUSH_TIMEOUT_S),
            DEFAULT_IPN_PUSH_TIMEOUT_S, IPN_PUSH_TIMEOUT_MIN, IPN_PUSH_TIMEOUT_MAX,
            "ipn_push_timeout_s",
        )
        files_dir = str(read("files_dir", "QUIXI_FILES_DIR", DEFAULT_FILES_DIR) or "").strip() \
            or DEFAULT_FILES_DIR
        files_auto_accept = as_bool(
            read("files_auto_accept", "QUIXI_FILES_AUTO_ACCEPT", DEFAULT_FILES_AUTO_ACCEPT),
            DEFAULT_FILES_AUTO_ACCEPT,
        )
        files_notify_offers = as_bool(
            read("files_notify_offers", "QUIXI_FILES_NOTIFY_OFFERS", DEFAULT_FILES_NOTIFY_OFFERS),
            DEFAULT_FILES_NOTIFY_OFFERS,
        )
        max_inbound_file_mb = as_bounded_int(
            read("max_inbound_file_mb", "QUIXI_MAX_INBOUND_FILE_MB", DEFAULT_MAX_FILE_MB),
            DEFAULT_MAX_FILE_MB, FILE_MB_MIN, FILE_MB_MAX, "max_inbound_file_mb",
        )
        max_outbound_file_mb = as_bounded_int(
            read("max_outbound_file_mb", "QUIXI_MAX_OUTBOUND_FILE_MB", DEFAULT_MAX_FILE_MB),
            DEFAULT_MAX_FILE_MB, FILE_MB_MIN, FILE_MB_MAX, "max_outbound_file_mb",
        )
        file_packet_size = as_bounded_int(
            read("file_packet_size", "QUIXI_FILE_PACKET_SIZE", DEFAULT_FILE_PACKET_SIZE),
            DEFAULT_FILE_PACKET_SIZE, FILE_PACKET_SIZE_MIN, FILE_PACKET_SIZE_MAX,
            "file_packet_size",
        )
        file_accept_timeout_s = as_bounded_int(
            read("file_accept_timeout_s", "QUIXI_FILE_ACCEPT_TIMEOUT_S",
                 DEFAULT_FILE_ACCEPT_TIMEOUT_S),
            DEFAULT_FILE_ACCEPT_TIMEOUT_S, FILE_ACCEPT_TIMEOUT_MIN, FILE_ACCEPT_TIMEOUT_MAX,
            "file_accept_timeout_s",
        )
        file_transfer_timeout_s = as_bounded_int(
            read("file_transfer_timeout_s", "QUIXI_FILE_TRANSFER_TIMEOUT_S",
                 DEFAULT_FILE_TRANSFER_TIMEOUT_S),
            DEFAULT_FILE_TRANSFER_TIMEOUT_S, FILE_TRANSFER_TIMEOUT_MIN,
            FILE_TRANSFER_TIMEOUT_MAX, "file_transfer_timeout_s",
        )
        file_stall_timeout_s = as_bounded_int(
            read("file_stall_timeout_s", "QUIXI_FILE_STALL_TIMEOUT_S",
                 DEFAULT_FILE_STALL_TIMEOUT_S),
            DEFAULT_FILE_STALL_TIMEOUT_S, FILE_STALL_TIMEOUT_MIN, FILE_STALL_TIMEOUT_MAX,
            "file_stall_timeout_s",
        )
        max_active_transfers = as_bounded_int(
            read("max_active_transfers", "QUIXI_MAX_ACTIVE_TRANSFERS",
                 DEFAULT_MAX_ACTIVE_TRANSFERS),
            DEFAULT_MAX_ACTIVE_TRANSFERS, MAX_ACTIVE_TRANSFERS_MIN, MAX_ACTIVE_TRANSFERS_MAX,
            "max_active_transfers",
        )
        spixi_events_max = as_bounded_int(
            read("spixi_events_max", "QUIXI_SPIXI_EVENTS_MAX", DEFAULT_SPIXI_EVENTS_MAX),
            DEFAULT_SPIXI_EVENTS_MAX, SPIXI_EVENTS_MAX_MIN, SPIXI_EVENTS_MAX_MAX,
            "spixi_events_max",
        )
        agent_tag = as_bool(
            read("agent_tag", "QUIXI_AGENT_TAG", DEFAULT_AGENT_TAG), DEFAULT_AGENT_TAG,
        )
        home_channel = str(read("home_channel", "QUIXI_HOME_CHANNEL", "") or "").strip()
        return cls(
            api_url=api_url,
            api_user=api_user,
            api_password=api_password,
            mqtt_host=mqtt_host,
            mqtt_port=mqtt_port,
            allowed_users=allowed_users,
            allow_all=allow_all,
            voice_enabled=voice_enabled,
            vad_threshold=vad_threshold,
            vad_silence_ms=vad_silence_ms,
            min_speech_ms=min_speech_ms,
            max_utterance_s=max_utterance_s,
            vad_threshold_playback=vad_threshold_playback,
            barge_in_guard_s=barge_in_guard_s,
            streaming_tts_enabled=streaming_tts_enabled,
            call_greeting=call_greeting,
            call_dial_timeout_s=call_dial_timeout_s,
            ipn_push_enabled=ipn_push_enabled,
            ipn_push_url=ipn_push_url,
            ipn_push_timeout_s=ipn_push_timeout_s,
            files_dir=files_dir,
            files_auto_accept=files_auto_accept,
            files_notify_offers=files_notify_offers,
            max_inbound_file_mb=max_inbound_file_mb,
            max_outbound_file_mb=max_outbound_file_mb,
            file_packet_size=file_packet_size,
            file_accept_timeout_s=file_accept_timeout_s,
            file_transfer_timeout_s=file_transfer_timeout_s,
            file_stall_timeout_s=file_stall_timeout_s,
            max_active_transfers=max_active_transfers,
            spixi_events_max=spixi_events_max,
            agent_tag=agent_tag,
            home_channel=home_channel,
        )

    def is_sender_allowed(self, sender: str) -> bool:
        """VoIP auto-answer policy input: explicit allowlist or the allow-all switch."""
        return self.allow_all or sender in self.allowed_users