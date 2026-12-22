"""Configuration resolution for the QuIXI platform.

Defaults (spec): ``QUIXI_API_URL=http://127.0.0.1:8001``, ``QUIXI_API_USER=""``,
``QUIXI_API_PASSWORD=""``, ``QUIXI_MQTT_HOST=127.0.0.1``, ``QUIXI_MQTT_PORT=1883``,
``QUIXI_ALLOWED_USERS=""`` (comma-separated base58 addresses), ``QUIXI_ALLOW_ALL_USERS=false``,
``QUIXI_VOICE_ENABLED=true``, ``QUIXI_VOICE_VAD_THRESHOLD=600`` (int16 RMS),
``QUIXI_VOICE_VAD_SILENCE_MS=800``, ``QUIXI_VOICE_MIN_SPEECH_MS=300``,
``QUIXI_VOICE_MAX_UTTERANCE_S=30``, ``QUIXI_HOME_CHANNEL=""``.

Resolution uses the public ``extra_or_secret`` helper: profile ``config.extra`` keys and the
``QUIXI_*`` env vars feed one value per key, with guarded bool/int parsing.
"""

from __future__ import annotations

import logging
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
            home_channel=home_channel,
        )

    def is_sender_allowed(self, sender: str) -> bool:
        """VoIP auto-answer policy input: explicit allowlist or the allow-all switch."""
        return self.allow_all or sender in self.allowed_users