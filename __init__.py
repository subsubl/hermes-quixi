"""QuIXI platform plugin for Hermes Agent.

Registers the ``quixi`` platform adapter (Spixi/Ixian chat + VoIP voice calls +
bidirectional file transfer + parity reaction/receipt/stream/funds surface through a
local QuIXI node) and the eighteen ``quixi``-toolset tools. Import-light: module import
touches nothing beyond the stdlib; heavy deps (httpx, paho-mqtt) are only probed via
``importlib.util.find_spec`` and imported lazily by the adapter.
"""

from __future__ import annotations

import importlib.util
import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)

__all__ = [
    "register",
    "check_requirements",
    "validate_config",
    "is_connected",
]

def check_requirements() -> bool:
    """PASSIVE probe: are the adapter's runtime deps importable right now? Never installs."""
    try:
        return (
            importlib.util.find_spec("httpx") is not None
            and importlib.util.find_spec("paho.mqtt.client") is not None
        )
    except (ImportError, ValueError):
        return False


def validate_config(config: Any) -> bool:
    """QuIXI always has safe loopback defaults — any config resolves to something valid."""
    return True


def is_connected(config: Any) -> bool:
    """Connected when the profile's own config carries any QuIXI key, or the enabling
    env vars are set (scoped read via ``env_is_connected``, never a bare ``os.getenv``)."""
    extra = getattr(config, "extra", None) or {}
    if any(
        str(extra.get(key) or "").strip()
        for key in ("api_url", "api_user", "api_password", "allowed_users", "mqtt_host")
    ):
        return True
    from gateway.platforms._shared import env_is_connected

    return env_is_connected("QUIXI_API_URL", "QUIXI_API_USER", "QUIXI_ALLOWED_USERS")(config)


def _env_enablement() -> Optional[dict]:
    """``env_enablement_fn``: seed ``config.extra`` when QuIXI is enabled via env only.

    Returns ``None`` when none of the four enabling vars is set (platform stays off);
    otherwise exports the non-blank credentials plus the MQTT/home-channel seeds.
    Secrets never reach the log.
    """
    from gateway.platforms._shared import get_scoped_secret, seed_extra_from_env

    def _scoped(name: str) -> str:
        return str(get_scoped_secret(name, "") or "").strip()

    api_url = _scoped("QUIXI_API_URL")
    api_user = _scoped("QUIXI_API_USER")
    api_password = _scoped("QUIXI_API_PASSWORD")
    allowed_users = _scoped("QUIXI_ALLOWED_USERS")
    if not (api_url or api_user or api_password or allowed_users):
        return None
    extra: dict = {}
    if api_url:
        extra["api_url"] = api_url.rstrip("/")
    if api_user:
        extra["api_user"] = api_user
    if api_password:
        extra["api_password"] = api_password
    if allowed_users:
        extra["allowed_users"] = allowed_users
    extra.update(
        seed_extra_from_env(
            (
                ("QUIXI_MQTT_HOST", "mqtt_host", None),
                ("QUIXI_MQTT_PORT", "mqtt_port", int),
            ),
            home_env="QUIXI_HOME_CHANNEL",
        )
    )
    # Also carry the remaining known keys when set (bool/int guarded downstream).
    for env, key, conv in (
        ("QUIXI_ALLOW_ALL_USERS", "allow_all", None),
        ("QUIXI_VOICE_ENABLED", "voice_enabled", None),
        ("QUIXI_VOICE_VAD_THRESHOLD", "vad_threshold", int),
        ("QUIXI_VOICE_VAD_SILENCE_MS", "vad_silence_ms", int),
    ):
        value = _scoped(env)
        if value:
            try:
                extra[key] = conv(value) if conv else value
            except (TypeError, ValueError):
                logger.debug("QuIXI: ignoring unparseable %s", env)
    return extra


def register(ctx) -> None:
    """Plugin entry point: tools first (always register, even when the platform is off),
    then the inbound platform adapter."""
    try:
        from .tools import register_tools

        register_tools(ctx)
    except Exception:
        logger.warning("QuIXI: failed to register tools", exc_info=True)

    from .adapter import QuixiAdapter

    ctx.register_platform(
        name="quixi",
        label="QuIXI",
        adapter_factory=QuixiAdapter,
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=[],
        install_hint="Needs a local QuIXI node + MQTT broker; pip install httpx paho-mqtt opuslib (system libopus)",
        emoji="\U0001f4de",  # 📞
        dashboard_description="Spixi/Ixian chat and voice calls through your QuIXI node.",
        platform_hint=("You are chatting over Ixian/Spixi through a local QuIXI node. Keep replies "
                       "concise; Spixi can also place live voice calls and your reply is spoken back "
                       "when voice.auto_tts is on. During a Spixi call, replies stream clause-by-clause "
                       "and the caller can interrupt you by speaking (barge-in). There is no automatic "
                       "stop-phrase hook: when the caller says goodbye, 'hang up' or 'stop', end the "
                       "call with the quixi_end_call tool."),
        cron_deliver_env_var="QUIXI_HOME_CHANNEL",
        allowed_users_env="QUIXI_ALLOWED_USERS",
        allow_all_env="QUIXI_ALLOW_ALL_USERS",
        allowlist_suppresses_pairing=True,
        max_message_length=4000,
        env_enablement_fn=_env_enablement,
    )