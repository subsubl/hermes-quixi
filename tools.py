"""QuIXI client tools (``quixi`` toolset): node status, contacts, Spixi chat messages and
contact management against a local QuIXI node's REST API.

Stdlib-only on purpose: these tools register during plugin discovery in CLI/TUI processes
where the platform adapter's httpx/paho-mqtt stack may not be installed yet. Every
endpoint is a GET with URL-encoded query params and a ``{"result": ..., "error": ...}``
JSON envelope; HTTP Basic auth is applied when ``QUIXI_API_PASSWORD`` is set.
"""

from __future__ import annotations

import base64
import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

logger = logging.getLogger(__name__)

DEFAULT_API_URL = "http://127.0.0.1:8001"
_TIMEOUT = 15


def _read_credentials() -> tuple[str, str, str]:
    """``(api_url, api_user, api_password)`` from the profile secret scope.

    ``agent.secret_scope.get_secret`` can raise ``UnscopedSecretError`` outside a
    gateway scope (or the module may be absent in a bare discovery process), so
    every read falls back to the documented defaults.
    """
    api_url = DEFAULT_API_URL
    api_user = ""
    api_password = ""
    try:
        from agent.secret_scope import get_secret

        api_url = (
            str(get_secret("QUIXI_API_URL", DEFAULT_API_URL) or DEFAULT_API_URL).strip().rstrip("/")
            or DEFAULT_API_URL
        )
        api_user = str(get_secret("QUIXI_API_USER", "") or "")
        api_password = str(get_secret("QUIXI_API_PASSWORD", "") or "")
    except Exception as exc:  # UnscopedSecretError, missing module, odd scope state
        # L6 hardening: make the silent fallback-to-defaults visible in the log
        # (never log credential VALUES — only the failure and the defaults used).
        logger.warning(
            "quixi tools: secret-scope credential read failed (%s: %s) — using defaults "
            "(api_url=%s, no Basic auth); run inside a scoped gateway environment or set "
            "QUIXI_API_USER/QUIXI_API_PASSWORD there for real credentials",
            type(exc).__name__, exc, DEFAULT_API_URL)
        api_url = DEFAULT_API_URL
        api_user = ""
        api_password = ""
    return api_url, api_user, api_password


def _as_int(value: Any, default: int) -> int:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError, OverflowError):
        return default


def _api_get(path: str, params: Optional[dict] = None) -> Any:
    """GET ``path`` with urlencoded ``params``; return the envelope ``result`` or raise."""
    api_url, api_user, api_password = _read_credentials()
    query = urllib.parse.urlencode(params or {})
    url = f"{api_url}{path}" + (f"?{query}" if query else "")
    request = urllib.request.Request(url, method="GET")
    if api_password:
        token = base64.b64encode(f"{api_user}:{api_password}".encode("utf-8")).decode("ascii")
        request.add_header("Authorization", f"Basic {token}")
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
            body = response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", "replace")[:300].strip()
        except Exception:
            pass
        message = f"QuIXI REST API returned HTTP {exc.code} for {path}"
        raise RuntimeError(f"{message}: {detail}" if detail else message) from exc
    try:
        envelope = json.loads(body)
    except ValueError as exc:
        raise RuntimeError(f"QuIXI REST returned a non-JSON body for {path}") from exc
    if isinstance(envelope, dict) and envelope.get("error"):
        error = envelope["error"]
        if isinstance(error, dict):
            raise RuntimeError(str(error.get("message") or error))
        raise RuntimeError(str(error))
    return envelope.get("result") if isinstance(envelope, dict) else envelope


def _ok(payload: dict) -> str:
    return json.dumps({"success": True, **payload})


def _err(message: str) -> str:
    return json.dumps({"success": False, "error": str(message)})


# -- handlers (sync, JSON-string returns; the tool registry calls them directly) ----------


def _tool_status(args: dict, **kwargs) -> str:
    try:
        status = _api_get("/status")
    except Exception as exc:
        return _err(str(exc))
    wallet: Any = None
    wallet_error: Optional[str] = None
    try:
        wallet = _api_get("/mywallet")
    except Exception as exc:
        wallet_error = str(exc)
    payload = {"status": status, "wallet": wallet}
    if wallet_error:
        payload["wallet_error"] = wallet_error
    return _ok(payload)


def _tool_contacts(args: dict, **kwargs) -> str:
    try:
        contacts = _api_get("/contacts")
    except Exception as exc:
        return _err(str(exc))
    return _ok({"contacts": contacts})


def _tool_send_message(args: dict, **kwargs) -> str:
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    message = str(args.get("message") or "")
    channel = _as_int(args.get("channel"), 0)
    try:
        result = _api_get(
            "/sendChatMessage", {"address": address, "message": message, "channel": channel}
        )
    except Exception as exc:
        return _err(str(exc))
    return _ok({"result": result})


def _tool_get_messages(args: dict, **kwargs) -> str:
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    count = _as_int(args.get("count"), 10)
    channel = _as_int(args.get("channel"), 0)
    try:
        messages = _api_get(
            "/getLastMessages", {"address": address, "count": count, "channel": channel}
        )
    except Exception as exc:
        return _err(str(exc))
    return _ok({"messages": messages})


def _contact_tool(path: str):
    """Build an add/accept/remove-contact handler for ``path``."""

    def handler(args: dict, **kwargs) -> str:
        address = str(args.get("address") or "").strip()
        if not address:
            return _err("address is required")
        try:
            result = _api_get(path, {"address": address})
        except Exception as exc:
            return _err(str(exc))
        return _ok({"result": result})

    return handler


_TOOL_SPECS: list[tuple[str, str, dict, Any]] = [
    (
        "quixi_status",
        "Check the local QuIXI node: node status plus this node's own wallet info. "
        "Use this first to verify the node is reachable and synced.",
        {"type": "object", "properties": {}, "required": []},
        _tool_status,
    ),
    (
        "quixi_contacts",
        "List Spixi/Ixian contacts on the local QuIXI node (base58 address, nickname, "
        "approval and online state per contact).",
        {"type": "object", "properties": {}, "required": []},
        _tool_contacts,
    ),
    (
        "quixi_send_message",
        "Send a Spixi chat message to a contact's base58 address via the local QuIXI node.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Recipient base58 Ixian/Spixi address",
                },
                "message": {
                    "type": "string",
                    "description": "Message text to send",
                },
                "channel": {
                    "type": "integer",
                    "description": "Spixi channel (usually 0)",
                    "default": 0,
                },
            },
            "required": ["address", "message"],
        },
        _tool_send_message,
    ),
    (
        "quixi_get_messages",
        "Fetch the most recent Spixi chat messages with a contact from the local QuIXI node.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Contact base58 Ixian/Spixi address",
                },
                "count": {
                    "type": "integer",
                    "description": "Maximum number of messages to return (default 10)",
                    "default": 10,
                },
                "channel": {
                    "type": "integer",
                    "description": "Spixi channel (usually 0)",
                    "default": 0,
                },
            },
            "required": ["address"],
        },
        _tool_get_messages,
    ),
    (
        "quixi_add_contact",
        "Send a contact request to a base58 address on the local QuIXI node (the peer must "
        "accept it before chat works).",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Base58 Ixian/Spixi address to add",
                }
            },
            "required": ["address"],
        },
        _contact_tool("/addContact"),
    ),
    (
        "quixi_accept_contact",
        "Accept an incoming contact request from a base58 address on the local QuIXI node.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Base58 Ixian/Spixi address to accept",
                }
            },
            "required": ["address"],
        },
        _contact_tool("/acceptContact"),
    ),
    (
        "quixi_remove_contact",
        "Remove a contact by base58 address from the local QuIXI node.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Base58 Ixian/Spixi address to remove",
                }
            },
            "required": ["address"],
        },
        _contact_tool("/removeContact"),
    ),
]


def register_tools(ctx) -> None:
    """Register the seven ``quixi``-toolset tools through the plugin context."""
    for name, description, schema, handler in _TOOL_SPECS:
        ctx.register_tool(
            name=name,
            toolset="quixi",
            schema={"name": name, "description": description, "parameters": schema},
            handler=handler,
            description=description,
        )