"""QuIXI client tools (``quixi`` toolset): node status, contacts, Spixi chat messages and
contact management against a local QuIXI node's REST API.

Stdlib-only on purpose: these tools register during plugin discovery in CLI/TUI processes
where the platform adapter's httpx/paho-mqtt stack may not be installed yet. Every
endpoint is a GET with URL-encoded query params and a ``{"result": ..., "error": ...}``
JSON envelope; HTTP Basic auth is applied when ``QUIXI_API_PASSWORD`` is set.
"""

from __future__ import annotations

import asyncio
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

# -- DD-2 service bridge (PLAN-V0.2 §E.1a) ------------------------------------------------
# Tools stay stdlib-only and NEVER import the adapter. The connected QuixiAdapter
# registers its loop + async handler callables here at connect() and clears them at
# disconnect(); sync tool handlers marshal onto the gateway loop with
# run_coroutine_threadsafe. Pure CLI/discovery use (no adapter) => clean error result.
_SERVICE: dict[str, Any] = {"loop": None, "handlers": {}}
END_CALL_TIMEOUT_S = 10.0
CALL_TOOL_WAIT_S = 65.0  # quixi_call blocks until answered or the dial timeout (default 30 s)
FILE_TOOL_WAIT_S = 600.0  # ceiling for quixi_send_file(wait=true) blocking waits


def register_quixi_service(loop: Any, end_call_handler: Any = None, **handlers: Any) -> None:
    """Called by ``QuixiAdapter.connect()``: expose adapter-side call/file control to
    tools. A single positional handler registers as ``end_call`` (back-compat)."""
    merged: dict[str, Any] = dict(handlers)
    if end_call_handler is not None:
        merged["end_call"] = end_call_handler
    _SERVICE["loop"] = loop
    _SERVICE["handlers"] = merged


def clear_quixi_service() -> None:
    """Called by ``QuixiAdapter.disconnect()``: tools then report 'not connected'."""
    _SERVICE["loop"] = None
    _SERVICE["handlers"] = {}


def _call_service(tool: str, name: str, kwargs: dict, timeout: float) -> str:
    """Marshall ONE adapter service call onto the gateway loop and JSON-stringify the
    result. Never raises: every failure mode becomes a clean ``{"success": false}``."""
    loop = _SERVICE.get("loop")
    handler = (_SERVICE.get("handlers") or {}).get(name)
    if loop is None or handler is None:
        return _err(f"{tool} requires the quixi platform to be connected "
                    "(no active adapter registered a call-service in this process)")
    future = asyncio.run_coroutine_threadsafe(handler(**kwargs), loop)
    try:
        result = future.result(timeout=timeout)
    except TimeoutError:
        # Cancelling the loop-side task hits the manager's CancelledError paths
        # (state CANCELLED, temps removed) instead of leaking a ghost transfer.
        future.cancel()
        return _err(f"{tool} exceeded its {timeout:g}s wait window — the operation was "
                    f"cancelled and cleaned up")
    except Exception as exc:
        return _err(f"{tool} failed: {exc}")
    if isinstance(result, dict) and result.get("success"):
        return _ok({k: v for k, v in result.items() if k != "success"})
    error = result.get("error") if isinstance(result, dict) else result
    return _err(str(error if error is not None else result))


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


def _tool_end_call(args: dict, **kwargs) -> str:
    """Stop-phrase Option A (PLAN §C / §E.1): hang up an active Spixi VoIP call.

    Type 31 appEndSession needs the session GUID, which lives only in the connected
    adapter — so this goes through the DD-2 service bridge, never raw REST alone.
    Without an address the adapter ends the ONLY active call; with several it returns
    a listing error naming them. No adapter connected => clean error (tools work
    anywhere; they just cannot see call state from a bare CLI process)."""
    address = str(args.get("address") or "").strip() or None
    return _call_service("quixi_end_call", "end_call", {"address": address},
                         END_CALL_TIMEOUT_S)


def _tool_call(args: dict, **kwargs) -> str:
    """Place an outgoing Spixi VoIP call and wait until the contact answers.

    Goes through the adapter's DD-2 service bridge because dialling needs the live
    adapter (session GUID, event wait, keepalive/idle timers). On success the call is
    active and the agent's next reply is spoken over it by the auto-TTS path.
    ``address`` may be omitted when a single allowed user / home channel is configured.
    """
    address = str(args.get("address") or "").strip() or None
    message = str(args.get("message") or "").strip() or None
    return _call_service("quixi_call", "call",
                         {"address": address, "message": message}, CALL_TOOL_WAIT_S)


def _tool_send_file(args: dict, **kwargs) -> str:
    """Send a local file to a contact via the adapter's outbound state machine (§D.2).

    ``wait=false`` (default) starts the transfer in the background and returns the
    uid immediately; ``wait=true`` blocks THIS tool worker (never the event loop)
    until completion and returns the full result {success, uid, bytes, packets,
    duration_s}. Completion also surfaces as a chat/log event either way."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    path = str(args.get("path") or "").strip()
    if not path:
        return _err("path is required")
    channel = _as_int(args.get("channel"), 0)
    wait = bool(args.get("wait", False))
    return _call_service("quixi_send_file", "send_file",
                         {"address": address, "path": path, "channel": channel,
                          "wait": wait},
                         FILE_TOOL_WAIT_S if wait else END_CALL_TIMEOUT_S)


def _tool_accept_file(args: dict, **kwargs) -> str:
    """Accept a pending inbound file offer (``quixi_accept_file``): sends acceptFile
    and the peer starts pushing packets; the adapter's inbound state machine takes
    over (non-blocking, §E.1). Use the uid from the offer notification."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    uid = str(args.get("uid") or "").strip()
    if not uid:
        return _err("uid is required (from the incoming-file-offer notification)")
    return _call_service("quixi_accept_file", "accept_file",
                         {"address": address, "uid": uid}, END_CALL_TIMEOUT_S)


def _tool_reject_file(args: dict, **kwargs) -> str:
    """Locally decline a pending inbound Spixi file offer (§E.1). There is no wire-level
    reject in the Spixi protocol — this records the decline and stops further handling."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    uid = str(args.get("uid") or "").strip()
    if not uid:
        return _err("uid is required (from the incoming-file-offer notification)")
    return _call_service("quixi_reject_file", "reject_file",
                         {"address": address, "uid": uid}, END_CALL_TIMEOUT_S)


def _tool_react(args: dict, **kwargs) -> str:
    """React to an incoming chat message (Spixi ``msgReaction``, type 34) via hand-built
    ReactionMessage bytes through the adapter bridge. ``message_id`` accepts hex or
    base64 of the raw id bytes (as seen in getLastMessages/chat payloads)."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    message_id = args.get("message_id")
    if message_id in (None, ""):
        return _err("message_id is required (hex or base64 of the raw message-id bytes)")
    reaction = str(args.get("reaction") or "").strip()
    if not reaction:
        return _err("reaction is required (e.g. 👍 or 'liked')")
    return _call_service("quixi_react", "react_message",
                         {"address": address, "message_id": message_id,
                          "reaction": reaction}, END_CALL_TIMEOUT_S)


def _tool_delete_message(args: dict, **kwargs) -> str:
    """Request deletion of one of your own sent messages (Spixi ``msgDelete``, type 33;
    best-effort wire shape per matrix §2.1). ``message_id``: hex or base64 raw bytes."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    message_id = args.get("message_id")
    if message_id in (None, ""):
        return _err("message_id is required (hex or base64 of the raw message-id bytes)")
    return _call_service("quixi_delete_message", "delete_message",
                         {"address": address, "message_id": message_id},
                         END_CALL_TIMEOUT_S)


def _tool_send_typing(args: dict, **kwargs) -> str:
    """Send a one-shot typing indicator ping (Spixi ``msgTyping``, type 35) to a peer —
    their client shows 'typing…' for ~5 s. The gateway calls this automatically during
    agent turns; use directly only for manual prompts."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    return _call_service("quixi_send_typing", "send_typing",
                         {"address": address}, END_CALL_TIMEOUT_S)


def _tool_mark_read(args: dict, **kwargs) -> str:
    """Mark an incoming message as read (Spixi ``msgRead``, type 8 — raw message-id
    bytes on the wire). ``message_id``: hex or base64 of the raw id bytes."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    message_id = args.get("message_id")
    if message_id in (None, ""):
        return _err("message_id is required (hex or base64 of the raw message-id bytes)")
    return _call_service("quixi_mark_read", "mark_read",
                         {"address": address, "message_id": message_id},
                         END_CALL_TIMEOUT_S)


def _tool_send_chat_stream(args: dict, **kwargs) -> str:
    """Send a chat message over the Spixi stream channel (chatStream, type 53) through
    QuIXI's /sendChatStreamMessage endpoint. QuIXI builds the binary and auto-sequences
    when ``sequence`` is omitted; pass ``is_stream=true`` to signal an unfinished
    stream. Use plain quixi_send_message for ordinary DMs."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    message = str(args.get("message") or "")
    if not message:
        return _err("message is required")
    payload = {"address": address, "message": message}
    for key in ("channel", "message_id", "sequence"):
        if args.get(key) not in (None, ""):
            payload[key] = args.get(key)
    if "is_stream" in args:
        payload["is_stream"] = bool(args.get("is_stream"))
    return _call_service("quixi_send_chat_stream", "send_chat_stream",
                         payload, END_CALL_TIMEOUT_S)


def _tool_avatar(args: dict, **kwargs) -> str:
    """Show the locally-cached avatar for a peer (peers publish avatars over MQTT;
    there is no REST fetch endpoint). Returns cache info {path, ext, size, ts} or a
    clean error when nothing is cached for that address yet."""
    address = str(args.get("address") or "").strip()
    if not address:
        return _err("address is required")
    return _call_service("quixi_avatar", "get_avatar",
                         {"address": address}, END_CALL_TIMEOUT_S)


def _tool_message_events(args: dict, **kwargs) -> str:
    """Read-only view of the bounded Spixi-parity event cache: receipt statuses
    (read/received), reactions, deletes, typing pings, presence updates, avatar caches,
    funds notifications and finalized streamed chats. NEVER triggers an agent turn —
    purely informational. Filter by sender address optionally; ``limit`` caps output
    (default 20, max 200; whole log bounded by QUIXI_SPIXI_EVENTS_MAX)."""
    payload = {}
    address = str(args.get("address") or "").strip()
    if address:
        payload["address"] = address
    if args.get("limit") not in (None, ""):
        payload["limit"] = args.get("limit")
    return _call_service("quixi_message_events", "list_message_events",
                         payload, END_CALL_TIMEOUT_S)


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
    (
        "quixi_call",
        "Place an OUTGOING Spixi VoIP voice call to an allowed contact and wait until "
        "they answer (up to the configured dial timeout). For callbacks/reports ALWAYS "
        "put the exact words to say in `message`: it is synthesized WHILE the phone "
        "rings and plays the moment they answer (~0.1–2 s), so the call starts talking "
        "immediately; after the tool returns, reply with only a brief confirmation "
        "(your final reply is not spoken again while the message plays). Use this to "
        "call the user back after finishing work, or when they ask you to call them. "
        "Omit address only when a single allowed user/home channel is set.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Base58 Spixi address to call (optional if a single "
                                   "allowed user / home channel is configured)",
                },
                "message": {
                    "type": "string",
                    "description": "What to say when the contact answers — put your full "
                                   "report/update here. Synthesized while ringing so it "
                                   "plays immediately on pickup (max 6000 chars).",
                },
            },
            "required": [],
        },
        _tool_call,
    ),
    (
        "quixi_end_call",
        "End (hang up) an active Spixi VoIP voice call — sends appEndSession to the "
        "local QuIXI node. Call this when the caller says goodbye, 'hang up' or 'stop' "
        "during a voice call. Omit address to end the only active call; when several "
        "calls are active the error lists them and you must pass one.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Base58 address of the peer whose call to end "
                                   "(optional when exactly one call is active)",
                }
            },
            "required": [],
        },
        _tool_end_call,
    ),
    (
        "quixi_send_file",
        "Send a local file to a Spixi contact through their QuIXI node (bidirectional "
        "file transfer). Default wait=false starts the transfer in the background and "
        "returns its uid immediately; wait=true blocks until completion and returns "
        "{success, uid, bytes, packets, duration_s}. The peer must accept the offer "
        "in their Spixi client first.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Recipient base58 Ixian/Spixi address",
                },
                "path": {
                    "type": "string",
                    "description": "Absolute path of the local file to send",
                },
                "channel": {
                    "type": "integer",
                    "description": "Spixi channel (usually 0)",
                    "default": 0,
                },
                "wait": {
                    "type": "boolean",
                    "description": "true = block until the transfer completes and "
                                   "return the full result; false = start in background "
                                   "and return the uid at once",
                    "default": False,
                },
            },
            "required": ["address", "path"],
        },
        _tool_send_file,
    ),
    (
        "quixi_accept_file",
        "Accept a pending inbound Spixi file offer (from the incoming-file-offer "
        "notification): sends acceptFile and the peer starts pushing packets; the "
        "adapter receives, reassembles and announces the completed file. Non-blocking.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Sender base58 address of the file offer",
                },
                "uid": {
                    "type": "string",
                    "description": "Transfer uid from the offer notification",
                },
            },
            "required": ["address", "uid"],
        },
        _tool_accept_file,
    ),
    (
        "quixi_reject_file",
        "Locally decline a pending inbound Spixi file offer. There is no wire-level "
        "reject in the Spixi protocol — this records the decline locally and stops "
        "further handling of that offer.",
        {
            "type": "object",
            "properties": {
                "address": {
                    "type": "string",
                    "description": "Sender base58 address of the file offer",
                },
                "uid": {
                    "type": "string",
                    "description": "Transfer uid from the offer notification",
                },
            },
            "required": ["address", "uid"],
        },
        _tool_reject_file,
    ),
    (
        "quixi_react",
        "React to one of your incoming Spixi chat messages (emoji or short text) via "
        "Spixi msgReaction. message_id accepts hex or base64 of the raw message-id "
        "bytes (as carried in chat/getLastMessages payloads).",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string",
                            "description": "Peer base58 address of the message owner"},
                "message_id": {"type": "string",
                               "description": "Target message id (hex or base64 bytes)"},
                "reaction": {"type": "string",
                             "description": "Reaction content (e.g. 👍, 'liked')"},
            },
            "required": ["address", "message_id", "reaction"],
        },
        _tool_react,
    ),
    (
        "quixi_delete_message",
        "Request deletion of one of YOUR OWN sent Spixi chat messages (msgDelete; "
        "best-effort wire shape per the functions matrix). message_id: hex or base64.",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string", "description": "Peer base58 address"},
                "message_id": {"type": "string",
                               "description": "Message id to delete (hex or base64)"},
            },
            "required": ["address", "message_id"],
        },
        _tool_delete_message,
    ),
    (
        "quixi_send_typing",
        "Send a one-shot typing-indicator ping (msgTyping) to a peer — their client "
        "shows 'typing…' for about five seconds. The gateway already does this "
        "automatically during agent turns; use directly only for manual prompts.",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string", "description": "Peer base58 address"},
            },
            "required": ["address"],
        },
        _tool_send_typing,
    ),
    (
        "quixi_mark_read",
        "Mark an incoming Spixi message as read (msgRead). message_id: hex or base64 "
        "of the raw message-id bytes.",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string", "description": "Sender base58 address"},
                "message_id": {"type": "string",
                               "description": "Message id to acknowledge (hex/base64)"},
            },
            "required": ["address", "message_id"],
        },
        _tool_mark_read,
    ),
    (
        "quixi_send_chat_stream",
        "Send a chat message over the Spixi STREAM channel (chatStream) via QuIXI's "
        "/sendChatStreamMessage endpoint. QuIXI builds the binary and auto-sequences "
        "when sequence is omitted; is_stream=true marks an unfinished stream. For "
        "ordinary DMs prefer quixi_send_message.",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string", "description": "Recipient base58 address"},
                "message": {"type": "string", "description": "Message text"},
                "channel": {"type": "integer", "description": "Spixi channel (0 = DM)",
                            "default": 0},
                "message_id": {"type": "string",
                               "description": "Optional correlation id for a streamed "
                                              "sequence (hex or base64)"},
                "sequence": {"type": "integer",
                             "description": "Explicit sequence number (auto when omitted)"},
                "is_stream": {"type": "boolean",
                              "description": "true = more parts follow; false/omit = final",
                              "default": False},
            },
            "required": ["address", "message"],
        },
        _tool_send_chat_stream,
    ),
    (
        "quixi_avatar",
        "Show the locally-cached avatar info for a peer ({path, ext, size, ts}). "
        "Avatars arrive over MQTT when the peer's client publishes one — there is no "
        "REST fetch endpoint; a clean error means nothing cached yet.",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string", "description": "Peer base58 address"},
            },
            "required": ["address"],
        },
        _tool_avatar,
    ),
    (
        "quixi_message_events",
        "Read-only view of the bounded Spixi-parity event cache: read/received receipt "
        "statuses, reactions, deletes, typing pings, presence updates, avatar caches, "
        "funds notifications and finalized streamed chats. Informational only — never "
        "triggers an agent turn. Optional sender filter; limit caps output (<=200).",
        {
            "type": "object",
            "properties": {
                "address": {"type": "string",
                            "description": "Filter by sender base58 address (optional)"},
                "limit": {"type": "integer", "description": "Max events returned",
                          "default": 20},
            },
            "required": [],
        },
        _tool_message_events,
    ),
]


def register_tools(ctx) -> None:
    """Register the ``quixi``-toolset tools through the plugin context."""
    for name, description, schema, handler in _TOOL_SPECS:
        ctx.register_tool(
            name=name,
            toolset="quixi",
            schema={"name": name, "description": description, "parameters": schema},
            handler=handler,
            description=description,
        )