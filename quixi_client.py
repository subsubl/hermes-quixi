"""Async REST client for a QuIXI node (httpx), per the QuIXI REST API.

All endpoints are GET with URL-encoded query params; responses are
``{"result": ..., "error": null}`` JSON envelopes. Errors surface as
:class:`QuixiRestError`. ``/sendSpixiMessage?data=`` takes HEX-encoded raw bytes and
boolean flags as the literal strings ``"true"``/``"false"`` (QuIXI uses
``bool.Parse((string)param)``).
"""

from __future__ import annotations

import base64
import logging
from typing import Any, Optional, Tuple, Union

try:
    import httpx
except ImportError:  # bare checkout / doctor probe: degrade cleanly, never crash registration
    httpx = None  # type: ignore[assignment]

from .quixi_protocol import SPIXI_FLAGS, bool_param

logger = logging.getLogger(__name__)

DEFAULT_API_URL = "http://127.0.0.1:8001"
DEFAULT_TIMEOUT = 15.0
# /sendSpixiMessage is GET-only in older docs, but QuIXI's GenericAPIServer accepts a
# JSON-RPC POST body at "/" (method + params) with no URL length limit. Large fileData
# packets (Spixi's fixed 102400-byte packet size → ~205 KB hex) MUST use POST; small
# messages stay on the documented GET query form (keeps mocks/old nodes compatible).
POST_SPIXI_DATA_THRESHOLD = 8192


class QuixiRestError(RuntimeError):
    """A QuIXI REST call failed (transport, HTTP status, or envelope ``error``)."""

    def __init__(self, message: str, code: Any = None):
        super().__init__(message)
        self.code = code


class QuixiRestClient:
    """Thin async wrapper over the QuIXI REST API (HTTP Basic auth when a password is set)."""

    def __init__(
        self,
        api_url: str = DEFAULT_API_URL,
        api_user: str = "",
        api_password: str = "",
        timeout: float = DEFAULT_TIMEOUT,
        client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.api_url = str(api_url or DEFAULT_API_URL).rstrip("/")
        self._auth: Optional[Tuple[str, str]] = (api_user, api_password) if api_password else None
        self._timeout = timeout
        self._client = client

    def _ensure_client(self) -> httpx.AsyncClient:
        if httpx is None:
            raise RuntimeError(
                "QuIXI REST client requires httpx — pip install httpx "
                "(or: hermes plugins validate <plugin-dir> --install-deps)"
            )
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self._timeout, auth=self._auth)
        return self._client

    async def _get(self, path: str, **params: Any) -> Any:
        client = self._ensure_client()
        url = f"{self.api_url}{path}"
        try:
            response = await client.get(url, params=params)
        except httpx.HTTPError as exc:
            raise QuixiRestError(f"QuIXI REST request to {path} failed: {exc}") from exc
        if response.status_code == 401:
            raise QuixiRestError(
                "QuIXI REST API returned HTTP 401 — check QUIXI_API_USER / QUIXI_API_PASSWORD"
            )
        if response.status_code >= 400:
            raise QuixiRestError(f"QuIXI REST API returned HTTP {response.status_code} for {path}")
        try:
            body = response.json()
        except Exception as exc:
            raise QuixiRestError(f"QuIXI REST returned a non-JSON body for {path}: {exc}") from exc
        if isinstance(body, dict) and body.get("error"):
            error = body["error"]
            if isinstance(error, dict):
                raise QuixiRestError(str(error.get("message") or error), code=error.get("code"))
            raise QuixiRestError(str(error))
        return body.get("result") if isinstance(body, dict) else body

    async def _post_rpc(self, method: str, params: dict) -> Any:
        """JSON-RPC POST to QuIXI's root endpoint (GenericAPIServer body parsing).

        Used for large ``/sendSpixiMessage`` payloads that cannot fit a URL query
        (Spixi fileData at 102400 bytes → 204800 hex chars). Params are strings,
        matching the query-string types QuIXI's handlers cast from.
        """
        client = self._ensure_client()
        try:
            response = await client.post(
                f"{self.api_url}/",
                json={"jsonrpc": "2.0", "id": 1, "method": method,
                      "params": {k: str(v) for k, v in params.items()}},
            )
        except Exception as exc:
            raise QuixiRestError(f"QuIXI REST POST {method} failed: {exc}") from exc
        if response.status_code == 401:
            raise QuixiRestError(
                "QuIXI REST API returned HTTP 401 — check QUIXI_API_USER / QUIXI_API_PASSWORD"
            )
        if response.status_code >= 400:
            raise QuixiRestError(f"QuIXI REST API returned HTTP {response.status_code} for {method}")
        try:
            body = response.json()
        except Exception as exc:
            raise QuixiRestError(f"QuIXI REST returned a non-JSON body for {method}: {exc}") from exc
        if isinstance(body, dict) and body.get("error"):
            error = body["error"]
            if isinstance(error, dict):
                raise QuixiRestError(str(error.get("message") or error), code=error.get("code"))
            raise QuixiRestError(str(error))
        return body.get("result") if isinstance(body, dict) else body

    async def close(self) -> None:
        if self._client is not None:
            aclose = getattr(self._client, "aclose", None)
            if aclose is not None:
                await aclose()
        self._client = None

    # -- read endpoints ---------------------------------------------------------

    async def status(self) -> Any:
        return await self._get("/status")

    async def send_ipn_push(
        self, tag: str, fa: str = "", url: str = "https://ipn.ixian.io/v2/push.php",
        timeout: float = 5.0,
    ) -> bool:
        """Ping Ixian's public IPN push server (notification-only wake-up).

        Spixi apps register a OneSignal tag ``ixi`` = their wallet address. The IPN
        server pushes a wake-up notification to that tag; ``fa`` is the sender address
        the phone uses to open the right chat. Empty ``data`` mirrors Spixi-bot's
        ``push.php`` notification ping (no offline message payload is stored).
        Uses a separate unauthenticated httpx client — QuIXI Basic auth must never
        leak to ipn.ixian.io.
        """
        if httpx is None:
            return False
        payload = {"tag": tag, "data": "", "pk": "", "push": "true", "fa": fa}
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                response = await client.post(
                    url, data=payload,
                    headers={"Content-Type": "application/x-www-form-urlencoded"})
            return response.status_code == 200 and response.text.strip() == "OK"
        except Exception as exc:
            logger.debug("IPN push ping failed for %s: %s", tag, exc)
            return False

    async def my_wallet(self) -> Any:
        return await self._get("/mywallet")

    async def contacts(self) -> Any:
        return await self._get("/contacts")

    async def add_contact(self, address: str) -> Any:
        return await self._get("/addContact", address=address)

    async def accept_contact(self, address: str) -> Any:
        return await self._get("/acceptContact", address=address)

    async def remove_contact(self, address: str) -> Any:
        return await self._get("/removeContact", address=address)

    async def send_chat_message(self, address: str, message: str, channel: int = 0) -> Any:
        return await self._get(
            "/sendChatMessage", address=address, message=message, channel=channel
        )

    async def get_last_messages(self, address: str, count: int = 10, channel: int = 0) -> Any:
        return await self._get(
            "/getLastMessages", address=address, count=count, channel=channel
        )

    async def send_chat_stream_message(
        self, address: str, message: str, channel: int = 0,
        message_id: Optional[Union[bytes, str]] = None, sequence: Optional[int] = None,
        is_stream: bool = False,
    ) -> Any:
        """GET ``/sendChatStreamMessage`` (chatStream type 53): QuIXI auto-sequences
        when ``sequence`` is omitted and builds the ChatStreamMessage binary
        server-side. ``message_id`` takes raw bytes (base64-encoded here for the wire)
        or an already-encoded string; booleans map to QuIXI's literal ``bool.Parse``
        strings via :func:`bool_param`."""
        params: dict[str, Any] = {"address": address, "message": message,
                                  "channel": int(channel)}
        if message_id is not None:
            params["messageId"] = (
                base64.b64encode(bytes(message_id)).decode("ascii")
                if isinstance(message_id, (bytes, bytearray)) else str(message_id))
        if sequence is not None:
            params["sequence"] = int(sequence)
        params["isStream"] = bool_param(bool(is_stream))
        return await self._get("/sendChatStreamMessage", **params)

    # -- Spixi application messages ---------------------------------------------

    async def send_spixi_message(
        self,
        address: str,
        msg_type: int,
        data: bytes,
        channel: int = 0,
        flags: Optional[Tuple[bool, bool, bool, bool]] = None,
    ) -> Any:
        """Send one SpixiMessage via ``/sendSpixiMessage``.

        ``data`` is the raw AppDataMessage binary (hex-encoded on the wire); ``flags`` is
        ``(addToPendingMessages, sendToServer, sendPushNotification, removeAfterSending)``
        defaulting to the Spixi flag set for ``msg_type``.
        """
        if flags is None:
            flags = SPIXI_FLAGS.get(int(msg_type), (False, False, False, True))
        add_to_pending, send_to_server, send_push, remove_after = flags
        params = {
            "address": address,
            "type": int(msg_type),
            "data": bytes(data).hex(),
            "channel": int(channel),
            "addToPendingMessages": bool_param(add_to_pending),
            "sendToServer": bool_param(send_to_server),
            "sendPushNotification": bool_param(send_push),
            "removeAfterSending": bool_param(remove_after),
        }
        if len(data) > POST_SPIXI_DATA_THRESHOLD:
            return await self._post_rpc("sendSpixiMessage", params)
        return await self._get("/sendSpixiMessage", **params)