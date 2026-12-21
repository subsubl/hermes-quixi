"""Spixi/Ixian wire protocol helpers for the QuIXI platform plugin.

Covers:
- ``SpixiMessageCode`` constants (Ixian-Core ``Streaming/SpixiMessage.cs``)
- ``AppDataMessage`` binary encode/decode (Ixian-Core ``Streaming/Models/AppDataMessage.cs``),
  including the .NET ``BinaryWriter.Write(string)`` 7-bit-encoded-length + UTF-8 app_id form
- parsing of the two payload shapes QuIXI's MQTT bridge produces for AppData payloads
  (a Newtonsoft-serialized ``{"sessionId", "data", "appId"}`` dict, or a base64 string of the
  raw AppDataMessage binary)
- address normalization and the Spixi flag sets each message type uses

Pure stdlib; safe to import from anywhere.
"""

from __future__ import annotations

import base64
import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Optional, Union


class SpixiMessageCode(IntEnum):
    """Spixi message codes (Ixian-Core ``Streaming/SpixiMessage.cs``)."""

    CHAT = 0
    GET_NICK = 1
    NICK = 2
    APP_DATA = 21
    APP_REQUEST = 22
    APP_REQUEST_ACCEPT = 28
    APP_REQUEST_REJECT = 29
    APP_END_SESSION = 31
    MSG_TYPING = 35
    REQUEST_ADD2 = 40
    ACCEPT_ADD2 = 41
    CHAT_STREAM = 53


@dataclass
class AppDataMessage:
    """One Spixi application-data envelope.

    ``session_id`` is the 16-byte GUID tying a VoIP call together (``None`` when absent);
    ``data`` is the raw payload (codecs string, opus media, or ``None``); ``app_id`` is the
    optional .NET-encoded string (e.g. ``"spixi.voip"`` on call requests).
    """

    session_id: Optional[bytes] = None
    data: Optional[bytes] = None
    app_id: Optional[str] = None


def _write_dotnet_string(value: str) -> bytes:
    """.NET ``BinaryWriter.Write(string)``: 7-bit encoded byte-length prefix + UTF-8 bytes."""
    raw = value.encode("utf-8")
    out = bytearray()
    length = len(raw)
    while length >= 0x80:
        out.append((length & 0x7F) | 0x80)
        length >>= 7
    out.append(length)
    out += raw
    return bytes(out)


def _read_dotnet_string(buf: bytes, offset: int) -> tuple[str, int]:
    """Inverse of :func:`_write_dotnet_string`; raises ``ValueError`` on truncation."""
    length = 0
    shift = 0
    while True:
        if offset >= len(buf):
            raise ValueError("truncated .NET string length prefix")
        byte = buf[offset]
        offset += 1
        length |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            break
        shift += 7
    if offset + length > len(buf):
        raise ValueError("truncated .NET string bytes")
    return buf[offset : offset + length].decode("utf-8"), offset + length


def encode_app_data_message(msg: AppDataMessage) -> bytes:
    """Serialize an :class:`AppDataMessage` to the Spixi wire format.

    ``byte session_id_len (0 if none) | session_id | int32 LE data_len (0 if none) | data |
    optional .NET string app_id`` (app_id present only when set; the decoder reads it when
    trailing bytes remain).
    """
    session = msg.session_id or b""
    if len(session) > 0xFF:
        raise ValueError("session_id longer than one uint8 length byte")
    data = msg.data or b""
    out = bytearray()
    out.append(len(session))
    out += session
    out += struct.pack("<i", len(data))
    out += data
    if msg.app_id is not None:
        out += _write_dotnet_string(msg.app_id)
    return bytes(out)


def decode_app_data_message(raw: bytes) -> AppDataMessage:
    """Parse the raw AppDataMessage binary; raises ``ValueError`` when truncated."""
    if len(raw) < 5:
        raise ValueError("AppDataMessage too short")
    offset = 0
    session_len = raw[offset]
    offset += 1
    if offset + session_len > len(raw):
        raise ValueError("truncated session id")
    session = raw[offset : offset + session_len] or None
    offset += session_len
    if offset + 4 > len(raw):
        raise ValueError("truncated data length")
    (data_len,) = struct.unpack_from("<i", raw, offset)
    offset += 4
    if data_len < 0:
        raise ValueError("negative data length")
    if offset + data_len > len(raw):
        raise ValueError("truncated data payload")
    data = raw[offset : offset + data_len] if data_len else None
    offset += data_len
    app_id: Optional[str] = None
    if offset < len(raw):
        app_id, offset = _read_dotnet_string(raw, offset)
    return AppDataMessage(session_id=session, data=data, app_id=app_id)


def _b64_decode_optional(value: Any) -> Optional[bytes]:
    if not value:
        return None
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, str):
        try:
            return base64.b64decode(value, validate=True)
        except Exception:
            return None
    return None


def parse_app_data_message(value: Any) -> Optional[AppDataMessage]:
    """Parse an AppData payload in EITHER shape QuIXI's MQTT bridge can emit:

    - dict ``{"sessionId": "<base64>", "data": "<base64>", "appId": <str|null>}``
      (Newtonsoft serializing the mapped ``AppDataMessage`` object; byte[] -> base64), or
    - base64 string of the raw AppDataMessage binary (unmapped message types), or
    - raw bytes already decoded by a caller.

    Returns ``None`` when the value is missing or unparsable (never raises).
    """
    if value is None:
        return None
    if isinstance(value, dict):
        session = _b64_decode_optional(value.get("sessionId"))
        data = _b64_decode_optional(value.get("data"))
        app_id = value.get("appId")
        if session is None and data is None and app_id is None:
            return None
        return AppDataMessage(
            session_id=session,
            data=data,
            app_id=str(app_id) if app_id else None,
        )
    if isinstance(value, (bytes, bytearray)):
        try:
            return decode_app_data_message(bytes(value))
        except ValueError:
            return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            raw = base64.b64decode(text, validate=True)
        except Exception:
            return None
        try:
            return decode_app_data_message(raw)
        except ValueError:
            return None
    return None


def normalize_address(value: Any) -> str:
    """Normalize an Ixian base58 address: strip whitespace; drop a ``_suffix`` when present.

    ``StreamMessage.sender`` is serialized by ``AddressConverter`` as ``Address.ToString()``
    (base58, no checksum suffix), while some REST surfaces may carry suffixed forms.
    """
    text = str(value or "").strip()
    if "_" in text:
        text = text.split("_", 1)[0].strip()
    return text


def hex_encode(data: bytes) -> str:
    """Hex-encode raw bytes for ``/sendSpixiMessage?data=`` (QuIXI hex-decodes it per byte)."""
    return bytes(data).hex()


# Spixi's own flag sets per message type, as
# (addToPendingMessages, sendToServer, sendPushNotification, removeAfterSending).
# QuIXI defaults when omitted: false, false, false, true.
SPIXI_FLAGS: dict[int, tuple[bool, bool, bool, bool]] = {
    int(SpixiMessageCode.APP_REQUEST): (True, True, True, False),
    int(SpixiMessageCode.APP_REQUEST_ACCEPT): (True, False, False, False),
    int(SpixiMessageCode.APP_REQUEST_REJECT): (True, True, True, False),
    int(SpixiMessageCode.APP_DATA): (False, False, False, True),
    int(SpixiMessageCode.APP_END_SESSION): (True, True, False, False),
}


def bool_param(value: bool) -> str:
    """QuIXI parses booleans with ``bool.Parse((string)param)`` — exactly "true"/"false"."""
    return "true" if value else "false"