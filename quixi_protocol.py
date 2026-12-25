"""Spixi/Ixian wire protocol helpers for the QuIXI platform plugin.

Covers:
- ``SpixiMessageCode`` constants (Ixian-Core ``Streaming/SpixiMessage.cs``)
- ``AppDataMessage`` binary encode/decode (Ixian-Core ``Streaming/Models/AppDataMessage.cs``),
  including the .NET ``BinaryWriter.Write(string)`` 7-bit-encoded-length + UTF-8 app_id form
- parsing of the two payload shapes QuIXI's MQTT bridge produces for AppData payloads
  (a Newtonsoft-serialized ``{"sessionId", "data", "appId"}`` dict, or a base64 string of the
  raw AppDataMessage binary)
- bidirectional FILE TRANSFER wire forms (types 10/11/12/13/23 — matrix §2.4): packers
  ``pack_file_header/pack_accept_file/pack_request_file_data/pack_file_data/
  pack_file_fully_received`` and dual-shape (mapped-dict OR base64/raw-binary, casing
  tolerant) parsers ``parse_file_header/parse_accept_file/parse_request_file_data/
  parse_file_data/parse_file_fully_received`` — never raising on bad input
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
    SENT_FUNDS = 5
    REQUEST_FUNDS = 6
    FILE_DATA = 10
    REQUEST_FILE_DATA = 11
    FILE_HEADER = 12
    ACCEPT_FILE = 13
    MSG_READ = 8
    MSG_RECEIVED = 9
    REQUEST_FUNDS_RESPONSE = 18
    ACCEPT_ADD_BOT = 19
    APP_DATA = 21
    APP_REQUEST = 22
    AVATAR = 24
    FILE_FULLY_RECEIVED = 23
    APP_REQUEST_ACCEPT = 28
    APP_REQUEST_REJECT = 29
    APP_REQUEST_ERROR = 30
    APP_END_SESSION = 31
    MSG_DELETE = 33
    MSG_REACTION = 34
    MSG_TYPING = 35
    LEAVE_CONFIRMED = 38
    REQUEST_ADD2 = 40
    ACCEPT_ADD2 = 41
    GET_APP_PROTOCOLS = 43
    APP_PROTOCOLS = 44
    TRANSACTION_SEND_REQUEST = 46
    TRANSACTION_SEND = 48
    TRANSACTION_REQUEST = 49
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
    int(SpixiMessageCode.APP_PROTOCOLS): (True, False, False, False),
}


def bool_param(value: bool) -> str:
    """QuIXI parses booleans with ``bool.Parse((string)param)`` — exactly "true"/"false"."""
    return "true" if value else "false"


def pack_app_protocols(protocol_ids: list[str]) -> bytes:
    """``appProtocols`` (type 44) wire form: id count, then length + UTF-8 bytes per id.

    Count and lengths are IxiVarInts, which are one plain byte below 0xF8; longer
    values and empty ids (read back as null) are refused.
    """
    raw_ids = [protocol_id.encode("utf-8") for protocol_id in protocol_ids]
    if len(raw_ids) >= 0xF8 or any(not 0 < len(raw) < 0xF8 for raw in raw_ids):
        raise ValueError("protocol ids must be 1..247 bytes each, at most 247 ids")
    return bytes([len(raw_ids)]) + b"".join(bytes([len(raw)]) + raw for raw in raw_ids)


# --------------------------------------------------------------------------- File transfer
# Wire formats per docs/SPIXI-FUNCTIONS-MATRIX.md §1.2/§2.4 (verified against pinned
# Spixi TransferManager.cs / Ixian-Core models): .NET-string fields + fixed LE ints.
# Types 10–13 and 23 ride /sendSpixiMessage?type=<code>&data=<hex>; inbound MQTT topics
# arrive PRE-MAPPED as JSON dicts (PascalCase model fields) or — for unmapped types —
# base64 of the raw binary. Every parser below tolerates BOTH shapes and never raises.


@dataclass
class FileHeaderInfo:
    """Parsed ``fileHeader`` (type 12): the offer envelope of an inbound/outbound file."""

    uid: str
    file_name: str
    file_size: int
    preview: Optional[bytes]
    packet_size: int
    channel: int


@dataclass
class FileRequestInfo:
    """Parsed ``requestFileData`` (type 11): strictly sequential packet pull."""

    uid: str
    packet_number: int


@dataclass
class FileChunkInfo:
    """Parsed ``fileData`` (type 10): one packet chunk (``data_len=0`` sentinel allowed)."""

    uid: str
    packet_number: int
    chunk: bytes


def _pack_u64(value: int) -> bytes:
    value = int(value)
    if value < 0 or value > 0xFFFFFFFFFFFFFFFF:
        raise ValueError(f"uint64 out of range: {value}")
    return struct.pack("<Q", value)


def _pack_i32(value: int) -> bytes:
    value = int(value)
    if not -(2 ** 31) <= value < 2 ** 31:
        raise ValueError(f"int32 out of range: {value}")
    return struct.pack("<i", value)


def pack_file_header(uid: str, file_name: str, file_size: int, preview: bytes = b"",
                     packet_size: int = 16384, channel: int = 0) -> bytes:
    """``fileHeader`` wire form: dotnet-str uid + dotnet-str fileName + uint64 fileSize
    + int32 preview_len (+preview bytes when > 0; v0.2 always sends 0) + int32
    packetSize + int32 channel."""
    if not uid:
        raise ValueError("uid required")
    if not file_name:
        raise ValueError("fileName required")
    return (_write_dotnet_string(str(uid)) + _write_dotnet_string(str(file_name))
            + _pack_u64(file_size) + _pack_i32(len(preview or b""))
            + bytes(preview or b"") + _pack_i32(packet_size) + _pack_i32(channel))


def pack_accept_file(uid: str) -> bytes:
    """``acceptFile`` wire form: dotnet-str uid (receiver preallocates its temp file)."""
    if not uid:
        raise ValueError("uid required")
    return _write_dotnet_string(str(uid))


def pack_request_file_data(uid: str, packet_number: int) -> bytes:
    """``requestFileData`` wire form: dotnet-str uid + uint64 packet_number."""
    if not uid:
        raise ValueError("uid required")
    return _write_dotnet_string(str(uid)) + _pack_u64(packet_number)


def pack_file_data(uid: str, packet_number: int, chunk: bytes) -> bytes:
    """``fileData`` wire form: dotnet-str uid + uint64 packet_number + int32 data_len
    (+chunk bytes; the last chunk may be shorter, ``data_len=0`` is a legal sentinel)."""
    if not uid:
        raise ValueError("uid required")
    chunk = bytes(chunk or b"")
    return (_write_dotnet_string(str(uid)) + _pack_u64(packet_number)
            + _pack_i32(len(chunk)) + chunk)


def pack_file_fully_received(uid: str) -> bytes:
    """``fileFullyReceived`` payload = ``Crypto.stringToHash(uid)``: the GUID "N" hex
    string DECODED to its 16 raw bytes (matrix §2.4). REST carries it hex-encoded, so
    the wire query value ends up being the uid string itself."""
    text = str(uid or "").strip()
    try:
        raw = bytes.fromhex(text)
    except ValueError as exc:
        raise ValueError(f"uid must be hex (GUID 'N' form): {text!r}") from exc
    if len(raw) != 16:
        raise ValueError(f"uid must decode to 16 bytes, got {len(raw)}")
    return raw


def _norm_map(mapping: dict) -> dict:
    """Case- AND underscore-insensitive key map (PascalCase mapped models vs tolerant
    lowercase/snake variants): {"PacketNumber": v} also answers "packet_number"."""
    return {str(k).replace("_", "").lower(): v for k, v in mapping.items()}


def _as_int(value: Any, default: Optional[int] = None) -> Optional[int]:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def parse_file_header(value: Any) -> Optional[FileHeaderInfo]:
    """Parse a ``fileHeader`` in EITHER shape: the QuIXI-mapped JSON dict
    ``{Uid, FileName, FileSize, Preview(base64|null), PacketSize, Channel}`` (casing
    tolerant) or base64/raw of the binary wire form. Returns None when unparsable."""
    if isinstance(value, dict):
        norm = _norm_map(value)
        uid = norm.get("uid")
        name = norm.get("filename")
        size = _as_int(norm.get("filesize"))
        psize = _as_int(norm.get("packetsize"))
        if uid is None or name is None or size is None or psize is None:
            return None
        uid, name = str(uid).strip(), str(name)
        if not uid or not name or size < 0 or psize <= 0:
            return None
        preview = _b64_decode_optional(norm.get("preview"))
        return FileHeaderInfo(uid, name, size, preview, psize, _as_int(norm.get("channel"), 0) or 0)
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None:
        return None
    try:
        offset = 0
        uid, offset = _read_dotnet_string(bytes(raw), offset)
        name, offset = _read_dotnet_string(bytes(raw), offset)
        size = struct.unpack_from("<Q", raw, offset)[0]
        offset += 8
        plen = struct.unpack_from("<i", raw, offset)[0]
        offset += 4
        if plen < 0 or offset + plen > len(raw):
            return None
        preview = bytes(raw[offset:offset + plen]) or None
        offset += plen
        psize = struct.unpack_from("<i", raw, offset)[0]
        offset += 4
        channel = 0
        if offset + 4 <= len(raw):
            channel = struct.unpack_from("<i", raw, offset)[0]
        if not uid or not name or size < 0 or psize <= 0:
            return None
        return FileHeaderInfo(uid, name, size, preview, psize, channel)
    except (ValueError, struct.error):
        return None


def parse_accept_file(value: Any) -> Optional[str]:
    """Parse ``acceptFile``: mapped dict ``{Uid}`` (casing tolerant) or base64/raw of
    the dotnet-string wire form. Returns the uid or None."""
    if isinstance(value, dict):
        uid = _norm_map(value).get("uid")
        return str(uid).strip() if uid else None
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None:
        return None
    try:
        uid, _ = _read_dotnet_string(bytes(raw), 0)
        return uid.strip() or None
    except (ValueError, struct.error):
        return None


def parse_request_file_data(value: Any) -> Optional[FileRequestInfo]:
    """Parse ``requestFileData``: mapped dict ``{Uid, PacketNumber}`` or base64/raw of
    dotnet-str uid + uint64 packet_number."""
    if isinstance(value, dict):
        norm = _norm_map(value)
        uid, packet = norm.get("uid"), _as_int(norm.get("packetnumber"))
        if uid is None or packet is None or packet < 0:
            return None
        return FileRequestInfo(str(uid).strip(), packet)
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None:
        return None
    try:
        uid, offset = _read_dotnet_string(bytes(raw), 0)
        packet = struct.unpack_from("<Q", raw, offset)[0]
        if not uid:
            return None
        return FileRequestInfo(uid, packet)
    except (ValueError, struct.error):
        return None


def parse_file_data(value: Any) -> Optional[FileChunkInfo]:
    """Parse ``fileData``: mapped dict ``{Uid, PacketNumber, Data(base64)}`` or
    base64/raw of dotnet-str uid + uint64 packet + int32 data_len + chunk bytes."""
    if isinstance(value, dict):
        norm = _norm_map(value)
        uid, packet = norm.get("uid"), _as_int(norm.get("packetnumber"))
        if uid is None or packet is None or packet < 0:
            return None
        chunk = _b64_decode_optional(norm.get("data"))
        if chunk is None:
            chunk = b""  # data_len=0 sentinel arrives as null/absent Data
        return FileChunkInfo(str(uid).strip(), packet, chunk)
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None:
        return None
    try:
        uid, offset = _read_dotnet_string(bytes(raw), 0)
        packet = struct.unpack_from("<Q", raw, offset)[0]
        offset += 8
        clen = struct.unpack_from("<i", raw, offset)[0]
        offset += 4
        if clen < 0 or offset + clen > len(raw):
            return None
        if not uid:
            return None
        return FileChunkInfo(uid, packet, bytes(raw[offset:offset + clen]))
    except (ValueError, struct.error):
        return None


def parse_file_fully_received(value: Any) -> Optional[bytes]:
    """Parse ``fileFullyReceived`` (unmapped type => base64 of the 16 raw GUID bytes;
    a mapped ``{Uid}`` hex string is tolerated too). Returns the raw 16 bytes or None."""
    if isinstance(value, dict):
        uid = _norm_map(value).get("uid")
        if not uid:
            return None
        try:
            return bytes.fromhex(str(uid).strip())
        except ValueError:
            return None
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None or len(raw) != 16:
        return None
    return bytes(raw)


# --------------------------------------------------------------------------- Parity primitives
# chatStream / reaction / receipt / avatar wire helpers (matrix §1.2/§1.3/§2.1). Outbound
# chatStream rides REST /sendChatStreamMessage (QuIXI builds the binary server-side), so
# only REACTION needs hand-built outbound bytes; everything else is inbound parsing.


def _read_ixi_varint(buf: bytes, offset: int) -> tuple[int, int]:
    """Unsigned-first IxiVarInt decode (matrix §1.2: ``<0xf8`` = 1-byte value; tag bytes
    0xfc/0xfd/0xfe carry u16/u32/u64 LE payloads). The high tags 0xf8/0xf9/0xfa denote
    negatives per the matrix note; their payload width is NOT pinned by any source we
    verified against, so they are decoded best-effort as int8/int16/int32 two's-complement
    follow-ups. Raw-binary chatStream is a FALLBACK path anyway — QuIXI publishes the
    MAPPED dict shape, which parsers treat as authoritative."""
    if offset >= len(buf):
        raise ValueError("truncated varint")
    first = buf[offset]
    offset += 1
    if first < 0xF8:
        return first, offset
    if first == 0xFC:
        if offset + 2 > len(buf):
            raise ValueError("truncated varint u16")
        (value,) = struct.unpack_from("<H", buf, offset)
        return value, offset + 2
    if first == 0xFD:
        if offset + 4 > len(buf):
            raise ValueError("truncated varint u32")
        (value,) = struct.unpack_from("<I", buf, offset)
        return value, offset + 4
    if first == 0xFE:
        if offset + 8 > len(buf):
            raise ValueError("truncated varint u64")
        (value,) = struct.unpack_from("<Q", buf, offset)
        return value, offset + 8
    # 0xF8/0xF9/0xFA (+0xFB unseen): negative markers — best-effort two's complement
    width = {0xF8: 1, 0xF9: 2, 0xFA: 4}.get(first, 1)
    if offset + width > len(buf):
        raise ValueError("truncated negative varint")
    raw_bytes = buf[offset:offset + width]
    offset += width
    unsigned = int.from_bytes(raw_bytes, "little")
    return -(unsigned + 1), offset


def _read_ixi_bytes(buf: bytes, offset: int) -> tuple[Optional[bytes], int]:
    """IxiBytes form (matrix §1.2): unsigned IxiVarInt length prefix + raw bytes; a
    single 0x00 marker means NULL. Returns ``(None, off)`` for null, ``(b"", off)`` when
    the declared length is zero-but-present, else the slice."""
    if offset >= len(buf):
        raise ValueError("truncated IxiBytes marker")
    if buf[offset] == 0x00 and offset + 1 == len(buf):
        return None, offset + 1
    length, offset = _read_ixi_varint(buf, offset)
    if length < 0 or offset + length > len(buf):
        raise ValueError("bad IxiBytes length")
    if length == 0:
        return b"", offset
    return buf[offset:offset + length], offset + length


@dataclass
class ChatStreamInfo:
    """Parsed ``chatStream`` (type 53): one partial of a streamed chat message."""

    message_id: Optional[bytes]  # ≤16 B correlation id (None => uncorrelated part)
    message: str
    sequence: int
    is_stream: bool  # False marks the FINAL part (assemble-and-emit trigger)


def _coerce_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in ("true", "1", "yes"):
        return True
    if text in ("false", "0", "no", ""):
        return False
    return default


def parse_chat_stream(value: Any) -> Optional[ChatStreamInfo]:
    """Parse ``chatStream`` in EITHER shape: the MAPPED dict ``{MessageId(b64|null),
    Message, Sequence, IsStream}`` (casing/underscore tolerant — authoritative on QuIXI)
    or base64/raw of the binary form IxiBytes(MessageId) + IxiBytes(text) + IxiVarInt
    (sequence) + byte(IsStream). Never raises; None when unparsable."""
    if isinstance(value, dict):
        norm = _norm_map(value)
        mid_val = norm.get("messageid") or None  # empty-string id counts as missing
        msg_val = norm.get("message")
        # Reject empty/garbage envelopes outright: an unusable stream part must never
        # masquerade as a parsed message.
        if mid_val is None and not (isinstance(msg_val, str) and msg_val.strip()):
            return None
        message = msg_val if isinstance(msg_val, str) else str(msg_val or "")
        message_id = _b64_decode_optional(mid_val)
        sequence = _as_int(norm.get("sequence"), 0)
        if sequence is None:
            sequence = 0
        return ChatStreamInfo(message_id, message, sequence,
                              _coerce_bool(norm.get("isstream"), False))
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None:
        return None
    try:
        offset = 0
        message_id, offset = _read_ixi_bytes(bytes(raw), offset)
        text_bytes, offset = _read_ixi_bytes(bytes(raw), offset)
        text = (text_bytes or b"").decode("utf-8", "replace")
        if offset >= len(raw):
            # Trailing-edge tolerance (verification finding 3): id+text decoded but the
            # buffer ends at a lone null/empty marker — no sequence/flag bytes at all.
            # Return CONSISTENT partial data (seq 0, treated FINAL) rather than letting
            # one truncated tail byte void an otherwise-complete message.
            return ChatStreamInfo(message_id, text, 0, False)
        sequence, offset = _read_ixi_varint(bytes(raw), offset)
        if offset >= len(raw):
            # Sequence fully decoded but the is_stream byte is missing — classic shape:
            # seq == 0 leaves the buffer ENDING in a lone 0x00. Treat as FINAL (False);
            # the tracker's emitted-finals dedup bounds any duplicate-final damage.
            return ChatStreamInfo(message_id, text, sequence, False)
        is_stream = bool(raw[offset])
        return ChatStreamInfo(message_id, text, sequence, is_stream)
    except (ValueError, struct.error, UnicodeDecodeError):
        return None


@dataclass
class ReactionInfo:
    """Parsed/built ``msgReaction`` (type 34): one reaction on one message id."""

    msg_id: bytes
    reaction: str


def pack_reaction(msg_id: bytes, reaction: str) -> bytes:
    """ReactionMessage wire form (matrix §2.1): ``int32 msgId_len + msgId +
    .NET-string reaction`` — hand-built for the outbound REST escape hatch."""
    msg_id = bytes(msg_id or b"")
    if not msg_id:
        raise ValueError("msg_id required")
    if len(msg_id) > 0x7FFFFFFF:
        raise ValueError("msg_id longer than int32")
    return struct.pack("<i", len(msg_id)) + msg_id + _write_dotnet_string(str(reaction))


def parse_reaction(value: Any) -> Optional[ReactionInfo]:
    """Parse ``msgReaction``: MAPPED dict ``{msgId(b64), reaction}`` (lowercase/snake
    tolerant) or base64/raw of the binary wire form. Never raises."""
    if isinstance(value, dict):
        norm = _norm_map(value)
        msg_id = _b64_decode_optional(norm.get("msgid"))
        reaction = norm.get("reaction")
        if msg_id is None or reaction is None:
            return None
        return ReactionInfo(msg_id, str(reaction))
    raw = value if isinstance(value, (bytes, bytearray)) else (
        _b64_decode_optional(value) if isinstance(value, str) else None)
    if raw is None:
        return None
    try:
        (msg_len,) = struct.unpack_from("<i", bytes(raw), 0)
        if msg_len <= 0 or 4 + msg_len > len(raw):
            return None
        msg_id = bytes(raw[4:4 + msg_len])
        reaction, _ = _read_dotnet_string(bytes(raw), 4 + msg_len)
        return ReactionInfo(msg_id, reaction)
    except (ValueError, struct.error):
        return None


def parse_message_id(value: Any) -> Optional[bytes]:
    """Normalize a message-id reference (MsgRead/MsgReceived/MsgDelete/Receipt paths and
    tool inputs) to raw bytes: accept raw bytes, a dict carrying ``msgId``/``messageId``/
    ``msg_id``/``id``/``data``, or a string. String disambiguation is HEX-FIRST on
    purpose: every id our caches/display surfaces emit is hex (so agents paste hex back
    and the round-trip is exact), while genuine base64 ids from QuIXI practically never
    consist solely of [0-9a-fA-F] at an even length (~1e-12 for random 16-byte ids) and
    carry ``=`` padding or g-z characters that fail hex decoding — those fall through to
    base64. Caps at 1024 bytes; None when unusable."""
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
    elif isinstance(value, dict):
        norm = _norm_map(value)
        picked = next((norm.get(k) for k in ("msgid", "messageid", "id", "data")
                       if norm.get(k) is not None), None)
        if picked is None:
            return None
        return parse_message_id(picked)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            raw = bytes.fromhex(text)  # hex-first (see docstring): our display form
        except ValueError:
            try:
                raw = base64.b64decode(text, validate=True)
            except Exception:
                return None
    else:
        return None
    if not 0 < len(raw) <= 1024:
        return None
    return raw


def parse_avatar_bytes(value: Any) -> Optional[bytes]:
    """Avatar (type 24) payload: unmapped byte[] => base64 in JSON; tolerate raw bytes,
    base64 strings and dicts carrying ``data``/``avatar``/``image``/``bytes``. Size gating
    (<500 KB publish gate, matrix §1.4) is enforced by the CACHE layer, not here."""
    if isinstance(value, dict):
        norm = _norm_map(value)
        picked = next((norm.get(k) for k in ("data", "avatar", "image", "bytes")
                       if norm.get(k)), None)
        if picked is None:
            return None
        return parse_avatar_bytes(picked)
    if isinstance(value, (bytes, bytearray)):
        return bytes(value) or None
    if isinstance(value, str):
        return _b64_decode_optional(value) or None
    return None