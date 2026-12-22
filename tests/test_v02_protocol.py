"""v0.2 §D protocol tests — file-transfer wire formats, reaction, chatStream, ids.

Covers PLAN-V0.2 T2 surface (quixi_protocol.py additions), verified against
docs/SPIXI-FUNCTIONS-MATRIX.md §1.2/§2.4 wire facts:

- pack/parse round trips (BOTH shapes: QuIXI-mapped PascalCase dict AND
  base64/raw of the .NET BinaryWriter binary form) for fileHeader (12),
  acceptFile (13), requestFileData (11), fileData (10), fileFullyReceived (23).
- GUID-uid round trip + ``bytes.fromhex(uid)`` equivalence with
  Crypto.stringToHash for the type-23 receipt.
- ReactionMessage (34) pack/parse; ChatStream (53) binary IxiBytes/IxiVarInt
  parse + mapped-dict parse; message-id normalization helpers; avatar bytes.
- Garbage tolerance: every parser returns None (never raises) on junk input.
"""

from __future__ import annotations

import base64
import struct
import uuid

import pytest

from hermes_quixi import quixi_protocol as qp


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


GUID = uuid.uuid4().hex  # 32-char "N" form


# --------------------------------------------------------------------------
# fileHeader (type 12)
# --------------------------------------------------------------------------


def test_pack_file_header_roundtrip_binary_and_dict():
    blob = qp.pack_file_header(GUID, "report.pdf", 123456, b"", 16384, 3)
    # binary/raw shape
    info = qp.parse_file_header(blob)
    assert info is not None
    assert (info.uid, info.file_name, info.file_size) == (GUID, "report.pdf", 123456)
    assert info.preview is None and info.packet_size == 16384 and info.channel == 3
    # base64-string shape
    info2 = qp.parse_file_header(_b64(blob))
    assert info2 == info
    # mapped dict shape (PascalCase, casing-tolerant)
    info3 = qp.parse_file_header({
        "Uid": GUID, "FileName": "report.pdf", "FileSize": "123456",
        "Preview": None, "PacketSize": 16384, "Channel": 3,
    })
    assert (info3.uid, info3.file_name, info3.file_size, info3.packet_size,
            info3.channel) == (GUID, "report.pdf", 123456, 16384, 3)
    # snake_case variant tolerated
    info4 = qp.parse_file_header({"uid": GUID, "file_name": "x.bin",
                                  "file_size": 10, "packet_size": 4096})
    assert info4.file_name == "x.bin" and info4.packet_size == 4096


def test_pack_file_header_preview_and_validation():
    blob = qp.pack_file_header(GUID, "n.txt", 10, b"PREV", 4096, 0)
    info = qp.parse_file_header(blob)
    assert info.preview == b"PREV"
    with pytest.raises(ValueError):
        qp.pack_file_header("", "n.txt", 1)
    with pytest.raises(ValueError):
        qp.pack_file_header(GUID, "", 1)


@pytest.mark.parametrize("junk", [None, 123, b"", "!!!not-b64!!", {},
                                  {"Uid": GUID}, b"\x01\x02\x03"])
def test_parse_file_header_garbage_returns_none(junk):
    assert qp.parse_file_header(junk) is None


# --------------------------------------------------------------------------
# acceptFile (13) / requestFileData (11)
# --------------------------------------------------------------------------


def test_accept_file_roundtrip():
    blob = qp.pack_accept_file(GUID)
    assert qp.parse_accept_file(blob) == GUID
    assert qp.parse_accept_file(_b64(blob)) == GUID
    assert qp.parse_accept_file({"Uid": GUID}) == GUID
    assert qp.parse_accept_file({"uid": " " + GUID + " "}) == GUID  # stripped
    assert qp.parse_accept_file(None) is None
    assert qp.parse_accept_file(b"\x99") is None  # truncated dotnet string


def test_request_file_data_roundtrip():
    blob = qp.pack_request_file_data(GUID, 7)
    info = qp.parse_request_file_data(blob)
    assert (info.uid, info.packet_number) == (GUID, 7)
    info2 = qp.parse_request_file_data(_b64(blob))
    assert info2.packet_number == 7
    info3 = qp.parse_request_file_data({"Uid": GUID, "PacketNumber": "42"})
    assert info3.packet_number == 42
    assert qp.parse_request_file_data({"Uid": GUID, "PacketNumber": -1}) is None
    assert qp.parse_request_file_data(GUID) is None  # bare uid, no packet field
    with pytest.raises(ValueError):
        qp.pack_request_file_data("", 0)


def test_uint64_packet_numbers():
    huge = 2**40
    info = qp.parse_request_file_data(qp.pack_request_file_data(GUID, huge))
    assert info.packet_number == huge


# --------------------------------------------------------------------------
# fileData (10)
# --------------------------------------------------------------------------


def test_file_data_roundtrip():
    chunk = bytes(range(256)) * 3
    blob = qp.pack_file_data(GUID, 5, chunk)
    info = qp.parse_file_data(blob)
    assert (info.uid, info.packet_number, info.chunk) == (GUID, 5, chunk)
    assert qp.parse_file_data(_b64(blob)).chunk == chunk
    d = qp.parse_file_data({"Uid": GUID, "PacketNumber": 5, "Data": _b64(chunk)})
    assert d.chunk == chunk
    # data_len=0 sentinel: null/absent Data parses to empty chunk
    d0 = qp.parse_file_data({"Uid": GUID, "PacketNumber": 0, "Data": None})
    assert d0.chunk == b"" and d0.packet_number == 0
    d0b = qp.parse_file_data(qp.pack_file_data(GUID, 0, b""))
    assert d0b.chunk == b""


def test_file_data_truncated_binary_none():
    blob = qp.pack_file_data(GUID, 1, b"abc")
    assert qp.parse_file_data(blob[:-2]) is None   # declared length overruns
    assert qp.parse_file_data(blob[:6]) is None    # truncated mid-header


# --------------------------------------------------------------------------
# fileFullyReceived (23) — Crypto.stringToHash equivalence
# --------------------------------------------------------------------------


def test_file_fully_received_hex_equivalence():
    raw = qp.pack_file_fully_received(GUID)
    assert len(raw) == 16
    assert raw == bytes.fromhex(GUID)          # matrix §2.4 equivalence
    assert qp.parse_file_fully_received(raw) == raw
    assert qp.parse_file_fully_received(_b64(raw)) == raw
    # mapped {Uid: hex} tolerated
    assert qp.parse_file_fully_received({"Uid": GUID}) == raw
    assert qp.parse_file_fully_received({"Uid": "zz"}) is None
    assert qp.parse_file_fully_received(b"\x00" * 15) is None  # wrong length
    assert qp.parse_file_fully_received(None) is None
    with pytest.raises(ValueError):
        qp.pack_file_fully_received("not-hex!")
    with pytest.raises(ValueError):
        qp.pack_file_fully_received("00112233")  # decodes but not 16 bytes


# --------------------------------------------------------------------------
# ReactionMessage (34)
# --------------------------------------------------------------------------


def test_reaction_pack_parse_roundtrip():
    mid = uuid.uuid4().bytes
    blob = qp.pack_reaction(mid, "👍 ok")
    info = qp.parse_reaction(blob)
    assert info.msg_id == mid and info.reaction == "👍 ok"
    assert qp.parse_reaction(_b64(blob)).reaction == "👍 ok"
    d = qp.parse_reaction({"msgId": _b64(mid), "reaction": "liked"})
    assert d.msg_id == mid and d.reaction == "liked"
    assert qp.parse_reaction({"msgId": _b64(mid)}) is None       # no reaction
    assert qp.parse_reaction({"reaction": "x"}) is None          # no id
    with pytest.raises(ValueError):
        qp.pack_reaction(b"", "x")


def test_reaction_empty_string_is_legal_payload():
    # pack_reaction only forbids an EMPTY msg_id; an empty reaction encodes fine
    mid = b"\xab" * 8
    blob = qp.pack_reaction(mid, "")
    assert qp.parse_reaction(blob).reaction == ""


def test_reaction_garbage_none():
    assert qp.parse_reaction(None) is None
    assert qp.parse_reaction(b"\x01\x00\x00\x00ab") is None  # bad length field
    assert qp.parse_reaction(object()) is None


# --------------------------------------------------------------------------
# ChatStream (53) — binary IxiBytes/IxiVarInt + mapped dict
# --------------------------------------------------------------------------


def _ixi_bytes(raw: bytes | None) -> bytes:
    """Encode IxiBytes: NULL marker 0x00 alone, else unsigned varint len + bytes."""
    if raw is None:
        return b"\x00"
    if len(raw) < 0xF8:
        return bytes([len(raw)]) + raw
    raise NotImplementedError("test inputs stay small")


def _build_chatstream_binary(mid: bytes | None, text: str, seq: int,
                            is_stream: bool) -> bytes:
    return (_ixi_bytes(mid) + _ixi_bytes(text.encode("utf-8"))
            + bytes([seq]) + bytes([1 if is_stream else 0]))


def test_chat_stream_binary_shape():
    mid = uuid.uuid4().bytes[:8]
    blob = _build_chatstream_binary(mid, "héllo stream", 4, True)
    info = qp.parse_chat_stream(blob)
    assert info.message_id == mid
    assert info.message == "héllo stream"
    assert info.sequence == 4 and info.is_stream is True
    final = _build_chatstream_binary(mid, "!", 5, False)
    assert qp.parse_chat_stream(final).is_stream is False
    # messageId encodings: mid-buffer 0x00 is a zero-length IxiBytes (b""),
    # dict null/empty is None — BOTH are "uncorrelatable" downstream
    # (ParityTracker.chat_stream ignores None OR empty ids alike).
    nul = qp.parse_chat_stream(_build_chatstream_binary(None, "x", 0, True))
    assert nul.message_id == b"" and nul.message == "x"
    dnull = qp.parse_chat_stream({"MessageId": None, "Message": "y",
                                  "Sequence": 1, "IsStream": True})
    assert dnull.message_id is None
    # base64-string shape of the same binary
    assert qp.parse_chat_stream(_b64(blob)).message == "héllo stream"


def test_chat_stream_mapped_dict_shape():
    mid = uuid.uuid4().bytes
    info = qp.parse_chat_stream({
        "MessageId": _b64(mid), "Message": "part one", "Sequence": 2,
        "IsStream": True,
    })
    assert info.message_id == mid and info.message == "part one"
    assert info.sequence == 2 and info.is_stream is True
    # lowercase/snake variants
    info2 = qp.parse_chat_stream({"messageid": _b64(mid), "message": "p",
                                  "sequence": "9", "isstream": "false"})
    assert info2.sequence == 9 and info2.is_stream is False
    # empty/garbage envelopes refuse to masquerade as messages
    assert qp.parse_chat_stream({}) is None
    assert qp.parse_chat_stream({"Message": "   "}) is None
    assert qp.parse_chat_stream(None) is None
    assert qp.parse_chat_stream(b"\xff\xff") is None  # truncated varints


def test_chat_stream_varint_tags():
    # 0xFC => u16 LE payload; 0xFD => u32; 0xFE => u64 (matrix §1.2)
    buf = _ixi_bytes(b"m") + _ixi_bytes(b"t") + b"\xfc" + struct.pack("<H", 300) + b"\x01"
    assert qp.parse_chat_stream(buf).sequence == 300
    buf32 = _ixi_bytes(b"m") + _ixi_bytes(b"t") + b"\xfd" + struct.pack("<I", 70000) + b"\x00"
    assert qp.parse_chat_stream(buf32).sequence == 70000
    # negative markers are best-effort two's-complement follow-ups
    neg = _ixi_bytes(b"m") + _ixi_bytes(b"t") + b"\xf8" + b"\x05" + b"\x01"
    assert qp.parse_chat_stream(neg).sequence == -6  # -(5+1)


# --------------------------------------------------------------------------
# message-id / avatar helpers
# --------------------------------------------------------------------------


def test_parse_message_id_shapes():
    raw = uuid.uuid4().bytes
    assert qp.parse_message_id(raw) == raw
    assert qp.parse_message_id(bytearray(raw)) == raw
    assert qp.parse_message_id(raw.hex()) == raw          # HEX-FIRST (display form)
    assert qp.parse_message_id(_b64(raw)) == raw          # base64 fallback
    assert qp.parse_message_id({"msgId": _b64(raw)}) == raw
    assert qp.parse_message_id({"messageId": raw.hex()}) == raw
    assert qp.parse_message_id({"id": raw}) == raw
    assert qp.parse_message_id({"data": _b64(raw)}) == raw
    assert qp.parse_message_id("") is None
    assert qp.parse_message_id(b"") is None
    assert qp.parse_message_id("xyz!") is None            # neither hex nor b64
    assert qp.parse_message_id(12345) is None
    assert qp.parse_message_id({"nothing": 1}) is None
    assert qp.parse_message_id(b"\x00" * 1025) is None    # >1024 cap
    assert qp.parse_message_id(b"\x01" * 1024) is not None  # boundary kept


def test_parse_avatar_bytes():
    img = b"\x89PNG\r\n\x1a\n" + b"x" * 32
    assert qp.parse_avatar_bytes(img) == img
    assert qp.parse_avatar_bytes(_b64(img)) == img
    assert qp.parse_avatar_bytes({"data": _b64(img)}) == img
    assert qp.parse_avatar_bytes({"avatar": img}) == img
    assert qp.parse_avatar_bytes({"image": _b64(img)}) == img
    assert qp.parse_avatar_bytes(None) is None
    assert qp.parse_avatar_bytes("") is None
    assert qp.parse_avatar_bytes({"other": 1}) is None