"""Wire-protocol tests for hermes-quixi (quixi_protocol + opus framing).

Covers (per verification task):
- AppDataMessage encode/decode roundtrips, including the optional .NET-encoded
  ``app_id`` (``spixi.voip``) and exact wire bytes;
- truncation / malformed-input error handling;
- ``parse_app_data_message`` in BOTH shapes QuIXI's MQTT bridge emits (mapped
  dict ``{sessionId,data,appId}`` and base64 of the raw binary) plus raw bytes
  and garbage;
- ``normalize_address`` (whitespace, ``_suffix`` stripping, non-str inputs);
- Spixi opus framing (``pack_opus_frames`` / ``iter_opus_frames``): roundtrip,
  empty payload, truncated tail, zero/negative length prefixes.
"""

from __future__ import annotations

import base64
import struct

import pytest

import quixi_protocol as qp
from quixi_protocol import (
    AppDataMessage,
    SpixiMessageCode,
    decode_app_data_message,
    encode_app_data_message,
    normalize_address,
    parse_app_data_message,
)
from quixi_voice import (
    BATCH_MIN_BYTES,
    FRAME_BYTES,
    SAMPLE_RATE,
    iter_opus_frames,
    pack_opus_frames,
)

SESSION = bytes(range(16))  # 16-byte GUID stand-in


# --------------------------------------------------------------------------
# AppDataMessage encode/decode
# --------------------------------------------------------------------------


def test_roundtrip_session_data_appid():
    msg = AppDataMessage(session_id=SESSION, data=b"opus|amrwb", app_id="spixi.voip")
    out = decode_app_data_message(encode_app_data_message(msg))
    assert out.session_id == SESSION
    assert out.data == b"opus|amrwb"
    assert out.app_id == "spixi.voip"


def test_roundtrip_without_appid_has_no_trailing_bytes():
    msg = AppDataMessage(session_id=SESSION, data=b"opus")
    raw = encode_app_data_message(msg)
    out = decode_app_data_message(raw)
    assert out.session_id == SESSION
    assert out.data == b"opus"
    assert out.app_id is None
    # exact wire size: 1 + 16 + 4 + 4
    assert len(raw) == 25


def test_roundtrip_empty_fields():
    for msg in (
        AppDataMessage(),
        AppDataMessage(session_id=None, data=None, app_id=None),
    ):
        out = decode_app_data_message(encode_app_data_message(msg))
        assert out.session_id is None
        assert out.data is None
        assert out.app_id is None


def test_roundtrip_no_session():
    msg = AppDataMessage(session_id=None, data=b"payload", app_id=None)
    raw = encode_app_data_message(msg)
    assert raw[0] == 0  # session length byte
    out = decode_app_data_message(raw)
    assert out.session_id is None
    assert out.data == b"payload"


def test_exact_wire_bytes():
    """Pin the Ixian-Core AppDataMessage layout byte-for-byte."""
    msg = AppDataMessage(session_id=b"\x01\x02", data=b"\x03\x04", app_id="voip")
    raw = encode_app_data_message(msg)
    expected = (
        b"\x02"          # session length
        b"\x01\x02"      # session id
        + struct.pack("<i", 2)  # int32 LE data length
        + b"\x03\x04"    # data
        + b"\x04voip"    # .NET string: 7-bit length prefix + UTF-8
    )
    assert raw == expected
    assert decode_app_data_message(raw) == msg


def test_dotnet_string_multibyte_length_prefix():
    """app_id longer than 127 bytes uses the 7-bit encoded length form."""
    long_id = "x" * 200
    msg = AppDataMessage(session_id=SESSION, data=None, app_id=long_id)
    raw = encode_app_data_message(msg)
    # 200 = 0b11001000 -> first prefix byte (200 & 0x7F) | 0x80, then 200 >> 7
    assert raw[-202] == (200 & 0x7F) | 0x80
    assert raw[-201] == 200 >> 7
    out = decode_app_data_message(raw)
    assert out.app_id == long_id
    assert out.session_id == SESSION
    assert out.data is None


def test_dotnet_string_utf8():
    msg = AppDataMessage(session_id=SESSION, app_id="spïxi·voïü")
    out = decode_app_data_message(encode_app_data_message(msg))
    assert out.app_id == "spïxi·voïü"


def test_encode_rejects_oversized_session_id():
    with pytest.raises(ValueError):
        encode_app_data_message(AppDataMessage(session_id=b"\x00" * 256, data=b"x"))


@pytest.mark.parametrize(
    "raw,match",
    [
        (b"", "too short"),
        (b"\x01\x02", "too short"),
        (b"\x02\x01\x02\x03\x04", "truncated data length"),  # session ok, int32 cut off
        (b"\x00" + struct.pack("<i", -1), "negative data length"),
        (b"\x00" + struct.pack("<i", 10) + b"ab", "truncated data payload"),
        (b"\x01\x41" + struct.pack("<i", 0) + b"\x05ab", "truncated .NET string"),
    ],
)
def test_decode_rejects_truncated_or_malformed(raw, match):
    with pytest.raises(ValueError, match=match):
        decode_app_data_message(raw)


def test_decode_trailing_garbage_after_appid_is_ignored():
    """The decoder reads app_id when trailing bytes remain; extra bytes past a
    complete .NET string are tolerated (offset stays within the buffer)."""
    raw = encode_app_data_message(AppDataMessage(session_id=SESSION, app_id="voip"))
    out = decode_app_data_message(raw + b"\x00")
    assert out.app_id == "voip"


# --------------------------------------------------------------------------
# parse_app_data_message — both MQTT bridge shapes + robustness
# --------------------------------------------------------------------------


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def test_parse_dict_shape_mapped_appdata():
    """QuIXI maps appData (21) to the AppDataMessage object: Newtonsoft emits
    {sessionId, data, appId} with base64 byte[] fields."""
    value = {
        "sessionId": _b64(SESSION),
        "data": _b64(b"opus-payload"),
        "appId": "spixi.voip",
    }
    out = parse_app_data_message(value)
    assert isinstance(out, AppDataMessage)
    assert out.session_id == SESSION
    assert out.data == b"opus-payload"
    assert out.app_id == "spixi.voip"


def test_parse_dict_shape_null_appid():
    value = {"sessionId": _b64(SESSION), "data": _b64(b"x"), "appId": None}
    out = parse_app_data_message(value)
    assert out.session_id == SESSION
    assert out.data == b"x"
    assert out.app_id is None


def test_parse_dict_shape_nonstring_appid_coerced():
    value = {"sessionId": _b64(SESSION), "data": None, "appId": 42}
    out = parse_app_data_message(value)
    assert out.app_id == "42"


def test_parse_dict_shape_missing_fields():
    out = parse_app_data_message({"sessionId": _b64(SESSION)})
    assert out.session_id == SESSION
    assert out.data is None
    assert out.app_id is None


def test_parse_dict_shape_unrecognizable_returns_none():
    assert parse_app_data_message({"foo": "bar"}) is None
    assert parse_app_data_message({}) is None


def test_parse_dict_shape_invalid_base64_field_returns_none_for_that_field():
    out = parse_app_data_message({"sessionId": "not base64!!", "data": _b64(b"ok")})
    assert out.session_id is None
    assert out.data == b"ok"


def test_parse_b64_string_shape_raw_binary():
    """Unmapped message types (AppRequest/Accept/Reject/EndSession) carry
    data.data as base64 of the raw AppDataMessage binary."""
    msg = AppDataMessage(session_id=SESSION, data=b"opus|amrwb", app_id="spixi.voip")
    out = parse_app_data_message(_b64(encode_app_data_message(msg)))
    assert out.session_id == SESSION
    assert out.data == b"opus|amrwb"
    assert out.app_id == "spixi.voip"


def test_parse_raw_bytes_shape():
    msg = AppDataMessage(session_id=SESSION, data=b"opus")
    out = parse_app_data_message(encode_app_data_message(msg))
    assert out.session_id == SESSION
    assert out.data == b"opus"


def test_parse_rejects_junk_without_raising():
    assert parse_app_data_message(None) is None
    assert parse_app_data_message("") is None
    assert parse_app_data_message("   ") is None
    assert parse_app_data_message("!!!not-base64!!!") is None
    assert parse_app_data_message(12345) is None
    assert parse_app_data_message([1, 2, 3]) is None
    # base64 that decodes to a truncated AppDataMessage
    assert parse_app_data_message(_b64(b"\x05\x01\x02")) is None


def test_parse_voip_call_request_roundtrip():
    """The exact AppRequest payload shape used by the e2e flow."""
    msg = AppDataMessage(session_id=SESSION, data=b"opus|amrwb", app_id="spixi.voip")
    parsed = parse_app_data_message(_b64(encode_app_data_message(msg)))
    assert parsed.app_id == "spixi.voip"
    codecs = (parsed.data or b"").decode("utf-8").split("|")
    assert "opus" in codecs


# --------------------------------------------------------------------------
# normalize_address
# --------------------------------------------------------------------------


def test_normalize_address_plain():
    addr = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
    assert normalize_address(addr) == addr


def test_normalize_address_strips_whitespace():
    assert normalize_address("  abc123  ") == "abc123"


def test_normalize_address_strips_checksum_suffix():
    assert normalize_address("abc123_5CQen") == "abc123"
    assert normalize_address("abc123_suffix") == "abc123"
    assert normalize_address(" abc123_suffixed ") == "abc123"


def test_normalize_address_empty_and_none():
    assert normalize_address(None) == ""
    assert normalize_address("") == ""
    assert normalize_address("   ") == ""


def test_normalize_address_nonstring():
    assert normalize_address(12345) == "12345"


# --------------------------------------------------------------------------
# Spixi opus framing (wire form shared with Spixi VoIP/OpusEncoder.cs)
# --------------------------------------------------------------------------


def test_framing_constants():
    assert SAMPLE_RATE == 16000
    assert FRAME_BYTES == 640  # 20 ms of s16le mono
    assert BATCH_MIN_BYTES == 150


def test_pack_iter_roundtrip():
    frames = [b"\x01\x02\x03", b"\xde\xad\xbe\xef" * 20, b"\x00", bytes([0xFF]) * 2]
    packed = pack_opus_frames(frames)
    assert list(iter_opus_frames(packed)) == frames


def test_pack_length_prefix_is_le_int16():
    packed = pack_opus_frames([b"ab", b"cdefg"])
    assert packed == struct.pack("<h", 2) + b"ab" + struct.pack("<h", 5) + b"cdefg"


def test_iter_empty_payload():
    assert list(iter_opus_frames(b"")) == []


def test_iter_stops_at_truncated_tail():
    """Spixi's decoder loop: continue while offset+2 <= len and offset+size <=
    len, else break — a truncated final frame is dropped, earlier ones kept."""
    good = pack_opus_frames([b"hello"])
    truncated = good + struct.pack("<h", 5) + b"ab"  # claims 5, has 2
    assert list(iter_opus_frames(truncated)) == [b"hello"]


def test_iter_stops_at_zero_or_negative_size():
    payload = struct.pack("<h", 2) + b"ab" + struct.pack("<h", 0) + b"cd"
    assert list(iter_opus_frames(payload)) == [b"ab"]
    payload_neg = struct.pack("<h", -1) + b"anything"
    assert list(iter_opus_frames(payload_neg)) == []


def test_iter_dangling_length_prefix_dropped():
    assert list(iter_opus_frames(struct.pack("<h", 3))) == []  # no room for size+bytes


# --------------------------------------------------------------------------
# message codes + flag sets referenced by the adapter/client
# --------------------------------------------------------------------------


def test_spixi_message_codes():
    assert SpixiMessageCode.CHAT == 0
    assert SpixiMessageCode.APP_DATA == 21
    assert SpixiMessageCode.APP_REQUEST == 22
    assert SpixiMessageCode.APP_REQUEST_ACCEPT == 28
    assert SpixiMessageCode.APP_REQUEST_REJECT == 29
    assert SpixiMessageCode.APP_END_SESSION == 31
    assert SpixiMessageCode.REQUEST_ADD2 == 40


def test_spixi_flag_sets():
    assert qp.SPIXI_FLAGS[22] == (True, True, True, False)   # appRequest
    assert qp.SPIXI_FLAGS[28] == (True, False, False, False)  # accept
    assert qp.SPIXI_FLAGS[29] == (True, True, True, False)   # reject
    assert qp.SPIXI_FLAGS[21] == (False, False, False, True)  # appData
    assert qp.SPIXI_FLAGS[31] == (True, True, False, False)  # endSession


def test_bool_param_quixi_bool_parse_form():
    assert qp.bool_param(True) == "true"
    assert qp.bool_param(False) == "false"
    assert qp.hex_encode(b"\x01\xff") == "01ff"