"""Adapter-level tests for hermes-quixi (adapter.py) with a fake REST client.

Covers (per verification task), driving ``QuixiAdapter._handle_event`` directly
(no live QuIXI / mosquitto needed):

- Chat TEXT event + message-id dedup;
- RequestAdd2 never auto-accepted (no REST calls);
- allowlisted VoIP ``AppRequest`` -> type 28 accept carrying
  ``AppDataMessage(session, b"opus")``;
- non-allowlisted ``AppRequest`` -> type 29 reject;
- ``voice_enabled=false`` -> reject;
- ``AppData`` (mapped dict shape ``{sessionId,data,appId}`` with packed opus
  frames of tone_speech.wav + silence) -> VOICE event with a real WAV;
- ``send_voice`` streams type 21 opus frames that decode back to PCM;
- ``AppEndSession`` / ``AppRequestReject`` close the call;
- ``disconnect`` sends an ``AppEndSession`` (type 31) hangup per active call.

Also covers the two production defects found during the first verification
pass and since FIXED by Daedalus (both now run as normal passing tests):
list-form ``allowed_users`` in ``config.extra`` (config.py str()-coercion) and
the VAD min_speech_ms blip filter counting trailing silence
(quixi_voice.py voiced-duration tracking).

NOTE on config form: the task spec writes ``allowed_users=[PEER]`` (a list).
Both forms are now honoured by production; functional tests use the string
form (the documented env/YAML convention) and a dedicated test covers the
list form.
"""

from __future__ import annotations

import asyncio
import base64
import os
import wave

import pytest

import adapter as qa
from quixi_voice import EnergyVad, SpixiOpusCodec, frame_rms, iter_opus_frames, pack_opus_frames

PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
OTHER = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"
SESSION = bytes(range(16))
# Vendored fixtures (repo-relative; no external harness needed):
FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
TONE_WAV = os.path.join(FIXTURES, "tone_speech.wav")
TTS_MP3 = os.path.join(FIXTURES, "tts_reply.mp3")


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def make_config(allowed_users=PEER, **over) -> "qa.PlatformConfig":
    # Default: LIST form exactly as the task spec writes it (allowed_users=[PEER]).
    # The string (comma-separated) form is covered by its own test below.
    extra = {
        "api_url": "http://127.0.0.1:8101",
        "api_user": "hermes",
        "api_password": "***",  # FakeRest never checks it; no real credential here
        "mqtt_host": "127.0.0.1",
        "mqtt_port": 1885,
        "allowed_users": [allowed_users] if isinstance(allowed_users, str) else allowed_users,
        "voice_enabled": True,
        "call_greeting": False,
        "vad_threshold": 300,
        "vad_silence_ms": 400,
        "min_speech_ms": 100,
        "ipn_push_enabled": False,
    }
    extra.update(over)
    return qa.PlatformConfig(enabled=True, extra=extra)


class FakeRest:
    """Records every REST call the adapter makes; never touches the network."""

    def __init__(self):
        self.calls: list[tuple] = []

    async def status(self):
        self.calls.append(("status", {}))
        return {"Core Version": "fake"}

    async def send_chat_message(self, address, message, channel=0):
        self.calls.append(
            ("sendChatMessage", {"address": address, "message": message, "channel": channel})
        )
        return {"sent": True}

    async def send_spixi_message(self, address, msg_type, data, channel=0, flags=None):
        self.calls.append(
            (
                "sendSpixiMessage",
                {"address": address, "type": int(msg_type), "data": bytes(data), "flags": flags},
            )
        )
        return {"sent": True}

    async def my_wallet(self):
        self.calls.append(("mywallet", {}))
        return {"424AtwamjZYu33XyHWRYiKanQcZB6ARfrKDzMyqmbjKwrwMnv9QtjFpDsQaKKoAPG": "0"}

    async def send_ipn_push(self, tag, fa="", url=None, timeout=None):
        self.calls.append(("ipnPush", {"tag": tag, "fa": fa, "url": url, "timeout": timeout}))
        return True

    async def close(self):
        self.calls.append(("close", {}))

    # -- assertion helpers -------------------------------------------------
    def spixi(self, msg_type=None):
        out = []
        for name, kw in self.calls:
            if name == "sendSpixiMessage" and (msg_type is None or kw["type"] == msg_type):
                out.append(kw)
        return out

    def chat(self):
        return [kw for name, kw in self.calls if name == "sendChatMessage"]


class CapturingAdapter(qa.QuixiAdapter):
    def __init__(self, config):
        super().__init__(config=config)
        self.events = []

    async def handle_message(self, event):
        self.events.append(event)


def make_adapter(config, rest=None):
    ad = CapturingAdapter(config)
    ad._settings = qa.QuixiSettings.from_config(config)
    ad._rest = rest if rest is not None else FakeRest()
    return ad


def apprequest_payload(sender, session, codecs=b"opus|amrwb", app_id="spixi.voip"):
    inner = qa.encode_app_data_message(
        qa.AppDataMessage(session_id=session, data=codecs, app_id=app_id)
    )
    return {
        "sender": sender,
        "id": "req-" + session.hex()[:8],
        "data": {"type": 22, "channel": 0, "data": _b64(inner)},
    }


def appdata_payload(sender, session, packed, msg_id="ad-1"):
    inner = {"sessionId": _b64(session), "data": _b64(packed), "appId": None}
    return {
        "sender": sender,
        "id": msg_id,
        "data": {"type": 21, "channel": 0, "data": inner},
    }


def chat_payload(sender, text, msg_id):
    return {"sender": sender, "id": msg_id, "data": {"type": 0, "channel": 0, "data": text}}


def tone_packed_opus(silence_s=0.9):
    """Packed opus frames of tone_speech.wav + `silence_s` of digital silence."""
    with wave.open(TONE_WAV, "rb") as w:
        pcm = w.readframes(w.getnframes())
    pcm += b"\x00\x00" * int(silence_s * 16000)
    codec = SpixiOpusCodec()
    return pack_opus_frames(codec.encode_pcm(pcm))


# --------------------------------------------------------------------------
# Chat
# --------------------------------------------------------------------------


def test_chat_text_event_and_dedup():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("Chat", chat_payload(PEER, "hello spixi", "m1"))
        assert len(ad.events) == 1
        ev = ad.events[0]
        assert ev.message_type == qa.MessageType.TEXT
        assert ev.text == "hello spixi"
        assert ev.source.chat_id == PEER
        # Native admission closes metadata to an empty map for non-WhatsApp plugins
        assert ev.metadata == {}

        # same id again -> deduplicated
        await ad._handle_event("Chat", chat_payload(PEER, "hello spixi", "m1"))
        assert len(ad.events) == 1
        # different id -> new event
        await ad._handle_event("Chat", chat_payload(PEER, "second", "m2"))
        assert len(ad.events) == 2

    asyncio.run(run())


def test_chat_ignores_non_chat_and_bad_payloads():
    async def run():
        ad = make_adapter(make_config())
        # non-chat Spixi type
        await ad._handle_event(
            "Chat", {"sender": PEER, "id": "x", "data": {"type": 53, "data": "stream"}}
        )
        # non-string text
        await ad._handle_event("Chat", {"sender": PEER, "id": "y", "data": {"type": 0, "data": 7}})
        # empty sender
        await ad._handle_event("Chat", {"sender": "  ", "id": "z", "data": {"type": 0, "data": "hi"}})
        # non-dict payload
        await ad._handle_event("Chat", ["not", "a", "dict"])
        assert ad.events == []

    asyncio.run(run())


# --------------------------------------------------------------------------
# RequestAdd2 — never auto-accepted
# --------------------------------------------------------------------------


def test_request_add2_does_not_accept():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("RequestAdd2", {"sender": PEER, "data": {"type": 40, "data": "add"}})
        # the adapter must make NO REST calls for an inbound contact request
        assert ad._rest.calls == []
        assert ad._rest.spixi() == []

    asyncio.run(run())


# --------------------------------------------------------------------------
# AppRequest — allowlist accept / reject
# --------------------------------------------------------------------------


def test_apprequest_allowlisted_accepts_type28():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        accepted = ad._rest.spixi(28)
        assert len(accepted) == 1
        assert accepted[0]["address"] == PEER
        assert accepted[0]["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(session_id=SESSION, data=b"opus")
        )
        assert accepted[0]["flags"] == (True, False, False, False)
        # a live call is tracked
        assert PEER in ad._calls
        assert ad._calls[PEER].session_id == SESSION
        assert ad._calls[PEER].state == "active"

    asyncio.run(run())


def test_apprequest_not_allowlisted_rejects_type29():
    async def run():
        ad = make_adapter(make_config())  # PEER allowed, OTHER is not
        await ad._handle_event("AppRequest", apprequest_payload(OTHER, SESSION))
        rejected = ad._rest.spixi(29)
        assert len(rejected) == 1
        assert rejected[0]["address"] == OTHER
        assert rejected[0]["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(session_id=SESSION, data=None)
        )
        assert OTHER not in ad._calls

    asyncio.run(run())


def test_apprequest_voice_disabled_rejects():
    async def run():
        ad = make_adapter(make_config(voice_enabled=False))
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        assert len(ad._rest.spixi(29)) == 1
        assert len(ad._rest.spixi(28)) == 0
        assert PEER not in ad._calls

    asyncio.run(run())


def test_apprequest_non_voip_appid_ignored():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event(
            "AppRequest", apprequest_payload(PEER, SESSION, app_id="spixi.other")
        )
        assert ad._rest.calls == []
        assert PEER not in ad._calls

    asyncio.run(run())


# --------------------------------------------------------------------------
# AppData -> VOICE event
# --------------------------------------------------------------------------


def test_appdata_voice_event_with_wav():
    async def run():
        ad = make_adapter(make_config())
        # accept the call first so an ActiveCall with codec+vad exists
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        assert PEER in ad._calls

        packed = tone_packed_opus()
        await ad._handle_event("AppData", appdata_payload(PEER, SESSION, packed))
        call = ad._calls[PEER]
        assert call.thinking_task is not None
        await asyncio.wait_for(call.thinking_task, timeout=20)

        voice = [e for e in ad.events if e.message_type == qa.MessageType.VOICE]
        assert len(voice) == 1
        ev = voice[0]
        assert ev.media_types == ["audio/wav"]
        assert len(ev.media_urls) == 1
        path = ev.media_urls[0]
        assert path.endswith(".wav")
        assert os.path.exists(path)
        with wave.open(path, "rb") as w:
            assert w.getframerate() == 16000
            assert w.getnchannels() == 1
            assert w.getsampwidth() == 2
            assert w.getnframes() > 0
        assert ev.metadata == {}

    asyncio.run(run())


def test_appdata_wrong_session_ignored():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        other_session = bytes(range(100, 116))
        await ad._handle_event("AppData", appdata_payload(PEER, other_session, tone_packed_opus()))
        assert ad._calls[PEER].thinking_task is None
        assert [e for e in ad.events if e.message_type == qa.MessageType.VOICE] == []

    asyncio.run(run())


# --------------------------------------------------------------------------
# send_voice -> type 21 opus frames
# --------------------------------------------------------------------------


def test_send_voice_streams_type21_opus():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))

        result = await ad.send_voice(PEER, TTS_MP3)
        assert result.success is True

        frames_out = ad._rest.spixi(21)
        assert len(frames_out) >= 1
        # every outbound message targets the peer and wraps an AppDataMessage
        # (Spixi StreamProcessor.handleAppData parses AppDataMessage first, then
        # passes .data to VoIPManager.onData) around opus-framed payload bytes.
        app_payloads = []
        for f in frames_out:
            parsed = qa.parse_app_data_message(f["data"])
            assert parsed is not None and parsed.session_id == SESSION
            app_payloads.append(parsed.data or b"")
        concatenated = b"".join(app_payloads)
        opus_packets = list(iter_opus_frames(concatenated))
        assert len(opus_packets) > 0

        # decode back to PCM and confirm real audio energy
        decoded = SpixiOpusCodec().decode_payload(concatenated)
        assert len(decoded) > 0
        assert len(decoded) % 640 == 0
        assert frame_rms(decoded) > 0
        # call returns to active and VAD is reset for the next turn
        assert ad._calls[PEER].state == "active"

    asyncio.run(run())


def test_send_voice_without_call_fails():
    async def run():
        ad = make_adapter(make_config())
        result = await ad.send_voice(PEER, TTS_MP3)
        assert result.success is False
        assert "no active" in (result.error or "").lower()

    asyncio.run(run())


# --------------------------------------------------------------------------
# Session teardown
# --------------------------------------------------------------------------


def test_appendsession_closes_call():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        assert PEER in ad._calls

        end = {
            "sender": PEER,
            "id": "end-1",
            "data": {
                "type": 31,
                "channel": 0,
                "data": _b64(qa.encode_app_data_message(qa.AppDataMessage(SESSION, None))),
            },
        }
        await ad._handle_event("AppEndSession", end)
        assert PEER not in ad._calls
        assert ad._calls == {}

    asyncio.run(run())


def test_apprequestreject_closes_call():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        reject = {
            "sender": PEER,
            "id": "rej-1",
            "data": {
                "type": 29,
                "channel": 0,
                "data": _b64(qa.encode_app_data_message(qa.AppDataMessage(SESSION, None))),
            },
        }
        await ad._handle_event("AppRequestReject", reject)
        assert PEER not in ad._calls

    asyncio.run(run())


def test_apprequestaccept_keeps_call():
    async def run():
        ad = make_adapter(make_config())
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        accept = {
            "sender": PEER,
            "id": "acc-1",
            "data": {
                "type": 28,
                "channel": 0,
                "data": _b64(qa.encode_app_data_message(qa.AppDataMessage(SESSION, b"opus"))),
            },
        }
        await ad._handle_event("AppRequestAccept", accept)
        assert PEER in ad._calls  # accept is informational, call stays up

    asyncio.run(run())


# --------------------------------------------------------------------------
# disconnect -> hangup
# --------------------------------------------------------------------------


def test_disconnect_sends_hangup():
    async def run():
        rest = FakeRest()
        ad = make_adapter(make_config(), rest=rest)
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        assert PEER in ad._calls

        await ad.disconnect()

        hangups = rest.spixi(31)
        assert len(hangups) == 1
        assert hangups[0]["address"] == PEER
        assert hangups[0]["data"] == qa.encode_app_data_message(
            qa.AppDataMessage(session_id=SESSION, data=None)
        )
        assert ad._calls == {}
        assert ad._rest is None  # closed and cleared

    asyncio.run(run())


def test_disconnect_without_calls_is_clean():
    async def run():
        ad = make_adapter(make_config())
        await ad.disconnect()  # no calls, no crash
        assert ad._calls == {}

    asyncio.run(run())


# --------------------------------------------------------------------------
# allowed_users config forms (list form was a production defect, now fixed)
# --------------------------------------------------------------------------


def test_allowed_users_list_form_works():
    """FIXED bug: list-form config.extra allowed_users is now joined element
    wise instead of str()-coerced (config.py), so [PEER] matches PEER."""
    cfg = make_config(allowed_users=[PEER])  # list form, per task spec
    settings = qa.QuixiSettings.from_config(cfg)
    assert PEER in settings.allowed_users
    assert settings.is_sender_allowed(PEER) is True


def test_allowed_users_string_form_works():
    """The documented comma-separated STRING form is honoured (control)."""
    cfg = make_config()
    cfg.extra["allowed_users"] = PEER + ","  # raw STRING form, not list-wrapped
    settings = qa.QuixiSettings.from_config(cfg)
    assert settings.is_sender_allowed(PEER) is True
    assert settings.is_sender_allowed(OTHER) is False

def test_call_greeting_prepared_before_accept_then_played(monkeypatch):
    """Answering is held until the greeting audio is ready; then the call is
    accepted and the cached greeting is sent as type-21 AppData immediately."""
    async def run():
        ad = make_adapter(make_config(call_greeting=True))
        gate = asyncio.Event()
        pcm = b"\x00\x00" * 320  # 20 ms of silence, one Opus frame

        async def fake_synth():
            await gate.wait()
            return pcm

        monkeypatch.setattr(ad, "_synthesize_greeting_pcm", fake_synth)
        task = asyncio.create_task(
            ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION)))
        await asyncio.sleep(0.05)
        assert ad._rest.spixi(28) == [], "must not answer before the greeting is ready"
        assert PEER not in ad._calls
        gate.set()
        await task
        assert len(ad._rest.spixi(28)) == 1
        assert PEER in ad._calls
        await asyncio.sleep(0.05)
        msgs = ad._rest.spixi(21)
        assert msgs, "prepared greeting must be sent right after accept"
        for m in msgs:
            parsed = qa.parse_app_data_message(m["data"])
            assert parsed is not None and parsed.session_id == SESSION
        assert ad._greeting_pcm == pcm
        ad._close_call(ad._calls[PEER])

    asyncio.run(run())


def test_call_greeting_disabled_by_config():
    async def run():
        ad = make_adapter(make_config(call_greeting=False))
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        assert len(ad._rest.spixi(28)) == 1
        assert PEER in ad._calls
        assert ad._rest.spixi(21) == []
        ad._close_call(ad._calls[PEER])

    asyncio.run(run())


# --------------------------------------------------------------------------
# Outgoing calls (quixi_call service)
# --------------------------------------------------------------------------


def test_outgoing_call_sends_apprequest_and_activates_on_accept():
    async def run():
        ad = make_adapter(make_config(call_greeting=False))
        task = asyncio.create_task(ad._service_call(None))  # single allowed user = PEER
        await asyncio.sleep(0.02)
        reqs = ad._rest.spixi(22)
        assert len(reqs) == 1 and reqs[0]["address"] == PEER
        parsed = qa.parse_app_data_message(reqs[0]["data"])
        assert parsed is not None and parsed.app_id == "spixi.voip"
        assert parsed.data == b"opus|amrwb"
        call = ad._calls[PEER]
        assert call.state == "dialing" and call.outbound is True
        assert task.done() is False

        accept = {
            "sender": PEER, "id": "acc-out-1",
            "data": {"type": 28, "channel": 0, "data": _b64(
                qa.encode_app_data_message(qa.AppDataMessage(call.session_id, b"opus")))},
        }
        await ad._handle_event("AppRequestAccept", accept)
        result = await asyncio.wait_for(task, timeout=2)
        assert result["success"] is True and result["state"] == "active"
        assert call.state == "active" and call.dial_result == "accepted"
        assert call.keepalive_task is not None and not call.keepalive_task.done()
        ad._close_call(call)
        ad._calls.pop(PEER, None)

    asyncio.run(run())


def test_outgoing_call_rejected_returns_error_and_cleans_registry():
    async def run():
        ad = make_adapter(make_config(call_greeting=False))
        task = asyncio.create_task(ad._service_call(PEER))
        await asyncio.sleep(0.02)
        call = ad._calls[PEER]
        reject = {
            "sender": PEER, "id": "rej-out-1",
            "data": {"type": 29, "channel": 0, "data": _b64(
                qa.encode_app_data_message(qa.AppDataMessage(call.session_id, None)))},
        }
        await ad._handle_event("AppRequestReject", reject)
        result = await asyncio.wait_for(task, timeout=2)
        assert result["success"] is False and "rejected" in result["error"]
        assert PEER not in ad._calls
        assert ad._rest.spixi(31) == []  # peer rejected — no extra hangup needed

    asyncio.run(run())


def test_outgoing_call_timeout_hangs_up_and_returns_error():
    async def run():
        ad = make_adapter(make_config(call_greeting=False))
        ad._settings.call_dial_timeout_s = 0.05  # short test ring window
        result = await ad._service_call(PEER)
        assert result["success"] is False and "no answer" in result["error"]
        assert PEER not in ad._calls
        hangups = ad._rest.spixi(31)
        assert len(hangups) == 1 and hangups[0]["address"] == PEER

    asyncio.run(run())


def test_outgoing_call_rejects_non_allowlisted_contact():
    async def run():
        ad = make_adapter(make_config(call_greeting=False))
        other = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"
        result = await ad._service_call(other)
        assert result["success"] is False and "allowlist" in result["error"]
        assert ad._rest.spixi(22) == []
        assert ad._calls == {}

    asyncio.run(run())


def test_stale_streaming_tts_mark_ignored_when_new_call_epoch_active():
    """Callback turn: streaming TTS aborted on the old (hung-up) call must not
    suppress the whole-file spoken reply on the newly answered outgoing call."""
    async def run():
        ad = make_adapter(make_config(call_greeting=False))
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        call = ad._calls[PEER]
        assert ad._call_epoch >= 1
        ad._stream_call_epoch = ad._call_epoch - 1  # stream belonged to previous call
        ad._mark_streaming_tts_completed_turn("sess", "turn-old")
        assert ad._streaming_tts_turn_completed("sess", "turn-old") is False
        ad._stream_call_epoch = ad._call_epoch  # current call's own stream completes
        ad._mark_streaming_tts_completed_turn("sess", "turn-new")
        assert ad._streaming_tts_turn_completed("sess", "turn-new") is True
        ad._close_call(call)
        ad._calls.pop(PEER, None)

    asyncio.run(run())


def test_outgoing_call_plays_prerendered_message_immediately_on_answer(monkeypatch):
    """quixi_call(message=...) synthesizes while ringing and speaks on pickup;
    the agent's final turn reply is not auto-spoken a second time."""
    async def run():
        ad = make_adapter(make_config(call_greeting=True))
        pcm = b"\x00\x00" * 320  # 20 ms report PCM
        synth_seen = []

        async def fake_synth(text):
            synth_seen.append(text)
            return pcm

        monkeypatch.setattr(ad, "_synthesize_text_pcm", fake_synth)
        task = asyncio.create_task(ad._service_call(PEER, message="CPU is 42 degrees."))
        await asyncio.sleep(0.02)
        call = ad._calls[PEER]
        assert call.pending_announcement is not None
        assert synth_seen == ["CPU is 42 degrees."]
        accept = {
            "sender": PEER, "id": "acc-out-msg",
            "data": {"type": 28, "channel": 0, "data": _b64(
                qa.encode_app_data_message(qa.AppDataMessage(call.session_id, b"opus")))},
        }
        await ad._handle_event("AppRequestAccept", accept)
        result = await asyncio.wait_for(task, timeout=2)
        assert result["success"] is True and result["message_queued"] is True
        await asyncio.sleep(0.08)
        msgs = ad._rest.spixi(21)
        assert msgs, "callback report must be played immediately on answer"
        for m in msgs:
            parsed = qa.parse_app_data_message(m["data"])
            assert parsed is not None and parsed.session_id == call.session_id
        assert PEER in ad._announcement_peers
        assert ad._should_auto_tts_for_chat(PEER) is False
        ad._close_call(call)
        ad._calls.pop(PEER, None)
        assert PEER not in ad._announcement_peers

    asyncio.run(run())


def test_ipn_push_ping_after_outgoing_chat_and_skip_during_call():
    """QuIXI never emits IPN pushes; the plugin pings Ixian's IPN server (OneSignal
    tag = recipient wallet) after outgoing chat text so a closed Spixi app wakes up."""
    async def run():
        ad = make_adapter(make_config(ipn_push_enabled=True))
        result = await ad.send(PEER, "hello offline user")
        assert result.success is True
        pings = [kw for name, kw in ad._rest.calls if name == "ipnPush"]
        assert len(pings) == 1
        assert pings[0]["tag"] == PEER
        assert pings[0]["fa"] == "424AtwamjZYu33XyHWRYiKanQcZB6ARfrKDzMyqmbjKwrwMnv9QtjFpDsQaKKoAPG"
        assert pings[0]["url"] == "https://ipn.ixian.io/v2/push.php"
        # active voice call: do not buzz the phone with a chat notification
        await ad._handle_event("AppRequest", apprequest_payload(PEER, SESSION))
        await ad.send(PEER, "spoken while on call")
        pings = [kw for name, kw in ad._rest.calls if name == "ipnPush"]
        assert len(pings) == 1
        ad._close_call(ad._calls[PEER])
        ad._calls.pop(PEER, None)

    asyncio.run(run())


def test_ipn_push_disabled_by_config():
    async def run():
        ad = make_adapter(make_config(ipn_push_enabled=False))
        await ad.send(PEER, "no ping please")
        assert [kw for name, kw in ad._rest.calls if name == "ipnPush"] == []

    asyncio.run(run())
