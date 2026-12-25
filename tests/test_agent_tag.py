"""Agent tag tests: GetAppProtocols (43) in, appProtocols (44) ``spixi.agent.1`` out."""

from __future__ import annotations

import asyncio
import importlib
import logging

import httpx
import pytest

import adapter as qa
from hermes_quixi import quixi_protocol as qp

PEER = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
OTHER = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"
STRANGER = "DtEbqC4VjXsnHqUYr3ZfLmKwaMPGiTov8NURxeLS5ZdAbCdEfGh"
AGENT_TAG_HEX = "010d73706978692e6167656e742e31"
TOPIC = "GetAppProtocols"


class FakeRest:
    def __init__(self, error=None):
        self.sent: list[tuple] = []
        self.error = error

    async def send_spixi_message(self, address, msg_type, data, channel=0, flags=None):
        self.sent.append((address, int(msg_type), bytes(data).hex()))
        if self.error is not None:
            raise self.error
        return {"sent": True}


class CapturingAdapter(qa.QuixiAdapter):
    def __init__(self, config):
        super().__init__(config=config)
        self.events = []

    async def handle_message(self, event):
        self.events.append(event)


def make_adapter(rest=None, **over):
    extra = {"allowed_users": [PEER, OTHER]}
    extra.update(over)
    config = qa.PlatformConfig(enabled=True, extra=extra)
    ad = CapturingAdapter(config)
    ad._settings = qa.QuixiSettings.from_config(config)
    ad._rest = rest if rest is not None else FakeRest()
    return ad


def question(sender):
    """The MQTT payload QuIXI publishes for type 43, which carries no data."""
    return {"sender": sender, "id": "cQ==", "data": {"type": 43, "channel": 0, "data": None}}


def ask(ad, *payloads):
    async def run():
        for payload in payloads:
            await ad._handle_event(TOPIC, payload)

    asyncio.run(run())


def test_pack_app_protocols_exact_bytes():
    assert qp.pack_app_protocols(["spixi.agent.1"]).hex() == AGENT_TAG_HEX
    assert qp.pack_app_protocols(["a", "č"]) == b"\x02\x01a\x02\xc4\x8d"
    assert qp.pack_app_protocols(["x" * 247])[1] == 247


@pytest.mark.parametrize("ids", [[""], ["x" * 248], ["x"] * 248])
def test_pack_app_protocols_refuses_what_one_byte_cannot_hold(ids):
    with pytest.raises(ValueError):
        qp.pack_app_protocols(ids)


def test_app_protocols_code_and_flags():
    assert qp.SpixiMessageCode.GET_APP_PROTOCOLS == 43
    assert qp.SpixiMessageCode.APP_PROTOCOLS == 44
    assert qp.SPIXI_FLAGS[44] == (True, False, False, False)


def test_topic_is_subscribed():
    assert TOPIC in qa.TOPICS


def test_allowed_sender_gets_one_answer_and_the_agent_sees_nothing():
    ad = make_adapter()
    ask(ad, question(PEER))
    assert ad._rest.sent == [(PEER, 44, AGENT_TAG_HEX)]
    assert ad.events == []


def test_request_that_reaches_quixi():
    """Through the real REST client: the exact query, with the flags Ixian-Core uses."""
    client = importlib.import_module("hermes_quixi.quixi_client")
    requests = []

    def node(request):
        requests.append(request)
        return httpx.Response(200, json={"result": {}, "error": None})

    http = httpx.AsyncClient(transport=httpx.MockTransport(node))
    ask(make_adapter(client.QuixiRestClient(client=http)), question(PEER))
    assert [request.url.path for request in requests] == ["/sendSpixiMessage"]
    assert dict(requests[0].url.params) == {
        "address": PEER, "type": "44", "data": AGENT_TAG_HEX, "channel": "0",
        "addToPendingMessages": "true", "sendToServer": "false",
        "sendPushNotification": "false", "removeAfterSending": "false",
    }


def test_second_question_waits_60_seconds_per_sender(monkeypatch):
    # A small clock value: a host that booted seconds ago must still answer the first time.
    clock = [5.0]
    monkeypatch.setattr(qa.time, "monotonic", lambda: clock[0])
    ad = make_adapter()
    ask(ad, question(PEER))
    clock[0] = 64.9
    ask(ad, question(PEER), question(PEER))
    assert len(ad._rest.sent) == 1
    ask(ad, question(OTHER))  # the limit is per sender
    assert [address for address, _, _ in ad._rest.sent] == [PEER, OTHER]
    clock[0] = 65.0  # counted from the last ANSWER, not from the last question
    ask(ad, question(PEER))
    assert [address for address, _, _ in ad._rest.sent] == [PEER, OTHER, PEER]


def test_answer_times_are_bounded(monkeypatch):
    monkeypatch.setattr(qa, "CACHE_MAX_ENTRIES", 2)
    ad = make_adapter(allow_all=True)
    ask(ad, question(PEER), question(OTHER), question(STRANGER))
    assert list(ad._agent_tag_sent) == [OTHER, STRANGER]


def test_stranger_gets_no_answer():
    ad = make_adapter()
    ask(ad, question(STRANGER))
    assert ad._rest.sent == []
    assert ad._agent_tag_sent == {}


def test_setting_off_gives_no_answer(monkeypatch):
    ad = make_adapter(agent_tag=False)
    ask(ad, question(PEER))
    assert ad._rest.sent == []
    monkeypatch.setenv("QUIXI_AGENT_TAG", "false")
    ad = make_adapter()
    ask(ad, question(PEER))
    assert ad._rest.sent == []


def test_broken_payload_raises_nothing(caplog):
    ad = make_adapter()
    with caplog.at_level(logging.INFO):
        ask(ad, None, [], "x", {}, {"sender": None}, {"sender": ["x"]}, {"sender": {"a": 1}},
            {"data": "x"})
        assert ad._rest.sent == []
        ask(ad, {"sender": PEER, "data": "x"})  # the question has no data to read
    assert len(ad._rest.sent) == 1
    assert caplog.records == []  # _handle_event logs every exception it swallows


def test_failed_send_raises_nothing_and_logs_no_address(caplog):
    client = importlib.import_module("hermes_quixi.quixi_client")
    ad = make_adapter(FakeRest(client.QuixiRestError(f"no contact {PEER}")))
    with caplog.at_level(logging.INFO):
        ask(ad, question(PEER), question(PEER))
    assert len(ad._rest.sent) == 1  # a failed answer counts for the limit
    assert "QuixiRestError" in caplog.text
    assert PEER not in caplog.text


def test_no_answer_after_disconnect(caplog):
    ad = make_adapter()
    ad._rest = None
    ask(ad, question(PEER))
    assert caplog.records == []
