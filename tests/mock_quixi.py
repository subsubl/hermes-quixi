"""Mock QuIXI node used by the hermes-quixi integration harness.

HTTP REST on 127.0.0.1:8101 (Basic auth hermes:quixi-test-pass) mimicking QuIXI qxc-0.9.4a
responses, plus a request recorder. MQTT events are published separately (mosquitto 1885).
"""
from __future__ import annotations

import base64
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

MOCK_ADDRESS = "MOCKME1111111111111111111111111111111111111111111111111111111111"
PEER_ADDRESS = "52Hm7zeCXGdQyoG5qGbDLhZPoGxGudDHwDE6r6S5o76uAHCFH4Hab8yVFYWdCdZpr"
OTHER_ADDRESS = "3u8suUJ2nsNh33CfBqtYMEVjgKrgZGxGttqqNeqwwBKFCQZ6WNikGxmTX7JRmaWEU"
AUTH = ("hermes", "quixi-test-pass")

RECORDED: list[dict] = []
LOCK = threading.Lock()


def record(method: str, params: dict) -> None:
    with LOCK:
        RECORDED.append({"method": method, "params": params, "ts": time.time()})


def requests_of(method: str) -> list[dict]:
    with LOCK:
        return [r for r in RECORDED if r["method"] == method]


def clear_requests() -> None:
    with LOCK:
        RECORDED.clear()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # quiet
        pass

    def _send(self, status: int, obj) -> None:
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        parsed = urlparse(self.path)
        params = {k: v[0] for k, v in parse_qs(parsed.query, keep_blank_values=True).items()}
        method = parsed.path.strip("/")
        if method == "__requests":
            self._send(200, RECORDED)
            return
        if method == "__clear":
            clear_requests()
            self._send(200, {"ok": True})
            return
        # auth check for everything else
        auth = self.headers.get("Authorization", "")
        import base64 as _b64
        if auth.startswith("Basic "):
            try:
                user, _, pw = _b64.b64decode(auth[6:]).decode().partition(":")
            except Exception:
                user = pw = ""
        else:
            user = pw = ""
        if (user, pw) != AUTH:
            self._send(401, {"result": None, "error": {"code": -1, "message": "Unauthorized"}})
            return
        record(method, params)

        if method == "status":
            self._send(200, {"result": {
                "Core Version": "xcore-mock", "Node Version": "qxc-mock", "Network type": "test",
                "Block Height": 1000, "Core Status": 1, "Network Block Height": 1000,
                "Network Clients": [], "Network Servers": [], "Stream Servers": [],
            }, "error": None})
        elif method == "mywallet":
            self._send(200, {"result": {MOCK_ADDRESS + "_5CQen": "5.00000000"}, "error": None})
        elif method == "contacts":
            self._send(200, {"result": [{
                "nickname": "Phone",
                "approved": True,
                "online": True,
                "state": 1,
                "handshakeStatus": 2,
                "protocolVersion": 1,
                "streamCapabilities": 15,
                "walletAddress": {"base58Address": PEER_ADDRESS},
                "lastSeenTime": int(time.time()),
            }], "error": None})
        elif method == "sendChatMessage":
            self._send(200, {"result": {"sent": True, "address": params.get("address"),
                                        "message": params.get("message")}, "error": None})
        elif method == "getLastMessages":
            self._send(200, {"result": [{
                "id": "bW9jaw==", "message": "older message", "timestamp": 1700000000,
                "localSender": False, "type": 0, "senderAddress": {"base58Address": PEER_ADDRESS},
                "channel": 0,
            }], "error": None})
        elif method in ("addContact", "acceptContact", "removeContact"):
            self._send(200, {"result": {"walletAddress": {"base58Address": params.get("address", "")},
                                        "approved": method == "acceptContact"}, "error": None})
        elif method == "sendSpixiMessage":
            data_hex = params.get("data", "")
            try:
                raw = bytes.fromhex(data_hex)
            except ValueError:
                self._send(200, {"result": None, "error": {"code": -1, "message": "bad hex data"}})
                return
            with LOCK:
                RECORDED[-1]["decoded_len"] = len(raw)
                RECORDED[-1]["decoded_b64"] = base64.b64encode(raw).decode()
            self._send(200, {"result": {"sent": True}, "error": None})
        else:
            self._send(200, {"result": None, "error": {"code": -1, "message": f"unknown method {method}"}})


def start_server(port: int = 8101):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


if __name__ == "__main__":
    srv = start_server()
    print("mock QuIXI on http://127.0.0.1:8101", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        srv.shutdown()
