#!/usr/bin/env python3
"""Smoke test of the hermes-quixi plugin against the REAL QuIXI testnet node.

Connects QuixiAdapter (REST http://127.0.0.1:8001 + MQTT 127.0.0.1:1883),
asserts connect() returns True, exercises the quixi_status / quixi_contacts
tool handlers against the live node via the QUIXI_API_* env vars, then
disconnects cleanly.

Usage:
    python scripts/smoke_real_node.py <api_password>

The password is taken from argv so no credential literal lives in the repo.
Read-only endpoints only: no messages are sent, no contacts mutated.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
PLUGIN_ROOT = os.path.dirname(HERE)


def _find_hermes_core() -> str:
    """Locate a Hermes core checkout portably.

    Order: ``$HERMES_AGENT_DIR`` -> ``~/.hermes/hermes-agent`` ->
    ``<repo>/../hermes-agent`` -> ``/opt/hermes-agent``. A candidate must
    contain ``gateway/config.py``; otherwise exit with a clear message
    naming every location tried.
    """
    candidates = []
    env_dir = os.environ.get("HERMES_AGENT_DIR")
    if env_dir:
        candidates.append(os.path.expanduser(env_dir))
    candidates.append(os.path.expanduser("~/.hermes/hermes-agent"))
    candidates.append(os.path.join(PLUGIN_ROOT, "..", "hermes-agent"))
    candidates.append("/opt/hermes-agent")
    tried = []
    for cand in candidates:
        if not cand:
            continue
        cand = os.path.realpath(cand)
        if cand in tried:
            continue
        tried.append(cand)
        if os.path.isfile(os.path.join(cand, "gateway", "config.py")):
            return cand
    raise SystemExit(
        "Hermes core checkout not found. Tried:\n  "
        + "\n  ".join(tried)
        + "\nSet HERMES_AGENT_DIR to a Hermes Agent install directory "
        "(the one containing gateway/config.py), e.g. ~/.hermes/hermes-agent."
    )


HERMES_CORE = _find_hermes_core()


def _norm(p: str) -> str:
    try:
        return os.path.realpath(p or os.getcwd())
    except OSError:
        return p


# Hermes core FIRST; plugin root LAST (its tools.py must not shadow Hermes'
# `tools` package).
sys.path[:] = [
    p for p in sys.path if _norm(p) not in (_norm(HERMES_CORE), _norm(PLUGIN_ROOT))
]
sys.path.insert(0, HERMES_CORE)
sys.path.append(PLUGIN_ROOT)

API_URL = "http://127.0.0.1:8001"
MQTT_HOST = "127.0.0.1"
MQTT_PORT = 1883
API_USER = "hermes"


async def main(password: str) -> int:
    for k in [k for k in os.environ if k.startswith("QUIXI_")]:
        del os.environ[k]

    from gateway.config import Platform, PlatformConfig
    from gateway.platform_registry import PlatformEntry, platform_registry

    try:
        Platform("quixi")
    except ValueError:
        platform_registry.register(
            PlatformEntry(
                name="quixi",
                label="QuIXI",
                adapter_factory=lambda cfg: None,
                check_fn=lambda: True,
                source="plugin",
                plugin_name="quixi",
            )
        )
        Platform("quixi")

    import adapter as qa

    config = PlatformConfig(
        enabled=True,
        extra={
            "api_url": API_URL,
            "api_user": API_USER,
            "api_password": password,
            "mqtt_host": MQTT_HOST,
            "mqtt_port": MQTT_PORT,
            # Empty allowlist: this smoke must never auto-answer a live call.
            "allowed_users": "",
            "voice_enabled": False,
        },
    )
    ad = qa.QuixiAdapter(config)
    ok = await ad.connect()
    print(f"SMOKE {'PASS' if ok else 'FAIL'}: QuixiAdapter.connect() -> {ok} "
          f"(REST {API_URL} + MQTT {MQTT_HOST}:{MQTT_PORT})", flush=True)
    if not ok:
        return 1

    # Tool handlers against the LIVE node, env-driven exactly like production.
    os.environ["QUIXI_API_URL"] = API_URL
    os.environ["QUIXI_API_USER"] = API_USER
    os.environ["QUIXI_API_PASSWORD"] = password
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "quixi_plugin_tools", os.path.join(PLUGIN_ROOT, "tools.py")
    )
    qtools = importlib.util.module_from_spec(spec)
    sys.modules["quixi_plugin_tools"] = qtools
    spec.loader.exec_module(qtools)
    specs = {name: h for name, _d, _s, h in qtools._TOOL_SPECS}

    rc = 0
    for tool in ("quixi_status", "quixi_contacts"):
        try:
            out = json.loads(specs[tool]({}))
            ok_t = out.get("success") is True
            detail = ""
            if ok_t and tool == "quixi_status":
                st = out.get("status") or {}
                detail = (
                    f"node={st.get('Node Version')} sync="
                    f"{st.get('Block Height')}/{st.get('Network Block Height')}"
                )
            elif ok_t:
                detail = f"{len(out.get('contacts') or [])} contact(s)"
            print(f"SMOKE {'PASS' if ok_t else 'FAIL'}: tool {tool} -> success JSON {detail}",
                  flush=True)
            rc |= 0 if ok_t else 1
        except Exception as exc:  # noqa: BLE001
            print(f"SMOKE FAIL: tool {tool} raised {exc}", flush=True)
            rc = 1

    await ad.disconnect()
    print("SMOKE PASS: adapter disconnected cleanly", flush=True)
    return rc


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: verify-style smoke needs the API password as argv[1]", file=sys.stderr)
        sys.exit(2)
    sys.exit(asyncio.run(main(sys.argv[1])))