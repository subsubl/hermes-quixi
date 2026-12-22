"""Pytest configuration for hermes-quixi tests.

Path discipline (required by the verification task):

1. The Hermes core checkout is PREPENDED to ``sys.path`` so that ``gateway.*``,
   ``agent.*`` and the Hermes ``tools`` package resolve to Hermes core — never
   to a stale copy. Resolution order (portable, no machine-specific paths):
   ``$HERMES_AGENT_DIR`` → ``~/.hermes/hermes-agent`` → ``<repo>/../hermes-agent``
   → ``/opt/hermes-agent``. A candidate must contain ``gateway/config.py``;
   otherwise setup fails with a clear message naming every tried location.
2. The plugin root (this repo) contains a ``tools.py``. If it were allowed to
   precede the Hermes core on ``sys.path`` it would SHADOW the Hermes ``tools``
   package and break ``from tools.results import ...`` inside the gateway
   import chain. The plugin root is therefore moved to the END of ``sys.path``
   (plugin modules such as ``adapter``, ``quixi_protocol`` stay importable,
   but Hermes names always win).
3. ``QUIXI_*`` environment variables are stripped so that ``PlatformConfig``
   ``extra`` values fully control the settings under test (hermetic tests —
   ``extra_or_secret`` resolves env BEFORE ``config.extra``).
4. The ``quixi`` platform is registered with the Hermes platform registry the
   same way the plugin loader does, so ``Platform("quixi")`` resolves in
   tests (``Platform._missing_`` only accepts registered/bundled names).

Test fixtures (audio assets, mock QuIXI server) are vendored inside this repo
under ``tests/fixtures/`` and ``tests/mock_quixi.py`` — nothing external to
the repo is required beyond the Hermes core itself.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

PLUGIN_ROOT = Path(__file__).resolve().parent.parent


def _find_hermes_core() -> str:
    """Locate a Hermes core checkout portably (see module docstring)."""
    candidates: list[str] = []
    env_dir = os.environ.get("HERMES_AGENT_DIR")
    if env_dir:
        candidates.append(os.path.expanduser(env_dir))
    candidates.append(os.path.expanduser("~/.hermes/hermes-agent"))
    candidates.append(str(PLUGIN_ROOT.parent / "hermes-agent"))
    candidates.append("/opt/hermes-agent")
    tried: list[str] = []
    for cand in candidates:
        if not cand:
            continue
        cand = os.path.realpath(cand)
        if cand in tried:
            continue
        tried.append(cand)
        if os.path.isfile(os.path.join(cand, "gateway", "config.py")):
            return cand
    raise RuntimeError(
        "Hermes core checkout not found. Tried:\n  "
        + "\n  ".join(tried)
        + "\nSet HERMES_AGENT_DIR to a Hermes Agent install directory "
        "(the one containing gateway/config.py), e.g. ~/.hermes/hermes-agent."
    )


HERMES_CORE = _find_hermes_core()


def _same_path(a: str, b: str) -> bool:
    try:
        return os.path.realpath(a or os.getcwd()) == os.path.realpath(b)
    except OSError:
        return False


def _normalize_sys_path() -> None:
    # Drop every occurrence of the Hermes core and the plugin root ...
    sys.path[:] = [
        p
        for p in sys.path
        if not (_same_path(p, HERMES_CORE) or _same_path(p, str(PLUGIN_ROOT)))
    ]
    # ... prepend the Hermes core ...
    sys.path.insert(0, HERMES_CORE)
    # ... and append the plugin root LAST so it can never shadow Hermes names.
    sys.path.append(str(PLUGIN_ROOT))


_normalize_sys_path()

# Make the plugin directory importable as the package ``hermes_quixi`` so
# sibling modules with relative imports (streaming_tts, files_transfer,
# spixi_parity, ...) can be imported in tests without routing through
# adapter.py. adapter.py reuses this exact entry when it creates its own
# synthetic package (same name, same __path__), so module identity stays
# single across tests.
import types as _types  # noqa: E402

if "hermes_quixi" not in sys.modules:
    _pkg_mod = _types.ModuleType("hermes_quixi")
    _pkg_mod.__path__ = [str(PLUGIN_ROOT)]
    sys.modules["hermes_quixi"] = _pkg_mod

# Hermetic tests: QUXI_* env vars would override config.extra (env-first).
for _key in [k for k in os.environ if k.startswith("QUIXI_")]:
    del os.environ[_key]

# Guard: the Hermes `tools` package must win over the plugin's tools.py.
_spec = importlib.util.find_spec("tools")
assert _spec is not None and _spec.submodule_search_locations, "Hermes tools package not found"
_tools_dir = os.path.realpath(_spec.submodule_search_locations[0])
assert _tools_dir.startswith(os.path.realpath(HERMES_CORE)), (
    f"plugin root shadows the Hermes 'tools' package: {_tools_dir}"
)

# Register the quixi platform (as the plugin loader would) so Platform("quixi") resolves.
from gateway.config import Platform  # noqa: E402

try:
    Platform("quixi")
except ValueError:
    from gateway.platform_registry import PlatformEntry, platform_registry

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
    Platform("quixi")  # must resolve now