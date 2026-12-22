"""Spixi-parity caches & notification builders (PLAN-V0.2 §F P2/P3 inbound surface).

Owns everything stateful that the adapter's parity topics feed into, so ``adapter.py``
stays thin and this module stays unit-testable without any gateway/Hermes import:

- a BOUNDED event log (receipts read/received, reactions, deletes, typing, presence,
  avatarCached/rejected, funds notices, finalized chatStreams) surfaced read-only by
  the ``quixi_message_events`` tool — never a trigger for agent turns;
- chatStream assembly per (sender, channel, messageId) with sequence-dedup and an
  emitted-finals guard (assemble-and-emit once per stream);
- FriendStatusUpdate presence heuristics (live shape unverified against a node — kept
  honestly generic: compact field snapshot + online guess);
- avatar caching under ``<files_dir>/avatars/<sanitized addr>.<ext>`` reusing the
  files-transfer security envelope (0700 dir, symlink refusal, realpath containment,
  magic-byte extension sniff, <500 KB publish-gate bound);
- NEUTRAL funds/transaction notification text builders. HARD INVARIANT: display-only —
  this module never constructs, signs or broadcasts anything, and its wording always
  tells the reader to act manually in their own wallet.

Import-light: stdlib + ``.quixi_protocol`` + the pure helpers of ``.files_transfer``.
"""

from __future__ import annotations

import logging
import os
import re
import time
from collections import deque
from typing import Any, Optional

from .files_transfer import contained_path, ensure_files_dir
from .quixi_protocol import ChatStreamInfo, normalize_address, parse_message_id

logger = logging.getLogger(__name__)

# Bounds (module-level for testability/monkeypatching).
EVENTS_DEFAULT_MAX = 200          # QUIXI_SPIXI_EVENTS_MAX config row (bounded 10..10000)
EVENTS_HARD_MIN, EVENTS_HARD_MAX = 10, 10000
PRESENCE_MAX = 1000
TYPING_MAX = 1000
RECEIPTS_MAX = 1000
STREAMS_MAX = 64                  # concurrent half-open chatStream assemblies
STREAM_BUF_MAX_BYTES = 1024 * 1024  # Teto MEDIUM-1: per-stream assembly cap (UTF-8 bytes);
                                   # a part pushing past it DROPS the whole stream record
EMITTED_FINALS_MAX = 256          # dedup memory for finalized chatStream keys
AVATARS_MAX = 200
AVATAR_MAX_BYTES = 499_999        # strictly under QuIXI's <500_000 publish gate (§1.4)
TYPING_LOG_MIN_INTERVAL_S = 15.0  # debounce typing entries in the event log
_SAFE_ADDR_RE = re.compile(r"[^0-9A-Za-z._-]")

# Topics rendered as NOTIFICATION-ONLY funds/transaction texts (never actionable).
FUNDS_TOPICS = frozenset({
    "RequestFunds", "SentFunds", "RequestFundsResponse",
    "TransactionRequest", "TransactionSendRequest", "TransactionSendResponse",
})

_FUNDS_REF_KEYS = ("txid", "hash", "transactionid", "requestid", "ref", "msgid", "id")
_FUNDS_AMOUNT_KEYS = ("amount", "value")
_FUNDS_TEXT_KEYS = ("message", "msg", "text", "detail")


def _json_safe(value: Any, depth: int = 0) -> Any:
    """Bound/recursively sanitize anything before it enters the event log."""
    if depth > 3:
        return "…"
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()[:128]
    if isinstance(value, str):
        return value[:400]
    if isinstance(value, bool) or value is None or isinstance(value, (int, float)):
        return value
    if isinstance(value, dict):
        return {str(k)[:64]: _json_safe(v, depth + 1)
                for k, v in list(value.items())[:20]}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v, depth + 1) for v in list(value)[:20]]
    return str(value)[:200]


def _sniff_avatar_ext(raw: bytes) -> str:
    if raw.startswith(b"\x89PNG"):
        return "png"
    if raw.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "webp"
    if raw.startswith(b"GIF8"):
        return "gif"
    if raw.startswith(b"BM"):
        return "bmp"
    return "bin"


def _extract_funds_fields(model: Any) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Pull a display-only reference / amount / detail out of whatever shape a funds
    topic carried (raw tx-id bytes, mapped model dict, plain string). Never interprets
    amounts beyond showing them; never touches keys/instructions semantically."""
    ref = amount = detail = None
    if isinstance(model, (bytes, bytearray)):
        ref = bytes(model).hex()[:64] or None
    elif isinstance(model, dict):
        norm = {str(k).replace("_", "").lower(): v for k, v in model.items()}
        for key in _FUNDS_REF_KEYS:
            value = norm.get(key)
            if value is None:
                continue
            raw_id = parse_message_id(value)
            if raw_id is not None:
                ref = raw_id.hex()[:64]
            elif isinstance(value, (int, float)):
                ref = str(value)[:64]
            elif isinstance(value, str):
                ref = value.strip()[:64] or None
            if ref:
                break
        for key in _FUNDS_AMOUNT_KEYS:
            value = norm.get(key)
            if value is not None and not isinstance(value, (dict, list)):
                amount = str(value)[:40]
                break
        for key in _FUNDS_TEXT_KEYS:
            value = norm.get(key)
            if isinstance(value, str) and value.strip():
                detail = value.strip()[:200]
                break
    elif isinstance(model, str) and model.strip():
        detail = model.strip()[:200]
    return ref, amount, detail


def funds_notice(topic: str, sender: str, model: Any, nick: str = "") -> dict:
    """NEUTRAL, display-only notification text+metadata for one funds/transaction topic.

    HARD INVARIANT (v0.1 carried rule, matrix §2.5): this is a NOTIFICATION ONLY — the
    plugin never constructs, signs or broadcasts transactions and exposes no funds-send
    capability; every wording defers action to the user's own wallet."""
    ref, amount, detail = _extract_funds_fields(model)
    who = nick or normalize_address(sender) or sender
    ref_part = f" (reference {ref})" if ref else ""
    amt_part = f"; amount as reported: {amount}" if amount else ""
    det_part = f": {detail}" if detail else ""
    if topic == "RequestFunds":
        text = (f"PAYMENT REQUEST notification from {who}{ref_part}{amt_part} — the peer is "
                f"asking for a payment. This plugin cannot and will not pay, sign or "
                f"broadcast anything; if you choose to respond, do it manually in your own "
                f"wallet.")
    elif topic == "SentFunds":
        text = (f"PAYMENT SENT notification reported by your node{ref_part}{amt_part}. "
                f"Informational record only — verify in your wallet/block explorer; nothing "
                f"here was signed or sent by Hermes.")
    elif topic == "RequestFundsResponse":
        text = (f"Payment-request response from {who}{ref_part}{det_part}. Records only — no "
                f"action is taken automatically.")
    else:  # TransactionRequest / TransactionSendRequest / TransactionSend (+Response)
        text = (f"Payment-related activity ({topic}) from {who}{ref_part}{amt_part}{det_part}. "
                f"Informational only — Hermes never constructs, signs or broadcasts "
                f"transactions.")
    meta = {"quixi_funds": True, "quixi_funds_topic": topic,
            "sender": normalize_address(sender), "nick": nick, "ref": ref, "amount": amount}
    return {"text": text, "metadata": meta}


class ParityTracker:
    """Bounded parity caches + pure notification builders (no IO except avatar writes)."""

    def __init__(self, *, max_events: int = EVENTS_DEFAULT_MAX, files_dir: str = "",
                 log: Optional[logging.Logger] = None) -> None:
        try:
            bounded = int(max_events)
        except (TypeError, ValueError):
            bounded = EVENTS_DEFAULT_MAX
        self.max_events = max(EVENTS_HARD_MIN, min(EVENTS_HARD_MAX, bounded))
        self._events: deque[dict] = deque(maxlen=self.max_events)
        self._files_dir = str(files_dir or "")
        self._log = log or logger
        self._presence: dict[str, dict] = {}
        self._typing: dict[str, dict] = {}       # addr -> {"ts":…, "logged_ts":…}
        self._receipts: dict[str, dict] = {}     # msg_id hex -> receipt info
        self._streams: dict[tuple, dict] = {}    # (sender, channel, msg_hex) -> assembly
        self._emitted_finals: dict[tuple, float] = {}
        # Dropped-for-cap tombstones (Teto MEDIUM-1 hardening): once a stream exceeded
        # STREAM_BUF_MAX_BYTES, later parts/finals for the SAME id must never resurrect
        # a fragment-as-message; bounded exactly like the emitted-finals guard.
        self._dropped_streams: dict[tuple, float] = {}
        self._avatars: dict[str, dict] = {}
        self._avatars_disabled_reason: Optional[str] = None
        self._avatar_dirs_resolved: Optional[str] = None

    def reconfigure(self, *, max_events: Optional[int] = None,
                    files_dir: Optional[str] = None) -> None:
        """Apply connect()-time settings without losing accumulated history."""
        if max_events is not None:
            try:
                bounded = int(max_events)
            except (TypeError, ValueError):
                bounded = self.max_events
            bounded = max(EVENTS_HARD_MIN, min(EVENTS_HARD_MAX, bounded))
            if bounded != self.max_events:
                self.max_events = bounded
                self._events = deque(list(self._events)[-bounded:], maxlen=bounded)
        if files_dir is not None:
            self._files_dir = str(files_dir or "")
            self._avatar_dirs_resolved = None
            self._avatars_disabled_reason = None

    # -- event log -------------------------------------------------------------------

    def record(self, kind: str, **fields: Any) -> dict:
        entry: dict = {"ts": round(time.time(), 3), "kind": kind}
        entry.update({k: _json_safe(v) for k, v in fields.items()})
        self._events.append(entry)
        return entry

    def list_events(self, address: Optional[str] = None, limit: int = 20) -> list[dict]:
        """Newest-first copy of the bounded log, optionally filtered by sender."""
        try:
            want = int(limit)
        except (TypeError, ValueError):
            want = 20
        want = max(1, min(200, want))
        target = normalize_address(address) if address else None
        out = [e for e in reversed(self._events)
               if target is None or e.get("sender") == target]
        return out[:want]

    # -- receipts / reactions / deletes / typing --------------------------------------

    def note_receipt(self, sender: str, kind: str, msg_id: Optional[bytes]) -> dict:
        """MsgRead/MsgReceived: record receipt status for the observed message id.

        NOTE (deviation, documented): QuIXI's send REST responses do not echo Spixi
        message ids, so receipts cannot be auto-correlated to OUR outbound sends —
        they are cached keyed by the id the wire carries; correlate manually via
        quixi_get_messages when needed."""
        sender = normalize_address(sender)
        hex_id = msg_id.hex() if msg_id else None
        if hex_id:
            self._receipts[hex_id] = {"kind": kind, "sender": sender, "ts": time.time()}
            while len(self._receipts) > RECEIPTS_MAX:
                self._receipts.pop(next(iter(self._receipts)))
        return self.record(f"msg_{kind}", sender=sender, msg_id=hex_id)

    def note_reaction(self, sender: str, msg_id: Optional[bytes], reaction: str) -> dict:
        sender = normalize_address(sender)
        return self.record("reaction", sender=sender,
                           msg_id=msg_id.hex() if msg_id else None,
                           reaction=str(reaction)[:120])

    def note_delete(self, sender: str, msg_id: Optional[bytes]) -> dict:
        sender = normalize_address(sender)
        hex_id = msg_id.hex() if msg_id else None
        if hex_id:
            self._receipts.pop(hex_id, None)  # message-tracker update: id no longer live
        return self.record("deleted", sender=sender, msg_id=hex_id)

    def note_typing(self, sender: str) -> dict:
        """MsgTyping: timestamp bookkeeping ONLY (no MessageEvent ever); the event-log
        entry is debounced so typing spam cannot drown the log."""
        sender = normalize_address(sender)
        now = time.time()
        prev = self._typing.get(sender) or {}
        self._typing[sender] = {"ts": now, "logged_ts": prev.get("logged_ts")}
        while len(self._typing) > TYPING_MAX:
            self._typing.pop(next(iter(self._typing)))
        last_logged = prev.get("logged_ts") or 0.0
        if now - last_logged >= TYPING_LOG_MIN_INTERVAL_S:
            self._typing[sender]["logged_ts"] = now
            return self.record("typing", sender=sender)
        return {}

    def typing_last(self, sender: str) -> Optional[float]:
        entry = self._typing.get(normalize_address(sender))
        return entry.get("ts") if entry else None

    # -- presence / leave ---------------------------------------------------------------

    def on_presence(self, sender: str, payload: Any) -> dict:
        """FriendStatusUpdate: heuristic cache (live payload shape unverified — keep
        an honest compact snapshot + a conservative online guess, nothing fancier)."""
        sender = normalize_address(sender)
        outer = payload if isinstance(payload, dict) else {}
        scan: dict[str, Any] = {}
        sources = [outer] + [v for v in outer.values() if isinstance(v, dict)][:3]
        for source in sources:
            for key, value in source.items():
                lowered = str(key).replace("_", "").lower()
                if any(token in lowered for token in
                       ("online", "status", "presence", "friend", "address", "peer", "is")):
                    scan[str(key)[:32]] = value
        online: Optional[bool] = None
        for value in scan.values():
            text = str(value).strip().lower()
            if text in ("true", "1", "online", "connected", "in_network", "available"):
                online = True
                break
            if text in ("false", "0", "offline", "away", "left", "disconnected", "gone"):
                online = False
                break
        info = {"sender": sender, "online": online, "fields": _json_safe(scan),
                "ts": time.time()}
        self._presence[sender] = info
        while len(self._presence) > PRESENCE_MAX:
            self._presence.pop(next(iter(self._presence)))
        return self.record("presence", sender=sender, online=online, fields=scan)

    def presence_info(self, sender: str) -> Optional[dict]:
        return self._presence.get(normalize_address(sender))

    def on_leave_confirmed(self, sender: str) -> dict:
        """LeaveConfirmed: log + clear this peer's caches everywhere."""
        sender = normalize_address(sender)
        self._presence.pop(sender, None)
        self._typing.pop(sender, None)
        for key in [k for k, v in self._receipts.items() if v.get("sender") == sender]:
            self._receipts.pop(key, None)
        for key in [k for k in self._streams if k[0] == sender]:
            self._streams.pop(key, None)
        return self.record("leave_confirmed", sender=sender)

    # -- chatStream assembly -------------------------------------------------------------

    def chat_stream(self, sender: str, channel: Any, info: ChatStreamInfo) -> Optional[dict]:
        """Accumulate partials per (sender, channel, messageId); return the assembled
        ``{"text", "meta"}`` exactly ONCE, on the final part (IsStream=false), None
        otherwise. Parts without a MessageId cannot be correlated safely => ignored
        (logged by the caller). Sequence-guarded appends dedup replayed/out-of-order
        parts; an emitted-finals set makes double-finals harmless."""
        sender = normalize_address(sender)
        chan = int(channel or 0)
        if not info.message_id:
            # None OR b"": the wire's null/zero-length IxiBytes encodings are alike, so
            # any empty id means "uncorrelatable" => ignore (logged by caller path).
            self._log.debug("quixi: chatStream part without MessageId ignored (uncorrelatable)")
            return None
        key = (sender, chan, info.message_id.hex())
        if key in self._dropped_streams:
            self._log.debug("quixi: chatStream part for dropped %s… suppressed", key[2][:12])
            return None
        state = self._streams.get(key)
        if state is None:
            while len(self._streams) >= STREAMS_MAX:
                evicted = next(iter(self._streams))
                self._streams.pop(evicted)
                self._log.warning("quixi: chatStream budget exhausted — evicting %s…",
                                  evicted[2][:12])
            state = {"buf": "", "nbytes": 0, "seq_last": None, "parts": 0,
                     "t_open": time.time()}
            self._streams[key] = state
        if info.sequence is not None and state["seq_last"] is not None \
                and info.sequence <= state["seq_last"]:
            pass  # replayed/stale part: sequence-dedup guard (text not appended twice)
        else:
            chunk_text = info.message or ""
            chunk_bytes = len(chunk_text.encode("utf-8", "replace"))
            if state["nbytes"] + chunk_bytes > STREAM_BUF_MAX_BYTES:
                # Teto MEDIUM-1: bounded assembly — never accumulate unbounded bytes.
                # Drop the whole stream record (slot + parked buffer released), warn,
                # leave a bounded audit event; the peer-side sender sees no finalization
                # from us and retries/aborts on its own timeout. Sequence dedup and all
                # other bounds below stay untouched.
                self._streams.pop(key, None)
                self._dropped_streams[key] = time.time()
                while len(self._dropped_streams) > EMITTED_FINALS_MAX:
                    self._dropped_streams.pop(next(iter(self._dropped_streams)))
                self._log.warning(
                    "quixi: chatStream %s… exceeded STREAM_BUF_MAX_BYTES (%d B, buffered "
                    "%d B) — stream dropped", key[2][:12], STREAM_BUF_MAX_BYTES,
                    state["nbytes"])
                self.record("chat_stream_dropped", sender=sender, channel=chan,
                            message_id=key[2], reason="stream buffer cap exceeded",
                            buffered_bytes=state["nbytes"])
                return None
            state["buf"] += chunk_text
            state["nbytes"] += chunk_bytes
            if info.sequence is not None:
                state["seq_last"] = info.sequence
            state["parts"] += 1
        if not info.is_stream:
            # FINAL part — assemble-and-emit once (§ slice-3 requirement).
            if key in self._emitted_finals:
                self._streams.pop(key, None)
                self._log.debug("quixi: duplicate chatStream final for %s… suppressed",
                                key[2][:12])
                return None
            self._emitted_finals[key] = time.time()
            while len(self._emitted_finals) > EMITTED_FINALS_MAX:
                self._emitted_finals.pop(next(iter(self._emitted_finals)))
            text, parts, seq = state["buf"], state["parts"], state["seq_last"]
            self._streams.pop(key, None)
            self.record("chat_stream_final", sender=sender, channel=chan,
                        message_id=key[2], sequence=seq, parts=parts, chars=len(text))
            return {"text": text,
                    "meta": {"sender": sender, "channel": chan, "message_id": key[2],
                             "sequence": seq, "parts": parts, "quixi_chat_stream": True}}
        return None

    # -- avatar cache --------------------------------------------------------------------

    def avatar_info(self, sender: str) -> Optional[dict]:
        return self._avatars.get(normalize_address(sender))

    def save_avatar(self, sender: str, raw: Optional[bytes]) -> Optional[dict]:
        """Cache raw avatar bytes under ``<files_dir>/avatars/<safe addr>.<ext>`` with
        the files-transfer security envelope; returns the cache info or None."""
        sender = normalize_address(sender)
        if not raw:
            return None
        if len(raw) > AVATAR_MAX_BYTES:
            self._avatars_disabled_reason = None
            self.record("avatar_rejected", sender=sender,
                        reason=f"size {len(raw)} > publish gate {AVATAR_MAX_BYTES}")
            return None
        if not self._files_dir:
            self._avatars_disabled_reason = "no files dir configured"
            self.record("avatar_rejected", sender=sender,
                        reason=self._avatars_disabled_reason)
            return None
        try:
            base = ensure_files_dir(self._files_dir)
            avatars_dir = os.path.join(base, "avatars")
            if os.path.islink(avatars_dir):
                raise ValueError(f"refusing symlinked avatars dir: {avatars_dir}")
            os.makedirs(avatars_dir, mode=0o700, exist_ok=True)
            resolved = os.path.realpath(avatars_dir)
            ext = _sniff_avatar_ext(raw)
            safe = _SAFE_ADDR_RE.sub("", sender)[:64] or "peer"
            target = contained_path(resolved, f"{safe}.{ext}")
            if target is None:
                raise ValueError("avatar path escaped the avatars dir (containment)")
            tmp = target + ".part"
            with open(tmp, "wb") as fh:
                fh.write(raw)
            os.replace(tmp, target)  # atomic-ish swap; latest avatar wins
        except (OSError, ValueError) as exc:
            self._avatars_disabled_reason = str(exc)
            self._log.warning("quixi: avatar cache write failed for %s: %s", sender, exc)
            self.record("avatar_rejected", sender=sender, reason=str(exc)[:200])
            return None
        info = {"address": sender, "path": target, "ext": ext, "size": len(raw),
                "ts": time.time()}
        self._avatars[sender] = info
        while len(self._avatars) > AVATARS_MAX:
            self._avatars.pop(next(iter(self._avatars)))
        self.record("avatar_cached", sender=sender, path=target, ext=ext, size=len(raw))
        return info
