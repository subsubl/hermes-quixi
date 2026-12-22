"""Bidirectional Spixi file transfer state machines (PLAN-V0.2 §D, matrix §2.4).

Outbound (§D.2): PREPARING -> HEADER_SENT --AcceptFile--> SENDING (the receiver pulls
packets strictly sequentially via RequestFileData; we answer each with one fileData
chunk) -> DONE on FileFullyReceived (verified uid+sender) or the belt-and-braces
"all packets requested" rule -> otherwise FAILED / TIMED_OUT / CANCELLED under the
overall transfer deadline.

Inbound (§D.3): OFFERED --policy gate--> (auto-accept | tool-driven quixi_accept_file |
DECLINED) -> RECEIVING (strict sequence, dedup set, last-chunk clamp into a preallocated
``*.ixipart`` temp) -> COMPLETE (atomic-ish rename + type-23 receipt) | FAILED |
TIMED_OUT (stall re-requests up to MAX_STALL_RETRIES, then cleanup).

Security (§D.5 checklist, enforced here):
- sender allowlist AND explicit ``files_auto_accept`` before any silent accept —
  strangers are never auto-admitted (offers only notify);
- filenames: basename-only, backslashes treated as separators, control characters
  stripped, ``.``/``..``/empty/>NAME_MAX_LEN refused; final paths realpath-contained
  under the files dir; the dir itself is created 0700 and REFUSED if it is a symlink;
- size gates both directions (MB bounds from config); declared peer PacketSize sanity
  capped at 1 MiB; writes clamped to the declared remainder;
- every inbound protocol event matches uid AND sender against its transfer record —
  a stranger guessing a GUID cannot steer state;
- temp ``.ixipart`` files are removed on ANY terminal state, plus a connect-time sweep
  of orphans older than ORPHAN_MAX_AGE_S;
- no funds/wallet code anywhere (notification-only invariant untouched by this module).

Transport and event emission are injected callbacks, so this module stays stdlib +
``.quixi_protocol`` only (import-light rule); the adapter owns REST/MQTT/MessageEvents.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional

from .quixi_protocol import (
    SpixiMessageCode,
    FileHeaderInfo,
    normalize_address,
    pack_accept_file,
    pack_file_data,
    pack_file_fully_received,
    pack_file_header,
    pack_request_file_data,
    parse_accept_file,
    parse_file_data,
    parse_file_fully_received,
    parse_file_header,
    parse_request_file_data,
)

logger = logging.getLogger(__name__)

NAME_MAX_LEN = 128  # PLAN D.3.1 (mirrors Spixi's NAME_MAX_LEN)
TEMP_SUFFIX = ".ixipart"
ORPHAN_MAX_AGE_S = 24 * 3600  # connect-time orphan sweep age bound (§D.3 step 5)
REAP_INTERVAL_S = 30.0  # housekeeping cadence driven by the adapter's reaper task
MAX_STALL_RETRIES = 5  # §D.3 step 3: stalled packet re-request budget before FAILED
OFFER_EXPIRE_S = 300.0  # Teto MEDIUM-2: unaccepted inbound offers expire on this short
                        # TTL instead of holding their registry slot until the overall
                        # transfer deadline (default 1800 s, configurable to 86400 s).
MAX_PEER_PACKET_SIZE = 1024 * 1024  # sanity ceiling on a DECLARED peer packetSize (§D.3.1)
DEDUP_PRUNE_AT = 20000  # dedup-set memory bound; old numbers are irrelevant post-prune
DEDUP_KEEP_WINDOW = 10000
TEXT_EXTS = frozenset({".txt", ".md", ".csv", ".json", ".log"})
TEXT_MAX_BYTES = 64 * 1024  # §E.2: text attachment bound
TEXT_SNIPPET_CHARS = 2000
UID_RE = re.compile(r"[0-9a-fA-F]{32}")  # GUID "N" form (uuid4().hex shape)
_MIB = 1024 * 1024

# Terminal states never occupy registry slots or count toward caps.
TERMINAL_STATES = frozenset(
    {"DONE", "COMPLETE", "FAILED", "TIMED_OUT", "CANCELLED", "DECLINED"})
# States carrying live wire activity (R7 single-pacer guard considers these "busy").
_WIRE_STATES = frozenset({"PREPARING", "HEADER_SENT", "ACCEPTED", "SENDING", "RECEIVING"})


def sanitize_file_name(raw: Any) -> Optional[str]:
    """Basename-only sanitization (§D.3.1/D.5): backslashes become separators, control
    characters are stripped, ``.``/``..``/empty/oversize names are refused (None)."""
    if not isinstance(raw, str):
        return None
    name = raw.replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(ch for ch in name if ch >= " " and ch != "\x7f")  # drop control chars
    name = name.strip()
    if not name or name in (".", "..") or len(name) > NAME_MAX_LEN:
        return None
    return name


def ensure_files_dir(files_dir: str) -> str:
    """Create/verify the download dir: refuse symlinks (§D.5), mode 0700, return the
    realpath used for every containment check afterwards."""
    target = os.path.expanduser(str(files_dir or "").strip())
    if not target:
        raise ValueError("empty files dir")
    if os.path.islink(target):
        raise ValueError(f"refusing symlinked files dir: {target}")
    os.makedirs(target, mode=0o700, exist_ok=True)
    try:
        os.chmod(target, 0o700)
    except OSError:
        pass  # best effort; containment still holds via realpath
    return os.path.realpath(target)


def contained_path(dir_resolved: str, name: str) -> Optional[str]:
    """Realpath-containment check: the joined candidate must stay under the resolved
    files dir (symlinked interior components resolve OUTSIDE => refused, §D.5)."""
    candidate = os.path.realpath(os.path.join(dir_resolved, name))
    if candidate == dir_resolved or candidate.startswith(dir_resolved + os.sep):
        return candidate
    return None


def collision_free(path: str) -> str:
    """Mirror Spixi's collision behaviour: append ``-N`` before the extension."""
    if not os.path.exists(path):
        return path
    stem, ext = os.path.splitext(path)
    n = 1
    while True:
        candidate = f"{stem}-{n}{ext}"
        if not os.path.exists(candidate):
            return candidate
        n += 1


def human_size(n: int) -> str:
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024.0 or unit == "GiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{value:.1f} GiB"


def sniff_media_kind(path: str) -> tuple[str, str]:
    """Magic-byte sniff FIRST, extension fallback second (§E.2). Returns
    ``(mime, kind)`` with kind in PHOTO/VIDEO/AUDIO/DOCUMENT."""
    head = b""
    try:
        with open(path, "rb") as fh:
            head = fh.read(16)
    except OSError:
        return "application/octet-stream", "DOCUMENT"

    # images
    if head.startswith(b"\x89PNG"):
        return "image/png", "PHOTO"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg", "PHOTO"
    if head.startswith(b"GIF8"):
        return "image/gif", "PHOTO"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp", "PHOTO"
    # video
    if head[4:8] == b"ftyp":
        return "video/mp4", "VIDEO"
    if head.startswith(b"\x1aE\xdf\xa3"):
        return "video/x-matroska", "VIDEO"  # webm/mkv (EBML)
    if head.startswith(b"\x00\x00\x01\xba") or head.startswith(b"\x00\x00\x01\xbb"):
        return "video/mpeg", "VIDEO"
    if head.startswith(b"\x30\x26\xb2\x75"):
        return "video/x-ms-asf", "VIDEO"  # wmv/asf
    # audio
    if head.startswith(b"ID3") or head[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
        return "audio/mpeg", "AUDIO"
    if head.startswith(b"OggS"):
        return "audio/ogg", "AUDIO"
    if head.startswith(b"fLaC"):
        return "audio/flac", "AUDIO"
    if head[:4] == b"RIFF" and head[8:12] == b"WAVE":
        return "audio/wav", "AUDIO"
    # extension fallback
    ext = os.path.splitext(path)[1].lower()
    if ext in (".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".tiff"):
        return f"image/{ext.lstrip('.')}", "PHOTO"
    if ext in (".mp4", ".mov", ".mkv", ".webm", ".avi"):
        return f"video/x-{ext.lstrip('.')}", "VIDEO"
    if ext in (".mp3", ".ogg", ".oga", ".wav", ".flac", ".m4a", ".aac", ".opus"):
        return f"audio/{'x-' if ext == '.opus' else ''}{ext.lstrip('.')}", "AUDIO"
    if ext in (".pdf",):
        return "application/pdf", "DOCUMENT"
    return "application/octet-stream", "DOCUMENT"


@dataclass
class TransferRecord:
    """One tracked transfer (either direction). Timing fields use ``time.monotonic``;
    ``deadline_mono`` is the overall §D transfer deadline enforced by :meth:`reap` and
    by the outbound drive's own bounded waits."""

    uid: str
    direction: str  # "out" | "in"
    address: str  # peer base58 (normalized) — matched alongside uid on EVERY event (§D.5)
    file_name: str
    file_size: int
    packet_size: int
    channel: int = 0
    state: str = "PREPARING"
    started_mono: float = 0.0
    last_activity_mono: float = 0.0
    deadline_mono: float = 0.0
    stalls: int = 0
    # outbound
    fh: Any = None  # open source-file handle (read side)
    packets_sent: int = 0
    peer_requests: int = 0  # highest requested packet index + 1 (belt-and-braces rule)
    accept_event: Optional[asyncio.Event] = None
    complete_event: Optional[asyncio.Event] = None
    result: Optional[dict] = None
    # inbound
    temp_path: Optional[str] = None
    final_path: Optional[str] = None
    last_packet: int = -1  # highest CONTIGUOUS packet written (expects last_packet+1 next)
    received: set = field(default_factory=set)  # dedup set (§D.3 step 3)
    write_fh: Any = None  # preallocated *.ixipart handle (write side)

    @property
    def total_packets(self) -> int:
        if self.file_size <= 0:
            return 0
        return int(math.ceil(self.file_size / max(1, self.packet_size)))

    @property
    def active(self) -> bool:
        return self.state not in TERMINAL_STATES

    def touch(self) -> None:
        self.last_activity_mono = time.monotonic()


SendFn = Callable[[str, int, bytes], Awaitable[Any]]
EmitFn = Callable[[str, TransferRecord, dict], Awaitable[None]]


class FileTransferManager:
    """Owns both registries and drives every state transition. The adapter injects
    ``send_fn`` (REST type-N sender), ``emit_fn`` (MessageEvent builder), the settings
    view and an R7 ``media_busy`` predicate; nothing else about Hermes is imported."""

    def __init__(self, *, send_fn: SendFn, emit_fn: EmitFn, settings_view: Any,
                 files_dir: str, media_busy: Optional[Callable[[str], bool]] = None,
                 log: Optional[logging.Logger] = None) -> None:
        self._send = send_fn
        self._emit = emit_fn
        self._s = settings_view
        self._files_dir_input = files_dir
        self._media_busy = media_busy or (lambda _addr: False)
        self._log = log or logger
        self._transfers: dict[str, TransferRecord] = {}
        self._dir_resolved: Optional[str] = None
        self._shut_down = False

    # -- infrastructure -----------------------------------------------------------

    def prepare(self) -> str:
        if self._dir_resolved is None:
            self._dir_resolved = ensure_files_dir(self._files_dir_input)
        return self._dir_resolved

    @staticmethod
    def _model(payload: Any) -> Any:
        """The mapped-model/raw value inside an MQTT payload, tolerating BOTH nestings
        (``{"data": {"type": N, "data": <model>}}`` SpixiMessageInternal shape, or a
        flat ``{"data": <model>}``)."""
        outer = payload.get("data") if isinstance(payload, dict) else None
        if isinstance(outer, dict) and "data" in outer:
            return outer.get("data")
        return outer

    def _active_records(self, direction: Optional[str] = None) -> list[TransferRecord]:
        return [r for r in self._transfers.values()
                if r.active and (direction is None or r.direction == direction)]

    def is_busy(self, address: str) -> bool:
        """R7 single-pacer guard: True while ANY live wire traffic involves this peer."""
        target = normalize_address(address)
        return any(r.address == target and r.state in _WIRE_STATES
                   for r in self._transfers.values())

    async def _emit_safe(self, kind: str, rec: TransferRecord, extra: dict) -> None:
        try:
            await self._emit(kind, rec, extra)
        except Exception:
            self._log.warning("quixi: file-event emission failed (%s, %s)", kind, rec.uid,
                              exc_info=True)

    def _result_of(self, rec: TransferRecord, success: bool, **kw: Any) -> dict:
        duration = round(time.monotonic() - rec.started_mono, 1) if rec.started_mono else 0.0
        out = {"success": success, "uid": rec.uid, "address": rec.address,
               "file_name": rec.file_name, "bytes": rec.file_size,
               "packets": kw.pop("packets", rec.packets_sent or rec.last_packet + 1),
               "duration_s": duration, **kw}
        return out

    def _discard(self, rec: TransferRecord) -> None:
        """Registry removal + handle/temp cleanup — called on EVERY terminal path."""
        for attr in ("fh", "write_fh"):
            fh = getattr(rec, attr)
            if fh is not None:
                try:
                    fh.close()
                except Exception:
                    pass
                setattr(rec, attr, None)
        if rec.temp_path:
            try:
                if os.path.exists(rec.temp_path):
                    os.unlink(rec.temp_path)
                    self._log.debug("quixi: removed temp %s", rec.temp_path)
            except OSError as exc:
                self._log.warning("quixi: temp cleanup failed for %s: %s", rec.uid, exc)
            rec.temp_path = None
        self._transfers.pop(rec.uid, None)

    def _fail(self, rec: TransferRecord, state: str, error: str) -> dict:
        rec.state = state
        rec.result = self._result_of(rec, False, error=error)
        self._log.warning("quixi: %s file transfer %s %s — %s", rec.direction, rec.uid[:12],
                          rec.file_name, error)
        self._discard(rec)
        return rec.result

    # -- outbound (§D.2) ------------------------------------------------------------

    async def start_outbound(self, address: str, path: str, channel: int = 0,
                             uid: Optional[str] = None) -> dict:
        """Drive PREPARING -> HEADER_SENT -> accept-wait -> SENDING (pull-served) ->
        DONE. Returns the tool-facing result dict; NEVER raises for policy/validation
        problems (clean ``{"success": False, "error": ...}``), re-raises only
        CancelledError (tool-side timeout) after marking CANCELLED. ``uid`` may be
        pre-generated by the caller so fire-and-forget starts can report it at once."""
        address = normalize_address(address)
        if self._shut_down:
            return {"success": False, "error": "file transfers are shutting down"}
        if not address:
            return {"success": False, "error": "address is required"}
        if uid is not None:
            uid = str(uid).strip()
            if not UID_RE.fullmatch(uid):
                return {"success": False, "error": f"invalid pre-generated uid {uid!r}"}
        src = str(path or "").strip()
        if not src:
            return {"success": False, "error": "path is required"}
        if not os.path.isfile(src):
            return {"success": False, "error": f"not a regular file: {src}"}
        file_name = sanitize_file_name(src)
        if file_name is None:
            return {"success": False, "error": f"unsafe file name for transfer: {src!r}"}
        try:
            file_size = os.path.getsize(src)
        except OSError as exc:
            return {"success": False, "error": f"cannot stat {src}: {exc}"}
        if file_size == 0:
            return {"success": False, "error": "refusing to transfer an empty file"}
        max_bytes = int(getattr(self._s, "max_outbound_file_mb", 25)) * _MIB
        if file_size > max_bytes:
            return {"success": False,
                    "error": f"file exceeds QUIXI_MAX_OUTBOUND_FILE_MB "
                             f"({max_bytes // _MIB} MiB): {human_size(file_size)}"}
        if self._media_busy(address):
            return {"success": False,
                    "error": "peer has live call media — file sends and VoIP pacing must "
                             "not share a pacer (R7); retry after the call/reply ends"}
        cap = int(getattr(self._s, "max_active_transfers", 4))
        if len(self._active_records("out")) >= cap:
            return {"success": False,
                    "error": f"transfer registry full ({cap} active outbound transfers, "
                             f"QUIXI_MAX_ACTIVE_TRANSFERS)"}
        packet_size = int(getattr(self._s, "file_packet_size", 16384))

        uid = str(uid) if uid else uuid.uuid4().hex  # GUID "N" form — Crypto.stringToHash compatible
        rec = TransferRecord(uid=uid, direction="out", address=address,
                             file_name=file_name, file_size=file_size,
                             packet_size=packet_size, channel=int(channel or 0),
                             state="PREPARING", accept_event=asyncio.Event(),
                             complete_event=asyncio.Event())
        rec.started_mono = rec.last_activity_mono = time.monotonic()
        rec.deadline_mono = rec.started_mono + float(
            getattr(self._s, "file_transfer_timeout_s", 1800))
        self._transfers[uid] = rec
        self._log.info("quixi: outbound file %s (%s) -> %s [uid %s]", file_name,
                       human_size(file_size), address, uid[:12])
        try:
            rec.fh = open(src, "rb")
            await self._send(address, int(SpixiMessageCode.FILE_HEADER),
                             pack_file_header(uid, file_name, file_size, b"",
                                              packet_size, rec.channel))
            rec.state = "HEADER_SENT"
            rec.touch()
            # WAIT accept: bounded by BOTH the accept timeout and the overall deadline.
            accept_wait = min(float(getattr(self._s, "file_accept_timeout_s", 120)),
                              max(0.0, rec.deadline_mono - time.monotonic()))
            try:
                await asyncio.wait_for(rec.accept_event.wait(), timeout=accept_wait)
            except asyncio.TimeoutError:
                return self._fail(rec, "TIMED_OUT",
                                  f"peer did not accept within {accept_wait:g}s "
                                  "(no wire reject exists — see matrix §2.4)")
            if rec.state != "ACCEPTED":
                # Raced terminal (cancel/shutdown/reap) — honour whatever state won.
                return rec.result or self._fail(rec, "CANCELLED", "accept wait ended early")
            rec.state = "SENDING"
            rec.touch()
            await self._serve_chunk(rec, 0)  # mirror receiveAcceptFile -> sendFileData(0)
            # Reactive phase: chunks served from handle_request_file_data; completion
            # from FileFullyReceived or the belt rule — both set complete_event.
            remaining = max(0.0, rec.deadline_mono - time.monotonic())
            try:
                await asyncio.wait_for(rec.complete_event.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                return self._fail(rec, "TIMED_OUT", "overall transfer deadline exceeded")
            return rec.result or self._result_of(rec, False, error="ended without result")
        except asyncio.CancelledError:
            rec.state = "CANCELLED"
            rec.result = self._result_of(rec, False, error="cancelled (tool wait window)")
            raise
        except Exception as exc:
            self._log.exception("quixi: outbound file transfer error (%s)", rec.uid[:12])
            return self._fail(rec, "FAILED", str(exc))
        finally:
            self._discard(rec)

    async def _serve_chunk(self, rec: TransferRecord, number: int) -> None:
        """Read packet ``number`` from the source (seek+read, never prefetch — §D.2.4)
        and send exactly one fileData message."""
        offset = number * rec.packet_size
        rec.fh.seek(offset)
        want = min(rec.packet_size, max(0, rec.file_size - offset))
        chunk = rec.fh.read(want)
        await self._send(rec.address, int(SpixiMessageCode.FILE_DATA),
                         pack_file_data(rec.uid, number, chunk))
        rec.packets_sent += 1
        rec.peer_requests = max(rec.peer_requests, number + 1)
        rec.touch()

    def _complete_out(self, rec: TransferRecord, via: str) -> None:
        rec.state = "DONE"
        rec.result = self._result_of(rec, True, completed_via=via)
        self._log.info("quixi: outbound file %s DONE via %s (%d packets, %s)",
                       rec.file_name, via, rec.packets_sent, human_size(rec.file_size))
        if rec.complete_event is not None:
            rec.complete_event.set()

    async def handle_accept_file(self, sender: str, payload: Any) -> None:
        """AcceptFile topic: uid+sender match wakes the outbound accept wait (§D.2.3)."""
        uid = parse_accept_file(self._model(payload))
        if not uid:
            self._log.debug("quixi: unparsable AcceptFile payload ignored")
            return
        rec = self._transfers.get(uid)
        if (rec is None or rec.direction != "out"
                or rec.address != normalize_address(sender)
                or rec.state != "HEADER_SENT"):
            self._log.debug("quixi: AcceptFile for unknown/expired uid %s… ignored", uid[:12])
            return
        rec.state = "ACCEPTED"
        rec.touch()
        self._log.info("quixi: peer accepted outbound file %s — sending begins",
                       rec.file_name)
        if rec.accept_event is not None:
            rec.accept_event.set()

    async def handle_request_file_data(self, sender: str, payload: Any) -> None:
        """RequestFileData topic: strictly sequential pull serving (§D.2.4) + the
        belt-and-braces completion when the receiver has requested every packet."""
        info = parse_request_file_data(self._model(payload))
        if info is None:
            self._log.debug("quixi: unparsable RequestFileData payload ignored")
            return
        rec = self._transfers.get(info.uid)
        if (rec is None or rec.direction != "out"
                or rec.address != normalize_address(sender)
                or rec.state != "SENDING"):
            self._log.debug("quixi: RequestFileData for unknown/expired uid %s… ignored",
                            info.uid[:12])
            return
        total = rec.total_packets
        if info.packet_number < 0 or info.packet_number >= total:
            self._log.warning("quixi: bogus packet request %d (total %d) for %s ignored",
                              info.packet_number, total, rec.uid[:12])
            return
        if info.packet_number > rec.packets_sent:
            # Receiver ahead of us — impossible under strict sequential pull; ignore.
            self._log.debug("quixi: premature request %d > sent %d ignored",
                            info.packet_number, rec.packets_sent)
            return
        await self._serve_chunk(rec, info.packet_number)  # resends tolerated (loss recovery)
        if rec.packets_sent >= total and rec.peer_requests >= total:
            self._complete_out(rec, "all_packets_requested")

    async def handle_file_fully_received(self, sender: str, payload: Any) -> None:
        """FileFullyReceived topic (we are the SENDER): verify uid+sender, mark DONE."""
        raw = parse_file_fully_received(self._model(payload))
        if raw is None:
            self._log.debug("quixi: unparsable FileFullyReceived payload ignored")
            return
        uid = raw.hex()
        rec = self._transfers.get(uid)
        if (rec is None or rec.direction != "out"
                or rec.address != normalize_address(sender)
                or rec.state not in ("SENDING", "ACCEPTED", "HEADER_SENT")):
            self._log.debug("quixi: FileFullyReceived for unknown/expired uid %s… ignored",
                            uid[:12])
            return
        self._complete_out(rec, "fileFullyReceived")

    # -- inbound (§D.3) -------------------------------------------------------------

    async def handle_file_header(self, sender: str, payload: Any) -> None:
        """FileHeader topic: sanitize + policy-gate the offer; auto-accept ONLY with
        allowlist AND files_auto_accept; otherwise record OFFERED (+optional notify)."""
        info: Optional[FileHeaderInfo] = parse_file_header(self._model(payload))
        if info is None:
            self._log.warning("quixi: unparsable FileHeader payload ignored")
            return
        sender_n = normalize_address(sender)
        uid = info.uid.strip()
        if not UID_RE.fullmatch(uid):
            self._log.warning("quixi: declining offer with malformed uid %r", uid[:40])
            return
        name = sanitize_file_name(info.file_name)
        if name is None:
            await self._decline_notify(sender_n, uid,
                                       f"unsafe file name {info.file_name!r}")
            return
        max_bytes = int(getattr(self._s, "max_inbound_file_mb", 25)) * _MIB
        if info.file_size > max_bytes:
            await self._decline_notify(
                sender_n, uid,
                f"file exceeds QUIXI_MAX_INBOUND_FILE_MB ({max_bytes // _MIB} MiB): "
                f"{human_size(info.file_size)}")
            return
        if not (0 < info.packet_size <= MAX_PEER_PACKET_SIZE):
            await self._decline_notify(sender_n, uid,
                                       f"insane declared packetSize {info.packet_size}")
            return
        if uid in self._transfers:
            self._log.debug("quixi: duplicate FileHeader for %s… ignored", uid[:12])
            return
        cap = int(getattr(self._s, "max_active_transfers", 4))
        if len(self._active_records("in")) >= cap:
            await self._decline_notify(sender_n, uid,
                                       f"inbound registry full ({cap} active transfers)")
            return
        rec = TransferRecord(uid=uid, direction="in", address=sender_n, file_name=name,
                             file_size=info.file_size, packet_size=info.packet_size,
                             channel=int(info.channel or 0), state="OFFERED")
        rec.started_mono = rec.last_activity_mono = time.monotonic()
        rec.deadline_mono = rec.started_mono + float(
            getattr(self._s, "file_transfer_timeout_s", 1800))
        self._transfers[uid] = rec
        self._log.info("quixi: inbound file offer %s (%s, %d packets) from %s [uid %s]",
                       name, human_size(info.file_size), rec.total_packets, sender_n,
                       uid[:12])
        if getattr(self._s, "files_auto_accept", False) and \
                self._s.is_sender_allowed(sender_n):
            self._log.info("quixi: auto-accepting offer from allowlisted %s", sender_n)
            await self._begin_receive(rec)
        else:
            if getattr(self._s, "files_notify_offers", True):
                await self._emit_safe("offer", rec, {})

    async def _decline_notify(self, sender: str, uid: str, reason: str) -> None:
        self._log.warning("quixi: declining inbound offer %s… from %s — %s", uid[:12],
                          sender, reason)
        if getattr(self._s, "files_notify_offers", True):
            rec = TransferRecord(uid=uid, direction="in", address=sender,
                                 file_name="(declined)", file_size=0, packet_size=0,
                                 state="DECLINED")
            await self._emit_safe("declined", rec, {"reason": reason})

    async def _begin_receive(self, rec: TransferRecord) -> None:
        """ACCEPT_PENDING -> RECEIVING: preallocate the temp (§D.3 mirrors .NET
        SetLength), send acceptFile, then pull packet 0 implicitly via the sender's
        receiveAcceptFile auto-push."""
        try:
            dirp = self.prepare()
            temp = contained_path(dirp, f"{rec.file_name}.{rec.uid[:12]}{TEMP_SUFFIX}")
            if temp is None:
                self._fail(rec, "DECLINED", "temp path escaped the files dir (containment)")
                return
            with open(temp, "wb") as fh:
                fh.truncate(rec.file_size)  # preallocation (sparse on modern fs)
            rec.temp_path = temp
            rec.write_fh = open(temp, "r+b")
        except OSError as exc:
            self._fail(rec, "FAILED", f"cannot open temp file: {exc}")
            return
        try:
            await self._send(rec.address, int(SpixiMessageCode.ACCEPT_FILE),
                             pack_accept_file(rec.uid))
        except Exception as exc:
            self._fail(rec, "FAILED", f"acceptFile send failed: {exc}")
            return
        rec.state = "RECEIVING"
        rec.last_packet = -1
        rec.touch()
        rec.deadline_mono = time.monotonic() + float(
            getattr(self._s, "file_transfer_timeout_s", 1800))
        self._log.info("quixi: receiving %s into %s", rec.file_name, rec.temp_path)
        if rec.file_size == 0:
            await self._finalize_inbound(rec)  # empty file: nothing to pull

    async def handle_file_data(self, sender: str, payload: Any) -> None:
        """FileData topic: strict sequence + dedup + clamp + seek-write + advance
        (§D.3 step 3). Out-of-order/duplicate/beyond-EOF packets are dropped."""
        info = parse_file_data(self._model(payload))
        if info is None:
            self._log.debug("quixi: unparsable FileData payload ignored")
            return
        rec = self._transfers.get(info.uid)
        if (rec is None or rec.direction != "in"
                or rec.address != normalize_address(sender)
                or rec.state != "RECEIVING" or rec.write_fh is None):
            self._log.debug("quixi: FileData for unknown/expired uid %s… ignored",
                            info.uid[:12])
            return
        number = info.packet_number
        if number in rec.received:
            self._log.debug("quixi: duplicate packet %d dropped", number)
            return
        if number != rec.last_packet + 1:
            self._log.debug("quixi: out-of-order packet %d (expected %d) dropped",
                            number, rec.last_packet + 1)
            return
        if number * rec.packet_size >= rec.file_size:
            self._log.warning("quixi: packet %d beyond declared EOF (%d B) dropped",
                              number, rec.file_size)
            return
        remainder = rec.file_size - number * rec.packet_size
        chunk = info.chunk[:min(rec.packet_size, remainder)]  # clamp last chunk (§D.3)
        try:
            rec.write_fh.seek(number * rec.packet_size)
            rec.write_fh.write(chunk)
        except OSError as exc:
            self._fail(rec, "FAILED", f"temp write failed: {exc}")
            return
        rec.received.add(number)
        if len(rec.received) > DEDUP_PRUNE_AT:  # bounded memory; old numbers are moot
            rec.received = {n for n in rec.received if n > rec.last_packet - DEDUP_KEEP_WINDOW}
        rec.last_packet = number
        rec.stalls = 0
        rec.touch()
        covered = (number + 1) * rec.packet_size
        if covered >= rec.file_size:
            await self._finalize_inbound(rec)
        else:
            try:
                await self._send(rec.address, int(SpixiMessageCode.REQUEST_FILE_DATA),
                                 pack_request_file_data(rec.uid, number + 1))
            except Exception as exc:
                self._log.warning("quixi: next-packet request failed (%s) — stall "
                                  "watchdog will re-request", exc)

    async def _finalize_inbound(self, rec: TransferRecord) -> None:
        """COMPLETE: close writer, atomic-ish rename temp -> collision-free final path
        (same dir => same filesystem), emit the type-23 receipt, classify + notify."""
        if rec.write_fh is not None:
            try:
                rec.write_fh.close()
            except Exception:
                pass
            rec.write_fh = None
        try:
            dirp = self.prepare()
            final = contained_path(dirp, rec.file_name)
            if final is None:
                self._fail(rec, "FAILED", "final path escaped the files dir (containment)")
                return
            final = collision_free(final)
            if rec.temp_path and os.path.exists(rec.temp_path):
                os.replace(rec.temp_path, final)  # atomic-ish rename (§D.3 step 4)
            elif not os.path.exists(final):
                self._fail(rec, "FAILED", "temp file vanished before finalize")
                return
            rec.temp_path = None
            rec.final_path = final
        except OSError as exc:
            self._fail(rec, "FAILED", f"finalize rename failed: {exc}")
            return
        rec.state = "COMPLETE"
        try:
            await self._send(rec.address, int(SpixiMessageCode.FILE_FULLY_RECEIVED),
                             pack_file_fully_received(rec.uid))
        except Exception as exc:
            self._log.warning("quixi: fileFullyReceived send failed for %s (file is "
                              "already finalized locally): %s", rec.uid[:12], exc)
        mime, kind = sniff_media_kind(final)
        is_text = (os.path.splitext(final)[1].lower() in TEXT_EXTS
                   and rec.file_size <= TEXT_MAX_BYTES)
        snippet = ""
        if is_text:
            try:
                with open(final, "r", encoding="utf-8", errors="replace") as fh:
                    snippet = fh.read(TEXT_SNIPPET_CHARS + 1)[:TEXT_SNIPPET_CHARS]
            except OSError:
                is_text = False
        utterance_budget = float(getattr(self._s, "max_utterance_s", 30)) * 2 * 32000
        if kind == "AUDIO" and rec.file_size <= utterance_budget:
            kind = "VOICE"  # §E.2: voice-note-ish short clips map to VOICE
        self._log.info("quixi: inbound file COMPLETE %s -> %s (%s, %d packets, uid %s)",
                       rec.file_name, final, kind, rec.last_packet + 1, rec.uid[:12])
        await self._emit_safe("complete", rec,
                              {"kind": kind, "mime": mime, "is_text": is_text,
                               "snippet": snippet, "packets": rec.last_packet + 1})
        self._discard(rec)

    async def accept_offer(self, address: str, uid: str) -> dict:
        """Tool-driven acceptance (``quixi_accept_file``): OFFERED -> RECEIVING."""
        rec = self._transfers.get(str(uid or "").strip())
        target = normalize_address(address)
        if (rec is None or rec.direction != "in" or rec.address != target):
            pending = [(r.uid, r.file_name, r.address) for r in self._transfers.values()
                       if r.direction == "in" and r.state == "OFFERED"]
            return {"success": False,
                    "error": f"no pending offer with uid {uid!r} from {target}",
                    "pending_offers": [{"uid": u, "file_name": n, "address": a}
                                       for u, n, a in pending]}
        if rec.state == "RECEIVING":
            return {"success": False, "error": "already receiving this transfer",
                    "uid": rec.uid}
        if rec.state != "OFFERED":
            return {"success": False, "error": f"offer is {rec.state}, cannot accept",
                    "uid": rec.uid}
        await self._begin_receive(rec)
        if rec.state != "RECEIVING":
            return rec.result or {"success": False, "error": "accept failed", "uid": rec.uid}
        return {"success": True, "uid": rec.uid, "state": "RECEIVING",
                "file_name": rec.file_name, "file_size": rec.file_size,
                "address": rec.address}

    async def decline_offer(self, address: str, uid: str) -> dict:
        """Tool-driven local decline (no wire reject exists — matrix §2.4)."""
        rec = self._transfers.get(str(uid or "").strip())
        target = normalize_address(address)
        if (rec is None or rec.direction != "in" or rec.address != target
                or rec.state != "OFFERED"):
            return {"success": False,
                    "error": f"no pending offer with uid {uid!r} from {target}"}
        self._log.info("quixi: offer %s… (%s) declined locally by tool request",
                       rec.uid[:12], rec.file_name)
        self._fail(rec, "DECLINED", "declined via quixi_reject_file")
        return {"success": True, "declined": True, "uid": rec.uid,
                "file_name": rec.file_name}

    # -- housekeeping ----------------------------------------------------------------

    async def reap(self) -> None:
        """One housekeeping pass (adapter reaper task): overall deadlines, unaccepted-
        offer expiry (OFFER_EXPIRE_S), inbound stall re-requests with the §D.3 retry
        budget, terminal-state pruning."""
        now = time.monotonic()
        stall_timeout = float(getattr(self._s, "file_stall_timeout_s", 60))
        for rec in list(self._transfers.values()):
            if not rec.active:
                self._discard(rec)
                continue
            if (rec.direction == "in" and rec.state == "OFFERED"
                    and now - rec.started_mono >= OFFER_EXPIRE_S):
                # Teto MEDIUM-2: an offer nobody accepted must not squat its registry
                # slot for the full transfer deadline. Expire on the short TTL, release
                # the slot immediately (OFFERED records hold no temp file — the registry
                # entry IS the parked metadata), and leave RECEIVING/outbound timing
                # branches below completely unchanged.
                self._fail(rec, "TIMED_OUT",
                           f"inbound offer expired unaccepted after {OFFER_EXPIRE_S:g}s "
                           "(OFFER_EXPIRE_S)")
                continue
            if now >= rec.deadline_mono:
                if rec.direction == "out":
                    rec.state = "TIMED_OUT"
                    rec.result = self._result_of(rec, False, error="overall deadline")
                    if rec.complete_event is not None:
                        rec.complete_event.set()  # drive wakes, returns, discards
                    self._log.warning("quixi: outbound %s timed out overall", rec.uid[:12])
                else:
                    self._fail(rec, "TIMED_OUT", "overall transfer deadline exceeded")
                continue
            if (rec.direction == "in" and rec.state == "RECEIVING"
                    and now - rec.last_activity_mono >= stall_timeout):
                if rec.stalls >= MAX_STALL_RETRIES:
                    self._fail(rec, "FAILED",
                                f"stalled: {rec.stalls} re-requests without progress")
                    continue
                rec.stalls += 1
                self._log.warning("quixi: inbound %s stalled — re-requesting packet %d "
                                  "(retry %d/%d)", rec.uid[:12], rec.last_packet + 1,
                                  rec.stalls, MAX_STALL_RETRIES)
                try:
                    await self._send(rec.address, int(SpixiMessageCode.REQUEST_FILE_DATA),
                                     pack_request_file_data(rec.uid, rec.last_packet + 1))
                    rec.touch()
                except Exception as exc:
                    self._log.warning("quixi: stall re-request failed: %s", exc)

    def sweep_orphan_temps(self, max_age_s: float = ORPHAN_MAX_AGE_S) -> int:
        """Connect-time best-effort sweep: delete ``*.ixipart`` temps older than
        ``max_age_s`` whose uid fragment is NOT in the live registry (§D.3 step 5)."""
        removed = 0
        try:
            dirp = self.prepare()
            cutoff = time.time() - max_age_s
            live_frags = {r.uid[:12] for r in self._transfers.values()}
            for entry in os.scandir(dirp):
                name = entry.name
                if not name.endswith(TEMP_SUFFIX):
                    continue
                base = name[: -len(TEMP_SUFFIX)]
                frag = base.rsplit(".", 1)[-1] if "." in base else ""
                if frag in live_frags:
                    continue
                try:
                    if entry.stat().st_mtime < cutoff:
                        os.unlink(entry.path)
                        removed += 1
                except OSError:
                    pass
        except OSError as exc:
            self._log.debug("quixi: orphan temp sweep skipped: %s", exc)
        return removed

    async def shutdown(self) -> None:
        """Disconnect teardown: cancel/fail every live record, remove temps, clear
        the registry. In-flight drives wake via their events or fail on REST teardown."""
        self._shut_down = True
        for rec in list(self._transfers.values()):
            if rec.direction == "out" and rec.active:
                rec.state = "CANCELLED"
                rec.result = self._result_of(rec, False, error="adapter disconnected")
                if rec.complete_event is not None:
                    rec.complete_event.set()
                if rec.accept_event is not None:
                    rec.accept_event.set()
            elif rec.active:
                self._fail(rec, "CANCELLED", "adapter disconnected")
                continue
            self._discard(rec)
        self._transfers.clear()
