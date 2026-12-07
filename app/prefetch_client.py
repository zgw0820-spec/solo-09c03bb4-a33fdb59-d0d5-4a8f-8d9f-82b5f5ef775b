"""Demo client for the manifest + HTTP/2 103 Early Hints prefetch protocol.

One TCP/HTTP/2 (h2c prior-knowledge) connection per scenario carries:

  1. ``GET /manifest?mode=<mode>`` whose ``103 Early Hints`` HEADERS block
     carries two same-origin ``Link: </artifact?candidate=...>; rel=preload``
     hints;
  2. one or two prefetch ``GET /artifact?candidate=...`` streams opened on the
     *same connection* immediately when the hints arrive - before the formal
     manifest exists;
  3. (``staged-full``) an ordinary ``GET /artifact?size=...`` download opened
     once the prefetch staging cap is full, proving same-connection traffic
     still advances;
  4. the final manifest JSON naming the selected URL + SHA-256.

Resolution rules implemented here (matching the task):

* selected artifact already fully staged  -> verify SHA-256 straight from
  staging and deliver (prefetch hit);
* selected artifact still streaming       -> keep reading the same stream to
  completion, then verify and deliver;
* an unselected prefetch                   -> RST_STREAM it (if open) and drop
  its staged bytes;
* no usable prefetch for the selected URL -> issue the formal manifest URL as
  a fresh stream on the same connection and download + verify;
* manifest failure (500 / bad body / timeout) -> reset every prefetch and
  clear all staging;
* a file is written to ``--out-dir`` only after the full body is present and
  its SHA-256 matches the manifest.

Modes: ``hit``, ``switch``, ``staged-full``, ``fail`` and ``all`` (runs the
three requested demos plus the failure-cleanup demo in sequence, each on its
own connection).
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.settings import SettingCodes
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    InformationalResponseReceived,
    ResponseReceived,
    StreamEnded,
    StreamReset,
)

from . import config, manifest

log = logging.getLogger("prefetchcli")


def say(msg: str = "") -> None:
    """User-facing demo narration (stdout, unbuffered)."""
    print(msg, flush=True)


# ---------------------------------------------------------------------------
# Per-stream bookkeeping
# ---------------------------------------------------------------------------

@dataclass
class PrefetchSlot:
    """A hinted candidate being prefetched into capped staging."""

    stream_id: int
    key: str
    url: str
    label: str
    started_at: float
    first_byte_at: Optional[float] = None
    ended_at: Optional[float] = None
    completed_at: Optional[float] = None
    expected_size: Optional[int] = None
    data_frames: int = 0
    received_total: int = 0
    # Admitted artifact bytes (the assembled, checksummed staging buffer).
    buf: bytearray = field(default_factory=bytearray)
    hasher: "hashlib._Hash" = field(default_factory=lambda: hashlib.sha256())
    # Ordered bytes already delivered by h2 but not yet admitted to the cap.
    parked: bytearray = field(default_factory=bytearray)
    max_parked: int = 0
    stream_ended: bool = False
    state: str = "open"  # open | complete | canceled | failed
    reset_sent: bool = False
    cancel_reason: str = ""
    done: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def staged(self) -> int:
        return len(self.buf)

    @property
    def digest(self) -> str:
        return self.hasher.hexdigest()


@dataclass
class PlainDownload:
    """A normal/formal artifact stream whose bytes are not cap-staged."""

    stream_id: int
    label: str
    url: str
    started_at: float
    expected_size: Optional[int] = None
    expected_sha256: Optional[str] = None
    buf: bytearray = field(default_factory=bytearray)
    hasher: "hashlib._Hash" = field(default_factory=lambda: hashlib.sha256())
    data_frames: int = 0
    first_byte_at: Optional[float] = None
    ended_at: Optional[float] = None
    state: str = "open"
    done: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def bytes_received(self) -> int:
        return len(self.buf)

    @property
    def digest(self) -> str:
        return self.hasher.hexdigest()


@dataclass
class ModeConfig:
    name: str
    prefetch_count: int
    stage_max: int
    normal_size: Optional[int] = None
    story: str = ""


@dataclass
class ModeReport:
    mode: str
    cap: int
    story: str = ""
    hints: List[str] = field(default_factory=list)
    hints_parsed: int = 0
    prefetches_opened: int = 0
    prefetch_details: List[dict] = field(default_factory=list)
    manifest_status: Optional[int] = None
    manifest_id: Optional[str] = None
    selected_key: Optional[str] = None
    selected_url: Optional[str] = None
    resolution: Optional[str] = None
    full_reached: bool = False
    staging_peak: int = 0
    cap_used_after_selection: int = 0
    normal: Optional[dict] = None
    cancelled_keys: List[str] = field(default_factory=list)
    resets_sent: List[int] = field(default_factory=list)
    delivered: Optional[dict] = None
    cleanup: Optional[dict] = None
    checks: List[dict] = field(default_factory=list)
    error: Optional[str] = None
    elapsed_s: float = 0.0
    passed: bool = False

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok and self.error is None:
            self.error = f"check failed: {name} ({detail})"
        return bool(ok)

    def to_dict(self) -> dict:
        return {
            "mode": self.mode,
            "story": self.story,
            "cap": self.cap,
            "passed": self.passed,
            "elapsed_s": round(self.elapsed_s, 3),
            "hints": self.hints,
            "hints_parsed": self.hints_parsed,
            "prefetches_opened": self.prefetches_opened,
            "prefetch_details": self.prefetch_details,
            "manifest_status": self.manifest_status,
            "manifest_id": self.manifest_id,
            "selected_key": self.selected_key,
            "selected_url": self.selected_url,
            "resolution": self.resolution,
            "full_reached": self.full_reached,
            "staging_peak": self.staging_peak,
            "cap_used_after_selection": self.cap_used_after_selection,
            "normal": self.normal,
            "cancelled_keys": self.cancelled_keys,
            "resets_sent": self.resets_sent,
            "delivered": self.delivered,
            "cleanup": self.cleanup,
            "checks": self.checks,
            "error": self.error,
        }


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------

class PrefetchClient:
    """One h2c connection running one manifest scenario."""

    def __init__(
        self,
        host: str,
        port: int,
        initial_window: int,
        stage_max: int,
        out_dir: str,
        report_interval: float = 1.0,
    ) -> None:
        self._host = host
        self._port = port
        self._initial_window = initial_window
        self._out_dir = Path(out_dir)
        self._report_interval = report_interval
        cfg = H2Configuration(client_side=True, header_encoding="utf-8")
        self._conn = H2Connection(config=cfg)
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._lock = asyncio.Lock()

        self.store = manifest.StagingStore(stage_max)
        self.cap = stage_max

        self._slots: Dict[int, PrefetchSlot] = {}
        self._slots_by_url: Dict[str, PrefetchSlot] = {}
        self._plains: Dict[int, PlainDownload] = {}

        # Manifest stream state.
        self._manifest_sid: Optional[int] = None
        self._manifest_body = bytearray()
        self.manifest_status: Optional[int] = None
        self.manifest_result: Optional[dict] = None
        self.manifest_error: Optional[str] = None
        self.hints: List[manifest.LinkHint] = []
        self.hints_event = asyncio.Event()
        self.manifest_done = asyncio.Event()

        # Staging-cap observability.
        self.full_event = asyncio.Event()
        self.full_reached_at: Optional[float] = None
        self.t0 = time.perf_counter()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self.connection_dead = asyncio.Event()
        self.fatal_error: Optional[str] = None

    def _t(self) -> float:
        return time.perf_counter() - self.t0

    # ------------------------------------------------------------- transport
    async def connect(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._reader, self._writer = await asyncio.open_connection(
            self._host, self._port
        )
        self._conn.initiate_connection()
        self._conn.update_settings(
            {
                # Small stream window makes cap backpressure visible quickly;
                # the normal stream acks promptly and is not starved.
                SettingCodes.INITIAL_WINDOW_SIZE: self._initial_window,
                SettingCodes.MAX_FRAME_SIZE: 16384,
            }
        )
        await self._flush()
        log.info(
            "connected to %s:%d (h2c prior knowledge, initial_window=%d, stage_cap=%d B)",
            self._host,
            self._port,
            self._initial_window,
            self.cap,
        )

    async def _flush(self) -> None:
        data = self._conn.data_to_send()
        if data and self._writer is not None:
            self._writer.write(data)
            await self._writer.drain()

    async def close(self) -> None:
        if self._writer is not None and not self._writer.is_closing():
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except (OSError, RuntimeError):
                pass

    async def read_loop(self) -> None:
        assert self._reader is not None
        while True:
            try:
                data = await self._reader.read(65535)
            except (OSError, asyncio.IncompleteReadError) as exc:
                self.fatal_error = f"read failed: {exc}"
                self.connection_dead.set()
                return
            if not data:
                log.info("server closed the connection")
                self.connection_dead.set()
                self._fail_open_streams("connection closed by server")
                return
            try:
                async with self._lock:
                    events = self._conn.receive_data(data)
                    for event in events:
                        self._handle(event)
                    await self._flush()
            except Exception as exc:  # noqa: BLE001 - keep the demo alive to report
                self.fatal_error = f"{type(exc).__name__}: {exc}"
                log.exception("h2 read loop error")
                self.connection_dead.set()
                self._fail_open_streams(self.fatal_error)
                return

    def _fail_open_streams(self, reason: str) -> None:
        for slot in self._slots.values():
            if slot.state == "open":
                slot.state = "failed"
                slot.cancel_reason = reason
                slot.done.set()
        for plain in self._plains.values():
            if plain.state == "open":
                plain.state = "failed"
                plain.done.set()
        if not self.manifest_done.is_set():
            self.manifest_error = reason
            self.manifest_done.set()
        self.hints_event.set()

    # ------------------------------------------------------------- events
    def _handle(self, event) -> None:
        if isinstance(event, InformationalResponseReceived):
            if event.stream_id != self._manifest_sid:
                return
            hints = manifest.parse_link_headers(event.headers)
            self.hints = hints
            for h in hints:
                log.info(
                    "103 Early Hints on manifest stream %d: Link <%s> rel=%s as=%s "
                    "candidate=%s",
                    event.stream_id,
                    h.uri,
                    h.rel,
                    h.as_type,
                    h.candidate,
                )
                say(f"  [103 Early Hints] Link: <{h.uri}>; rel={h.rel}"
                    + (f"; as={h.as_type}" if h.as_type else "")
                    + (f"; candidate={h.candidate}" if h.candidate else ""))
            self.hints_event.set()
            return

        if isinstance(event, ResponseReceived):
            status = dict(event.headers).get(":status")
            if event.stream_id == self._manifest_sid:
                self.manifest_status = int(status) if status else None
                log.info("manifest stream %d: final response :status=%s",
                         event.stream_id, status)
                return
            slot = self._slots.get(event.stream_id)
            if slot is not None:
                slot.expected_size = self._header_int(event.headers, "content-length")
                log.info(
                    "prefetch stream %d (%s) response :status=%s content-length=%s",
                    event.stream_id, slot.key, status, slot.expected_size,
                )
                return
            plain = self._plains.get(event.stream_id)
            if plain is not None:
                plain.expected_size = self._header_int(event.headers, "content-length")
                log.info(
                    "download stream %d (%s) response :status=%s content-length=%s",
                    event.stream_id, plain.label, status, plain.expected_size,
                )
            return

        if isinstance(event, DataReceived):
            if event.stream_id == self._manifest_sid:
                self._manifest_body.extend(event.data)
                self._conn.acknowledge_received_data(len(event.data), event.stream_id)
                return
            slot = self._slots.get(event.stream_id)
            if slot is not None:
                self._on_prefetch_data(slot, event.data)
                return
            plain = self._plains.get(event.stream_id)
            if plain is not None:
                self._on_plain_data(plain, event.data)
            return

        if isinstance(event, StreamEnded):
            if event.stream_id == self._manifest_sid:
                self._finish_manifest_body()
                return
            slot = self._slots.get(event.stream_id)
            if slot is not None:
                slot.stream_ended = True
                slot.ended_at = self._t()
                self._pump_prefetch_locked(slot)
                self._maybe_complete_slot(slot)
                return
            plain = self._plains.get(event.stream_id)
            if plain is not None:
                plain.ended_at = self._t()
                plain.state = "complete"
                plain.done.set()
                log.info("download stream %d (%s) END_STREAM, %d bytes",
                         plain.stream_id, plain.label, plain.bytes_received)
            return

        if isinstance(event, StreamReset):
            log.warning("stream %d reset by peer: %s", event.stream_id, event.error_code)
            slot = self._slots.get(event.stream_id)
            if slot is not None and slot.state == "open":
                slot.state = "failed"
                slot.cancel_reason = f"reset by peer {event.error_code}"
                slot.done.set()
            plain = self._plains.get(event.stream_id)
            if plain is not None and plain.state == "open":
                plain.state = "failed"
                plain.done.set()
            if event.stream_id == self._manifest_sid:
                self.manifest_error = f"manifest stream reset ({event.error_code})"
                self.manifest_done.set()
            return

        if isinstance(event, ConnectionTerminated):
            log.warning("server GOAWAY: %s", event.error_code)
            self.connection_dead.set()
            self._fail_open_streams(f"GOAWAY {event.error_code}")

    @staticmethod
    def _header_int(headers, name: str) -> Optional[int]:
        for k, v in headers:
            if k.lower() == name:
                try:
                    return int(v)
                except (TypeError, ValueError):
                    return None
        return None

    def _finish_manifest_body(self) -> None:
        raw = bytes(self._manifest_body)
        if self.manifest_status == 200:
            try:
                self.manifest_result = json.loads(raw.decode("utf-8"))
                log.info(
                    "manifest parsed: selected=%s url=%s sha256=%s",
                    self.manifest_result.get("selected", {}).get("key"),
                    self.manifest_result.get("selected", {}).get("url"),
                    (self.manifest_result.get("selected", {}).get("sha256") or "")[:16],
                )
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self.manifest_error = f"bad manifest JSON: {exc}"
                log.error("manifest body parse failed: %s body=%r", exc, raw[:200])
        else:
            self.manifest_error = (
                f"manifest HTTP {self.manifest_status}: {raw[:200]!r}"
            )
            log.warning("manifest failed: %s", self.manifest_error)
        self.manifest_done.set()

    # ------------------------------------------------------------- data path
    def _on_plain_data(self, plain: PlainDownload, data: bytes) -> None:
        now = self._t()
        if plain.first_byte_at is None:
            plain.first_byte_at = now
            log.info("download stream %d (%s): first DATA %d B",
                     plain.stream_id, plain.label, len(data))
        plain.data_frames += 1
        plain.buf.extend(data)
        plain.hasher.update(data)
        self._conn.acknowledge_received_data(len(data), plain.stream_id)

    def _on_prefetch_data(self, slot: PrefetchSlot, data: bytes) -> None:
        if slot.state == "canceled":
            # Race with our own RST / teardown: ignore late frames.
            return
        now = self._t()
        if slot.first_byte_at is None:
            slot.first_byte_at = now
            log.info(
                "prefetch stream %d (%s) url=%s: first DATA %d B "
                "(staging cap=%d B)",
                slot.stream_id, slot.label, slot.url, len(data), self.cap,
            )
        slot.data_frames += 1
        slot.received_total += len(data)
        # Everything arrives in stream order into the ordered backlog; the
        # quota pump admits the prefix the cap currently has room for.
        slot.parked.extend(data)
        slot.max_parked = max(slot.max_parked, len(slot.parked))
        self._pump_prefetch_locked(slot)
        slot.max_parked = max(slot.max_parked, len(slot.parked))

        if not self.full_event.is_set() and self.store.used >= self.cap:
            self.full_event.set()
            self.full_reached_at = self._t()
            say(
                f"  [staging cap full] {self.store.used} B staged across "
                f"{len(self.store.per_key)} candidate(s) of cap {self.cap} B; "
                f"prefetch streams apply flow-control backpressure"
            )
            log.warning(
                "STAGING FULL: used=%d cap=%d per_key=%s parked=%s",
                self.store.used,
                self.cap,
                dict(self.store.per_key),
                {s.key: len(s.parked) for s in self._slots.values()},
            )
        self._maybe_complete_slot(slot)

    def _pump_prefetch_locked(self, slot: PrefetchSlot) -> None:
        """Admit ordered parked bytes into staging while quota allows.

        Must be called with ``self._lock`` held (it touches h2 and the store).
        Every admitted byte is acked so the server's send window reopens;
        unadmitted suffix stays parked and is not acked -> backpressure.
        """
        while slot.parked:
            staged, rest = manifest.admit_chunk(
                self.store, slot.key, bytes(slot.parked)
            )
            if not staged:
                break
            slot.buf.extend(staged)
            slot.hasher.update(staged)
            self._conn.acknowledge_received_data(len(staged), slot.stream_id)
            if rest:
                slot.parked[:] = rest
                # Cap is exhausted (or a split happened at the boundary); the
                # next loop iteration finds no room and stops.
                break
            slot.parked.clear()

    def _maybe_complete_slot(self, slot: PrefetchSlot) -> None:
        if slot.state != "open":
            return
        size_ok = slot.expected_size is None or slot.staged == slot.expected_size
        if slot.stream_ended and not slot.parked and size_ok:
            slot.state = "complete"
            slot.completed_at = self._t()
            slot.done.set()
            say(
                f"  [prefetch ready] {slot.key}: fully staged "
                f"{slot.staged} B in {slot.data_frames} DATA frames "
                f"(received {slot.received_total} B)"
            )
            log.info(
                "prefetch slot %s complete: staged=%d frames=%d digest=%s",
                slot.key, slot.staged, slot.data_frames, slot.digest[:16],
            )

    # ------------------------------------------------------------- actions
    async def _send_headers_locked(self, sid: int, headers: List[Tuple[str, str]]) -> None:
        self._conn.send_headers(sid, headers)
        await self._flush()

    async def open_manifest(self, mode: str) -> int:
        async with self._lock:
            sid = self._conn.get_next_available_stream_id()
            self._manifest_sid = sid
            self._conn.send_headers(
                sid,
                [
                    (":method", "GET"),
                    (":scheme", "http"),
                    (":path", f"/manifest?mode={mode}"),
                    (":authority", f"{self._host}:{self._port}"),
                    ("accept", "application/json"),
                ],
            )
            await self._flush()
        log.info("opened manifest stream %d: GET /manifest?mode=%s", sid, mode)
        return sid

    async def open_prefetch(self, hint: manifest.LinkHint, index: int) -> PrefetchSlot:
        key = hint.candidate or f"hint{index}"
        label = f"prefetch-{key}"
        async with self._lock:
            sid = self._conn.get_next_available_stream_id()
            slot = PrefetchSlot(
                stream_id=sid,
                key=key,
                url=hint.uri,
                label=label,
                started_at=self._t(),
            )
            self._slots[sid] = slot
            self._slots_by_url[hint.uri] = slot
            self._conn.send_headers(
                sid,
                [
                    (":method", "GET"),
                    (":scheme", "http"),
                    (":path", hint.uri),
                    (":authority", f"{self._host}:{self._port}"),
                    ("accept", "application/octet-stream"),
                    # Mark the prefetch intent; the server ignores it but logs.
                    ("x-prefetch", "early-hint"),
                ],
            )
            await self._flush()
        say(f"  -> prefetch on same connection stream {sid}: GET {hint.uri} "
            f"(candidate={key})")
        log.info("opened prefetch stream %d for hint %s", sid, hint.uri)
        return slot

    async def open_plain(
        self,
        url: str,
        label: str,
        expected_size: Optional[int] = None,
        expected_sha256: Optional[str] = None,
    ) -> PlainDownload:
        async with self._lock:
            sid = self._conn.get_next_available_stream_id()
            plain = PlainDownload(
                stream_id=sid,
                label=label,
                url=url,
                started_at=self._t(),
                expected_size=expected_size,
                expected_sha256=expected_sha256,
            )
            self._plains[sid] = plain
            self._conn.send_headers(
                sid,
                [
                    (":method", "GET"),
                    (":scheme", "http"),
                    (":path", url),
                    (":authority", f"{self._host}:{self._port}"),
                ],
            )
            await self._flush()
        say(f"  -> ordinary download on same connection stream {sid}: GET {url} ({label})")
        log.info("opened plain download stream %d: %s (%s)", sid, url, label)
        return plain

    def slot_for_url(self, url: str, selected_key: Optional[str] = None) -> Optional[PrefetchSlot]:
        slot = self._slots_by_url.get(url)
        if slot is not None:
            return slot
        # Tolerate query-order / equivalent path differences by candidate key.
        if selected_key:
            for s in self._slots.values():
                if s.key == selected_key and s.state != "canceled":
                    return s
        parsed = urlsplit(url)
        want = dict(p.split("=", 1) for p in parsed.query.split("&") if "=" in p).get("candidate")
        if want:
            for s in self._slots.values():
                if s.key == want and s.state != "canceled":
                    return s
        return None

    async def cancel_slot(self, slot: PrefetchSlot, reason: str) -> int:
        """Cancel one prefetch and discard its staging; returns bytes released."""
        if slot.state == "canceled":
            return 0
        was_open = slot.state == "open"
        slot.state = "canceled"
        slot.cancel_reason = reason
        say(f"  x cancel unselected prefetch {slot.key} (stream {slot.stream_id}): {reason}")
        try:
            if was_open:
                try:
                    async with self._lock:
                        try:
                            self._conn.reset_stream(
                                slot.stream_id, error_code=ErrorCodes.CANCEL
                            )
                            slot.reset_sent = True
                            await self._flush()
                        except Exception as exc:  # noqa: BLE001 - stream may already be gone
                            log.info("reset stream %d not sent (%s): %s",
                                     slot.stream_id, type(exc).__name__, exc)
                except Exception as exc:  # noqa: BLE001 - teardown must never abort a mode
                    log.warning("cancel_slot %s failed: %s", slot.key, exc)
        finally:
            released = self.store.discard(slot.key)
            slot.buf = bytearray()
            slot.parked = bytearray()
            slot.hasher = hashlib.sha256()
            slot.done.set()
            log.info(
                "discarded staging for %s: released %d B (cap-accounted used now %d/%d)",
                slot.key, released, self.store.used, self.cap,
            )
            return released

    async def cancel_all_prefetches(self, reason: str) -> Tuple[int, int, int]:
        """Cancel every prefetch and wipe staging (manifest failure path).

        Returns ``(slots_canceled, reset_frames_sent, bytes_released)``.
        """
        slots = list(self._slots.values())
        resets = 0
        released = 0
        for slot in slots:
            before = slot.reset_sent
            released += await self.cancel_slot(slot, reason)
            if slot.reset_sent and not before:
                resets += 1
        # Defensive: account for any staging not attached to a slot key.
        released += self.store.discard_all()
        for slot in slots:
            slot.buf = bytearray()
            slot.parked = bytearray()
            slot.hasher = hashlib.sha256()
            slot.done.set()
        say(f"  x manifest failure cleanup: canceled {len(slots)} prefetch(es), "
            f"sent {resets} RST_STREAM frame(s), discarded {released} staged byte(s)")
        log.warning(
            "cancel_all_prefetches: slots=%d resets=%d released=%d store_used=%d",
            len(slots), resets, released, self.store.used,
        )
        return len(slots), resets, released

    async def pump_selected(self, slot: PrefetchSlot) -> None:
        """Drain a selected slot's parked backlog after quota was released."""
        async with self._lock:
            self._pump_prefetch_locked(slot)
            self._maybe_complete_slot(slot)
            await self._flush()

    async def progress_reporter(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=self._report_interval)
            except asyncio.TimeoutError:
                pass
            if stop.is_set():
                return
            parts = []
            for s in self._slots.values():
                parts.append(
                    f"{s.key}:{s.state} staged={s.staged}B parked={len(s.parked)}B "
                    f"recv={s.received_total}B f={s.data_frames}"
                )
            for p in self._plains.values():
                parts.append(f"{p.label}:{p.state} bytes={p.bytes_received}B f={p.data_frames}")
            if parts:
                log.info("progress | " + " | ".join(parts))


# ---------------------------------------------------------------------------
# Delivery (only after digest verification)
# ---------------------------------------------------------------------------

def deliver_verified(
    out_dir: Path,
    key: str,
    data: bytes,
    expected_sha256: str,
    mode: str,
) -> dict:
    actual = manifest.sha256_hex(data)
    ok = manifest.verify_sha256(data, expected_sha256)
    result = {
        "mode": mode,
        "key": key,
        "bytes": len(data),
        "expected_sha256": expected_sha256,
        "actual_sha256": actual,
        "verified": ok,
        "path": None,
    }
    if not ok:
        log.error("SHA-256 mismatch for %s: expected %s got %s", key, expected_sha256, actual)
        return result
    out_dir.mkdir(parents=True, exist_ok=True)
    filename = f"{key}-{expected_sha256[:16]}.bin"
    final_path = out_dir / filename
    tmp_path = out_dir / f".{filename}.tmp-{os.getpid()}"
    tmp_path.write_bytes(data)
    os.replace(tmp_path, final_path)
    result["path"] = str(final_path)
    say(f"  [DELIVERED] {final_path}  ({len(data)} B, sha256={actual[:16]}... verified)")
    log.info("delivered verified artifact %s -> %s", key, final_path)
    return result


# ---------------------------------------------------------------------------
# Scenario orchestration
# ---------------------------------------------------------------------------

def mode_configs(args: argparse.Namespace) -> Dict[str, ModeConfig]:
    return {
        "hit": ModeConfig(
            name="hit",
            prefetch_count=2,
            stage_max=args.stage_max,
            story="prefetch hit: both hints prefetched; manifest selects the fully staged alpha",
        ),
        "switch": ModeConfig(
            name="switch",
            prefetch_count=1,
            stage_max=args.stage_max,
            story="manifest switch: only alpha was prefetched; selection moves to beta -> formal download",
        ),
        "staged-full": ModeConfig(
            name="staged-full",
            prefetch_count=2,
            stage_max=args.stage_full_max,
            normal_size=args.normal_size,
            story="staging cap fills; the same-connection normal download finishes; selected beta resumes",
        ),
        "fail": ModeConfig(
            name="fail",
            prefetch_count=2,
            stage_max=args.stage_max,
            story="manifest fails after 103; all prefetches are reset and staging cleared",
        ),
    }


async def run_mode(cfg: ModeConfig, args: argparse.Namespace) -> ModeReport:
    t_start = time.perf_counter()
    report = ModeReport(mode=cfg.name, cap=cfg.stage_max, story=cfg.story)
    say("\n" + "=" * 96)
    say(f" DEMO MODE: {cfg.name} - {cfg.story}")
    say("=" * 96)

    client = PrefetchClient(
        host=args.host,
        port=args.port,
        initial_window=args.initial_window,
        stage_max=cfg.stage_max,
        out_dir=args.out_dir,
        report_interval=args.report_interval,
    )
    stop_reporter = asyncio.Event()
    reporter_task: Optional[asyncio.Task] = None
    reader_task: Optional[asyncio.Task] = None
    try:
        await client.connect()
        reader_task = asyncio.create_task(client.read_loop())
        reporter_task = asyncio.create_task(client.progress_reporter(stop_reporter))

        await client.open_manifest(cfg.name)

        # --- wait for the 103 Early Hints -----------------------------------
        try:
            await asyncio.wait_for(client.hints_event.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            report.error = "no 103 Early Hints received within 5s"
            report.check("103 Early Hints received", False, report.error)
            report.passed = False
            return report

        hints = client.hints
        report.hints_parsed = len(hints)
        report.hints = [h.uri for h in hints]
        same_origin = all(h.uri.startswith("/artifact") for h in hints)
        report.check(
            "103 carried two Link /artifact hints",
            len(hints) >= 2 and same_origin,
            f"hints={report.hints}",
        )

        # --- prefetch one or two candidates on the same connection ---------
        chosen = hints[: cfg.prefetch_count]
        slots: List[PrefetchSlot] = []
        for i, hint in enumerate(chosen):
            slots.append(await client.open_prefetch(hint, i))
        report.prefetches_opened = len(slots)
        report.check(
            f"opened {cfg.prefetch_count} prefetch stream(s) on the manifest connection",
            len(slots) == cfg.prefetch_count and all(s.stream_id > 0 for s in slots),
            f"stream_ids={[s.stream_id for s in slots]}",
        )

        # --- staged-full: wait for the cap, then start a normal download -----
        normal: Optional[PlainDownload] = None
        if cfg.normal_size:
            try:
                await asyncio.wait_for(client.full_event.wait(), timeout=6.0)
                report.full_reached = True
            except asyncio.TimeoutError:
                report.full_reached = client.full_event.is_set()
            report.staging_peak = client.store.peak_used
            report.check(
                "prefetch staging hit the configurable byte cap",
                report.full_reached and client.store.peak_used >= cfg.stage_max,
                f"peak={client.store.peak_used} cap={cfg.stage_max} used={client.store.used}",
            )
            normal = await client.open_plain(
                f"/artifact?size={cfg.normal_size}",
                label="normal-parallel",
                expected_size=cfg.normal_size,
            )

        # --- wait for the formal manifest -----------------------------------
        try:
            await asyncio.wait_for(
                client.manifest_done.wait(), timeout=args.manifest_timeout
            )
        except asyncio.TimeoutError:
            await client.cancel_all_prefetches("manifest wait timeout")
            report.resolution = "manifest-timeout-cleanup"
            report.check("formal manifest arrives", False, "timeout")
            report.passed = False
            return report

        report.manifest_status = client.manifest_status

        # --- manifest failure path -----------------------------------------
        if client.manifest_status != 200 or client.manifest_result is None:
            report.resolution = "manifest-failure-cleanup"
            say(f"\n>>> formal manifest FAILED (status={client.manifest_status}): "
                f"{client.manifest_error}")
            n_slots, n_resets, n_released = await client.cancel_all_prefetches(
                f"manifest failure status={client.manifest_status}"
            )
            report.cancelled_keys = [s.key for s in slots]
            report.resets_sent = [s.stream_id for s in slots if s.reset_sent]
            report.cleanup = {
                "prefetch_slots": n_slots,
                "rst_frames": n_resets,
                "bytes_discarded": n_released,
                "staging_used_after": client.store.used,
                "staging_total_after": client.store.staged_total,
            }
            report.check("manifest failure observed (500/error)",
                         client.manifest_status == 500,
                         f"status={client.manifest_status} error={client.manifest_error}")
            report.check("all prefetch slots cancelled",
                         all(s.state == "canceled" for s in slots),
                         f"states={[s.state for s in slots]}")
            report.check("all staging cleared",
                         client.store.used == 0 and client.store.staged_total == 0,
                         f"used={client.store.used} total={client.store.staged_total}")
            report.passed = all(c["ok"] for c in report.checks)
            return report

        mf = client.manifest_result
        sel = mf.get("selected", {})
        sel_url = sel.get("url", "")
        sel_sha = sel.get("sha256", "")
        sel_size = int(sel.get("size", -1))
        sel_key = sel.get("key")
        report.manifest_id = mf.get("manifest_id")
        report.selected_key = sel_key
        report.selected_url = sel_url
        say(f"\n>>> formal manifest {report.manifest_id} arrived: selected="
            f"{sel_key} url={sel_url} size={sel_size} sha256={sel_sha[:16]}...")
        report.check("manifest names selected url + sha256",
                      bool(sel_url.startswith("/artifact")) and len(sel_sha) == 64,
                      f"selected={sel}")

        # Give the parallel normal download a chance to finish and record it.
        if normal is not None:
            try:
                await asyncio.wait_for(normal.done.wait(), timeout=20.0)
            except asyncio.TimeoutError:
                pass
            expected_sum = manifest.ring_checksum(cfg.normal_size or 0)
            normal_ok = (
                normal.state == "complete"
                and normal.bytes_received == cfg.normal_size
                and sum(normal.buf) == expected_sum
            )
            report.normal = {
                "label": normal.label,
                "url": normal.url,
                "bytes": normal.bytes_received,
                "expected_bytes": cfg.normal_size,
                "data_frames": normal.data_frames,
                "first_byte_s": round(normal.first_byte_at or -1, 3),
                "completed_s": round(normal.ended_at or -1, 3),
                "ring_checksum_ok": normal_ok,
            }
            report.check(
                "same-connection normal download completed and verified while staging was full",
                normal_ok,
                json.dumps(report.normal),
            )
            parked_evidence = any(s.max_parked > 0 for s in slots)
            report.check(
                "prefetch streams were backpressured by the cap (parked bytes observed)",
                parked_evidence,
                f"max_parked={[s.max_parked for s in slots]}",
            )

        # --- selection resolution -------------------------------------------
        target = client.slot_for_url(sel_url, sel_key)

        if target is not None:
            already = target.state == "complete" and target.staged == sel_size
            report.resolution = "staged-complete" if already else "continue-reading"
            say(f">>> selected {sel_key} has a usable prefetch stream "
                f"{target.stream_id}: "
                + ("already fully staged -> verify directly" if already
                   else f"still in flight ({target.staged}/{sel_size} B) -> keep reading"))

            # The chosen artifact is now committed: its bytes no longer count
            # against the pre-manifest cap.
            client.store.commit(target.key)

            # Cancel and discard every unselected prefetch.
            for s in slots:
                if s is target:
                    continue
                await client.cancel_slot(s, f"manifest selected {sel_key}")
                report.cancelled_keys.append(s.key)
            report.resets_sent = [s.stream_id for s in slots if s.reset_sent]

            # Drain anything parked under the old cap, then wait for completion.
            await client.pump_selected(target)
            if target.state != "complete":
                try:
                    await asyncio.wait_for(target.done.wait(), timeout=20.0)
                except asyncio.TimeoutError:
                    pass
            await client.pump_selected(target)

            data = bytes(target.buf)
            report.prefetch_details = [_slot_dict(s) for s in slots]
            report.cap_used_after_selection = client.store.used
            report.check(
                "selected prefetch reached full size",
                target.state == "complete" and len(data) == sel_size,
                f"state={target.state} staged={len(data)} expected={sel_size} parked={len(target.parked)}",
            )
            delivery = deliver_verified(
                Path(args.out_dir), sel_key or target.key, data, sel_sha, cfg.name
            )
            report.delivered = delivery
            report.check("selected artifact SHA-256 verified and file delivered",
                         delivery["verified"] and delivery["path"] is not None,
                         f"verified={delivery['verified']} path={delivery['path']}")
            report.check(
                "unselected prefetches cancelled and their staging discarded",
                all(s.state == "canceled" for s in slots if s is not target)
                and client.store.used == 0,
                f"cancelled={report.cancelled_keys} cap_used={client.store.used}",
            )
        else:
            # No usable prefetch for the chosen address -> formal download.
            report.resolution = "formal-download"
            say(f">>> no usable prefetch for {sel_url}; downloading the formal "
                f"manifest address on the same connection")
            for s in slots:
                await client.cancel_slot(s, f"selection {sel_key} has no matching prefetch")
                report.cancelled_keys.append(s.key)
            report.resets_sent = [s.stream_id for s in slots if s.reset_sent]
            report.prefetch_details = [_slot_dict(s) for s in slots]

            formal = await client.open_plain(
                sel_url, label=f"formal-{sel_key or 'selected'}",
                expected_size=sel_size, expected_sha256=sel_sha,
            )
            try:
                await asyncio.wait_for(formal.done.wait(), timeout=20.0)
            except asyncio.TimeoutError:
                pass
            data = bytes(formal.buf)
            report.check(
                "formal-address download reached full size",
                formal.state == "complete" and len(data) == sel_size,
                f"state={formal.state} bytes={len(data)} expected={sel_size}",
            )
            delivery = deliver_verified(
                Path(args.out_dir), sel_key or "selected", data, sel_sha, cfg.name
            )
            report.delivered = delivery
            report.check("formal artifact SHA-256 verified and file delivered",
                         delivery["verified"] and delivery["path"] is not None,
                         f"verified={delivery['verified']} path={delivery['path']}")
            report.check(
                "unused prefetches cancelled and staging discarded",
                all(s.state == "canceled" for s in slots) and client.store.used == 0,
                f"cancelled={report.cancelled_keys} cap_used={client.store.used}",
            )

        report.staging_peak = max(report.staging_peak, client.store.peak_used)
        report.passed = all(c["ok"] for c in report.checks)
        if not report.passed and report.error is None:
            failed = [c["name"] for c in report.checks if not c["ok"]]
            report.error = f"failed checks: {failed}"
    except Exception as exc:  # noqa: BLE001 - report and continue other modes
        report.error = f"{type(exc).__name__}: {exc}"
        log.exception("mode %s raised", cfg.name)
        report.check("scenario ran without exception", False, report.error)
        report.passed = False
    finally:
        report.elapsed_s = time.perf_counter() - t_start
        stop_reporter.set()
        if reporter_task is not None:
            reporter_task.cancel()
            try:
                await reporter_task
            except (asyncio.CancelledError, Exception):
                pass
        await client.close()
        if reader_task is not None:
            reader_task.cancel()
            try:
                await reader_task
            except (asyncio.CancelledError, Exception):
                pass
    _print_mode_summary(report)
    return report


def _slot_dict(s: PrefetchSlot) -> dict:
    return {
        "key": s.key,
        "url": s.url,
        "stream_id": s.stream_id,
        "state": s.state,
        "staged_bytes": s.staged,
        "received_bytes": s.received_total,
        "parked_bytes": len(s.parked),
        "max_parked": s.max_parked,
        "data_frames": s.data_frames,
        "first_byte_s": round(s.first_byte_at or -1, 3),
        "completed_s": round(s.completed_at or -1, 3),
        "reset_sent": s.reset_sent,
        "digest_prefix": s.digest[:16],
    }


def _print_mode_summary(r: ModeReport) -> None:
    say("-" * 96)
    say(f" MODE {r.mode}: {'PASS' if r.passed else 'FAIL'}  "
        f"(resolution={r.resolution}, elapsed={r.elapsed_s:.1f}s)")
    for c in r.checks:
        mark = "ok  " if c["ok"] else "BAD "
        detail = f" -- {c['detail']}" if c["detail"] else ""
        say(f"   [{mark}] {c['name']}{detail}")
    if r.delivered:
        d = r.delivered
        say(f"   delivered: {d['path']} ({d['bytes']} B, verified={d['verified']})")
    if r.cleanup:
        say(f"   cleanup: {r.cleanup}")
    if r.error and not r.passed:
        say(f"   ERROR: {r.error}")
    say("-" * 96)


# ---------------------------------------------------------------------------
# Top-level runner / CLI
# ---------------------------------------------------------------------------

async def run_all(args: argparse.Namespace) -> List[ModeReport]:
    configs = mode_configs(args)
    if args.mode == "all":
        names = ["hit", "switch", "staged-full", "fail"]
    else:
        names = [args.mode]
    reports: List[ModeReport] = []
    for name in names:
        reports.append(await run_mode(configs[name], args))
    return reports


def print_final_table(reports: List[ModeReport]) -> None:
    width = 100
    say("\n" + "#" * width)
    say(" PREFETCH MANIFEST DEMO - FINAL REPORT")
    say("#" * width)
    say(f"{'mode':<14}{'result':<8}{'resolution':<26}{'selected':<10}"
        f"{'delivered':<10}{'elapsed':<8}")
    say("-" * width)
    for r in reports:
        delivered = "yes" if r.delivered and r.delivered.get("verified") else (
            "cleanup" if r.resolution == "manifest-failure-cleanup" else "NO"
        )
        say(
            f"{r.mode:<14}{'PASS' if r.passed else 'FAIL':<8}"
            f"{(r.resolution or '-'):<26}{(r.selected_key or '-'):<10}"
            f"{delivered:<10}{r.elapsed_s:>6.1f}s"
        )
    say("-" * width)
    total = len(reports)
    passed = sum(1 for r in reports if r.passed)
    say(f" scenarios: {passed}/{total} passed")
    if all(r.passed for r in reports):
        say(" ALL SCENARIOS PASSED")
    else:
        say(" SOME SCENARIOS FAILED - see check lines above")
    say()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--host", default="127.0.0.1", help="server host (default 127.0.0.1)")
    p.add_argument("--port", type=int, default=config.PORT, help="server port")
    p.add_argument(
        "--mode",
        choices=["all", "hit", "switch", "staged-full", "fail"],
        default="all",
        help="which scenario(s) to run (default: all four)",
    )
    p.add_argument(
        "--stage-max",
        type=int,
        default=config.PREFETCH_STAGE_MAX_BYTES,
        help="cap in bytes for prefetched staging before the manifest "
        "(hit/switch/fail; default %(default)s)",
    )
    p.add_argument(
        "--stage-full-max",
        type=int,
        default=config.PREFETCH_STAGE_FULL_MAX_BYTES,
        help="tight cap used by the staged-full demo (default %(default)s)",
    )
    p.add_argument(
        "--normal-size",
        type=int,
        default=config.NORMAL_ARTIFACT_SIZE,
        help="size of the ordinary parallel download in staged-full (default %(default)s)",
    )
    p.add_argument(
        "--initial-window",
        type=int,
        default=config.PREFETCH_INITIAL_WINDOW,
        help="client SETTINGS_INITIAL_WINDOW_SIZE for demo streams (default %(default)s)",
    )
    p.add_argument("--out-dir", dest="out_dir", default=config.DELIVERY_DIR,
                    help="directory for verified delivered files (default %(default)s)")
    p.add_argument("--report-json", default=None, help="write a machine-readable report here")
    p.add_argument(
        "--manifest-timeout",
        type=float,
        default=config.MANIFEST_WAIT_TIMEOUT,
        help="seconds to wait for the final manifest (default %(default)s)",
    )
    p.add_argument("--report-interval", type=float, default=1.0)
    p.add_argument("-v", "--verbose", action="store_true", help="DEBUG logging")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    reports = asyncio.run(run_all(args))
    print_final_table(reports)
    if args.report_json:
        payload = {
            "host": args.host,
            "port": args.port,
            "ran_at": time.time(),
            "all_passed": all(r.passed for r in reports),
            "modes": [r.to_dict() for r in reports],
        }
        Path(args.report_json).write_text(json.dumps(payload, indent=2, ensure_ascii=False))
        say(f"machine-readable report written to {args.report_json}")
    return 0 if all(r.passed for r in reports) else 1


if __name__ == "__main__":
    raise SystemExit(main())
