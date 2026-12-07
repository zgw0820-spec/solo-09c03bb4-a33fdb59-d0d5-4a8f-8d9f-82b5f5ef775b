"""Local HTTP/2 download API with manifest Early Hints and weighted rounds.

The server speaks cleartext HTTP/2 (h2c with prior knowledge) on top of
hyper-h2 and asyncio. Two coexisting features share every connection:

* **Manifest prefetch protocol** (see :mod:`app.manifest`):
  ``GET /manifest?mode=<hit|switch|staged-full|fail>`` first returns an
  HTTP/2 ``103 Early Hints`` HEADERS block carrying two same-origin
  ``Link: </artifact?candidate=...>; rel=preload`` hints, then - after a
  scripted finalization delay - the final ``200`` JSON manifest naming the
  selected artifact URL and its SHA-256 (or a ``500`` on the failure script).
  ``GET /artifact?candidate=<alpha|beta>`` serves the deterministic catalog
  artifacts with their real digests.
* **Per-connection weighted round scheduler** (:mod:`app.scheduler`): all
  artifact streams on one connection share a configurable per-round DATA
  budget, so a normal download keeps progressing while cap-blocked prefetch
  streams have their shares re-gifted inside the same rounds.
"""

from __future__ import annotations

import asyncio
import logging
import signal
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set
from urllib.parse import parse_qs, urlsplit

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    PriorityUpdated,
    RemoteSettingsChanged,
    RequestReceived,
    StreamEnded,
    StreamReset,
    WindowUpdated,
)
from h2.exceptions import StreamClosedError

from . import config, manifest
from .scheduler import plan_round

log = logging.getLogger("h2bandsrv")

# Deterministic dummy artifact content (repeating ring pattern), kept for the
# legacy /artifact?size=N API. Candidate artifacts use the same ring with a
# per-candidate rotation so their SHA-256 values are real and distinct.
_PATTERN = bytes(i % 256 for i in range(65536))


def pattern_bytes(offset: int, n: int, shift: int = 0) -> bytes:
    return manifest.ring_chunk(offset, n, shift)


@dataclass
class StreamState:
    id: int
    size: int
    weight: int = 16
    credit: float = 0.0
    offset: int = 0
    remaining: int = 0
    window: int = 0
    data_frames: int = 0
    bytes_sent: int = 0
    ttfb: Optional[float] = None
    requested_at: float = 0.0
    headers_sent: bool = False
    end_sent: bool = False
    closed: bool = False
    # Content provenance: legacy ring (?size=N) uses shift 0; catalog
    # candidates use their own rotation and carry the advertised digest.
    pattern_shift: int = 0
    artifact_key: Optional[str] = None
    sha256: Optional[str] = None

    @property
    def key(self) -> str:
        return f"stream{self.id}"


@dataclass
class ManifestTicket:
    """A /manifest stream that has sent 103 and owes a final response."""

    stream_id: int
    plan: manifest.ManifestPlan
    task: Optional[asyncio.Task] = None
    cancelled: bool = False
    hints_sent_at: float = 0.0


class H2ConnectionHandler:
    """One accepted TCP connection = one HTTP/2 connection + one scheduler."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        plans: Optional[Dict[str, manifest.ManifestPlan]] = None,
    ) -> None:
        self._reader = reader
        self._writer = writer
        h2_config = H2Configuration(client_side=False, header_encoding="utf-8")
        self._conn = H2Connection(config=h2_config)
        self._streams: Dict[int, StreamState] = {}
        # Manifest streams that have emitted 103 and are waiting to finalize.
        self._manifest_streams: Dict[int, ManifestTicket] = {}
        self._manifest_tasks: Set[asyncio.Task] = set()
        self._plans = plans if plans is not None else build_default_plans()
        # The catalog is the union of candidates referenced by the plans; for
        # the default scripts all plans share alpha/beta.
        self._catalog: Dict[str, manifest.ArtifactSpec] = {}
        for plan in self._plans.values():
            for cand in plan.candidates:
                self._catalog.setdefault(cand.key, cand)
        self._lock = asyncio.Lock()
        # Fired when an event might unblock sending (window update, ...).
        self._wake = asyncio.Event()
        self._closed = False
        self._round_no = 0
        self._peer = writer.get_extra_info("peername")

    # ------------------------------------------------------------------ core
    async def run(self) -> None:
        self._conn.initiate_connection()
        await self._flush()
        log.info("connection from %s: settings sent", self._peer)
        try:
            await asyncio.gather(self._read_loop(), self._round_loop())
        except (ConnectionError, EOFError):
            pass
        finally:
            for task in list(self._manifest_tasks):
                task.cancel()
            if self._manifest_tasks:
                await asyncio.gather(
                    *self._manifest_tasks, return_exceptions=True
                )
            if not self._writer.is_closing():
                self._writer.close()
            log.info("connection %s closed", self._peer)

    async def _flush(self) -> None:
        data = self._conn.data_to_send()
        if data:
            self._writer.write(data)
            await self._writer.drain()

    # -------------------------------------------------------------- reader
    async def _read_loop(self) -> None:
        while not self._closed:
            data = await self._reader.read(65535)
            if not data:
                log.info("peer %s closed TCP", self._peer)
                self._closed = True
                self._wake.set()
                return
            async with self._lock:
                events = self._conn.receive_data(data)
                for event in events:
                    self._handle_event(event)
                await self._flush()

    def _handle_event(self, event) -> None:
        if isinstance(event, RequestReceived):
            self._on_request(event)
        elif isinstance(event, DataReceived):
            # Download API: request bodies are not expected, but keep the
            # peer's receive window open anyway.
            self._conn.acknowledge_received_data(len(event.data), event.stream_id)
        elif isinstance(event, WindowUpdated):
            if event.stream_id == 0:
                log.info(
                    "connection window updated -> %d; waking scheduler",
                    self._conn.inbound_flow_control_window,
                )
            else:
                st = self._streams.get(event.stream_id)
                log.info(
                    "stream %d window updated -> %d",
                    event.stream_id,
                    self._conn.local_flow_control_window(event.stream_id),
                )
            self._wake.set()
        elif isinstance(event, RemoteSettingsChanged):
            # h2 4.x acknowledges SETTINGS automatically; just note the new
            # peer parameters (e.g. a smaller INITIAL_WINDOW_SIZE).
            log.info("peer settings applied: %s", list(event.changed_settings))
            self._wake.set()
        elif isinstance(event, PriorityUpdated):
            self._on_priority(event)
        elif isinstance(event, StreamEnded):
            # The request side of the stream is finished (normal for GET);
            # our response DATA may still be flowing. Nothing to do.
            pass
        elif isinstance(event, StreamReset):
            st = self._streams.get(event.stream_id)
            if st:
                st.closed = True
                log.warning("stream %d reset by peer (%s)", st.id, event.error_code)
            ticket = self._manifest_streams.pop(event.stream_id, None)
            if ticket is not None:
                ticket.cancelled = True
                if ticket.task is not None:
                    ticket.task.cancel()
                log.info(
                    "manifest stream %d reset by peer before finalizing mode=%s",
                    event.stream_id,
                    ticket.plan.mode,
                )
        elif isinstance(event, ConnectionTerminated):
            log.warning("peer sent GOAWAY: %s", event.error_code)
            self._closed = True
            self._wake.set()

    def _on_request(self, event: RequestReceived) -> None:
        headers = {k: v for k, v in event.headers}
        method = headers.get(":method", "GET")
        path = headers.get(":path", "/")
        parts = urlsplit(path)

        if method != "GET":
            self._send_simple(event.stream_id, "405", b"method not allowed\n")
            return

        if parts.path == "/healthz":
            self._send_simple(event.stream_id, "200", b"ok\n")
            return

        if parts.path == "/":
            body = (
                "h2 manifest-prefetch + weighted-round download API\n"
                "GET /manifest?mode=hit|switch|staged-full|fail\n"
                "      -> 103 Early Hints with two Link: </artifact?candidate=...>\n"
                "      -> later final JSON {selected:{url,sha256,size}}\n"
                "GET /artifact?candidate=alpha|beta  - catalog artifact (sha256 in manifest)\n"
                "GET /artifact?size=BYTES            - deterministic ring artifact\n"
                "GET /healthz                         - liveness\n"
                "All streams share one HTTP/2 connection and one weighted round budget.\n"
            ).encode()
            self._send_simple(event.stream_id, "200", body)
            return

        if parts.path == "/manifest":
            self._on_manifest_request(event.stream_id, parts.query)
            return

        if parts.path != "/artifact":
            self._send_simple(event.stream_id, "404", b"not found\n")
            return

        query = parse_qs(parts.query)
        candidate_key = (
            query.get("candidate", [None])[0] or query.get("id", [None])[0]
        )
        if candidate_key is not None:
            spec = self._catalog.get(candidate_key)
            if spec is None:
                self._send_simple(
                    event.stream_id,
                    "404",
                    f"unknown candidate {candidate_key!r}; "
                    f"expected one of {sorted(self._catalog)}\n".encode(),
                )
                return
            self._open_artifact_stream(
                event.stream_id,
                size=spec.size,
                shift=spec.shift,
                artifact_key=spec.key,
                sha256=spec.sha256,
                path=path,
            )
            return

        try:
            size = int(query.get("size", [str(config.DEFAULT_ARTIFACT_SIZE)])[0])
        except ValueError:
            self._send_simple(event.stream_id, "400", b"size must be an integer\n")
            return
        if not 0 < size <= config.MAX_ARTIFACT_SIZE:
            self._send_simple(
                event.stream_id,
                "400",
                f"size must be in (0, {config.MAX_ARTIFACT_SIZE}]\n".encode(),
            )
            return

        self._open_artifact_stream(
            event.stream_id, size=size, shift=0, path=path
        )

    def _open_artifact_stream(
        self,
        stream_id: int,
        *,
        size: int,
        shift: int,
        path: str,
        artifact_key: Optional[str] = None,
        sha256: Optional[str] = None,
    ) -> None:
        now = asyncio.get_running_loop().time()
        st = StreamState(
            id=stream_id,
            size=size,
            remaining=size,
            requested_at=now,
            pattern_shift=shift,
            artifact_key=artifact_key,
            sha256=sha256,
        )
        st.window = self._conn.local_flow_control_window(st.id)
        self._streams[st.id] = st
        headers = [
            (":status", "200"),
            ("content-type", "application/octet-stream"),
            ("content-length", str(size)),
            ("cache-control", "no-store"),
        ]
        if artifact_key is not None:
            headers.append(("x-artifact-key", artifact_key))
        if sha256 is not None:
            headers.append(("x-artifact-sha256", sha256))
        self._conn.send_headers(st.id, headers)
        log.info(
            "stream %d opened: GET %s (%d bytes%s), initial window %d, weight %d",
            st.id,
            path,
            size,
            f", candidate={artifact_key} sha256={sha256[:12]}..." if sha256 else "",
            st.window,
            st.weight,
        )

    # ------------------------------------------------------------- manifest
    def _on_manifest_request(self, stream_id: int, query_string: str) -> None:
        query = parse_qs(query_string)
        mode = query.get("mode", ["hit"])[0]
        plan = self._plans.get(mode)
        if plan is None:
            self._send_simple(
                stream_id,
                "400",
                f"unknown manifest mode {mode!r}; "
                f"expected one of {sorted(self._plans)}\n".encode(),
            )
            return

        loop = asyncio.get_running_loop()
        ticket = ManifestTicket(
            stream_id=stream_id, plan=plan, hints_sent_at=loop.time()
        )
        self._manifest_streams[stream_id] = ticket

        # 1) HTTP/2 103 Early Hints: two same-origin Link targets. This HEADERS
        #    block is flushed by the read loop right after _on_request returns.
        link_headers = [
            (
                "link",
                f'<{cand.url}>; rel=preload; as=fetch; '
                f'data-candidate="{cand.key}"',
            )
            for cand in plan.candidates
        ]
        self._conn.send_headers(
            stream_id,
            [(":status", "103"), *link_headers, ("x-manifest-id", plan.manifest_id)],
        )
        log.info(
            "manifest stream %d mode=%s: sent 103 Early Hints with %d Link "
            "targets [%s]; finalization in %.2fs (%s)",
            stream_id,
            mode,
            len(plan.candidates),
            ", ".join(c.url for c in plan.candidates),
            plan.delay,
            "FAIL script" if plan.fail else f"select={plan.selected_key}",
        )

        # 2) The formal manifest is produced later (toolchain catalog frozen).
        task = asyncio.create_task(self._finalize_manifest(ticket))
        ticket.task = task
        self._manifest_tasks.add(task)
        task.add_done_callback(self._manifest_tasks.discard)

    async def _finalize_manifest(self, ticket: ManifestTicket) -> None:
        plan = ticket.plan
        try:
            await asyncio.sleep(plan.delay)
            async with self._lock:
                if self._closed or ticket.cancelled:
                    return
                if self._manifest_streams.get(ticket.stream_id) is not ticket:
                    return
                if plan.fail:
                    body = plan.failure_body()
                    self._conn.send_headers(
                        ticket.stream_id,
                        [
                            (":status", "500"),
                            ("content-type", "application/json; charset=utf-8"),
                            ("content-length", str(len(body))),
                            ("x-manifest-id", plan.manifest_id),
                        ],
                    )
                    self._conn.send_data(ticket.stream_id, body, end_stream=True)
                    log.warning(
                        "manifest %s mode=%s FAILED after %.2fs -> 500; "
                        "client is expected to cancel all prefetches and clear staging",
                        plan.manifest_id,
                        plan.mode,
                        plan.delay,
                    )
                else:
                    body = plan.final_body()
                    self._conn.send_headers(
                        ticket.stream_id,
                        [
                            (":status", "200"),
                            ("content-type", "application/json; charset=utf-8"),
                            ("content-length", str(len(body))),
                            ("cache-control", "no-store"),
                            ("x-manifest-id", plan.manifest_id),
                        ],
                    )
                    self._conn.send_data(ticket.stream_id, body, end_stream=True)
                    selected = plan.selected
                    log.info(
                        "manifest %s mode=%s FINAL after %.2fs: selected %s url=%s "
                        "sha256=%s",
                        plan.manifest_id,
                        plan.mode,
                        plan.delay,
                        selected.key,
                        selected.url,
                        selected.sha256,
                    )
                await self._flush()
                self._manifest_streams.pop(ticket.stream_id, None)
        except asyncio.CancelledError:
            log.info(
                "manifest finalize for stream %d mode=%s canceled",
                ticket.stream_id,
                plan.mode,
            )
            raise
        except Exception as exc:  # noqa: BLE001 - best-effort final reply
            log.debug(
                "manifest finalize stream %d failed: %s: %s",
                ticket.stream_id,
                type(exc).__name__,
                exc,
            )
            self._manifest_streams.pop(ticket.stream_id, None)

    def _send_simple(self, stream_id: int, status: str, body: bytes) -> None:
        self._conn.send_headers(
            stream_id,
            [
                (":status", "200" if status == "200" else status),
                ("content-type", "text/plain; charset=utf-8"),
                ("content-length", str(len(body))),
            ],
        )
        self._conn.send_data(stream_id, body, end_stream=True)

    def _on_priority(self, event: PriorityUpdated) -> None:
        st = self._streams.get(event.stream_id)
        if st is None:
            log.info(
                "PRIORITY on inactive stream %d: weight=%d (recorded by h2 state machine)",
                event.stream_id,
                event.weight,
            )
            return
        old = st.weight
        st.weight = event.weight
        log.info(
            "PRIORITY stream %d: weight %d -> %d (depends_on=%d exclusive=%s); "
            "effective from the next round",
            st.id,
            old,
            st.weight,
            event.depends_on,
            event.exclusive,
        )

    # -------------------------------------------------------------- scheduler
    async def _round_loop(self) -> None:
        while not self._closed:
            try:
                await asyncio.wait_for(
                    self._wake.wait(), timeout=config.ROUND_INTERVAL
                )
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            if self._closed:
                return
            async with self._lock:
                try:
                    await self._run_one_round()
                    self._gc_streams()
                except Exception as exc:  # noqa: BLE001 - one bad round must not kill the connection
                    log.exception("scheduler round failed: %s: %s", type(exc).__name__, exc)
                    await self._flush()

    async def _run_one_round(self) -> None:
        # Reap finished/closed streams first.
        for st in list(self._streams.values()):
            if st.closed or (st.remaining == 0 and st.end_sent):
                self._streams.pop(st.id, None)
        if not self._streams:
            return

        self._round_no += 1
        round_no = self._round_no
        for st in self._streams.values():
            st.window = self._conn.local_flow_control_window(st.id)

        # The round budget must be capped by the OUTBOUND connection window
        # (the window the peer granted for server->client DATA). h2 keeps this
        # as ``outbound_flow_control_window``; ``inbound_flow_control_window``
        # is the opposite (receive) direction and stays ~65535 for GETs.
        conn_window = int(getattr(self._conn, "outbound_flow_control_window", 0))
        if conn_window <= 0:
            conn_window = self._conn.inbound_flow_control_window
        live = [s for s in self._streams.values() if s.remaining > 0]
        # Snapshot pre-scheduling windows so the "blocked" report reflects the
        # state going into this round, not the state mutated by plan_round.
        blocked_before = {s.id for s in live if s.window <= 0}
        grants = plan_round(live, config.ROUND_BUDGET, conn_window)

        granted_ids = {g.stream.id for g in grants}
        blocked = sorted(i for i in blocked_before if i not in granted_ids)
        grant_desc = ", ".join(
            f"{g.stream.id}:{g.num_bytes}B(w={g.stream.weight})" for g in grants
        ) or "-"
        log.info(
            "round %d: budget=%d conn_window=%d grants={%s} window_blocked=%s",
            round_no,
            min(config.ROUND_BUDGET, conn_window),
            conn_window,
            grant_desc,
            blocked or "-",
        )

        loop = asyncio.get_running_loop()
        for grant in grants:
            st = grant.stream
            first = st.data_frames == 0
            left = grant.num_bytes
            grant_sent = 0
            while left > 0:
                # Re-check h2's authoritative window per frame. The scheduler
                # snapshot and its per-stream credits are planning hints; the
                # shared connection window and coalesced WINDOW_UPDATE timing
                # can otherwise leave a one-byte boundary overshoot.
                try:
                    live_window = self._conn.local_flow_control_window(st.id)
                except Exception:  # noqa: BLE001 - stream gone
                    live_window = 0
                n = min(left, config.MAX_FRAME_PAYLOAD, max(0, live_window))
                if n <= 0:
                    # Window exhausted right now: defer the undelivered part of
                    # this grant to a later round by restoring plan_round's
                    # optimistic remaining deduction (offset/bytes_sent only
                    # count frames actually handed to h2).
                    st.remaining += left
                    log.info(
                        "stream %d: live flow window=%d blocks %d deferred grant byte(s)",
                        st.id,
                        live_window,
                        left,
                    )
                    break
                # END_STREAM is decided from the actual artifact position so it
                # is never sent before the final byte even if a stream received
                # several grants in one round.
                end = st.offset + n == st.size
                payload = pattern_bytes(st.offset, n, st.pattern_shift)
                try:
                    self._conn.send_data(st.id, payload, end_stream=end)
                except StreamClosedError:
                    st.closed = True
                    break
                except Exception as exc:  # noqa: BLE001 - flow/frame error: defer safely
                    log.warning(
                        "stream %d: send failed (%s: %s); deferring %d grant byte(s)",
                        st.id,
                        type(exc).__name__,
                        exc,
                        left,
                    )
                    st.remaining += left
                    break
                st.offset += n
                st.bytes_sent += n
                st.data_frames += 1
                left -= n
                grant_sent += n
                if end:
                    st.end_sent = True
                    log.info(
                        "stream %d: complete, %d bytes in %d DATA frames (ttfb %.3fs)",
                        st.id,
                        st.bytes_sent,
                        st.data_frames,
                        st.ttfb if st.ttfb is not None else -1.0,
                    )
            if first and st.data_frames:
                st.ttfb = loop.time() - st.requested_at
                log.info("stream %d: first DATA byte after %.3fs", st.id, st.ttfb)
        await self._flush()

    def _gc_streams(self) -> None:
        for st in list(self._streams.values()):
            if st.closed:
                self._streams.pop(st.id, None)


def build_server_plans() -> Dict[str, manifest.ManifestPlan]:
    """Build the scripted manifest plans from the current config/env."""
    catalog = manifest.build_catalog(
        config.ALPHA_ARTIFACT_SIZE, config.BETA_ARTIFACT_SIZE
    )
    return manifest.build_plans(
        catalog,
        delay_hit=config.MANIFEST_DELAY_HIT,
        delay_switch=config.MANIFEST_DELAY_SWITCH,
        delay_staged_full=config.MANIFEST_DELAY_STAGED_FULL,
        delay_fail=config.MANIFEST_DELAY_FAIL,
    )


def build_default_plans() -> Dict[str, manifest.ManifestPlan]:
    return build_server_plans()


async def serve() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    plans = build_server_plans()
    log.info(
        "manifest catalog: alpha=%d B sha=%s..., beta=%d B sha=%s...",
        plans["hit"].candidates[0].size,
        plans["hit"].candidates[0].sha256[:12],
        plans["hit"].candidates[1].size,
        plans["hit"].candidates[1].sha256[:12],
    )
    server = await asyncio.start_server(
        lambda r, w: H2ConnectionHandler(r, w, plans=plans).run(),
        host=config.HOST,
        port=config.PORT,
    )
    log.info(
        "h2c manifest-prefetch API listening on %s:%d (round_budget=%d bytes / %.3fs, "
        "stage cap default=%d B)",
        config.HOST,
        config.PORT,
        config.ROUND_BUDGET,
        config.ROUND_INTERVAL,
        config.PREFETCH_STAGE_MAX_BYTES,
    )
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # pragma: no cover - Windows
            pass

    async with server:
        await stop.wait()
    log.info("server stopped")


def main() -> None:
    asyncio.run(serve())


if __name__ == "__main__":
    main()
