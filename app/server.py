"""Local HTTP/2 download API with a per-connection weighted round scheduler.

The speaks cleartext HTTP/2 (h2c with prior knowledge) on top of hyper-h2 and
asyncio. All streams on one connection share a configurable per-round DATA
byte budget; :mod:`app.scheduler` decides how every round's bytes are split
according to stream weights (tunable live with PRIORITY frames).
"""

from __future__ import annotations

import asyncio
import logging
import signal
from dataclasses import dataclass, field
from typing import Dict, List, Optional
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

from . import config
from .scheduler import plan_round

log = logging.getLogger("h2bandsrv")

# Deterministic dummy artifact content (repeating ring pattern).
_PATTERN = bytes(i % 256 for i in range(65536))


def pattern_bytes(offset: int, n: int) -> bytes:
    out = bytearray()
    while n > 0:
        start = offset % len(_PATTERN)
        take = min(n, len(_PATTERN) - start)
        out += _PATTERN[start : start + take]
        offset += take
        n -= take
    return bytes(out)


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

    @property
    def key(self) -> str:
        return f"stream{self.id}"


class H2ConnectionHandler:
    """One accepted TCP connection = one HTTP/2 connection + one scheduler."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self._reader = reader
        self._writer = writer
        h2_config = H2Configuration(client_side=False, header_encoding="utf-8")
        self._conn = H2Connection(config=h2_config)
        self._streams: Dict[int, StreamState] = {}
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
        elif isinstance(event, ConnectionTerminated):
            log.warning("peer sent GOAWAY: %s", event.error_code)
            self._closed = True
            self._wake.set()

    def _on_request(self, event: RequestReceived) -> None:
        headers = {k: v for k, v in event.headers}
        method = headers.get(":method", "GET")
        path = headers.get(":path", "/")
        parts = urlsplit(path)
        now = asyncio.get_running_loop().time()

        if method != "GET":
            self._send_simple(event.stream_id, "405", b"method not allowed\n")
            return

        if parts.path == "/healthz":
            self._send_simple(event.stream_id, "200", b"ok\n")
            return

        if parts.path == "/":
            body = (
                "h2 bandwidth-shifting download API\n"
                "GET /artifact?size=BYTES  - downloadable artifact\n"
                "GET /healthz              - liveness\n"
                "Tune weights with PRIORITY frames on open streams.\n"
            ).encode()
            self._send_simple(event.stream_id, "200", body)
            return

        if parts.path != "/artifact":
            self._send_simple(event.stream_id, "404", b"not found\n")
            return

        query = parse_qs(parts.query)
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

        st = StreamState(id=event.stream_id, size=size, remaining=size, requested_at=now)
        st.window = self._conn.local_flow_control_window(st.id)
        self._streams[st.id] = st
        self._conn.send_headers(
            st.id,
            [
                (":status", "200"),
                ("content-type", "application/octet-stream"),
                ("content-length", str(size)),
                ("cache-control", "no-store"),
            ],
        )
        log.info(
            "stream %d opened: GET %s (%d bytes), initial window %d, weight %d",
            st.id,
            path,
            size,
            st.window,
            st.weight,
        )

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
                await self._run_one_round()
                self._gc_streams()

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
            while left > 0:
                n = min(left, config.MAX_FRAME_PAYLOAD)
                end = (left == n) and st.remaining == 0
                payload = pattern_bytes(st.offset, n)
                try:
                    self._conn.send_data(st.id, payload, end_stream=end)
                except StreamClosedError:
                    st.closed = True
                    break
                st.offset += n
                st.bytes_sent += n
                st.data_frames += 1
                left -= n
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


async def serve() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    server = await asyncio.start_server(
        lambda r, w: H2ConnectionHandler(r, w).run(),
        host=config.HOST,
        port=config.PORT,
    )
    log.info(
        "h2c download API listening on %s:%d (round_budget=%d bytes / %.3fs)",
        config.HOST,
        config.PORT,
        config.ROUND_BUDGET,
        config.ROUND_INTERVAL,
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
