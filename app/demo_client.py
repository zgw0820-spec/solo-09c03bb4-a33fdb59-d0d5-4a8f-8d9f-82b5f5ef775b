"""Demo client: weight changes and single-stream pause on one HTTP/2 connection.

Timeline (all streams share a single TCP/HTTP/2 connection):

  t=0.0   open three parallel GET /artifact streams, all weight 16
  t=boost PRIORITY: boost one stream's weight on the root dependency node
  t=pause stop consuming one stream (no WINDOW_UPDATE): its flow window
          drains, the scheduler must give its share to the other streams
          for the duration of the pause
  t=resume consume everything again (one big WINDOW_UPDATE): the stream
          rejoins the rounds, without being retro-paid for paused time

At the end it prints, per stream: bytes received, time to first byte and
number of DATA frames, plus what the observed behaviour means.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.settings import SettingCodes
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    ResponseReceived,
    StreamEnded,
    StreamReset,
)

log = logging.getLogger("h2bandcli")


@dataclass
class ClientStream:
    id: int
    label: str
    started_at: float
    bytes_received: int = 0
    data_frames: int = 0
    first_byte_at: Optional[float] = None
    ended_at: Optional[float] = None
    paused: bool = False
    # Data received while paused (not acked), so we can ack on resume.
    unacked: int = 0
    # Running checksum (sum of byte values) to verify payload integrity,
    # since the server emits a deterministic ring pattern.
    checksum: int = 0
    done: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def ttfb(self) -> Optional[float]:
        if self.first_byte_at is None:
            return None
        return self.first_byte_at - self.started_at


def expected_checksum(n: int) -> int:
    """Sum of the server's ring-pattern bytes for the first n bytes."""
    full, rem = divmod(n, 256)
    # One full 0..255 cycle sums to 255*256/2 = 32640.
    return full * 32640 + rem * (rem - 1) // 2


class DemoClient:
    def __init__(
        self,
        host: str,
        port: int,
        initial_window: int,
        report_interval: float,
    ) -> None:
        self._host = host
        self._port = port
        self._report_interval = report_interval
        cfg = H2Configuration(client_side=True, header_encoding="utf-8")
        self._conn = H2Connection(config=cfg)
        # Small receive window makes the pause / replenishment behaviour
        # visible within a few rounds.
        self._initial_settings = {
            SettingCodes.INITIAL_WINDOW_SIZE: initial_window,
            SettingCodes.MAX_FRAME_SIZE: 16384,
        }
        self._streams: Dict[int, ClientStream] = {}
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------- transport
    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(
            self._host, self._port
        )
        self._conn.initiate_connection()
        self._conn.update_settings(self._initial_settings)
        await self._flush()
        log.info(
            "connected to %s:%d (h2c prior knowledge), sent settings %s",
            self._host,
            self._port,
            self._initial_settings,
        )

    async def _flush(self) -> None:
        data = self._conn.data_to_send()
        if data:
            assert self._writer is not None
            self._writer.write(data)
            await self._writer.drain()

    async def read_loop(self) -> None:
        assert self._reader is not None
        while True:
            data = await self._reader.read(65535)
            if not data:
                log.info("server closed the connection")
                return
            async with self._lock:
                events = self._conn.receive_data(data)
                for event in events:
                    self._handle(event)
                await self._flush()

    def _handle(self, event) -> None:
        if isinstance(event, ResponseReceived):
            status = dict(event.headers).get(":status")
            log.info("stream %d: response headers (:status=%s)", event.stream_id, status)
        elif isinstance(event, DataReceived):
            st = self._streams.get(event.stream_id)
            if st is None:
                return
            now = asyncio.get_running_loop().time()
            n = len(event.data)
            st.bytes_received += n
            st.data_frames += 1
            st.checksum += sum(event.data)
            if st.first_byte_at is None:
                st.first_byte_at = now
                log.info("stream %d (%s): first DATA byte, %d B frame", st.id, st.label, n)
            if st.paused:
                # Hold the bytes back: no WINDOW_UPDATE is sent, so once the
                # receive window drains the server's flow window hits zero.
                st.unacked += n
                log.info(
                    "stream %d (%s): PAUSED - buffering %d B (unacked total %d B)",
                    st.id,
                    st.label,
                    n,
                    st.unacked,
                )
            else:
                self._conn.acknowledge_received_data(n, st.id)
        elif isinstance(event, StreamEnded):
            st = self._streams.get(event.stream_id)
            if st:
                st.ended_at = asyncio.get_running_loop().time()
                st.done.set()
                log.info("stream %d (%s): END_STREAM", st.id, st.label)
        elif isinstance(event, StreamReset):
            st = self._streams.get(event.stream_id)
            if st:
                st.done.set()
                log.warning("stream %d reset: %s", st.id, event.error_code)
        elif isinstance(event, ConnectionTerminated):
            log.warning("server GOAWAY: %s", event.error_code)
            for st in self._streams.values():
                st.done.set()

    # ------------------------------------------------------------- actions
    async def get_artifact(self, label: str, size: int) -> ClientStream:
        async with self._lock:
            stream_id = self._conn.get_next_available_stream_id()
            st = ClientStream(
                id=stream_id,
                label=label,
                started_at=asyncio.get_running_loop().time(),
            )
            self._streams[stream_id] = st
            self._conn.send_headers(
                stream_id,
                [
                    (":method", "GET"),
                    (":scheme", "http"),
                    (":path", f"/artifact?size={size}"),
                    (":authority", f"{self._host}:{self._port}"),
                ],
            )
            await self._flush()
        log.info("opened stream %d (%s): GET /artifact?size=%d", stream_id, label, size)
        return st

    async def set_weight(self, stream_id: int, weight: int) -> None:
        """PRIORITY frame depending directly on the root node (id 0)."""
        async with self._lock:
            self._conn.prioritize(
                stream_id,
                weight=weight,
                depends_on=0,
                exclusive=False,
            )
            await self._flush()
        log.info(
            "sent PRIORITY stream %d: weight=%d depends_on=0 (root); next round applies",
            stream_id,
            weight,
        )

    async def pause(self, stream_id: int) -> None:
        st = self._streams[stream_id]
        st.paused = True
        log.info(
            "pausing stream %d (%s): further DATA will not be acked until resume",
            stream_id,
            st.label,
        )

    async def resume(self, stream_id: int) -> None:
        st = self._streams[stream_id]
        async with self._lock:
            if st.unacked:
                self._conn.acknowledge_received_data(st.unacked, st.id)
                log.info(
                    "resuming stream %d: one WINDOW_UPDATE replenishes %d B",
                    stream_id,
                    st.unacked,
                )
                st.unacked = 0
            st.paused = False
            await self._flush()

    async def close(self) -> None:
        assert self._writer is not None
        if not self._writer.is_closing():
            self._writer.close()

    # ------------------------------------------------------------- reporting
    def snapshot(self) -> List[ClientStream]:
        return sorted(self._streams.values(), key=lambda s: s.id)

    async def progress_reporter(self) -> None:
        while not all(s.done.is_set() for s in self._streams.values()):
            await asyncio.sleep(self._report_interval)
            parts = [
                f"{s.label}= {s.bytes_received:>7}B/{s.data_frames:>3}f"
                + (" [paused]" if s.paused else "")
                for s in self.snapshot()
            ]
            log.info("progress | " + " | ".join(parts))


def _print_report(streams: List[ClientStream], size: int) -> None:
    width = 92
    print()
    print("=" * width)
    print(" PER-STREAM RESULTS (one shared HTTP/2 connection, weighted rounds)")
    print("=" * width)
    header = (
        f"{'stream':<18}{'bytes recv':>12}{'TTFB (s)':>12}"
        f"{'DATA frames':>14}{'complete':>11}{'integrity':>12}"
    )
    print(header)
    print("-" * width)
    for s in streams:
        ttfb = "-" if s.ttfb is None else f"{s.ttfb:.3f}"
        complete = "yes" if s.bytes_received == size else "NO"
        integrity = (
            "ok"
            if s.bytes_received == size and s.checksum == expected_checksum(size)
            else "FAIL"
        )
        print(
            f"{s.label + ' (id ' + str(s.id) + ')':<18}"
            f"{s.bytes_received:>12}{ttfb:>12}{s.data_frames:>14}"
            f"{complete:>11}{integrity:>12}"
        )
    print("-" * width)
    print()


async def run_demo(args: argparse.Namespace) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    client = DemoClient(args.host, args.port, args.window, args.report_interval)
    await client.connect()
    reader_task = asyncio.create_task(client.read_loop())

    labels = ["A-default", "B-boosted", "C-paused"]
    streams = []
    try:
        for label in labels:
            streams.append(await client.get_artifact(label, args.size))
            await asyncio.sleep(args.stagger)

        reporter = asyncio.create_task(client.progress_reporter())

        await asyncio.sleep(args.boost_at)
        boosted = streams[1]
        print(
            f"\n>>> t={args.boost_at}s: PRIORITY {boosted.label} "
            f"weight 16 -> {args.high_weight} on root dependency (next round)\n"
        )
        await client.set_weight(boosted.id, args.high_weight)

        await asyncio.sleep(args.pause_at - args.boost_at)
        paused = streams[2]
        print(
            f"\n>>> t={args.pause_at}s: pause {paused.label}: stop consuming, "
            f"window={args.window} B will drain; its share goes to A and B "
            f"within the same rounds\n"
        )
        await client.pause(paused.id)

        await asyncio.sleep(args.resume_at - args.pause_at)
        print(
            f"\n>>> t={args.resume_at}s: resume {paused.label}: one WINDOW_UPDATE "
            f"replenishes the window; no retro-payment for the paused rounds\n"
        )
        await client.resume(paused.id)

        await asyncio.gather(*(s.done.wait() for s in streams))
        reporter.cancel()
        _print_report(client.snapshot(), args.size)

        # Short narrative of what the numbers should show.
        a, b, c = client.snapshot()
        print("Interpretation:")
        print(
            f"  * {b.label} gets more bytes per round after its weight jump "
            f"(w={args.high_weight} vs {a.label} w=16)."
        )
        print(
            f"  * while {c.label} was paused its window drained to zero; the "
            f"server logs 'window_blocked' and re-gifts its share inside each "
            f"same round."
        )
        print(
            f"  * after resume {c.label} catches up at its normal weighted "
            f"share; no extra burst repays the paused rounds."
        )
        print()
    finally:
        await client.close()
        reader_task.cancel()
        try:
            await reader_task
        except asyncio.CancelledError:
            pass


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--size", type=int, default=600_000, help="artifact bytes per stream")
    p.add_argument("--window", type=int, default=12_288, help="client INITIAL_WINDOW_SIZE")
    p.add_argument("--stagger", type=float, default=0.15, help="delay between stream opens (s)")
    p.add_argument("--boost-at", type=float, default=1.5)
    p.add_argument("--pause-at", type=float, default=3.5)
    p.add_argument("--resume-at", type=float, default=7.5)
    p.add_argument("--high-weight", type=int, default=128)
    p.add_argument("--report-interval", type=float, default=1.0)
    return p.parse_args()


def main() -> None:
    asyncio.run(run_demo(parse_args()))


if __name__ == "__main__":
    main()
