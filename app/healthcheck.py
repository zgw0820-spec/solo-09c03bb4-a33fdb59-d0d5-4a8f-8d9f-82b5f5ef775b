"""Container health probe: a minimal h2c prior-knowledge GET /healthz.

Used by Docker Compose ``healthcheck`` so the demo client only starts once the
HTTP/2 server is actually answering, not merely when the TCP port is open.

Exit code 0 on a 200 response, 1 otherwise.
"""

from __future__ import annotations

import os
import socket
import sys

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import ResponseReceived, StreamEnded


def probe(host: str = "127.0.0.1", port: int | None = None, timeout: float = 3.0) -> bool:
    port = port or int(os.environ.get("H2_PORT", "8080"))
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except OSError:
        return False
    sock.settimeout(timeout)
    conn = H2Connection(config=H2Configuration(client_side=True, header_encoding="utf-8"))
    try:
        conn.initiate_connection()
        stream_id = conn.get_next_available_stream_id()
        conn.send_headers(
            stream_id,
            [
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/healthz"),
                (":authority", f"{host}:{port}"),
            ],
        )
        sock.sendall(conn.data_to_send())

        status: str | None = None
        while True:
            data = sock.recv(65535)
            if not data:
                break
            for event in conn.receive_data(data):
                if isinstance(event, ResponseReceived) and event.stream_id == stream_id:
                    status = dict(event.headers).get(":status")
                elif isinstance(event, StreamEnded) and event.stream_id == stream_id:
                    return status == "200"
    except (OSError, Exception):  # noqa: BLE001 - any probe failure means unhealthy
        return False
    finally:
        try:
            sock.close()
        except OSError:
            pass
    return status == "200"


def main() -> int:
    ok = probe()
    print("healthz:", "ok" if ok else "unhealthy")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
