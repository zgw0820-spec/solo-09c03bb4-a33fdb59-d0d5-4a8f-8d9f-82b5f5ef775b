"""Connection-wide tunables, overridable through environment variables."""

from __future__ import annotations

import os


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}")
    return value


# Bytes of shared DATA budget handed out to all streams each round.
ROUND_BUDGET = _int("H2_ROUND_BUDGET", 5000)

# Length of one round in seconds.
ROUND_INTERVAL = float(os.environ.get("H2_ROUND_INTERVAL", "0.1"))

# One DATA frame is never larger than this even if a grant is bigger.
MAX_FRAME_PAYLOAD = _int("H2_MAX_FRAME_PAYLOAD", 16384)

# Default artifact size served at /artifact (query ?size=N overrides).
DEFAULT_ARTIFACT_SIZE = _int("H2_DEFAULT_ARTIFACT_SIZE", 200_000)

# Upper cap so a demo client cannot request a gigantic allocation.
MAX_ARTIFACT_SIZE = _int("H2_MAX_ARTIFACT_SIZE", 10_000_000)

# TCP listen host/port.
HOST = os.environ.get("H2_HOST", "0.0.0.0")
PORT = _int("H2_PORT", 8080)
