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


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    value = float(raw)
    if value < 0:
        raise ValueError(f"{name} must be non-negative, got {raw!r}")
    return value


# Bytes of shared DATA budget handed out to all streams each round.
ROUND_BUDGET = _int("H2_ROUND_BUDGET", 5000)

# Length of one round in seconds.
ROUND_INTERVAL = _float("H2_ROUND_INTERVAL", 0.1)

# One DATA frame is never larger than this even if a grant is bigger.
MAX_FRAME_PAYLOAD = _int("H2_MAX_FRAME_PAYLOAD", 16384)

# Default artifact size served at /artifact (query ?size=N overrides).
DEFAULT_ARTIFACT_SIZE = _int("H2_DEFAULT_ARTIFACT_SIZE", 200_000)

# Upper cap so a demo client cannot request a gigantic allocation.
MAX_ARTIFACT_SIZE = _int("H2_MAX_ARTIFACT_SIZE", 10_000_000)

# TCP listen host/port.
HOST = os.environ.get("H2_HOST", "0.0.0.0")
PORT = _int("H2_PORT", 8080)

# ---------------------------------------------------------------------------
# Manifest / HTTP/2 103 Early Hints prefetch demo
# ---------------------------------------------------------------------------

# Deterministic sizes of the two hinted same-origin candidate artifacts and
# of the ordinary download used by the "staging full" parallel demo.
ALPHA_ARTIFACT_SIZE = _int("ALPHA_ARTIFACT_SIZE", 96 * 1024)
BETA_ARTIFACT_SIZE = _int("BETA_ARTIFACT_SIZE", 192 * 1024)
NORMAL_ARTIFACT_SIZE = _int("NORMAL_ARTIFACT_SIZE", 128 * 1024)

# Server-side delay between the 103 Early Hints and the final manifest response
# for each scripted scenario (seconds).
MANIFEST_DELAY_HIT = _float("MANIFEST_DELAY_HIT", 1.2)
MANIFEST_DELAY_SWITCH = _float("MANIFEST_DELAY_SWITCH", 1.2)
MANIFEST_DELAY_STAGED_FULL = _float("MANIFEST_DELAY_STAGED_FULL", 3.0)
MANIFEST_DELAY_FAIL = _float("MANIFEST_DELAY_FAIL", 0.6)

# Client-side total byte cap for prefetched bodies staged BEFORE the formal
# manifest arrives (used by hit / switch / fail and as the general default).
PREFETCH_STAGE_MAX_BYTES = _int("PREFETCH_STAGE_MAX_BYTES", 2 * 1024 * 1024)

# Tight cap for the dedicated "staging fills up" demo so backpressure is
# observable within the first few rounds.
PREFETCH_STAGE_FULL_MAX_BYTES = _int("PREFETCH_STAGE_FULL_MAX_BYTES", 48 * 1024)

# Client SETTINGS_INITIAL_WINDOW_SIZE: small enough that a backpressured
# prefetch stream blocks the server's scheduler quickly.
PREFETCH_INITIAL_WINDOW = _int("PREFETCH_INITIAL_WINDOW", 16384)

# How long the client waits for the final manifest before declaring failure.
MANIFEST_WAIT_TIMEOUT = _float("MANIFEST_WAIT_TIMEOUT", 30.0)

# Directory where verified artifacts are delivered (written only after the
# SHA-256 check passes).
DELIVERY_DIR = os.environ.get("DELIVERY_DIR", "delivered")
