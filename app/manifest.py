"""Manifest / Early-Hints prefetch domain logic (pure, no h2, no network).

This module owns everything that can be unit-tested without a socket:

* :class:`ArtifactSpec` - the two same-origin ``/artifact`` candidates, their
  deterministic byte content and the real SHA-256 of that content;
* :class:`ManifestPlan` - the four demo scenarios (``hit`` / ``switch`` /
  ``staged-full`` / ``fail``) and the final manifest JSON body;
* :func:`parse_link_headers` - parsing of the ``Link`` headers carried by the
  HTTP/2 ``103 Early Hints`` response;
* :class:`StagingStore` - the configurable total byte cap for *prefetched*
  bodies that are staged before the formal manifest arrives, with the
  commit/discard transition used once the manifest selects one candidate.

The wire protocol itself lives in :mod:`app.server` (103 + deferred final
response) and :mod:`app.prefetch_client` (same-connection prefetch, staging,
verification, cancellation and fallback).
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Deterministic artifact content
# ---------------------------------------------------------------------------

# 64 KiB ring table: byte i is i mod 256. A per-artifact ``shift`` rotates the
# ring so every candidate has distinct, reproducible content (and therefore a
# distinct real SHA-256), while staying cheap to generate in small chunks.
_RING = bytes(i % 256 for i in range(65536))


def ring_chunk(offset: int, n: int, shift: int = 0) -> bytes:
    """Return ``n`` deterministic artifact bytes starting at ``offset``.

    The byte at logical position ``i`` is ``(i + shift) mod 256``. The
    implementation slices the shared ring table and applies the rotation.
    """
    if n <= 0:
        return b""
    out = bytearray()
    remaining = n
    pos = offset
    while remaining > 0:
        start = pos % len(_RING)
        take = min(remaining, len(_RING) - start)
        chunk = _RING[start : start + take]
        if shift:
            chunk = bytes((b + shift) & 0xFF for b in chunk)
        out += chunk
        pos += take
        remaining -= take
    return bytes(out)


def ring_sha256(size: int, shift: int = 0) -> str:
    """SHA-256 of the full deterministic ring content of ``size`` bytes."""
    h = hashlib.sha256()
    for off in range(0, size, 65536):
        h.update(ring_chunk(off, min(65536, size - off), shift))
    return h.hexdigest()


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def verify_sha256(data: bytes, expected: str) -> bool:
    """Constant-time-ish digest check; both sides are hex strings."""
    if not expected:
        return False
    return hashlib.sha256(data).hexdigest() == expected.strip().lower()


def ring_checksum(size: int, shift: int = 0) -> int:
    """Sum of the deterministic ring bytes (cheap integrity check for the
    legacy ``/artifact?size=N`` stream whose content is the shift-0 ring)."""
    total = 0
    for off in range(0, size, 65536):
        total += sum(ring_chunk(off, min(65536, size - off), shift))
    return total


# ---------------------------------------------------------------------------
# Catalog and manifest plans
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ArtifactSpec:
    """One possible toolchain artifact advertised by Early Hints."""

    key: str
    size: int
    shift: int
    sha256: str
    blurb: str = ""

    @property
    def url(self) -> str:
        """Same-origin absolute-path reference used in Link / manifest."""
        return f"/artifact?candidate={self.key}"

    def chunk(self, offset: int, n: int) -> bytes:
        return ring_chunk(offset, n, self.shift)


def make_spec(key: str, size: int, shift: int, blurb: str = "") -> ArtifactSpec:
    if size <= 0:
        raise ValueError(f"artifact {key!r} size must be positive, got {size}")
    return ArtifactSpec(
        key=key,
        size=size,
        shift=shift,
        sha256=ring_sha256(size, shift),
        blurb=blurb,
    )


# Default catalog sizes. The server builds the live catalog from config so a
# deployment can shrink artifacts for a fast demo or grow them for a stress run.
DEFAULT_ALPHA_SIZE = 96 * 1024
DEFAULT_BETA_SIZE = 192 * 1024
DEFAULT_NORMAL_SIZE = 128 * 1024

# Ring rotations chosen so the two candidates never hash alike.
ALPHA_SHIFT = 11
BETA_SHIFT = 47


@dataclass(frozen=True)
class ManifestPlan:
    """Server-side script for one ``GET /manifest?mode=<mode>`` run."""

    mode: str
    manifest_id: str
    candidates: Tuple[ArtifactSpec, ...]
    selected_key: str
    # Seconds the server waits after sending 103 before the final response.
    delay: float
    # When True the final response is a 500 (manifest failure path).
    fail: bool = False
    # Human description used in logs / the demo report.
    story: str = ""

    @property
    def selected(self) -> ArtifactSpec:
        for cand in self.candidates:
            if cand.key == self.selected_key:
                return cand
        raise KeyError(f"selected {self.selected_key!r} not in candidates")

    def candidate_by_url(self, url: str) -> Optional[ArtifactSpec]:
        # Compare on the path+query without any host component.
        path = url.split("?", 1)[0]
        query = url.split("?", 1)[1] if "?" in url else ""
        for cand in self.candidates:
            cp = cand.url.split("?", 1)
            cpath, cquery = cp[0], cp[1] if len(cp) > 1 else ""
            if path == cpath and _query_key(cquery, "candidate") == _query_key(
                query, "candidate"
            ):
                return cand
        return None

    def final_body(self, issued_at: Optional[float] = None) -> bytes:
        """Build the formal manifest JSON returned after Early Hints."""
        issued_at = time.time() if issued_at is None else issued_at
        selected = self.selected
        payload = {
            "manifest_id": self.manifest_id,
            "mode": self.mode,
            "status": "final",
            "issued_at": issued_at,
            "schema": "toolchain-manifest/v1",
            "selected": {
                "key": selected.key,
                "url": selected.url,
                "size": selected.size,
                "sha256": selected.sha256,
            },
            "candidates": [
                {
                    "key": c.key,
                    "url": c.url,
                    "size": c.size,
                    "sha256": c.sha256,
                }
                for c in self.candidates
            ],
        }
        return json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")

    def failure_body(self) -> bytes:
        return json.dumps(
            {
                "manifest_id": self.manifest_id,
                "mode": self.mode,
                "status": "failed",
                "error": "toolchain manifest finalization timed out",
            },
            ensure_ascii=False,
        ).encode("utf-8")


def _query_key(query: str, name: str) -> Optional[str]:
    for part in query.split("&"):
        if not part:
            continue
        key, _, value = part.partition("=")
        if key == name:
            return value
    return None


def build_catalog(
    alpha_size: int = DEFAULT_ALPHA_SIZE,
    beta_size: int = DEFAULT_BETA_SIZE,
) -> Dict[str, ArtifactSpec]:
    """The two hinted same-origin artifacts, keyed by candidate name."""
    alpha = make_spec(
        "alpha", alpha_size, ALPHA_SHIFT, "primary toolchain candidate (ring shift 11)"
    )
    beta = make_spec(
        "beta", beta_size, BETA_SHIFT, "alternate toolchain candidate (ring shift 47)"
    )
    return {"alpha": alpha, "beta": beta}


def build_plans(
    catalog: Optional[Dict[str, ArtifactSpec]] = None,
    *,
    delay_hit: float = 1.2,
    delay_switch: float = 1.2,
    delay_staged_full: float = 3.0,
    delay_fail: float = 0.6,
) -> Dict[str, ManifestPlan]:
    """Construct the four demo scripts keyed by ``mode``."""
    catalog = catalog or build_catalog()
    alpha, beta = catalog["alpha"], catalog["beta"]
    pair = (alpha, beta)
    return {
        # Prefetch hit: both candidates are prefetched; the manifest picks
        # alpha, which is already fully staged -> verify and deliver at once.
        "hit": ManifestPlan(
            mode="hit",
            manifest_id="mf-hit-0001",
            candidates=pair,
            selected_key="alpha",
            delay=delay_hit,
            story="prefetch hit: selected alpha was fully prefetched",
        ),
        # Manifest switch: the client only prefetched the first hint (alpha);
        # the finalized manifest swaps the selection to beta, which has no
        # usable prefetch -> a formal download on the same connection.
        "switch": ManifestPlan(
            mode="switch",
            manifest_id="mf-switch-0002",
            candidates=pair,
            selected_key="beta",
            delay=delay_switch,
            story="manifest switches selection alpha -> beta",
        ),
        # Staging full: the small staging cap fills while both prefetches are
        # parked; an ordinary download on the same connection still completes;
        # the manifest picks beta and the selected prefetch is resumed.
        "staged-full": ManifestPlan(
            mode="staged-full",
            manifest_id="mf-stage-0003",
            candidates=pair,
            selected_key="beta",
            delay=delay_staged_full,
            story="staging cap full; parallel normal download proceeds",
        ),
        # Manifest failure: 103 + prefetches go out, then the final manifest
        # fails (500); the client must reset every prefetch and clear staging.
        "fail": ManifestPlan(
            mode="fail",
            manifest_id="mf-fail-0004",
            candidates=pair,
            selected_key="alpha",
            delay=delay_fail,
            fail=True,
            story="manifest failure cancels all prefetches and clears staging",
        ),
    }


# ---------------------------------------------------------------------------
# Link header parsing (HTTP/2 103 Early Hints)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class LinkHint:
    """One parsed ``Link`` hint, e.g. ``</artifact?candidate=alpha>; rel=preload``."""

    uri: str
    rel: str = "preload"
    as_type: Optional[str] = None
    params: Dict[str, str] = field(default_factory=dict)

    @property
    def candidate(self) -> Optional[str]:
        return _query_key(self.uri.split("?", 1)[1] if "?" in self.uri else "", "candidate")


def _split_link_fields(value: str) -> List[str]:
    """Split a Link header value on commas that are outside ``<>`` / quotes."""
    parts: List[str] = []
    depth_angle = 0
    in_quote = False
    start = 0
    for i, ch in enumerate(value):
        if ch == "<":
            depth_angle += 1
        elif ch == ">" and depth_angle:
            depth_angle -= 1
        elif ch == '"':
            in_quote = not in_quote
        elif ch == "," and depth_angle == 0 and not in_quote:
            parts.append(value[start:i].strip())
            start = i + 1
    tail = value[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def parse_link_value(value: str) -> List[LinkHint]:
    hints: List[LinkHint] = []
    for element in _split_link_fields(value):
        lt = element.find("<")
        gt = element.find(">")
        if lt < 0 or gt < 0 or gt < lt:
            continue
        uri = element[lt + 1 : gt].strip()
        params: Dict[str, str] = {}
        for raw_param in element[gt + 1 :].split(";"):
            raw_param = raw_param.strip()
            if not raw_param:
                continue
            name, sep, raw_value = raw_param.partition("=")
            name = name.strip().lower()
            val = raw_value.strip()
            if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
                val = val[1:-1]
            if sep:
                params[name] = val
            else:
                # Bare parameter (rare in Link); keep as flag.
                params[name] = "true"
        hints.append(
            LinkHint(
                uri=uri,
                rel=params.get("rel", "preload"),
                as_type=params.get("as"),
                params=params,
            )
        )
    return hints


def parse_link_headers(headers: Iterable[Tuple[str, object]]) -> List[LinkHint]:
    """Extract every hint from an h2 header iterable.

    Repeated ``link`` header fields (h2 preserves them as separate tuples) and
    comma-separated links inside one field are both handled. Header names may
    be ``str`` or ``bytes`` depending on the h2 configuration.
    """
    hints: List[LinkHint] = []
    for name, value in headers:
        if isinstance(name, bytes):
            name = name.decode("ascii", "replace")
        if name.lower() != "link":
            continue
        if isinstance(value, bytes):
            value = value.decode("utf-8", "replace")
        hints.extend(parse_link_value(str(value)))
    return hints


# ---------------------------------------------------------------------------
# Staging quota (client-side, but pure and unit-tested)
# ---------------------------------------------------------------------------

class StagingStore:
    """Tracks staged prefetch bytes against a configurable total cap.

    Invariants:

    * For every *uncommitted* candidate key, ``used`` (sum of its admitted
      bytes) never exceeds ``max_bytes``.
    * When the formal manifest selects a key, :meth:`commit` moves that key
      out of cap accounting: the chosen artifact may grow to its full size
      while it is being read/verified. Its bytes stay tracked in ``per_key``
      for reporting.
    * :meth:`discard` / :meth:`discard_all` release staging (used when an
      unselected prefetch is cancelled or the manifest fails).
    """

    def __init__(self, max_bytes: int) -> None:
        if not isinstance(max_bytes, int) or max_bytes <= 0:
            raise ValueError(f"staging cap must be a positive integer, got {max_bytes!r}")
        self.max_bytes = max_bytes
        self.per_key: Dict[str, int] = {}
        self.committed: set[str] = set()
        # High-water mark of cap-accounted (uncommitted) usage.
        self.peak_used = 0

    @property
    def used(self) -> int:
        """Bytes currently counted against the cap (uncommitted keys)."""
        return sum(n for k, n in self.per_key.items() if k not in self.committed)

    @property
    def staged_total(self) -> int:
        """All bytes held in staging buffers, including the committed key."""
        return sum(self.per_key.values())

    @property
    def room(self) -> int:
        return max(0, self.max_bytes - self.used)

    def is_committed(self, key: str) -> bool:
        return key in self.committed

    def admitted(self, key: str) -> int:
        return self.per_key.get(key, 0)

    def admit(self, key: str, n: int) -> bool:
        """Atomically admit ``n`` bytes for ``key`` if the cap allows.

        Committed (selected) keys bypass the cap. Returns whether the whole
        amount was admitted.
        """
        if n < 0:
            raise ValueError("cannot admit negative bytes")
        if key in self.committed:
            self.per_key[key] = self.per_key.get(key, 0) + n
            return True
        if self.used + n > self.max_bytes:
            return False
        self.per_key[key] = self.per_key.get(key, 0) + n
        self.peak_used = max(self.peak_used, self.used)
        return True

    def commit(self, key: str) -> None:
        """Mark the manifest-selected key as no longer cap-constrained."""
        self.per_key.setdefault(key, 0)
        self.committed.add(key)

    def discard(self, key: str) -> int:
        """Drop one key's staging; returns the number of bytes released."""
        n = self.per_key.pop(key, 0)
        self.committed.discard(key)
        return n

    def discard_all(self) -> int:
        """Clear every staging buffer accounting; returns bytes released."""
        total = sum(self.per_key.values())
        self.per_key.clear()
        self.committed.clear()
        return total


def admit_chunk(store: StagingStore, key: str, data: bytes) -> Tuple[bytes, bytes]:
    """Admit as much of an ordered chunk as the cap currently allows.

    Returns ``(staged_prefix, unadmitted_suffix)``. The prefix is the byte
    range that belongs in the artifact buffer now (in stream order); the
    suffix stays in the slot's ordered backlog and is retried after quota is
    released. For a committed key the whole chunk is always staged.
    """
    if not data:
        return b"", b""
    if store.admit(key, len(data)):
        return data, b""
    room = store.room
    if room <= 0:
        return b"", data
    head = data[:room]
    # room bytes must fit by construction; admit atomically.
    if not store.admit(key, room):  # pragma: no cover - defensive
        return b"", data
    return head, data[room:]
