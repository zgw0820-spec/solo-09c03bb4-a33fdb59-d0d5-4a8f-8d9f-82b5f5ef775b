"""Per-round weighted DATA-budget scheduler.

One instance of this logic runs per HTTP/2 connection. Every round the
connection has a fixed byte budget (``round_budget``) that is shared by all
open streams. The budget of a round is distributed among the streams that
*can* send in that round, proportionally to their current weights.

Design rules (see README "Scheduling semantics"):

1. Weighted share per round. Only streams that still have payload, are not
   reset/closed and have a non-zero flow-control window take part.
2. Remainders settle across rounds. Each stream keeps a fractional
   ``credit``; floor(credit) bytes are sendable in the current round and the
   sub-byte fractional part is kept, so a share that does not divide to an
   integer is settled in later rounds.
3. Window-blocked shares are re-gifted inside the same round. A stream whose
   flow window cannot absorb its share (or that finishes mid-round) loses the
   unspent part of *this* round's credit; it is redistributed to the other
   active streams immediately. When its window is replenished later it simply
   rejoins future rounds - nothing is retro-paid for the paused period.
4. Connection flow control is applied on top: the caller passes the current
   connection window and the round budget is capped by it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Protocol

# Floating point credits can leave dust like 0.9999999998 instead of 1.0;
# treat anything closer than this as zero when deciding "stream still has
# credit".
_EPS = 1e-9


class SendableStream(Protocol):
    # hyper-h2 weight, 1..256 (RFC 7540 default is 16).
    weight: int
    # Remaining local flow-control window for this stream (bytes).
    window: int
    # Fractional byte credit carried across rounds.
    credit: float
    # True while the stream still has payload DATA to send.
    remaining: int


@dataclass
class StreamGrant:
    """A (stream, bytes) decision produced for one round."""

    stream: object
    num_bytes: int


def plan_round(
    streams: List[SendableStream],
    round_budget: int,
    connection_window: int,
) -> List[StreamGrant]:
    """Decide how many DATA bytes each stream may send in this round.

    ``streams`` may be mutated: fractional credits are updated here and the
    credits of streams that turn out window-blocked are reclaimed.

    Returns a list of :class:`StreamGrant` (order is the iteration order of
    ``streams``). The granted bytes never exceed the round budget, the
    connection window or any stream window.
    """
    if round_budget <= 0 or connection_window <= 0 or not streams:
        return []

    budget = min(int(round_budget), int(connection_window))

    active = [
        s
        for s in streams
        if s.remaining > 0 and s.window > 0 and s.weight > 0
    ]
    if not active:
        return []

    # Pass 1: accrue this round's weighted share on top of any carried
    # fractional credit from earlier rounds ("remainder settles across
    # rounds").
    total_weight = sum(s.weight for s in active)
    for s in active:
        s.credit += budget * s.weight / total_weight

    # Pass 2: every stream spends the integer part of its credit. A stream
    # limited by its flow window or by its remaining payload cannot take the
    # whole integer part; the unspent part of this round's credit is given
    # back to the streams that can still send, inside this same round. The
    # loop always terminates because a pass either grants bytes or stops.
    grants: List[StreamGrant] = []
    while active:
        progressed = False
        reclaimed = 0.0

        for s in active[:]:
            whole = int(s.credit + _EPS)
            if whole <= 0:
                # Sub-integer remainder: carried to a later round.
                continue
            n = min(whole, s.window, s.remaining, budget)
            if n <= 0:
                continue
            grants.append(StreamGrant(s, n))
            s.credit -= n
            s.window -= n
            s.remaining -= n
            budget -= n
            progressed = True

            # Only the stream's OWN limits retire it from this round. Being
            # capped by the shared round budget is not a stream limit: it
            # keeps its unspent credit (fractional or whole) for later
            # rounds, which preserves long-run fairness across streams.
            own_limit = (
                s.window <= 0
                or s.remaining <= 0
                or whole > s.window
                or whole > s.remaining
            )
            if own_limit:
                # Window-blocked (or finished). Everything it cannot use now
                # - including integer credit it simply had no window for -
                # goes back into the pool for the others in this round. When
                # the window is replenished later it rejoins future rounds
                # with no retro-payment for the time it was blocked.
                reclaimed += s.credit
                s.credit = 0.0
                active.remove(s)

        # Streams that stayed integer-blocked across the pass (e.g. budget
        # got fully spent by earlier streams) simply keep their credit; it
        # either moves in the next inner pass or remains as carry-over.
        if reclaimed > _EPS and active:
            wsum = sum(o.weight for o in active)
            for o in active:
                o.credit += reclaimed * o.weight / wsum
        if not progressed or budget <= 0:
            break

    return grants
