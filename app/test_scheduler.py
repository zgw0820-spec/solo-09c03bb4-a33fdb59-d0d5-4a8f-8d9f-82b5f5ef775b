"""Unit tests for the weighted round scheduler.

Run with:  python3 -m unittest app.test_scheduler -v
"""

from __future__ import annotations

import unittest
from dataclasses import dataclass
from typing import List, Tuple

from app.scheduler import StreamGrant, plan_round


@dataclass(eq=False)
class FakeStream:
    weight: int
    window: int
    remaining: int
    credit: float = 0.0


def pairs(grants: List[StreamGrant]) -> List[Tuple[FakeStream, int]]:
    return [(g.stream, g.num_bytes) for g in grants]


def sums(grants: List[StreamGrant]) -> dict:
    """Total bytes granted per stream (a stream can get several grants)."""
    out: dict = {}
    for g in grants:
        out[id(g.stream)] = out.get(id(g.stream), 0) + g.num_bytes
    return out


def total(grants: List[StreamGrant]) -> int:
    return sum(g.num_bytes for g in grants)


class SchedulerTest(unittest.TestCase):
    def test_equal_weights_split_budget(self):
        a, b = FakeStream(16, 1 << 20, 10000), FakeStream(16, 1 << 20, 10000)
        grants = plan_round([a, b], 1000, 1 << 30)
        self.assertEqual(pairs(grants), [(a, 500), (b, 500)])
        # No fractional remainder in this case.
        self.assertEqual(a.credit, 0.0)
        self.assertEqual(b.credit, 0.0)

    def test_remainder_carries_across_rounds(self):
        # Budget 10 over three equal streams: 3.333... credit each, only 3
        # bytes granted in the round; the fractional thirds must remain.
        a, b, c = (FakeStream(16, 1 << 20, 10000) for _ in range(3))
        grants = plan_round([a, b, c], 10, 1 << 30)
        self.assertEqual(total(grants), 9)
        for s in (a, b, c):
            self.assertAlmostEqual(s.credit, 1 / 3, places=9)
        # Second round: 3.333 newly accrued + 0.333 carried = 3.666, so each
        # stream again sends 3 bytes; the carried fraction grows to 2/3.
        grants2 = plan_round([a, b, c], 10, 1 << 30)
        self.assertEqual(total(grants2), 9)
        self.assertEqual(pairs(grants2), [(a, 3), (b, 3), (c, 3)])
        for s in (a, b, c):
            self.assertAlmostEqual(s.credit, 2 / 3, places=9)
        # Third round: 3.333 + 0.667 = 4.0 credit each. a and b take 4, the
        # round budget is then exhausted and c takes the remaining 2; its
        # unused 2 bytes of credit are re-gifted as carry onto a and b.
        grants3 = plan_round([a, b, c], 10, 1 << 30)
        self.assertEqual(pairs(grants3), [(a, 4), (b, 4), (c, 2)])
        self.assertEqual(total(grants3), 10)
        # Conservation over three rounds of budget 10: granted bytes plus
        # carried credit still equals exactly the 30 bytes accrued.
        self.assertAlmostEqual(
            total(grants) + total(grants2) + total(grants3)
            + sum(s.credit for s in (a, b, c)),
            30,
        )

    def test_weights_apply_to_next_round_not_in_flight_round(self):
        # Round 1 with equal weights.
        a, b = FakeStream(16, 1 << 20, 10000), FakeStream(16, 1 << 20, 10000)
        self.assertEqual(pairs(plan_round([a, b], 1000, 1 << 30)), [(a, 500), (b, 500)])
        # Client changes weight between rounds: the next round follows it.
        b.weight = 240
        d = sums(plan_round([a, b], 1000, 1 << 30))
        self.assertEqual(d[id(a)], 62)    # floor(62.5)
        self.assertEqual(d[id(b)], 937)   # floor(937.5)
        # The ungranted byte survives as fractional credit (0.5 each).
        self.assertAlmostEqual(a.credit + b.credit, 1.0, places=9)

    def test_window_blocked_share_redistributed_same_round(self):
        # a can only take 100 bytes although its weighted share is 500.
        a = FakeStream(16, window=100, remaining=10000)
        b = FakeStream(16, window=1 << 20, remaining=10000)
        d = sums(plan_round([a, b], 1000, 1 << 30))
        self.assertEqual(d[id(a)], 100)
        self.assertEqual(d[id(b)], 900)  # the other 400 are re-gifted at once
        # The blocked stream keeps no credit for the re-gifted bytes.
        self.assertEqual(a.credit, 0.0)

    def test_replenished_window_does_not_retro_pay(self):
        a = FakeStream(16, window=0, remaining=10000)
        b = FakeStream(16, window=1 << 20, remaining=10000)
        # a cannot take part at all while its window is zero.
        self.assertEqual(pairs(plan_round([a, b], 1000, 1 << 30)), [(b, 1000)])
        self.assertEqual(a.credit, 0.0)
        # Window replenished: a simply rejoins future rounds at its share,
        # there is no backlog credit for the rounds it sat out.
        a.window = 1 << 20
        d = sums(plan_round([a, b], 1000, 1 << 30))
        self.assertEqual(d[id(a)], 500)
        self.assertEqual(d[id(b)], 500)

    def test_connection_window_caps_round_budget(self):
        a, b = FakeStream(16, 1 << 20, 10000), FakeStream(16, 1 << 20, 10000)
        grants = plan_round([a, b], 1000, connection_window=300)
        self.assertEqual(total(grants), 300)
        self.assertEqual(pairs(grants), [(a, 150), (b, 150)])

    def test_zero_connection_window_sends_nothing(self):
        a = FakeStream(16, 1 << 20, 10000)
        self.assertEqual(plan_round([a], 1000, 0), [])

    def test_finished_stream_drops_out(self):
        a = FakeStream(16, 1 << 20, remaining=40)
        b = FakeStream(16, 1 << 20, remaining=10000)
        d = sums(plan_round([a, b], 1000, 1 << 30))
        self.assertEqual(d[id(a)], 40)
        self.assertEqual(d[id(b)], 960)
        self.assertTrue(a.remaining == 0 and a.credit == 0.0)

    def test_many_rounds_converge_to_weighted_proportion(self):
        # Fractional credits must not leak bytes: over many rounds the total
        # granted is exactly rounds * budget, split by weight.
        a, b = FakeStream(10, 1 << 30, 10 ** 9), FakeStream(30, 1 << 30, 10 ** 9)
        rounds, budget = 1000, 97  # deliberately awkward numbers
        sent = {id(a): 0, id(b): 0}
        for _ in range(rounds):
            for g in plan_round([a, b], budget, 1 << 30):
                sent[id(g.stream)] += g.num_bytes
        total_bytes = rounds * budget
        sent_total = sum(sent.values())
        # Everything not granted is still held as fractional carry-over
        # credit, so no budget byte is ever lost.
        self.assertAlmostEqual(sent_total + a.credit + b.credit, total_bytes, places=6)
        self.assertAlmostEqual(sent[id(a)] / total_bytes, 0.25, places=2)
        self.assertAlmostEqual(sent[id(b)] / total_bytes, 0.75, places=2)

    def test_long_run_fairness_equal_and_weighted(self):
        # No stream may be systematically starved by iteration order, with
        # equal or unequal weights, over many awkwardly-sized rounds.
        eq = [FakeStream(16, 1 << 30, 10 ** 9) for _ in range(5)]
        sent_eq = [0] * 5
        for _ in range(2000):
            for g in plan_round(eq, 97, 1 << 30):
                sent_eq[eq.index(g.stream)] += g.num_bytes
        ideal = sum(sent_eq) / 5
        self.assertLess(max(abs(x - ideal) for x in sent_eq), 8)

        w = [
            FakeStream(10, 1 << 30, 10 ** 9),
            FakeStream(30, 1 << 30, 10 ** 9),
            FakeStream(10, 1 << 30, 10 ** 9),
        ]
        acc = [0, 0, 0]
        for _ in range(3000):
            for g in plan_round(w, 97, 1 << 30):
                acc[w.index(g.stream)] += g.num_bytes
        tot = sum(acc)
        self.assertAlmostEqual(acc[0] / tot, 0.2, places=2)
        self.assertAlmostEqual(acc[1] / tot, 0.6, places=2)
        self.assertAlmostEqual(acc[2] / tot, 0.2, places=2)
        # Credit conservation again.
        self.assertAlmostEqual(tot + sum(s.credit for s in w), 3000 * 97, places=6)


if __name__ == "__main__":
    unittest.main()
