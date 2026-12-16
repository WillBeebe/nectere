import unittest
from itertools import combinations_with_replacement

from model import PARTITIONS, components, estimate, make_ring, placement


class PlacementTest(unittest.TestCase):
    def test_distinct_owners_and_single_failure(self):
        ring = make_ring(10)
        self.assertEqual(len(ring), PARTITIONS)
        for owners in ring:
            self.assertEqual(len(set(owners)), 3)
        for down in range(10):
            for writer in range(1000):
                self.assertGreaterEqual(len(set(placement(ring, writer)) - {down}), 2)
        with self.assertRaises(ValueError):
            make_ring(2)

    def test_one_new_host_only_wins_its_own_new_primaries(self):
        old, new = make_ring(10), make_ring(11)
        changed = [b[0] for a, b in zip(old, new) if a[0] != b[0]]
        self.assertEqual(set(changed), {10})

    def test_sizing_fixture(self):
        for n, peak, mib, network, blocked in [(10, 324, 810, 10.45, 92),
                                               (20, 170, 425, 11.04, 37),
                                               (50, 83, 207.5, 11.45, 13),
                                               (100, 50, 125, 11.60, 7)]:
            with self.subTest(nodes=n):
                row = estimate(n, 1000, 4096, 600, 10, 5)
                self.assertEqual(row.peak_streams, peak)
                self.assertEqual(row.peak_mib, mib)
                self.assertAlmostEqual(row.network_mib_s, network, places=2)
                self.assertEqual(row.worst_pair_blocked, blocked)


class ConflictTest(unittest.TestCase):
    def test_every_small_pair_matches_scriptum_boundary_rules(self):
        spans = list(combinations_with_replacement(range(6), 2))
        for (a, b), (c, d) in combinations_with_replacement(spans, 2):
            overlap = (a == b == c == d) or (a < d and c < b)
            self.assertEqual(len(components([(1, a, b), (2, c, d)])), 1 if overlap else 2)

    def test_transitive_overlap_is_local_and_order_independent(self):
        edits = [(1, 1, 4), (2, 3, 6), (3, 5, 8), (4, 8, 9)]
        for order in (edits, reversed(edits)):
            self.assertEqual(components(order), [[1, 2, 3], [4]])

    def test_thousand_writers(self):
        for hot in (0, 100, 1000):
            edits = [(i, 10, 10) if i < hot else (i, i, i + 1) for i in range(1000)]
            groups = components(edits)
            self.assertEqual(sum(len(group) == 1 for group in groups), 1000 - hot)
            self.assertEqual([group for group in groups if len(group) > 1],
                             [list(range(hot))] if hot else [])


if __name__ == "__main__":
    unittest.main()
