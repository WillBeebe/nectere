"""Check the analytical controls against direct enumeration of small call sets."""
from collections import Counter
from itertools import combinations, product
from unittest import TestCase, main

if __package__:
    from .random_calls import evaluate
else:
    from random_calls import evaluate


def brute(rows, stratified):
    selected = Counter(f for f, _, _, call in rows if call)
    gains = [int(peer) - int(local) for _, local, peer, _ in rows]
    observed = sum(g for g, row in zip(gains, rows) if row[3])
    scores = []
    for subset in combinations(range(len(rows)), sum(selected.values())):
        if stratified and Counter(rows[i][0] for i in subset) != selected:
            continue
        scores.append(sum(gains[i] for i in subset))
    scores.sort()
    n = len(scores)
    return {"expected_gain": sum(scores) / n,
            "p_ge": sum(g >= observed for g in scores) / n,
            "interval95": [scores[(n - 1) // 40], scores[(39 * n - 1) // 40]]}


class RandomCallsTest(TestCase):
    def check_fixed(self, rows, gain):
        point = {"expected_gain": gain, "p_ge": 1, "interval95": [gain, gain]}
        self.assertEqual(evaluate(rows), {"uniform": point, "within_family": point})

    def test_empty_zero_and_tied(self):
        self.check_fixed([], 0)
        self.check_fixed([("a", False, False, False)] * 5, 0)
        self.check_fixed([("a", False, True, False), ("b", True, False, False)], 0)
        self.check_fixed([("x", True, True, True), ("x", False, False, False)] * 600, 0)

    def test_extremes(self):
        self.check_fixed([("a", False, True, True)] * 4 + [("b", True, False, True)], 3)
        for local in (True, False):
            rows = [("a", local, not local, i < 8) for i in range(10)]
            self.check_fixed(rows, -8 if local else 8)

    def test_family_allocation_explains_perfect_result(self):
        rows = [("a", False, True, True)] * 3 + [("b", True, False, False)] * 3
        result = evaluate(rows)
        self.assertEqual(result["uniform"], {"expected_gain": 0, "p_ge": 1 / 20,
                                            "interval95": [-3, 3]})
        self.assertEqual(result["within_family"], {"expected_gain": 3, "p_ge": 1,
                                                  "interval95": [3, 3]})

    def test_inclusive_quantile_boundaries(self):
        rows = [("a", True, False, False), ("a", False, True, True)]
        rows += [("a", True, True, False)] * 38
        self.assertEqual(evaluate(rows)["uniform"], {"expected_gain": 0, "p_ge": 0.025,
                                                    "interval95": [-1, 0]})

    def test_all_four_row_allocations(self):
        for changes in product((-1, 0, 1), repeat=4):
            for mask in product((False, True), repeat=4):
                rows = [(f, g < 0, g > 0, c) for f, g, c in zip("aabb", changes, mask)]
                self.assertEqual(evaluate(rows), {"uniform": brute(rows, False),
                                                  "within_family": brute(rows, True)})

    def test_nonbinary_flags(self):
        with self.assertRaises(ValueError):
            evaluate([("a", False, True, 2)])


if __name__ == "__main__":
    main()
