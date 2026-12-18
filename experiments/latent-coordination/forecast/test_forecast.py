import unittest

import numpy as np
from extract import FEATURES, TARGETS, extract
from train import auc, predict, run


def event(seq, action, name="", *, sec=None, gen=None, dissent=None, outcome=None):
    time = seq if sec is None else sec
    return (
        seq,
        action,
        name,
        f"2026-01-01T00:{time // 60:02d}:{time % 60:02d}Z",
        gen,
        None,
        None,
        10,
        outcome,
        dissent,
    )


START = [
    event(1, "goal_created"),
    event(2, "task_claimed", "x", gen="1"),
    event(3, "work_reported", "x", outcome="completed"),
]


class TestPrefixes(unittest.TestCase):
    def test_label_does_not_change_features(self):
        pair = []
        for t, flag in [(63, "false"), (64, "true")]:
            _, rows, _ = extract(
                START
                + [
                    event(4, "witness_reviewed", "x", sec=t, dissent=flag),
                    event(5, "witness_reviewed", "x", sec=80, dissent="true"),
                ]
            )
            self.assertEqual(len(rows), 1)
            pair.append(rows[0][1])
        self.assertEqual(pair[0][0], pair[1][0])
        self.assertEqual([pair[0][1], pair[1][1]], [[0, 0], [1, 1]])
        self.assertEqual(len(pair[0][0]), len(FEATURES))

    def test_right_censor_and_retry(self):
        for outcome in ("task_cancelled", "task_superseded", "task_finalized", "task_skipped"):
            _, rows, counts = extract(
                START
                + [
                    event(4, outcome, "x"),
                    event(5, "task_claimed", "x", gen=2),
                    event(6, "work_reported", "x", outcome="completed"),
                    event(7, "witness_reviewed", "x", dissent=True),
                ]
            )
            self.assertEqual(counts["eligible"], 1)
            self.assertEqual(rows, [])
        self.assertEqual(extract(START)[1], [])
        self.assertEqual(extract(START + [event(4, "witness_reviewed", "x")])[1], [])

    def test_missing_history(self):
        with self.assertRaises(ValueError):
            extract(START[1:])
        with self.assertRaises(ValueError):
            extract(START + [event(5, "post")])

    def test_held_out_data_has_no_influence_on_fit(self):
        rng = np.random.default_rng(732)
        groups = [[[rng.random(15), rng.integers(2, size=2)] for _ in range(4)] for _ in range(10)]
        data = {"features": FEATURES, "targets": TARGETS, "groups": groups, "cut": 7, "totals": {}}
        first, _ = run(data)
        for group in groups[7:]:
            for row in group:
                row[0] += 100
                row[1] = 1 - row[1]
        second, _ = run(data)
        for key in first:
            np.testing.assert_array_equal(first[key], second[key])
        prediction, _ = predict(np.zeros((1, 15)), [first[f"model_0_{i}"] for i in range(4)])
        self.assertTrue(np.all((prediction >= 0) & (prediction <= 1)))

    def test_ranking(self):
        y = np.array([1, 0, 0])
        self.assertEqual(auc(y, np.array([1.0, 1.0, 0.0])), 0.75)
        self.assertIsNone(auc(np.ones(3), y))


if __name__ == "__main__":
    unittest.main()
