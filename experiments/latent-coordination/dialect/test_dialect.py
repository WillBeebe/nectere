import json
import unittest
from pathlib import Path

import learn
import numpy as np
import teach

ROOT = Path(__file__).resolve().parent


class TestDialect(unittest.TestCase):
    def test_balanced_disjoint_folds(self):
        self.assertEqual(sorted(learn.FOLDS.ravel()), list(range(64)))
        for test in learn.FOLDS:
            np.testing.assert_array_equal(learn.BITS[test].sum(0), [8] * 6)

    def test_bundle_and_wire(self):
        wire = learn.wire((ROOT / "model.json").read_bytes())
        self.assertEqual(wire, json.loads((ROOT / "wire.json").read_bytes()))
        self.assertEqual(wire["heldout"], learn.FOLDS[0].tolist())
        prediction = np.array(wire["answers"])[wire["words"]]
        self.assertEqual(learn.measure(prediction, learn.FOLDS[0]), [70, 0])
        self.assertEqual(learn.measure(learn.exact_code(), learn.WORLDS), [320, 8])
        self.assertEqual(len(np.unique(learn.exact_code(), axis=0)), 8)

    def test_retrain(self):
        actual = learn.train()
        saved = json.loads((ROOT / "results.json").read_bytes())
        self.assertEqual(actual["summary"], saved["summary"])
        self.assertEqual(actual["rows"], saved["rows"])

    def test_translation_anchors(self):
        original = np.arange(8)
        other = np.roll(original, 1)
        self.assertEqual(teach.teach(original, other, [1, 2]).tolist(), [0, 0, 1, 3, 4, 5, 6, 7])
        self.assertEqual(
            teach.experiment(),
            json.loads(
                (ROOT / "translation.json").read_bytes(),
                object_hook=lambda x: {int(k) if k.isdigit() else k: v for k, v in x.items()},
            ),
        )


if __name__ == "__main__":
    unittest.main()
