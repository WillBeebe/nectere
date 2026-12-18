import json
import tempfile
import unittest
from pathlib import Path

import numpy as np

import train
import transfer
from qwen import question


class Checks(unittest.TestCase):
    def test_pair_gradient(self):
        weights = train.initial(123)
        x = np.random.default_rng(7).normal(size=(5, 2, 48))
        y = np.array([0, 1, 0, 0, 1])
        gradient = train.gradient(weights, x, y)
        def loss():
            z = train.forward(weights, x)[-1]
            delta = z[np.arange(5), 1-y] - z[np.arange(5), y]
            return np.logaddexp(0, delta).mean()
        for w, g in zip(weights, gradient):
            i = np.abs(g).argmax()
            old = w.flat[i]
            w.flat[i] = old + 1e-6
            high = loss()
            w.flat[i] = old - 1e-6
            low = loss()
            w.flat[i] = old
            self.assertAlmostEqual((high-low)/2e-6, g.flat[i], places=6)

    def test_publish_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a, b = (train.packed(train.initial(i)) for i in range(2))
            first = train.publish(root, a, {})
            train.publish(root, b, {})
            old = root / (first["sha256"] + ".f32")
            self.assertEqual(old.read_bytes(), a)
            train.publish(root, old.read_bytes(), {})
            with self.assertRaises(ValueError):
                train.publish(root, b[:-4], {})
            self.assertEqual(json.loads((root / "current.json").read_text()), first)
            old.write_bytes(b)
            with self.assertRaises(ValueError):
                train.publish(root, a, {})

    def test_coords(self):
        board = "."*40+"m"+"."*23
        a = question(board, 1, [40*64+33,40*64+26])
        b = question(board,-1, [23*64+30,23*64+37])
        self.assertEqual(a, b)
        self.assertIn("A a3-b4 or B a3-c5", a)

    def test_no_teacher_at_inference(self):
        # The 8B reader needs only its own predictions, no gold or 14B.
        self.assertEqual(transfer.choices({"p":[[0,0,1,0]], "pred":[0,1]}, 8), (2,1))
        self.assertEqual(transfer.apply([.12], 0, 2, 1), 2)


if __name__ == "__main__":
    unittest.main()
