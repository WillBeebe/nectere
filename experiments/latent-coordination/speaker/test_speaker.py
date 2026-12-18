import json
import unittest

import numpy as np

import speaker as s


class SpeakerTests(unittest.TestCase):
    def test_splits(self):
        local, draft, _ = s.scenes("train", 6144)
        train = set(map(tuple, local))
        self.assertFalse(np.any((draft - local) % 7 == 1))
        self.assertLess(draft.max(), 7)
        for split in ("ordinary", "pairs", "new", "two"):
            test, draft, _ = s.scenes(split)
            self.assertTrue(train.isdisjoint(map(tuple, test)))
            if split == "pairs":
                self.assertEqual(set(((draft - test) % 7).flatten()), {0, 1})
            if split == "new":
                self.assertTrue(np.all(draft[draft != test] == 7))

    def test_replication(self):
        params = s.load()
        self.assertEqual(sum(p.size for p in params), 1204)
        expected = json.loads((s.ROOT / "results.json").read_text())["193"]
        linear = s.linear_baseline(s.examples(s.scenes("train", 6144)))
        for split, metrics in expected.items():
            self.assertEqual(s.evaluate(params, s.scenes(split), linear), metrics)

    def test_export_and_semantics(self):
        scene = s.scenes("pairs")
        rows = list(s.render(s.load(), scene))
        self.assertEqual(
            rows[:24],
            [json.loads(line) for line in (s.ROOT / "dialogues.jsonl").read_text().splitlines()],
        )
        self.assertEqual(sum(len(row["frames"]) for row in rows), 5120)
        for row, memory, draft, record in zip(rows, *scene):
            frames = row["frames"]
            self.assertEqual(frames[0]["tokens"], (draft + 101).tolist())
            changed = np.flatnonzero(memory != draft)
            self.assertEqual(len(frames), 4 if changed.size else 2)
            if changed.size:
                slot = changed[0]
                self.assertEqual(frames[1]["kind"], "which")
                self.assertEqual(frames[1]["tokens"], [slot + 11])
                self.assertEqual(frames[2]["kind"], "clarify")
                self.assertEqual(frames[2]["tokens"], [slot + 11, record[slot] + 101])
            self.assertEqual(frames[-1]["kind"], "refer")
            self.assertEqual(frames[-1]["tokens"], [21 if np.array_equal(memory, record) else 22])
            self.assertEqual([f["ref"] for f in frames[1:]], list(range(1, len(frames))))

    def test_unseen_value_failure_survives_rendering(self):
        scene = s.scenes("new")
        failed = sum(
            1
            for row, memory, _, record in zip(s.render(s.load(), scene), *scene)
            if row["frames"][-1]["tokens"] == [21] and np.any(memory != record)
        )
        self.assertEqual(failed, 77)


if __name__ == "__main__":
    unittest.main()
