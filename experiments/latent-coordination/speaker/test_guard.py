import json
import unittest

import guard

import speaker


class GuardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.params = speaker.load()

    def dialogue(self, split, index):
        scene = tuple(values[index : index + 1] for values in speaker.scenes(split))
        return next(speaker.render(self.params, scene))["frames"], (scene[0][0] + 101).tolist()

    def test_unknown_draft_value_resolved(self):
        frames, memory = self.dialogue("new", 1)
        self.assertIn(108, frames[0]["tokens"])
        self.assertEqual(guard.guard(frames, memory), "match")
        self.assertEqual(guard.guard(frames, memory, familiar_only=True), "abstain")

    def test_wrong_slot_or_reference(self):
        frames, memory = self.dialogue("pairs", 1)
        self.assertEqual(guard.guard(frames, memory), "match")
        frames[2]["ref"] = 1
        self.assertEqual(guard.guard(frames, memory), "abstain")
        frames[2]["ref"] = 2
        # The copied value still agrees with memory. The question cites a different field.
        frames[1]["tokens"][0] = 11 + ((frames[1]["tokens"][0] - 10) % 4)
        self.assertEqual(guard.guard(frames, memory), "abstain")

    def test_unresolved_field_and_missing_answer(self):
        frames, memory = self.dialogue("two", 1)
        self.assertEqual(guard.guard(frames, memory), "dispute")
        frames[-1]["tokens"] = [21]
        self.assertEqual(guard.guard(frames, memory), "abstain")
        self.assertEqual(guard.guard(frames[:2], memory), "abstain")

    def test_prior_objection_survives_a_later_match(self):
        frames, memory = self.dialogue("pairs", 2)
        frames.append({"sender": "a", "kind": "refer", "tokens": [21], "ref": 4})
        self.assertEqual(guard.proposed(frames), "match")
        self.assertEqual(guard.guard(frames, memory), "dispute")

    def test_replicate_and_check_invisible_conflict(self):
        summary = guard.report()
        self.assertEqual(summary, json.loads((speaker.ROOT / "guard_results.json").read_text()))
        self.assertEqual(summary["new"]["model"]["false_matches"], 77)
        self.assertEqual(summary["new"]["literal"]["false_matches"], 0)
        self.assertEqual(summary["hidden_twins"]["literal"]["false_matches"], 512)


if __name__ == "__main__":
    unittest.main()
