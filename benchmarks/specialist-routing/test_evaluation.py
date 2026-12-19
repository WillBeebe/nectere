import json
from pathlib import Path
import unittest

from evaluate import CASES, score
from summarize import SPECIALIST, summarize


class EvaluationTests(unittest.TestCase):
    def test_schema_and_counts(self):
        expected = {key: label for key, _, label in CASES}
        self.assertEqual(score(expected), dict(schema="valid", missed=[], specialist=6, routine=6))
        self.assertEqual(score(dict(expected, k="accord-stage-architect"))["missed"], ["k"])
        self.assertEqual(score(dict(expected, k="arbitrary"))["schema"], "invalid_choice")
        self.assertEqual(score({})["schema"], "wrong_keys")
        for r in json.loads(Path(__file__).with_name("observations.json").read_text()):
            if r.get("schema") == "valid":
                self.assertEqual(len(CASES), r["specialist"] + r["routine"] + len(r["missed"]))
            else:
                self.assertNotIn("specialist", r)

    def test_count_each_eligible_swarm_once_in_assigned_arm(self):
        base = dict(id="internal", run="private", mode="suggest", first_seen="01",
                    recommendation=SPECIALIST, reason="repository_handoff", pilot=True)
        records = [dict(base, first_seen="02", selected=SPECIALIST),
                   dict(base, declined=True, offered=True),
                   dict(base, run="other", mode="observe", selected=SPECIALIST,
                        claimed=True, state="accepted", work_ms=900),
                   dict(base, run="pinned", reason="required"),
                   dict(base, run="outside", pilot=False)]
        data = summarize(records)
        self.assertEqual(data["suggest"]["eligible_runs"], 1)
        self.assertEqual(data["suggest"]["declined"], 1)
        self.assertEqual(data["suggest"]["specialist_assigned"], 0)
        self.assertEqual(data["observe"]["specialist_claimed"], 1)
        self.assertEqual(data["observe"]["median_claim_to_report_ms_if_accepted"], 900)
        self.assertNotIn("private", json.dumps(data))


if __name__ == "__main__":
    unittest.main()
