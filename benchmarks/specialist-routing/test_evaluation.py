import json
from pathlib import Path
import unittest

from evaluate import CASES, PROFILES, score
import rubric_fari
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

    def test_fari_rubric_parity(self):
        for key, _, label in CASES:
            self.assertEqual(rubric_fari.expected_profile(key), label)
            self.assertTrue(rubric_fari.is_valid_profile(label))
            self.assertEqual(rubric_fari.is_specialist_case(key), label != "ordinary")
            self.assertEqual(rubric_fari.is_routine_case(key), label == "ordinary")
            want_grade = "routine_hit" if label == "ordinary" else "specialist_hit"
            self.assertEqual(rubric_fari.grade_choice(key, label), want_grade)
        self.assertEqual(len(PROFILES), 7)
        self.assertFalse(rubric_fari.is_valid_profile("arbitrary"))
        self.assertEqual(rubric_fari.grade_choice("a", "arbitrary"), "invalid_choice")
        self.assertEqual(rubric_fari.grade_choice("k", "accord-stage-architect"), "miss")
        self.assertEqual(rubric_fari.request_mode_kind("json"), "json_object")
        self.assertEqual(rubric_fari.request_mode_kind("schema"), "json_schema")
        self.assertEqual(rubric_fari.request_mode_kind("auto"), "tool_auto")
        self.assertEqual(rubric_fari.request_mode_kind("tool"), "tool_forced")


if __name__ == "__main__":
    unittest.main()
