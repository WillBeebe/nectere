import json
import unittest
from unittest.mock import patch

import trial
from test_verify import CANDIDATE


def task(arm, block="pilot", answers=(CANDIDATE,)):
    stages = ["plan"]
    if arm in ("both", "compact"):
        stages.append("compact")
    stages += ["implement", "repair"][:len(answers)]
    for i, stage in enumerate(stages, start=1):
        low = arm in ("both", "taper") and i > 1
        usage = dict(input_tokens=i * 80, output_tokens=i * 20, thinking_tokens=0,
                     cache_read_tokens=i * 50, total_tokens=i * 100)
        yield dict(arm=arm, block=block, conversation_id=block + arm, num_turns=i,
                   model=trial.SONNET + ("-low" if low else "-medium"),
                   exit_code=0, status="SUCCESS", stage=stage, usage=usage,
                   native_expanded=stage == "compact",
                   response=dict(zip(("implement", "repair"), answers)).get(stage, ""))


class TrialTest(unittest.TestCase):
    def test_failure_and_repair_are_charged_once(self):
        failures = list(task("both", "short", ("bad", "bad")))
        repairs = list(task("both", "long", ("bad", CANDIDATE)))
        controls = list(task("steady", "short")) + list(task("steady", "long"))
        r = trial.report(failures + repairs + controls, trial.BLOCKS)
        both = r["arms"]["both"]
        self.assertEqual(both["repairs"], 2)
        self.assertEqual(both["accepted"], 1)
        self.assertEqual(both["first_pass_accepts"], 0)
        self.assertEqual(both["tokens_per_accept"], 800)
        self.assertEqual(both["including_cache_reads_per_accept"], 1200)
        self.assertEqual(r["savings_pct_vs_steady"]["both"]["tokens_per_accept"], -300)

    def test_interrupted_pilot(self):
        plan, impl = task("steady")
        failed = dict(impl, response="", exit_code=3, status="ERROR", usage=plan["usage"])
        rows = [plan, failed] + list(task("both"))
        r = trial.report(rows, ("pilot",))
        self.assertTrue(r["interrupted"])
        self.assertEqual(r["arms"]["steady"]["tokens"], 100)
        self.assertIsNone(r["arms"]["steady"]["tokens_per_accept"])
        self.assertIsNone(r["savings_pct_vs_steady"]["both"])
        self.assertEqual(trial.next_turn(rows[:2], "pilot", "steady", trial.SONNET)[0], "implement")
        rows.append(dict(impl, num_turns=3))
        final = trial.report(rows, ("pilot",))
        self.assertEqual(final["arms"]["steady"]["tokens_per_accept"], 200)
        self.assertEqual(final["savings_pct_vs_steady"]["both"]["tokens_per_accept"], -50)

    def test_counters_and_protocol(self):
        plan, compact, impl = task("compact")
        self.assertEqual(len(trial.ledger([plan, compact, compact, impl])[("pilot","compact")]), 3)
        for invalid in [
            [plan, impl], [compact], [plan, dict(compact, native_expanded=False)],
            [plan, dict(compact, usage=plan["usage"])],
            [plan, dict(compact, conversation_id="other")],
            [plan, dict(compact, num_turns=4)],
            [plan, dict(compact, usage=dict(compact["usage"], input_tokens=0))],
            [plan, dict(compact, model=trial.CARBON + "-medium")],
            [plan, dict(compact, usage={})],
        ]:
            with self.assertRaises(ValueError):
                trial.ledger(invalid)

    def test_quota_floor(self):
        group = {"buckets": [{"id": "3p-weekly", "remaining_fraction": 0.001}]}
        mock = json.dumps({"command": {"data": {"groups": [group]}}})
        with patch("trial.subprocess.check_output", return_value=mock), self.assertRaises(SystemExit):
            trial.quota(trial.SONNET, ".")


if __name__ == "__main__":
    unittest.main()
