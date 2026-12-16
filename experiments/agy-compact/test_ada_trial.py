import tempfile
import unittest
from pathlib import Path

import ada_trial as study
from test_verify import CANDIDATE


class AdaTrialTests(unittest.TestCase):
    def test_retry_and_detail_accounting(self):
        leg = dict(prompt_tokens=8, completion_tokens=3, cache_usage_source="provider",
                   prompt_tokens_details={"cached_tokens": 6},
                   completion_tokens_details={"reasoning_tokens": 1})
        usage = dict(prompt_tokens=16, completion_tokens=6, calls=[leg, leg])
        result = study.counts(usage)
        self.assertEqual(result["total"], 22)
        self.assertEqual(result["cached"], 12)
        self.assertEqual(result["reasoning"], 2)
        self.assertEqual(result["provider_attempts"], 2)
        self.assertIsNone(study.counts(dict(leg, cache_usage_source="unknown"))["cached"])
        for changes in ({"calls": [{}]}, {"total_tokens": 34}, {"completion_tokens": None},
                        {"prompt_tokens": -1}):
            with self.assertRaises(ValueError):
                study.counts(dict(usage, **changes))

    def test_replay_and_rework(self):
        requests = []
        def send(body):
            requests.append((body["model"], len(body["messages"])))
            content = ("plan", "summary", "draft", "bad", CANDIDATE)[len(requests)-1]
            return dict(usage={"total": 10}, status=200, returned=body["model"], text=content, finish="stop")

        with tempfile.TemporaryDirectory() as d:
            args = Path(d), "glm", "long-revision", "both"
            result = study.run_task(*args, True, send)
            self.assertEqual(result["tokens"], 50)
            self.assertFalse(result["first_pass"])
            self.assertTrue(result["accepted"])
            self.assertEqual([n for _, n in requests], [1, 3, 2, 4, 6])
            self.assertEqual(requests[0][0], "glm-5.3")
            self.assertTrue(all(name == "glm-5.3-flash" for name, _ in requests[1:]))
            self.assertEqual(result, study.run_task(*args, False, self.fail))

    def test_denominator_and_missing_cells(self):
        tasks = []
        for a in study.ARMS:
            for b in ("short", "long"):
                ok = a == "steady" or (b == "long" and a != "both")
                tasks.append(dict(arm=a, block=b, family="sonnet", tokens=40, calls=[],
                                  first_pass=ok, accepted=ok))
        report = study.summarize(tasks)
        self.assertEqual(report["steady"]["tokens_per_accept"], 40)
        self.assertEqual(report["taper"]["tokens_per_accept"], 80)
        self.assertEqual(report["taper"]["savings_pct"], -100)
        self.assertIsNone(report["both"]["savings_pct"])
        self.assertIsNone(report["both"]["tokens_per_accept"])
        with self.assertRaises(ValueError):
            study.summarize(tasks[:-1])
        with self.assertRaises(ValueError):
            study.summarize(tasks + tasks[:1])


if __name__ == "__main__":
    unittest.main()
