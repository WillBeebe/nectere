import dataclasses
import json
from pathlib import Path
import subprocess
import sys
import unittest

from sim import Config, simulate


class SimulationTests(unittest.TestCase):
    def test_default_window_replaces_first(self):
        r = simulate('staggered', Config())
        self.assertEqual(r['launched_background'], 21)
        self.assertEqual(r['peak_background'], 20)
        self.assertEqual(r['evicted_background'], [0])
        self.assertGreater(r['correction_latency_ms'], 0)

    def test_deterministic_and_all_policies(self):
        for policy in ('single', 'staggered', 'parallel', 'relay'):
            self.assertEqual(simulate(policy, Config()), simulate(policy, Config()))
            self.assertGreaterEqual(simulate(policy, Config())['stale_tokens'], 0)

    def test_cache_capacity_changes_warm_prefills(self):
        warm = simulate('single', Config())
        cold = simulate('single', dataclasses.replace(Config(), kv_budget_bytes=0))
        self.assertGreater(warm['warm_prefills'], 0)
        self.assertEqual(cold['warm_prefills'], 0)
        self.assertFalse(cold['cache_fits'])
        self.assertGreater(cold['correction_latency_ms'], warm['correction_latency_ms'])

    def test_prewarm_needs_capacity_and_avoids_cold_start_stampede(self):
        cold = simulate('staggered', Config())
        warm = simulate('staggered', Config(prewarm=True))
        small = simulate('staggered', Config(prewarm=True, kv_budget_bytes=1))
        self.assertFalse(cold['correction_prefix_hit'])
        self.assertTrue(warm['correction_prefix_hit'])
        self.assertFalse(small['initial_prefix_cached'])
        self.assertFalse(small['correction_prefix_hit'])
        self.assertEqual(warm['cold_prefills'], 0)
        self.assertLess(warm['correction_latency_ms'], cold['correction_latency_ms'])

    def test_shared_resources_slow_correction_and_generate_stale_output(self):
        single = simulate('single', Config())
        many = simulate('staggered', Config())
        self.assertGreater(many['correction_latency_ms'], single['correction_latency_ms'])
        self.assertGreater(many['stale_tokens'], 0)
        self.assertEqual(single['launched_background'], 1)

    def test_stale_tokens_exclude_correction_arrival_tie(self):
        cfg = dataclasses.replace(Config(), prefix_tokens=1, correction_ms=27, max_background_tokens=1)
        self.assertEqual(simulate('single', cfg)['stale_tokens'], 0)
        self.assertEqual(simulate('single', dataclasses.replace(cfg, max_background_tokens=2))['stale_tokens'], 1)

    def test_correction_at_zero_is_not_blocked_by_launch_schedule(self):
        r = simulate('staggered', dataclasses.replace(Config(), correction_ms=0, gap_ms=100000))
        self.assertEqual(r['launched_background'], 1)
        self.assertIsNotNone(r['first_corrected_token_ms'])

    def test_cli_sweep_json(self):
        output = subprocess.check_output([sys.executable, '-B', str(Path(__file__).with_name('sim.py')), '--gaps', '0,50', '--counts', '2,21'], text=True)
        report = json.loads(output)
        self.assertEqual(len(report['runs']), 4)
        self.assertEqual(len(report['runs'][0]['results']), 4)

    def test_invalid_configuration(self):
        with self.assertRaises(ValueError):
            simulate('single', dataclasses.replace(Config(), slots=0))
        with self.assertRaises(ValueError):
            simulate('single', dataclasses.replace(Config(), gap_ms=float('nan')))


if __name__ == '__main__':
    unittest.main()
