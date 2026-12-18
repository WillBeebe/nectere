#!/usr/bin/env python3
"""Deterministic fluid-resource discrete-event toy model; see README for assumptions."""
import argparse
from dataclasses import asdict, dataclass
import heapq
import json
import math


@dataclass(frozen=True)
class Config:
    slots: int = 20
    requests: int = 21
    gap_ms: float = 50.0
    correction_ms: float = 1050.0
    prefix_tokens: int = 128
    correction_tokens: int = 32
    kv_bytes_per_token: int = 16384
    kv_budget_bytes: int = 2097152
    prewarm: bool = False
    compute_units_s: float = 1000.0
    bandwidth_bytes_s: float = 20000000.0
    prefill_compute_per_token: float = 1.0
    prefill_bytes_per_token: float = 32768.0
    decode_compute_per_token: float = 4.0
    decode_bytes_per_token: float = 262144.0
    prefill_cap_tokens_s: float = 500.0
    decode_cap_tokens_s: float = 40.0
    max_background_tokens: int = 128

    def validate(self):
        if self.slots < 1 or self.requests < 1 or self.prefix_tokens < 1 or self.correction_tokens < 1 or self.max_background_tokens < 1:
            raise ValueError('slots, requests and token counts must be positive')
        if self.gap_ms < 0 or self.correction_ms < 0 or self.kv_budget_bytes < 0 or self.kv_bytes_per_token < 1:
            raise ValueError('times and KV budget must be nonnegative; KV bytes/token must be positive')
        for name in ('compute_units_s', 'bandwidth_bytes_s', 'prefill_compute_per_token', 'prefill_bytes_per_token', 'decode_compute_per_token', 'decode_bytes_per_token', 'prefill_cap_tokens_s', 'decode_cap_tokens_s'):
            if not math.isfinite(getattr(self, name)) or getattr(self, name) <= 0:
                raise ValueError(name + ' must be finite and positive')
        if not math.isfinite(self.gap_ms) or not math.isfinite(self.correction_ms):
            raise ValueError('times must be finite')


def simulate(policy, cfg):
    cfg.validate()
    if policy not in ('single', 'staggered', 'parallel', 'relay'):
        raise ValueError('unknown policy')
    # Events tie-break by insertion order; arrivals/interrupts precede completions.
    events, order = [], 0
    def schedule(t, kind, index):
        nonlocal order
        heapq.heappush(events, (t, order, kind, index))
        order += 1
    count = 1 if policy == 'single' else cfg.requests
    if policy in ('single', 'relay'):
        schedule(0.0, 'launch', 0)
    else:
        for i in range(count):
            schedule((i * cfg.gap_ms / 1000) if policy == 'staggered' else 0.0, 'launch', i)
    schedule(cfg.correction_ms / 1000, 'correction', -1)
    now = 0.0
    jobs = {}
    stats = {'launched_background': 0, 'warm_prefills': 0, 'cold_prefills': 0,
             'evicted_background': [], 'peak_background': 0, 'stale_tokens': 0,
             'first_corrected_token_ms': None, 'correction_latency_ms': None}
    cache_fits = cfg.prefix_tokens * cfg.kv_bytes_per_token <= cfg.kv_budget_bytes

    cache = cfg.prewarm and cache_fits
    stats['initial_prefix_cached'] = cache

    def launch(index, corrected=False):
        nonlocal jobs
        if not corrected:
            if len([j for j in jobs.values() if not j['corrected']]) >= cfg.slots:
                oldest = min(i for i, j in jobs.items() if not j['corrected'])
                del jobs[oldest]
                stats['evicted_background'].append(oldest)
            stats['launched_background'] += 1
        warm = cache
        if corrected:
            stats['correction_prefix_hit'] = warm
        stats['warm_prefills' if warm else 'cold_prefills'] += 1
        remaining = (0 if warm else cfg.prefix_tokens) + (cfg.correction_tokens if corrected else 0)
        jobs[index] = {'corrected': corrected, 'stage': 'prefill' if remaining else 'decode',
                       'remaining': float(remaining or 1), 'tokens': 0, 'cold': not warm}
        stats['peak_background'] = max(stats['peak_background'], sum(not j['corrected'] for j in jobs.values()))

    while events or jobs:
        # Process all arrivals at this timestamp before completion events.
        while events and events[0][0] <= now + 1e-12:
            _, _, kind, index = heapq.heappop(events)
            launch(index, corrected=(kind == 'correction'))
        if not jobs:
            now = events[0][0]
            continue
        n = len(jobs)
        rates = {}
        for i, j in jobs.items():
            if j['stage'] == 'prefill':
                cap, compute, bw = cfg.prefill_cap_tokens_s, cfg.prefill_compute_per_token, cfg.prefill_bytes_per_token
            else:
                cap, compute, bw = cfg.decode_cap_tokens_s, cfg.decode_compute_per_token, cfg.decode_bytes_per_token
            rates[i] = min(cap, cfg.compute_units_s / n / compute, cfg.bandwidth_bytes_s / n / bw)
        dt = min(j['remaining'] / rates[i] for i, j in jobs.items())
        if events:
            dt = min(dt, max(0.0, events[0][0] - now))
        for i, j in jobs.items():
            j['remaining'] -= rates[i] * dt
        now += dt
        # Defer completion on a simultaneous arrival to the next iteration.
        if events and events[0][0] <= now + 1e-12:
            continue
        for i in sorted(list(jobs)):
            j = jobs.get(i)
            if j is None or j['remaining'] > 1e-9:
                continue
            if j['stage'] == 'prefill':
                if j['cold'] and cache_fits:
                    cache = True
                j['stage'], j['remaining'] = 'decode', 1.0
            else:
                j['tokens'] += 1
                if j['corrected']:
                    stats['first_corrected_token_ms'] = round(now * 1000, 6)
                    stats['correction_latency_ms'] = round(now * 1000 - cfg.correction_ms, 6)
                    return {'policy': policy, **stats, 'cache_fits': cache_fits}
                # Times within 1e-12 seconds are treated as simultaneous.
                if now > cfg.correction_ms / 1000 + 1e-12:
                    stats['stale_tokens'] += 1
                if policy == 'relay' and j['tokens'] == 1 and i + 1 < count:
                    schedule(now + cfg.gap_ms / 1000, 'launch', i + 1)
                if j['tokens'] >= cfg.max_background_tokens:
                    del jobs[i]
                else:
                    j['remaining'] = 1.0
    raise RuntimeError('correction did not produce a token')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--gaps', default='50', help='comma-separated milliseconds')
    p.add_argument('--counts', default='21', help='comma-separated background request counts')
    p.add_argument('--slots', type=int, default=20)
    p.add_argument('--correction-ms', type=float, default=1050)
    p.add_argument('--kv-budget-bytes', type=int, default=2097152)
    p.add_argument('--prewarm', action='store_true', help='start with a compatible prefix cached if it fits')
    p.add_argument('--output', help='write JSON to this path instead of stdout')
    args = p.parse_args()
    try:
        gaps = [float(x) for x in args.gaps.split(',')]
        counts = [int(x) for x in args.counts.split(',')]
        runs = []
        for gap in gaps:
            for count in counts:
                cfg = Config(slots=args.slots, requests=count, gap_ms=gap, correction_ms=args.correction_ms, kv_budget_bytes=args.kv_budget_bytes, prewarm=args.prewarm)
                runs.append({'config': asdict(cfg), 'results': [simulate(policy, cfg) for policy in ('single', 'staggered', 'parallel', 'relay')]})
        report = json.dumps({'label': 'Illustrative estimates, not real model benchmarks', 'time_unit': 'ms', 'runs': runs}, indent=2, allow_nan=False) + '\n'
    except ValueError as exc:
        p.error(str(exc))
    if args.output:
        with open(args.output, 'w', encoding='utf-8') as f:
            f.write(report)
    else:
        print(report, end='')


if __name__ == '__main__':
    main()
