"""Independent, offline replay of the snapshot policy. Expose only one check at a time."""
from collections import Counter
from hashlib import sha256
import json
from math import fsum, log
from pathlib import Path
from statistics import fmean, pstdev

ROOT = Path(__file__).resolve().parent
LEVELS = (4096, 8192, 16384, 32768)


def read(name):
    return json.loads((ROOT / name).read_bytes())


def vector(c, cap):
    p = c['p']
    a, b = sorted(p)[-2:]
    h = fsum(-x * log(x) for x in p if x > 0) / log(8)
    return [b, b-a, h, -log(max(1e-7, 1-b))/16, int(c['active']), int(c['open']),
            int(c['mark'] is not None), c['n']/cap, c['rep']]


def zscore(x, m):
    return [min(4, max(-4, (v-u)/s)) for v, u, s in zip(x, m['mean'], m['scale'], strict=True)]


def dot(x, w):
    return fsum(a*b for a, b in zip(x, w, strict=True))


def choose(c, cap, policy, price, fee):
    m = policy['models'][str(cap)]
    z = zscore(vector(c, cap), m)
    wait, call, rest, big = [b + dot(z, w) for b, w in zip(m['bias'], m['weights'], strict=True)][:4]
    local = wait - price * max(0, rest) if c['active'] and cap < 32768 else float('-inf')
    peer = call - 1.75 * price * max(0, big) - fee
    values = [0, local, peer]
    return ('finish', 'wait', 'call')[values.index(max(values))]


def stream(checks, policy, price, fee):
    trail = []
    for cap, c in zip((1024, 2048, *LEVELS), checks):
        if cap < 4096 and c['active']:
            continue
        level = max(4096, cap)
        action = choose(c, level, policy, price, fee)
        trail.append([level, action])
        if action != 'wait':
            return trail, c
    raise ValueError('unresolved stream')


def hit(c, key):
    return c['p'].index(max(c['p'])) == key


def provenance(w):
    """Verify the stored coefficients against the fit equations and reselect prices on cal."""
    from puzzles import data
    assert set(w['inputs']) == {'8b_fit.json', '14b_fit.json', 'puzzles.py', 'worker.py',
                               'panel.py', 'controller.py', 'train.py', 'PROTOCOL.md'}
    assert all(sha256((ROOT / name).read_bytes()).hexdigest() == digest
               for name, digest in w['inputs'].items())
    assert w['unit'] == 8192 and w['ridge'] == 64
    policy = w['policies']['snapshot']
    a, b = (read(f'{size}b_fit.json')['rows'] for size in [8, 14])
    rows, stems = {}, set()
    for split, count in [('fit', 160), ('cal', 40), ('test', 120), ('live', 20)]:
        rows[split] = []
        questions = data(split)
        assert len(questions) == count
        for i, (q, key, _) in enumerate(questions):
            stem = q.splitlines()[0]
            assert stem not in stems
            stems.add(stem)
            if split in ('fit', 'cal'):
                index = i + (160 if split == 'cal' else 0)
                x, y = a[index], b[index]
                assert x['split'] == y['split'] == split and x['i'] == y['i'] == i
                rows[split].append((x['checks'], y['checks'][-1], key))
    # Check all six outputs with the ridge normal equations rather than recreating a solver.
    worst = 0.
    for j, cap in enumerate(LEVELS, 2):
        m = policy['models'][str(cap)]
        features, targets = [], []
        for checks, peer, key in rows['fit']:
            if j > 2 and len(checks) <= j:
                continue
            cur = checks[:j+1][-1]
            now, end, alt = [hit(c, key) for c in [cur, checks[-1], peer]]
            features.append(vector(cur, cap))
            targets.append([end-now, alt-now, (checks[-1]['n']-cur['n'])/8192, peer['n']/8192,
                            end and not now, alt and not now and not end])
        assert len(features) == m['n']
        for col, mu, sd in zip(zip(*features), m['mean'], m['scale'], strict=True):
            assert abs(fmean(col)-mu) < 1e-10 and abs(max(.075, pstdev(col))-sd) < 1e-10
        z = [zscore(v, m) for v in features]
        for y, bias, weights in zip(zip(*targets), m['bias'], m['weights'], strict=True):
            assert abs(fmean(y)-bias) < 1e-10
            residuals = [bias+dot(v, weights)-value for v, value in zip(z, y, strict=True)]
            for column, coeff in zip(zip(*z), weights, strict=True):
                worst = max(worst, abs(dot(column, residuals)+64*coeff))
    assert worst < 1e-8, worst
    baseline = sum(cs[-1]['n'] for cs, _, _ in rows['cal'])
    admissible = []
    for price in [0, .002, .005, .01, .02, .04, .08, .12, .2, .4, .8, 2, 10, 100]:
        for fee in [0, .01, .02, .03, .04, .06, .08, .1, .15, .2, .3, .5, 1, 100]:
            work = calls = correct = 0
            for cs, peer, key in rows['cal']:
                path, c = stream(iter(cs), policy, price, fee)
                work += c['n']
                if path[-1][1] == 'call':
                    calls += 1
                    work += 1.75 * peer['n']
                    c = peer
                correct += hit(c, key)
            if calls <= 10 and work <= 1.15*baseline:
                admissible.append((-correct, work, calls, price, fee))
    neg, work, calls, price, fee = min(admissible)
    assert policy['prices'] == dict(price=price, fee=fee)
    assert policy['cal'] == dict(n=40, right=-neg, work=work, local=baseline, calls=calls)
    print(f'340 distinct stems. Worst fit residual {worst:.3g}. Cal-only prices {price}, {fee}.')


def audit():
    w = read('weights.json')
    policy = w['policies']['snapshot']
    assert not policy['history']
    little = read('8b_test.json')['rows']
    # Seal all routes before reading the reference labels, the peer or the reported routes.
    frozen = [stream(iter(r['checks']), policy, **policy['prices']) for r in little]
    from puzzles import data
    items = data('test')
    big = read('14b_test.json')['rows']
    reported = read('routes.json')
    expected = read('routing.json')
    assert len(frozen) == len(items) == 120
    fixes, losses = [], []
    exits, families, origins, caps = Counter(), Counter(), Counter(), Counter()
    correct = valid = explicit = early = tokens8 = tokens14 = local = peer = 0
    for i, ((trail, c), x, y, (_, key, family), record) in enumerate(
            zip(frozen, little, big, items, reported, strict=True)):
        assert x['i'] == y['i'] == record['i'] == i and x['split'] == y['split'] == 'test'
        assert record['stream']['snapshot'] == trail and record['family'] == family
        cap, act = trail[-1]
        exits[f'{act}_{cap}'] += 1
        a, b = x['checks'][-1], y['checks'][-1]
        base, other = hit(a, key), hit(b, key)
        assert (base, other) == (record['local'], record['peer'])
        local += base
        peer += other
        initial = hit(x['checks'][:3][-1], key)
        state = ('correct' if initial else 'unfinished' if base else 'peer' if other else 'unresolved')
        assert record['state'] == state
        tokens8 += c['n']
        if act == 'call':
            families[family] += 1
            origins[state] += 1
            caps[str(cap)] += 1
            tokens14 += b['n']
            c = b
        elif c['active'] and cap < 32768:
            early += 1
        ok = hit(c, key)
        correct += ok
        valid += not c['active'] and c['mark'] is not None
        explicit += not c['active'] and c['mark'] == key
        if ok != base:
            (fixes if ok else losses).append(i)
    result = dict(n=len(items), correct=correct, gained=fixes, lost=losses,
                  explicit=explicit, valid=valid, early=early, calls=sum(families.values()),
                  calls_by_cap=caps, calls_by_family=families, calls_by_initial_status=origins,
                  exits=exits, tokens8=tokens8, tokens14=tokens14, weighted=tokens8+1.75*tokens14)
    ref = expected['secondary']['snapshot']
    for k, v in result.items():
        assert ref[k] == v, (k, ref[k], v)
    assert correct == local+len(fixes)-len(losses)
    assert expected['wait'] == dict(correct=local, tokens=sum(r['n'] for r in little))
    direct = sum(r['n'] for r in big)
    assert expected['direct'] == dict(correct=peer, tokens=direct, weighted=1.75*direct)
    print('120 trajectories match. Always local', local, 'always peer', peer)
    print(json.dumps(result))
    provenance(w)


if __name__ == '__main__':
    audit()
