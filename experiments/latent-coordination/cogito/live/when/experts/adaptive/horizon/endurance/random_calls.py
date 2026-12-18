"""Exact fixed-budget controls for a single decision to wait or call a peer."""
from collections import Counter, defaultdict
from math import comb


def _ways(counts, calls):
    """Count subsets by gain using the three outcome categories +1, -1, 0."""
    up, down, same = counts[1], counts[-1], counts[0]
    n = up + down + same
    if calls > n // 2:
        # Enumerating the omitted calls is cheaper for a large budget.
        return {up - down - gain: w for gain, w in _ways(counts, n - calls).items()}
    wins, losses, ties = [[comb(size, k) for k in range(min(size, calls) + 1)]
                          for size in (up, down, same)]
    weights = Counter()
    for a in range(max(0, calls - down - same), min(calls, up) + 1):
        left = calls - a
        for b in range(max(0, left - same), min(left, down) + 1):
            weights[a - b] += wins[a] * losses[b] * ties[left - b]
    return weights


def _summary(weights, observed):
    total = sum(weights.values())
    tail = sum(w for gain, w in weights.items() if gain >= observed)
    mean = sum(gain * w for gain, w in weights.items()) / total
    # Inverse CDF at 1/40 and 39/40, with exact comparisons at boundaries.
    cumulative, interval = 0, []
    for gain, w in sorted(weights.items()):
        cumulative += w
        if not interval and 40 * cumulative >= total:
            interval.append(gain)
        if 40 * cumulative >= 39 * total:
            interval.append(gain)
            break
    return {"expected_gain": mean, "p_ge": tail / total, "interval95": interval}


def evaluate(rows):
    """Rows are (family, local_correct, peer_correct, called).

    Both controls condition on the number of calls. The second also fixes
    the count in each family and combines independent family distributions.
    Gains are correct-answer counts relative to always waiting. The inclusive
    upper tail and central 95% reference interval assume exchangeable calls
    within each stratum and fixed outcomes for both actions on every row.
    The interval describes random routing, not uncertainty in a fitted model.
    """
    families = defaultdict(Counter)
    calls = Counter()
    pooled = Counter()
    observed = 0
    for family, local, peer, called in rows:
        if any(x not in (0, 1) for x in (local, peer, called)):
            raise ValueError("Correctness and call flags must be binary")
        gain = int(peer) - int(local)
        pooled[gain] += 1
        families[family][gain] += 1
        calls[family] += int(called)
        observed += int(called) * gain

    uniform = _ways(pooled, sum(calls.values()))
    stratified = {0: 1}
    for family, counts in families.items():
        weights = _ways(counts, calls[family])
        combined = Counter()
        for a, x in stratified.items():
            for b, y in weights.items():
                combined[a + b] += x * y
        stratified = combined
    return {"uniform": _summary(uniform, observed),
            "within_family": _summary(stratified, observed)}
