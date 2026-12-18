"""Paired comparisons for stop (0), continue locally (1) and consult (2)."""
from bisect import bisect_right
from collections import defaultdict
from heapq import heappush, heappushpop
from math import isfinite
from random import Random

EDGES = (0.5, 0.75, 0.9, 0.98)
DRAWS = 10_000


def _prefix_max(order, gain, count):
    """Optimal score for exactly count selections at each feasible prefix."""
    if count == 0:
        return [0] * (len(gain) + 1)
    heap, scores, total = [], [], 0
    for i in order:
        if len(heap) < count:
            heappush(heap, gain[i])
            total += gain[i]
        else:
            total += gain[i] - heappushpop(heap, gain[i])
        if len(heap) == count:
            scores.append(total)
    return scores


def matched(scores, continues, asks):
    """Maximize current-only predicted gain with both action counts fixed.

    In descending ask-minus-continue order, any continue before an ask
    can swap with it without decreasing the objective. Thus some optimum
    assigns every ask before a split and every continue after it. Each
    side may skip any number of items. Ties use input order and the first
    optimal split. No outcomes are passed to this function.
    """
    n = len(scores)
    if min(continues, asks) < 0 or continues + asks > n:
        raise ValueError("Infeasible action counts")
    if not n:
        return []
    # Put binary float scores on the same integer scale to preserve exact ties.
    ratios = [[float(x).as_integer_ratio() for x in pair] for pair in scores]
    denom = max(d for pair in ratios for _, d in pair)
    local, peer = [[num * (denom // d) for num, d in column]
                   for column in zip(*ratios)]
    order = sorted(range(n), key=lambda i: local[i] - peer[i])
    left = _prefix_max(order, peer, asks)
    right = _prefix_max(reversed(order), local, continues)
    spare = n - asks - continues
    split = asks + max(range(spare + 1), key=lambda j: left[j] + right[spare - j])
    actions = [0] * n
    for i in sorted(order[:split], key=lambda i: (-peer[i], i))[:asks]:
        actions[i] = 2
    for i in sorted(order[split:], key=lambda i: (-local[i], i))[:continues]:
        actions[i] = 1
    return actions


def _bootstrap(deltas):
    """Percentile interval in correct answers. Resample paired rows jointly."""
    rng = Random(81425)
    n = len(deltas)
    draws = sorted(sum(rng.choices(deltas, k=n)) for _ in range(DRAWS))
    return {"difference": sum(deltas), "ci95": [draws[DRAWS // 40], draws[-1 - DRAWS // 40]]}


def _randomization(rows, observed):
    """Condition on counts for each problem type and current confidence bin."""
    groups = defaultdict(list)
    for r in rows:
        groups[r["kind"], bisect_right(EDGES, r["conf"])].append(r)
    fixed, expected = 0, 0.0
    active = []
    for group in groups.values():
        actions = [r["route"] for r in group]
        hits = [r["hits"] for r in group]
        counts = [actions.count(a) for a in range(3)]
        expected += sum(sum(col) * c for col, c in zip(zip(*hits), counts)) / len(group)
        if max(counts) == len(group):
            fixed += sum(h[actions[0]] for h in hits)
        else:
            active.append((actions, hits))
    rng = Random(83173)
    ge = 0
    for _ in range(DRAWS):
        score = fixed
        for actions, hits in active:
            rng.shuffle(actions)
            score += sum(h[a] for a, h in zip(actions, hits))
        ge += score >= observed
    return {"confidence_lower_edges": list(EDGES), "strata": len(groups),
            "mixed_strata": len(active), "exchangeable_rows": sum(len(a) for a, _ in active),
            "expected_correct": expected, "draws_at_least_observed": ge,
            "chance_at_least_observed": (1 + ge) / (1 + DRAWS)}


def compare(rows):
    """Compare frozen routes, then a separate retrospective budget control."""
    if not rows:
        raise ValueError("Expected at least one question")
    for r in rows:
        if not (0 <= r["conf"] <= 1 and r["route"] in (0, 1, 2) and r["now"] in (0, 1, 2)
                and len(r["hits"]) == 3 and all(y in (0, 1) for y in r["hits"])
                and len(r["static"]) == 2 and all(isfinite(x) for x in r["static"])):
            raise ValueError("Invalid row in paired study")
    full = [r["route"] for r in rows]
    now = [r["now"] for r in rows]
    same = matched([r["static"] for r in rows], full.count(1), full.count(2))
    assert all(same.count(a) == full.count(a) for a in range(3))

    def result(actions):
        right = [int(r["hits"][a]) for r, a in zip(rows, actions)]
        return {"stop": actions.count(0), "continue": actions.count(1),
                "ask": actions.count(2), "correct": sum(right)}, right

    graph, first = result(full)
    current, second = result(now)
    retrospective, third = result(same)
    return {"n": len(rows), "draws": DRAWS, "full": graph, "current_only": current,
            "matched_current_only": retrospective,
            "full_minus_current": _bootstrap([a-b for a, b in zip(first, second)]),
            "full_minus_matched_fixed_assignments": _bootstrap([a-b for a, b in zip(first, third)]),
            "stratified_shuffle": _randomization(rows, graph["correct"])}
