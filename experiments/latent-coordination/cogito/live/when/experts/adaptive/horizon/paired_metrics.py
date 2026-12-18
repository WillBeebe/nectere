"""Uncertainty for paired changes and descriptive scores for four-way forecasts."""
from collections import Counter, defaultdict
from math import isfinite
from random import Random

CLASSES = ("correct", "unfinished", "peer", "unresolved")
REPS = 5000


def _interval(draws):
    x = sorted(draws)
    cut = len(x) // 40
    return [x[cut], x[-1 - cut]]


def cluster_ci(pairs):
    """Resample whole stems with replacement, keeping all modes together.

    The pooled per-row change in each draw is scaled to the original row
    count. The percentile interval assumes independent stems and fixed models.
    Fewer than two stems leave no estimate of between-stem variability.
    """
    groups = defaultdict(list)
    for stem, delta in pairs:
        groups[stem].append(delta)
    blocks = [(sum(group), len(group)) for group in groups.values()]
    n = sum(size for _, size in blocks)
    result = dict(n=n, stems=len(blocks), difference=sum(d for d, _ in blocks), ci95=None)
    if len(blocks) >= 2:
        rng = Random(35107)
        draws = []
        for _ in range(REPS):
            change, count = 0, 0
            for delta, size in rng.choices(blocks, k=len(blocks)):
                change += delta
                count += size
            draws.append(n * change / count)
        result["ci95"] = _interval(draws)
    return result


def _ranking(pos, neg):
    """Group ties at a single precision threshold and award half-credit in AUC."""
    p, q = Counter(pos), Counter(neg)
    thresholds = sorted(p.keys() | q.keys(), reverse=True)
    npos, nneg = len(pos), len(neg)

    def auc(a, b):
        wins = above = 0
        for score in thresholds:
            wins += b[score] * (2 * above + a[score])
            above += a[score]
        return wins / (2 * npos * nneg)

    tp = total = ap = 0
    for score in thresholds:
        tp += p[score]
        total += p[score] + q[score]
        ap += p[score] * tp / total
    interval = None
    if min(npos, nneg) >= 2:
        rng = Random(35108)
        interval = _interval(
            auc(Counter(rng.choices(pos, k=npos)), Counter(rng.choices(neg, k=nneg)))
            for _ in range(REPS)
        )
    return auc(p, q), ap / npos, interval


def diagnostic(examples):
    """Four-class Brier is the mean summed squared error (range 0 to 2).

    Confusion rows are actual, columns predicted, with argmax ties going to
    the first class in CLASSES. Only peer versus unfinished enters AUC/AP.
    Zero probability for both receives a neutral score. Ranking requires both
    classes. The stratified percentile interval needs two rows per class,
    conditions on class counts, and ignores repeated stems and fitting noise.
    It can collapse on small or perfectly separated samples.
    """
    counts = dict.fromkeys(CLASSES, 0)
    confusion = {k: dict.fromkeys(CLASSES, 0) for k in CLASSES}
    loss = 0.0
    pos, neg = [], []
    for truth, probs in examples:
        if truth not in counts or len(probs) != 4 or any(not 0 <= x <= 1 for x in probs):
            raise ValueError("Expected a known class and four probabilities")
        mass = sum(probs)
        if not isfinite(mass) or mass <= 0:
            raise ValueError("Probabilities must have positive finite mass")
        counts[truth] += 1
        pred = CLASSES[max(range(4), key=probs.__getitem__)]
        confusion[truth][pred] += 1
        loss += sum((x / mass - (k == truth)) ** 2 for k, x in zip(CLASSES, probs))
        if truth in ("peer", "unfinished"):
            denom = probs[2] + probs[1]
            score = probs[2] / denom if denom else 0.5
            (pos if truth == "peer" else neg).append(score)
    n = sum(counts.values())
    auc, ap, ci = _ranking(pos, neg) if pos and neg else (None, None, None)
    return dict(n=n, counts=counts, brier=loss/n if n else None, confusion=confusion,
                auc=auc, ap=ap, auc_ci95=ci)
