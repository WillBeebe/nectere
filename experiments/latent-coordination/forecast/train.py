"""A small multitask neural forecaster and transparent comparisons. CPU, NumPy only."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np

SEEDS = (23, 79, 131, 167, 211)


def logistic(z):
    return 1 / (1 + np.exp(-np.clip(z, -30, 30)))


def stack(groups):
    points = [(i, x, y) for i, g in enumerate(groups) for x, y in g]
    if not points:
        raise ValueError("empty split")
    ids, x, y = map(np.array, zip(*points))
    return ids, x, y


def fit(x, y, seed, width=8):
    rng = np.random.default_rng(seed)
    d, n = x.shape[1], y.shape[1]
    intercept = np.log((1 + y.sum(axis=0)) / (1 + len(y) - y.sum(axis=0)))
    if width:
        params = [
            rng.normal(0, 1 / np.sqrt(d), (d, width)),
            np.zeros(width),
            rng.normal(0, 0.1, (width, n)),
            intercept,
        ]
    else:
        params = [np.zeros((d, n)), intercept]
    # Fixed budget and L2 penalty. No use of test loss for early stopping.
    for _ in range(450):
        if width:
            w, b, v, c = params
            h = np.tanh(x @ w + b)
            dz = (logistic(h @ v + c) - y) / len(x)
            dh = (dz @ v.T) * (1 - h * h)
            grad = [x.T @ dh + 0.02 * w, dh.sum(0), h.T @ dz + 0.02 * v, dz.sum(0)]
        else:
            v, c = params
            dz = (logistic(x @ v + c) - y) / len(x)
            grad = [x.T @ dz + 0.02 * v, dz.sum(0)]
        for p, g in zip(params, grad):
            p -= 0.1 * g
    return params


def predict(x, params):
    if len(params) == 4:
        x = np.tanh(x @ params[0] + params[1])
    return logistic(x @ params[-2] + params[-1]), x


def neighbors(x, test, groups, y):
    # One closest example per training swarm, five independent swarms per test row.
    distance = ((test[:, None] - x[None]) ** 2).sum(-1)
    ids = []
    for g in np.unique(groups):
        options = np.flatnonzero(groups == g)
        ids.append(options[distance[:, options].argmin(1)])
    ids = np.array(ids).T
    order = np.take_along_axis(distance, ids, axis=1).argsort(axis=1)
    chosen = np.take_along_axis(ids, order[:, :5], axis=1)
    return y[chosen].mean(axis=1)


def auc(y, p):
    diff = p[y == 1, None] - p[None, y == 0]
    if not diff.size:
        return None
    return round(float((diff > 0).mean() + 0.5 * (diff == 0).mean()), 4)


def evaluate(y, predictions, ids):
    unique, inverse = np.unique(ids, return_inverse=True)
    picks = np.random.default_rng(492).integers(len(unique), size=(4000, len(unique)))
    counts = np.bincount(inverse)[picks].sum(axis=1)
    losses = {k: (y - p) ** 2 for k, p in predictions.items()}
    scores = {}
    for name, p in predictions.items():
        gains = {}
        for reference in ["prevalence", "logistic", "raw_neighbors"]:
            improvement = losses[reference] - losses[name]
            totals = np.bincount(inverse, weights=improvement)
            interval = np.quantile(totals[picks].sum(axis=1) / counts, [0.025, 0.975])
            gains[reference] = [round(float(v), 5) for v in (improvement.mean(), *interval)]
        scores[name] = {
            "brier": round(float(losses[name].mean()), 5),
            "auc": auc(y, p),
            "gain": gains,
        }
    return scores


def run(data):
    g, x, y = stack(data["groups"][: data["cut"]])
    ids, test, target = stack(data["groups"][data["cut"] :])
    mean = x.mean(axis=0)
    scale = np.maximum(x.std(axis=0), 0.1)
    normalize = lambda a: np.clip((a - mean) / scale, -4, 4)
    x, test = normalize(x), normalize(test)
    weights = {
        "mean": mean,
        "scale": scale,
        "features": np.array(data["features"]),
        "targets": np.array(data["targets"]),
        "seeds": np.array(SEEDS),
    }
    models = [fit(x, y, s) for s in SEEDS]
    for i, model in enumerate(models):
        for j, par in enumerate(model):
            weights[f"model_{i}_{j}"] = par
    probabilities = [predict(test, m)[0] for m in models]
    embed = lambda a: np.column_stack([predict(a, m)[1] for m in models])
    predictions = {
        "prevalence": np.broadcast_to(y.mean(0), target.shape),
        "logistic": predict(test, fit(x, y, 0, width=0))[0],
        "mlp": np.mean(probabilities, 0),
        "raw_neighbors": neighbors(x, test, g, y),
        "hidden_neighbors": neighbors(embed(x), embed(test), g, y),
        "permuted_labels": np.mean(
            [predict(test, fit(x, np.random.default_rng(s).permutation(y), s))[0] for s in SEEDS],
            axis=0,
        ),
    }
    results = {
        "totals": data["totals"],
        "parameters_per_network": sum(a.size for a in models[0]),
        "seeds": list(SEEDS),
        "train": [len(np.unique(g)), len(y)],
        "test": [len(np.unique(ids)), len(target)],
    }
    for j, label in enumerate(data["targets"]):
        results[label] = {
            "positives": [int(y[:, j].sum()), int(target[:, j].sum())],
            "test_positive_swarms": len(np.unique(ids[target[:, j] == 1])),
            "seed_briers": [
                round(float(((p[:, j] - target[:, j]) ** 2).mean()), 5) for p in probabilities
            ],
            "scores": evaluate(target[:, j], {k: p[:, j] for k, p in predictions.items()}, ids),
        }
    return weights, results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--out", type=Path, required=True, help="fresh private directory")
    args = parser.parse_args()
    raw = args.snapshot.read_bytes()
    weights, results = run(json.loads(raw))
    args.out.mkdir(mode=0o700)
    np.savez(args.out / "models.npz", **weights)
    (args.out / "snapshot.sha256").write_text(hashlib.sha256(raw).hexdigest() + "\n")
    (args.out / "results.json").write_text(json.dumps(results, indent=2, allow_nan=False) + "\n")
    for target in weights["targets"]:
        r = results[str(target)]
        print(target, results["train"], results["test"], r["positives"], r["test_positive_swarms"])
        for label, score in r["scores"].items():
            print(label, score["brier"], score["auc"], score["gain"]["logistic"])
