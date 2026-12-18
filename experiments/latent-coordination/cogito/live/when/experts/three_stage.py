"""Post-hoc simulated tiny → 8B → 14B routing over earlier synthetic snapshots."""
from collections import Counter
import json

from replay import HERE, ROOT, PANELS, SHRINK, THRESHOLD, Row, examples, fit


def route(tiny, eight, fourteen, first, second):
    # No labels or precomputed downstream predictions are passed to the gate.
    a = tiny()
    if not first[a]["escalate"]:
        return [a]
    b = eight()
    if not second[b]["escalate"]:
        return [a, b]
    return [a, b, fourteen()]


def tables(train, tiny):
    # Each training target for gate one uses a gate two fit without that panel.
    comparison = []
    for inner, rows in train.items():
        table = fit([r for p in train if p != inner for r in train[p]])
        for a, r in zip(tiny[inner], rows):
            pair = r.large if table[r.small]["escalate"] else r.small
            comparison.append(Row(a, pair, r.truth, 0.0, ""))
    assert len(comparison) == 64
    return fit(comparison), fit([r for rows in train.values() for r in rows])


def replay_chain():
    data = {p:examples(p) for p in PANELS}
    saved = json.loads((ROOT/"results/tiny-mac.json").read_text())
    tiny = {p:saved[p]["predicted"] for p in PANELS}
    folds, total = {}, Counter()
    for held, rows in data.items():
        train = {p:data[p] for p in PANELS if p != held}
        first, second = tables(train, {p:tiny[p] for p in train})
        metrics = Counter()
        assert len(tiny[held]) == len(rows)
        for i, r in enumerate(rows):
            path = route(lambda: tiny[held][i], lambda: r.small, lambda: r.large, first, second)
            pred = path[-1]
            # Only after this choice, evaluate truth and the alternatives.
            pair = r.large if second[r.small]["escalate"] else r.small
            metrics.update(dict(n=1, calls_tiny=1, calls_8b=int(len(path)>1), calls_14b=int(len(path)>2),
                                correct=int(pred == r.truth), tiny_correct=int(path[0] == r.truth),
                                always_8b_correct=int(r.small == r.truth),
                                always_14b_correct=int(r.large == r.truth),
                                eight_first_correct=int(pair == r.truth),
                                eight_first_calls_14b=int(second[r.small]["escalate"]),
                                rescued_vs_tiny=int(path[0] != r.truth == pred),
                                harmed_vs_tiny=int(path[0] == r.truth != pred),
                                premature=int(pred != r.truth == "WAIT"),
                                missed_yield=int(pred != r.truth == "YIELD"),
                                missed_ask=int(pred != r.truth == "ASK")))
        assert metrics["tiny_correct"] == saved[held]["correct"]
        assert metrics["calls_14b"] <= metrics["calls_8b"] <= metrics["calls_tiny"]
        assert metrics["correct"] == metrics["tiny_correct"] + metrics["rescued_vs_tiny"] - metrics["harmed_vs_tiny"]
        folds[held] = dict(metrics=metrics, tiny_to_pair=first, eight_to_fourteen=second)
        total.update(metrics)
    return dict(
        limits="Post-hoc analysis of 80 prior synthetic snapshots. The earlier threshold was exploratory. No live expert calls, trajectories, wake latency or energy measurement.",
        design="Each outer fold holds out a panel. Both gates reuse replay.fit unchanged. Tiny compares with the routed pair using inner leave-one-panel-out predictions on the four training panels. Refit the second gate on all four before evaluating the outer panel. No threshold search.",
        counting="Calls count simulated model invocations in the chain, including intermediate answers. Constant model references invoke just that model on each row. Eight-first uses 8B on every row, then the same second gate.",
        threshold=THRESHOLD, shrink=SHRINK, overall=total, by_panel=folds)


if __name__ == "__main__":
    output = replay_chain()
    (HERE/"three_stage.json").write_text(json.dumps(output, indent=2)+"\n")
    print(dict(output["overall"]))
