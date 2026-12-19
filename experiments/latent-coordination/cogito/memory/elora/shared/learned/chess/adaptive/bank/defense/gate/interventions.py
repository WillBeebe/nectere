"""Flip one call per game, then resume the unmodified frozen switch."""
from collections import Counter
import json
import multiprocessing as mp
from pathlib import Path
import sys

import common
import routes
from score_gate import defense

# Three contrasts selected after scoring. Never used to set the threshold.
CASES = ((464, True), (505, False), (951, True))


def run(job):
    orig, at = job
    opening, white = orig["opening"], orig["white"]
    line = " ".join(orig["moves"].split()[:6])
    g = routes.match(("gate", opening, white, line), flip_at=at)
    _, plies = defense.replay(g, line)
    # Check the entire lead-in, including the opponent, budgets and model calls.
    cut = 6 + 2*at + int(not white)
    assert g["moves"].split()[:cut] == orig["moves"].split()[:cut]
    # Defender outputs are tuples in memory and arrays in the recorded JSON.
    assert json.dumps(g["routing"][:at]) == json.dumps(orig["routing"][:at])
    for u,v in zip(g["trace"][:at], orig["trace"][:at], strict=True):
        assert u[:4]+u[5:] == v[:4]+v[5:]
    assert g["routing"][at][0] == orig["routing"][at][0]
    for j,route in enumerate(g["routing"]):
        if route:
            assert route[1] == ((route[0] >= routes.params["threshold"]) != (at == j))
    t, u = orig["trace"][at], g["trace"][at]
    return dict(turn=at+1, originally_awake=orig["routing"][at][1],
                original_move=t[0], move=u[0], original_nodes=t[1], nodes=u[1],
                plies=plies, outcome=defense.category(g), ending=g["termination"],
                spent=sum(r[1] for r in g["trace"]))


def main(workers):
    matched = {(g["opening"],g["white"]):g for file in ("games.jsonl","holdout.jsonl")
               for g in common.records(file) if g["arm"]=="gate" and (g["opening"],g["white"]) in CASES}
    setup = (*common.weights(),routes.learner.load(),json.loads(Path("config.json").read_text()))
    report = []
    with mp.Pool(workers, routes.start, setup) as pool:
        for key in CASES:
            g = matched[key]
            jobs = [(g,i) for i,r in enumerate(g["routing"]) if r]
            trials = pool.map(run, jobs)
            counts = Counter(t["outcome"] for t in trials)
            print(key, defense.category(g), counts, flush=True)
            report.append(dict(opening=key[0], white=key[1], original=defense.category(g),
                               counts=counts, trials=trials))
    Path("interventions.json").write_text(json.dumps(report,indent=2)+"\n")


if __name__ == "__main__":
    main(int(sys.argv[1]))
