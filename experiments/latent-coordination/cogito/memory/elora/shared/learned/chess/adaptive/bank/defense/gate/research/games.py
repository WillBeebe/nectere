"""Play strictly capped games using the frozen gate and two opposite interventions."""
import json
import multiprocessing as mp
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import common
import routes

OUT = Path("research")
THRESHOLD = json.loads(Path("config.json").read_text())["threshold"]
SEED = 370091


def advance(arm, remaining, awake):
    if remaining:
        return remaining - 1
    return int(arm[4:]) - 1 if awake else 0


def identical(arm, control):
    """All prior choices agree, so every state and the next choice agree by induction."""
    remaining = 0
    for r in control["routing"]:
        if not r:
            continue
        expected = arm.startswith("hold") if remaining else r[0] >= THRESHOLD
        if expected != r[1]:
            return False
        remaining = advance(arm, remaining, expected)
    return True


def simulate(job):
    arm, i, white, line = job
    if arm in ("gate", "matched"):
        role = "random" if arm == "matched" else "gate"
        g = routes.match((role,i,white,line))
        if arm == "matched":
            g.update(arm=arm, probability=routes.params["fraction"])
        return dict(g, reused=False)

    b = common.board(line)
    token = object()
    bank = spent = remaining = 0
    trace, decisions, guards, routing = [], [], [], []
    while not (end := common.end(b)):
        if b.turn != white:
            common.opponent(b,token)
            continue
        # Each worker has its own model context. Force the comparison only.
        # No extra search and no change to the raw model score.
        if remaining:
            routes.params["threshold"] = -float("inf") if arm.startswith("hold") else float("inf")
        try:
            t, steps, info, r = routes.turn("gate",i,white,b,len(trace),spent,bank)
        finally:
            routes.params["threshold"] = THRESHOLD
        if r:
            remaining = advance(arm, remaining, r[1])
        trace.append(t)
        decisions.append(steps)
        guards.append(info)
        routing.append(r)
        bank = t[3] - t[1]
        spent += t[1]
        assert bank >= 0 and spent <= common.trial.TOTAL
        b.push_uci(t[0])
    reason, winner = end
    return dict(arm=arm, opening=i, white=white, opponent="sf1024", moves=" ".join(map(str,b.move_stack)),
                trace=trace, decisions=decisions, guard=guards, routing=routing, termination=reason,
                result=0 if winner is None else 1 if winner==white else -1, reused=False)


def run(stage, controls, arms, workers, probability=0.0):
    jobs, reuse = [], {}
    for (i,w),g in controls.items():
        line = " ".join(g["moves"].split()[:6])
        for a in arms:
            if "routing" in g and a not in ("gate","matched") and identical(a,g):
                reuse[i,w,a] = dict(g, arm=a, reused=True)
            else:
                jobs.append((a,i,w,line))
    print(stage, "live", len(jobs), "identical", len(reuse), flush=True)
    args = (*common.weights(),routes.learner.load(),dict(threshold=THRESHOLD,seed=SEED,fraction=probability))
    start = time.monotonic()
    with mp.Pool(workers, routes.start, args) as pool:
        for n, g in enumerate(pool.imap(simulate,jobs),1):
            reuse[g["opening"],g["white"],g["arm"]] = g
            if n%100 == 0:
                print(stage,n,len(jobs),round(time.monotonic()-start,1),flush=True)
    with (OUT/(stage+".jsonl")).open("x") as f:
        for i,w in controls:
            for a in arms:
                print(json.dumps(reuse[i,w,a],allow_nan=False,separators=(",",":")),file=f)
    return reuse


def prior(start, stop):
    games = {}
    for path in ["games.jsonl","holdout.jsonl"]:
        for g in common.records(path):
            if g["arm"]=="gate" and start <= g["opening"] < stop:
                games[g["opening"],g["white"]] = g
    assert list(games)==[(i,w) for i in range(start,stop) for w in (True,False)]
    return games


if __name__ == "__main__":
    run("screen", prior(577,705), ["hold4","rest4"], int(sys.argv[1]))
