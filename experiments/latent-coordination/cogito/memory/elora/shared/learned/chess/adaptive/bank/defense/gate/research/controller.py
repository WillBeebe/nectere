"""A bounded sequential experiment. Development choices never consult challenge records."""
import argparse
import json
from hashlib import sha256
from pathlib import Path
import sys

from games import OUT, ROOT, prior, run, common
from score_gate import defense, GAME_LIMIT


def freeze(name, obj):
    path = OUT/name
    text = json.dumps(obj, sort_keys=True, indent=2, allow_nan=False)+"\n"
    if path.exists():
        if path.read_text() != text:
            raise ValueError(f"{name} differs from recorded choice")
    else:
        with path.open("x") as f:
            f.write(text)


def acquire(stage, controls, arms, workers, probability=0.0):
    """Resume complete panels only. Never compute a partial score to choose the next arm."""
    path = OUT/(stage+".jsonl")
    if not path.exists():
        if not workers:
            raise FileNotFoundError(path)
        run(stage,controls,arms,workers,probability)
    outputs = {a:[] for a in arms}
    expected = [(i,w,a) for i,w in controls for a in arms]
    for key, g in zip(expected, common.records(path), strict=True):
        i,w,a = key
        assert (g["opening"],g["white"],g["arm"])==key
        assert g["moves"].split()[:6] == controls[i,w]["moves"].split()[:6]
        assert g["opponent"]=="sf1024" and sum(t[1] for t in g["trace"])<=GAME_LIMIT
        if a=="matched":
            assert g["probability"]==probability
        outputs[a].append(g)
    if "gate" not in outputs:
        outputs["gate"] = list(controls.values())
    return outputs


def report(arms):
    table = {}
    for a,rows in arms.items():
        raw = defense.summarize(rows)
        rec = {k:raw[k] for k in ("games","wins","draws","losses","stops","points","nodes","max_game_nodes")}
        calls = [r[1] for g in rows for r in g["routing"] if r]
        rec.update(eligible=len(calls), calls=sum(calls), rate=sum(calls)/len(calls),
                   vs_gate=defense.compare(rows,arms["gate"]))
        table[a] = rec
    print({a:(v["wins"],v["draws"],v["calls"]) for a,v in table.items()},flush=True)
    return table


def select(table):
    def rank(a):
        r = table[a]
        return (r["vs_gate"]["wins_lost"],-r["points"],r["calls"],int(a[4:]),a)
    return min((a for a in table if a!="gate"),key=rank)


def plan(workers):
    screen = report(acquire("screen",prior(577,705),["hold4","rest4"],workers))
    family = select(screen)[:4]
    print("Next family",family,flush=True)
    freeze("direction.json",dict(screen=screen,family=family))
    tune = report(acquire("tune",prior(705,961),[family+str(n) for n in (2,4,8)],workers))
    candidate = select(tune)
    opposite = ("rest" if family=="hold" else "hold") + candidate[4:]
    row = tune[candidate]
    lock = dict(candidate=candidate,opposite=opposite,probability=row["rate"],tune=tune,
                eligible=row["vs_gate"]["wins_lost"]==0 and row["points"]>tune["gate"]["points"],
                frozen_inputs={path:sha256(Path(path).read_bytes()).hexdigest()
                               for path in ["research/PROTOCOL.md","research/games.py",
                                            "config.json","gate/teachers.ftm","../guard/teachers.ftm",
                                            "../../router/teachers.ftm","routes.py"]})
    freeze("lock.json",lock)
    print("Locked",candidate,"eligible",lock["eligible"],flush=True)
    return lock


def new_openings(workers):
    path = OUT/"openings.json"
    if not workers:
        fresh = json.loads(path.read_text())
        assert len(fresh)==256
        return fresh
    sys.path.insert(0,str(ROOT.parents[3]))
    import league
    league.start({})
    try:
        lines = list(league.openings(1217))
    finally:
        league.player.stdin.close()
        assert league.player.wait()==0
    for start,source in [(0,"../../../../openings.json"),(193,"../../../../panel.json"),
                         (449,"../../../openings.json"),(577,"../../openings.json"),
                         (705,"../openings.json"),(833,"openings.json")]:
        old = json.loads(Path(source).read_text())
        assert lines[start:start+len(old)]==old
    assert len({common.board(line).board_fen() for line in lines})==1217
    freeze("openings.json",lines[961:])
    return lines[961:]


def challenge(lock, workers):
    choices = [lock["candidate"],lock["opposite"]]
    lines = new_openings(workers)
    controls = {(i,w):{"moves":line} for i,line in enumerate(lines,961) for w in (True,False)}
    fresh = acquire("fresh",controls,["gate",*choices,"matched"],workers,lock["probability"])
    target = acquire("target",prior(449,577),choices,workers)
    return fresh,target


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers",type=int,default=0,help="0 checks recorded panels only")
    args = parser.parse_args()
    challenge(plan(args.workers),args.workers)
