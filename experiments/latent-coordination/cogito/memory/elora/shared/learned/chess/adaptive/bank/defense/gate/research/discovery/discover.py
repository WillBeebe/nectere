"""Induce conditional effect hypotheses and compile paired counterexperiments."""
from collections import Counter
import gzip
import hashlib
from itertools import combinations
import json
import math
from pathlib import Path
import sys

D = Path("research/discovery")
GATE = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(GATE),str(GATE/"research")]
import common
import memory
import controller

THRESHOLD = json.loads(Path("config.json").read_text())["threshold"]
ARMS = ("gate","rest8","release","skip","thin0","thin1","thin2")
WINDOW = 8


def save(name, data):
    controller.freeze("discovery/"+name, data)


def records(arm):
    with gzip.open(D/f"{arm}.jsonl.gz","rt") as f:
        for line in f:
            yield json.loads(line)


def first(g):
    """First repeat request during a window, without consulting the eventual decision."""
    remaining = 0
    for i,r in enumerate(g["routing"]):
        if not r:
            continue
        if remaining and r[0] >= THRESHOLD:
            return i, last, WINDOW-remaining
        if remaining:
            remaining -= 1
        elif r[0] >= THRESHOLD:
            remaining,last = WINDOW-1,i
    return None


def features(g, point):
    i,last,gap = point
    t, old = g["trace"][i],g["trace"][last]
    b = common.board(" ".join(g["moves"].split()[:6+2*i+int(not g["white"])]))
    assert b.turn == g["white"]
    move = b.parse_uci(t[5])
    d,used,median,gain,chance,_ = g["decisions"][i][0]
    assert d==3
    # The current final move, its depth, charges and defender prediction are never inputs.
    return dict(gap=gap, turn=i+1, pieces=b.occupied.bit_count(), legal=b.legal_moves.count(),
                halfmove_clock=b.halfmove_clock, checked=int(b.is_check()), capture=int(b.is_capture(move)),
                gives_check=int(b.gives_check(move)), repeated=int(b.is_repetition(2)),
                probe=t[7], edge=abs(t[7]), swing=abs(t[7]-old[7]), trend=t[7]-old[7],
                prior_cost=old[1], prior_depth=old[2], prior_revision=abs(old[10]-old[7]),
                available=t[3], remaining=common.trial.TOTAL-sum(t0[1] for t0 in g["trace"][:i]),
                probe_nodes=used, next_cost=median, predicted_gain=gain, improvement=chance,
                request=g["routing"][i][0], previous_request=g["routing"][last][0])


def historical():
    base = controller.prior(449,961)
    rest = {}
    for name in ("target","tune","fresh"):
        for g in common.records(f"research/{name}.jsonl"):
            k = g["opening"],g["white"]
            if g["arm"]=="rest8":
                assert k not in rest
                rest[k] = g
            elif g["arm"]=="gate":
                base[k] = g
    assert len(rest)==1280
    total = accepted = 0
    examples = []
    for k,p in sorted(rest.items()):
        b = base[k]
        for r in p["routing"]:
            if r and r[0]>=THRESHOLD:
                total += 1
                accepted += r[1]
        at = first(b)
        if at is None:
            assert b["moves"]==p["moves"] and b["result"]==p["result"]
            continue
        i = at[0]
        prefix = 6 + 2*i + int(not k[1])
        assert b["moves"].split()[:prefix]==p["moves"].split()[:prefix]
        assert b["routing"][:i]==p["routing"][:i]
        assert b["routing"][i][1] and not p["routing"][i][1]
        x = features(b,at)
        assert x==features(p,at)
        examples.append(dict(opening=k[0],white=k[1],x=x,effect=(p["result"]-b["result"])/2))
    return examples,accepted,total


def applies(tests, x):
    return all((x[t["feature"]] <= t["threshold"])==t["le"] for t in tests)


def induce(rows):
    """Search boolean programs with stable paired outcome contrasts across opening halves."""
    n = len(rows)
    all_bits = (1<<n)-1
    def bits(pred):
        return sum(1<<i for i,r in enumerate(rows) if pred(r))
    folds = [bits(lambda r:r["opening"]%2==j) for j in range(2)]
    value = {k:bits(lambda r:r["effect"]==k) for k in (-1,-.5,.5,1)}
    def total(mask):
        return sum(k*(mask&v).bit_count() for k,v in value.items())
    def mean(mask):
        return total(mask)/mask.bit_count()
    atoms = []
    for key in sorted(rows[0]["x"]):
        levels = sorted(r["x"][key] for r in rows)
        for threshold in sorted({levels[(n-1)*q//5] for q in (1,2,3,4)}):
            m = bits(lambda r:r["x"][key]<=threshold)
            if min(m.bit_count(),n-m.bit_count()) < n*.1:
                continue
            for le in (True,False):
                atoms.append((dict(feature=key,threshold=threshold,le=le),m if le else all_bits^m))
    winners = {}
    tried = 0
    def consider(tests, mask):
        nonlocal tried
        tried += 1
        size = mask.bit_count()
        if not .15*n<=size<=.6*n:
            return
        contrasts = []
        for fold in folds:
            a, b = mask&fold, (all_bits^mask)&fold
            if min(a.bit_count(),b.bit_count())<25:
                return
            contrasts.append((mean(a),mean(a)-mean(b)))
        direction = 1 if mean(mask)>0 else -1
        weak = min(direction*x for pair in contrasts for x in pair)
        if weak<=0:
            return
        quality = weak*math.sqrt(size*(n-size)/n)/(1+.15*(len(tests)-1))
        candidate = dict(tests=tests,sign=direction,quality=quality,folds=contrasts,
                         inside=size,inside_mean=mean(mask),outside_mean=mean(all_bits^mask))
        if mask not in winners or winners[mask]["quality"]<quality:
            winners[mask]=candidate
    for a,m in atoms:
        consider([a],m)
    for (a,m),(b,k) in combinations(atoms,2):
        if a["feature"]!=b["feature"]:
            consider([a,b],m&k)
    selected, masks = [], []
    for mask,rule in sorted(winners.items(),key=lambda item:-item[1]["quality"]):
        if any((mask&m).bit_count()/(mask|m).bit_count()>.48 or
               (mask^m).bit_count()>.90*n for m in masks):
            continue
        # Intervene against the explanation on the background it claims is superior.
        positive = rule["sign"]==1
        rule.update(background="rest8" if positive else "gate", intervention="release" if positive else "skip",
                    expected="suppress" if positive else "allow")
        selected.append(rule)
        masks.append(mask)
        if len(selected)==2:
            break
    if len(selected)!=2:
        raise ValueError("Insufficient stable rules to run the paired challenge")
    return dict(programs=tried, qualifying_masks=len(winners),rules=selected)


def plan():
    previous = memory.read()
    assert previous["question"]==1 and previous["duration"]==WINDOW and not previous["hold"]
    examples,accepted,total = historical()
    p = induce(examples)
    p.update(previous=previous,development_games=1280,first_conflicts=len(examples),
             changes=sum(bool(r["effect"]) for r in examples),accepted=accepted,requests=total,
             probability=accepted/total, populations=[[1217,1472],[1473,1728]],arms=ARMS,
             critical=2.8, min_group=30, interval_family=8,
             selection="Stable minimum of signed effect and contrast in two historical halves",
             sources={s:hashlib.sha256(Path(s).read_bytes()).hexdigest() for s in
                      ["research/memory/teachers.ftm","research/discovery/PROTOCOL.md",
                       "research/discovery/discover.py","gate/teachers.ftm","config.json"]})
    save("examples.json",examples)
    save("plan.json",p)
    print("Frozen plan",p["first_conflicts"],p["changes"],p["rules"],flush=True)
    return p


if __name__=="__main__":
    plan()
