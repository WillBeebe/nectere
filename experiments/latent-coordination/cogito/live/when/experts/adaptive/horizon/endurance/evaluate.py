"""Score the prespecified held-out comparisons. Run with the standard library."""
from collections import Counter
from statistics import median
import sys

from controller import CAPS, FIRST, LAST, PREMIUM, choice, labels, path, predict
from panel import ROOT, at, dump, load, paired
from puzzles import FAMILIES
from random_calls import evaluate as random_calls
from verify_traces import verify
from worker import digest

sys.path.append(str(ROOT.parent))
from paired_metrics import _ranking, cluster_ci


def curve(rows, side):
    line, old = [], None
    for j, cap in enumerate(CAPS):
        cs = [at(r[side], j) for r in rows]
        hits = [choice(c) == r["key"] for c,r in zip(cs,rows)]
        valid = [not c["active"] and c["mark"] is not None for c in cs]
        strict = [v and c["mark"] == r["key"] for v,c,r in zip(valid,cs,rows)]
        line.append(dict(cap=cap, n=len(rows), correct=sum(hits),
            active=sum(c["active"] for c in cs), valid=sum(valid), explicit=sum(strict),
            malformed=sum(not v and not c["active"] for v,c in zip(valid,cs)),
            probe_disagrees=sum(v and c["mark"] != choice(c) for v,c in zip(valid,cs)),
            gained=sum(h and not o for h,o in zip(hits,old)) if old else None,
            lost=sum(o and not h for h,o in zip(hits,old)) if old else None,
            tokens=sum(c["n"] for c in cs), median=median(c["n"] for c in cs)))
        old = hits
    return line


def compare(rows, j, explicit=False):
    def right(r, k):
        c = at(r[k], j)
        return (not c["active"] and c["mark"] == r["key"]) if explicit else choice(c)==r["key"]
    pairs = Counter((right(r,"x"),right(r,"y")) for r in rows)
    return dict(both=pairs[True,True], only8=pairs[True,False],
                only14=pairs[False,True], neither=pairs[False,False])


def category(r, j=FIRST):
    current = choice(at(r["x"],j)) == r["key"]
    _,_,unfinished,peer = labels(current, r["local"], r["peer"])
    if current:
        return "correct"
    if unfinished:
        return "unfinished"
    return "peer" if peer else "unresolved"


def profile(rows):
    return dict(n=len(rows), local=curve(rows,"x"), peer=curve(rows,"y"),
                paired=[dict(cap=CAPS[j], readout=compare(rows,j), explicit=compare(rows,j,True),
                             status=dict(Counter(category(r,j) for r in rows))) for j in range(len(CAPS))])


def summarize_curves(rows):
    return dict(overall=profile(rows),
                families={f:profile([r for r in rows if r["family"]==f]) for f in FAMILIES},
                batches={s:load(s+"_test.json")["timings"] for s in ("8b","14b")})


def evaluate_routes(rows, routes):
    """Routes contain the final 8B milestone index and whether to use 14B."""
    calls, caps, status, timing = Counter(), Counter(), Counter(), Counter()
    earned, lost, pairs = [], [], []
    right = explicit = valid = tokens8 = tokens14 = early = 0
    for r, (j, call) in zip(rows,routes,strict=True):
        c = at(r["x"],j)
        tokens8 += c["n"]
        if call:
            calls[r["family"]] += 1
            status[category(r)] += 1
            caps[CAPS[j]] += 1
            tokens14 += r["y"]["n"]
            c = r["y"]["checks"][-1]
        elif c["active"] and j < LAST:
            early += 1
        timing[("call" if call else "finish")+"_"+str(CAPS[j])] += 1
        hit = choice(c)==r["key"]
        right += hit
        valid += not c["active"] and c["mark"] is not None
        explicit += not c["active"] and c["mark"]==r["key"]
        change = int(hit) - int(r["local"])
        pairs.append((r["i"],change))
        if change>0:
            earned.append(r["i"])
        if change<0:
            lost.append(r["i"])
    return dict(n=len(rows), correct=right, valid=valid, explicit=explicit, early=early,
                calls=sum(calls.values()), calls_by_family=dict(calls), calls_by_cap=dict(caps),
                calls_by_initial_status=dict(status), exits=dict(timing),
                gained=earned, lost=lost, paired_change=cluster_ci(pairs),
                tokens8=tokens8, tokens14=tokens14, weighted=tokens8+PREMIUM*tokens14)


def ranking(rows, predictions, active_only):
    p,u = [],[]
    for r,pred in zip(rows,predictions):
        if active_only and not at(r["x"],FIRST)["active"]:
            continue
        state = category(r)
        # Ridge scores are unbounded. Compare relative evidence, never interpret as calibrated odds.
        if state == "peer":
            p.append(pred[5]-pred[4])
        if state == "unfinished":
            u.append(pred[5]-pred[4])
    auc, ap, ci = _ranking(p,u) if p and u else (None,None,None)
    return dict(unfinished=len(u), peer=len(p), auc=auc, ap=ap, ci95=ci)


def decisions(rows, weights):
    policies = weights["policies"]
    scores, diagnostics = {}, {}
    for name,pol in policies.items():
        preds = [predict(r["x"]["checks"][:FIRST+1],FIRST,pol) for r in rows]
        scores[name] = [p[1]-p[0] for p in preds]
        diagnostics[name] = dict(all=ranking(rows,preds,False), active=ranking(rows,preds,True))
    scores["uncertain"] = [-max(at(r["x"],FIRST)["p"]) for r in rows]
    scores["family"] = [weights["family"][r["family"]] for r in rows]
    primary, selected = {}, {}
    quota = len(rows)//4
    for name, values in scores.items():
        which = set(sorted(range(len(rows)),key=lambda i:-values[i])[:quota])
        selected[name] = sorted(which)
        routes = [(FIRST, True) if i in which else (LAST,False) for i in range(len(rows))]
        out = evaluate_routes(rows,routes)
        out["null"] = random_calls([(r["family"],r["local"],r["peer"],i in which)
                                    for i,r in enumerate(rows)])
        primary[name] = out
    diffs = {name:cluster_ci([(i,(int(i in selected["history"])-int(i in subset))*
                                   (int(r["peer"])-int(r["local"]))) for i,r in enumerate(rows)])
             for name,subset in selected.items() if name != "history"}

    secondary, trails = {}, {}
    for name,pol in policies.items():
        trails[name] = [list(path(r["x"]["checks"],pol)) for r in rows]
        routes = [(trail[-1][0],trail[-1][1]=="call") for trail in trails[name]]
        secondary[name] = evaluate_routes(rows,routes)

    records = []
    for i,r in enumerate(rows):
        records.append(dict(i=i, family=r["family"], state=category(r), local=r["local"], peer=r["peer"],
            called=[name for name,indices in selected.items() if i in indices],
            gain_scores={name:values[i] for name,values in scores.items()},
            stream={name:[[CAPS[j],a] for j,a in trial[i]] for name,trial in trails.items()}))
    dump("routes.json",records)
    return dict(n=len(rows), quota=quota, primary=primary, history_minus_control=diffs,
                secondary=secondary, diagnostic=diagnostics,
                wait=dict(correct=sum(r["local"] for r in rows), tokens=sum(r["x"]["n"] for r in rows)),
                direct=dict(correct=sum(r["peer"] for r in rows), tokens=sum(r["y"]["n"] for r in rows),
                            weighted=PREMIUM*sum(r["y"]["n"] for r in rows)),
                hindsight_either=sum(r["local"] or r["peer"] for r in rows))


def frozen():
    w = load("weights.json")
    for f, sha in w["inputs"].items():
        if digest(ROOT/f) != sha:
            raise ValueError(f"fit inputs changed: {f}")
    return w


if __name__ == "__main__":
    w = frozen()
    verify()
    test = paired("test")
    curves = summarize_curves(test)
    out = decisions(test,w)
    dump("curves.json",curves)
    dump("routing.json",out)
    for k in ("local","peer"):
        for item in curves["overall"][k]:
            print(k, item)
    for k in ("primary","secondary"):
        for name,item in out[k].items():
            print(k, name, item["correct"], item["calls"], item["weighted"], item["paired_change"])
    print(out["diagnostic"])
