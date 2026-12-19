"""Judge the frozen explanations, keeping both colors and all seeds in the same cluster."""
from collections import Counter, defaultdict
import csv
import json
import math
from statistics import mean

from discover import D, ARMS, THRESHOLD, applies, features, first, plan, records, save


def interval(inside, outside=None, critical=2.8):
    # Cluster score contributions for means conditional on passing a learned rule.
    # Each game contributes its own centered residual divided by the group size.
    groups = defaultdict(float)
    if not inside or outside==[]:
        return None
    estimate = 0
    for sign, rows in [(1,inside),(-1,outside)]:
        if rows is None:
            continue
        avg = mean(v for _,v in rows)
        estimate += sign*avg
        for opening,value in rows:
            groups[opening] += sign*(value-avg)/len(rows)
    n = len(groups)
    if n<2:
        return None
    se = math.sqrt(n/(n-1)*sum(x*x for x in groups.values()))
    return dict(points=estimate, clusters=n, se=se,
                bounds=[estimate-critical*se,estimate+critical*se])


def collect(p):
    # Share identical continuations between the synthesized rule and its inverse.
    data = []
    for games in zip(*(records(a) for a in ARMS),strict=True):
        g = games[0]
        idx,w = g["opening"],g["white"]
        assert all((t["opening"],t["white"],t["arm"])==(idx,w,a) for a,t in zip(ARMS,games))
        at = first(g)
        if at:
            x = features(g,at)
            assert all(x==features(t,at) for t in games[1:4])
        else:
            assert all(t["moves"]==g["moves"] for t in games[1:4])
        # Dispatch each policy using only its pre-intervention state.
        choices = [applies(rule["tests"],x) if at else None for rule in p["rules"]]
        rows = {}
        for a,t in zip(ARMS,games):
            routes = [r for r in t["routing"] if r]
            rows[a] = dict(points=(1+t["result"])/2,calls=sum(r[1] for r in routes),
                           requests=sum(r[0]>=THRESHOLD for r in routes),eligible=len(routes),
                           visits=sum(r[1] for r in t["trace"]),stop=int(t["termination"]=="CAP"))
        values = {k:r["points"] for k,r in rows.items()}
        values["thinned"]=mean(values["thin"+str(j)] for j in range(3))
        data.append((idx,w,choices,values,rows))
    assert len(data)==1024
    return data


def explain(data,p,j):
    rule = p["rules"][j]
    trial, opposite = rule["background"], rule["intervention"]
    other = ("skip","gate") if rule["sign"]==1 else ("release","rest8")
    comparisons = {}
    for name,(a,b) in dict(schedule=(("rest8","gate") if rule["sign"]==1 else ("gate","rest8")),
                           intervention=(trial,opposite),other_background=other).items():
        yes,no = [],[]
        direct,inverse = [],[]
        for i,w,choices,v,_ in data:
            hit = choices[j]
            if hit is None:
                assert v[a]==v[b]
            else:
                (yes if hit else no).append((i,v[a]-v[b]))
            direct.append((i,v[a] if hit else v[b]))
            inverse.append((i,v[b] if hit else v[a]))
        comparisons[name] = dict(tested=[a,b], inside=len(yes),outside=len(no),
                                 within=interval(yes,critical=p["critical"]),
                                 elsewhere=interval(no,critical=p["critical"]),
                                 interaction=interval(yes,no,p["critical"]),
                                 gains=sum(x>0 for _,x in yes),harm=sum(x<0 for _,x in yes),
                                 program_points=sum(x for _,x in direct),
                                 inverse_points=sum(x for _,x in inverse))
    checks = [comparisons[k][q] for k in ("schedule","intervention") for q in ("within","interaction")]
    if min(len(yes),len(no)) < p["min_group"] or any(c is None for c in checks):
        verdict="insufficient"
    elif any(c["bounds"][1]<0 for c in checks):
        verdict="contradicted"
    elif all(c["bounds"][0]>0 for c in checks):
        verdict="supported"
    else:
        verdict="unresolved"
    return dict(verdict=verdict,comparisons=comparisons)


def panel(data):
    summary = {}
    for a in ARMS:
        items = [row[a] for *_,row in data]
        counts = Counter(r["points"] for r in items)
        s = {k:sum(r[k] for r in items) for k in items[0]}
        s.update(wins=counts[1],draws=counts[.5]-s["stop"],losses=counts[0],
                 max_visits=max(r["visits"] for r in items))
        summary[a] = s
    def diff(a,b):
        return interval([(i,v[a]-v[b]) for i,_,_,v,_ in data],critical=1.98)
    return dict(arms=summary, pause_vs_gate=diff("rest8","gate"),
                pause_vs_thinning=diff("rest8","thinned"), pause_vs_release=diff("rest8","release"),
                skip_vs_gate=diff("skip","gate"), first_conflicts=sum(c[0] is not None for _,_,c,_,_ in data))


def score():
    p = plan()
    audit=json.loads((D/"audit.json").read_text())
    assert all(audit[a]["games"]==1024 for a in ARMS)
    data = collect(p)
    result = dict(pooled=panel(data), original_generator=panel(data[:512]), alternative_openings=panel(data[512:]),
                  tests=[explain(data,p,j) for j in range(len(p["rules"]))])
    save("results.json",result)
    with (D/"pairs.csv").open("w",newline="") as f:
        w=csv.writer(f,lineterminator="\n")
        w.writerow(["opening","white","condition_1","condition_2",*ARMS])
        for i,white,c,v,_ in data:
            w.writerow([i,white,*c,*[v[a] for a in ARMS]])
    print(result["pooled"]["pause_vs_gate"],[a["verdict"] for a in result["tests"]])
    return result


if __name__=="__main__":
    score()
