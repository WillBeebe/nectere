"""CPU-side live dispatch and independent replay against saved selections."""
import sys
from collections import Counter

from controller import CAPS, FIRST, PREMIUM, choice, path, step
from evaluate import frozen
from panel import ROOT, dump, load
from puzzles import data
from verify_traces import check_row
from worker import REVS, digest, save


def policy():
    return frozen()["policies"]["history"]


def local_decision(rows, j, p):
    result = []
    for r in rows:
        ahead = r["checks"]
        if len(ahead) == j+1 and ahead[-1]["active"] and step(ahead, j, p) == "wait":
            result.append(r["i"])
    return result


def dispatch(cap):
    p = policy()
    if cap == "calls":
        rows = load("live_8b.json")["rows"]
        ids = [r["i"] for r in rows if list(path(r["checks"], p))[-1][1]=="call"]
        name = "calls.json"
    else:
        milestone = int(cap)
        d = load("live_"+cap+".json")
        assert d["cap"] == milestone and milestone in CAPS[FIRST:-1]
        ids = local_decision(d["rows"], CAPS.index(milestone), p)
        name = "wait_"+cap+".json"
    save(str(ROOT/name), ids)
    print(ids)


def validate(size, ids, p):
    name = "live_"+size.lower()+".json"
    doc = load(name)
    assert doc["model"]==size and doc["revision"]==REVS[size]
    assert [r["i"] for r in doc["rows"]] == ids
    needed = {"worker.py","puzzles.py","walk.py"}
    rows = {r["i"]:r for r in doc["rows"]}
    if size=="14B":
        needed.add("calls.json")
    for i,r in rows.items():
        n = len(r["checks"])
        assert 1 <= n <= len(CAPS) and r["ended"] == (not r["checks"][-1]["active"])
        # Early routed traces can intentionally end at an active checkpoint.
        if r["ended"] or n==len(CAPS):
            check_row(dict(r,split="live"),"live",i,name,[[0,0] for _ in CAPS])
        else:
            assert size=="8B" and n >= FIRST+1
            assert all(c["active"] and c["n"]==cap for c,cap in zip(r["checks"],CAPS))
            assert r["n"]==CAPS[n-1]
            for c in r["checks"]:
                assert len(c["p"])==8 and abs(sum(c["p"])-1)<1e-6 and min(c["p"])>=0
    assert set(doc["formats"])=={str(i) for i in ids if rows[i]["ended"]}
    for k,fmt in doc["formats"].items():
        assert fmt["closed"] == (not rows[int(k)]["checks"][-1]["open"])
        assert fmt["letter"] is None or fmt["letter"] in range(8)
    keep = ids
    for j,t in enumerate(doc["log"]):
        assert t["cap"] == CAPS[j] and t["ids"] == keep and keep and t["seconds"]>0
        assert keep == [i for i in ids if len(rows[i]["checks"])>j]
        active = [i for i in keep if rows[i]["checks"][j]["active"]]
        if size=="8B" and active and FIRST<=j<len(CAPS)-1:
            filename = f"live_{CAPS[j]}.json"
            select = f"wait_{CAPS[j]}.json"
            needed.update([filename,select])
            obs = load(filename)
            assert obs["cap"] == CAPS[j] and [r["i"] for r in obs["rows"]] == ids
            for r in obs["rows"]:
                full = rows[r["i"]]
                prefix = full["checks"][:j+1]
                assert r == dict(full,checks=prefix,n=prefix[-1]["n"],ended=not prefix[-1]["active"])
            keep = load(select)
            assert keep == local_decision(obs["rows"],j,p)
        else:
            keep = active
    assert len(doc["log"]) == max((len(r["checks"]) for r in rows.values()),default=0)
    assert not keep or len(doc["log"])==len(CAPS)
    assert needed == set(doc["files"])
    for filename in needed:
        assert doc["files"][filename]==digest(ROOT/filename), filename
    return rows


def score():
    p = policy()
    tasks = data("live")
    small = validate("8B",list(range(len(tasks))),p)
    calls = load("calls.json")
    peer = validate("14B",calls,p)
    formats = {s:load(f"live_{s}.json")["formats"] for s in ("8b","14b")}
    records, times = [], Counter()
    for i, (_,key,family) in enumerate(tasks):
        c = small[i]["checks"]
        trail = list(path(c,p))
        j, decision = trail[-1]
        assert j==max(FIRST,len(c)-1)
        assert (decision=="call") == (i in peer)
        if i in peer:
            assert peer[i]["nt"]==small[i]["nt"]
        first = c[min(FIRST,len(c)-1)]
        last = peer[i]["checks"][-1] if i in peer else c[-1]
        times[decision+"_"+str(CAPS[j])] += 1
        loose = formats["14b" if i in peer else "8b"].get(str(i),{}).get("letter")
        records.append(dict(i=i, family=family, path=[(CAPS[t],a) for t,a in trail],
            initial=choice(first)==key, correct=choice(last)==key,
            valid=not last["active"] and last["mark"] is not None,
            explicit=not last["active"] and last["mark"]==key,
            loose_valid=loose is not None, loose_right=loose==key,
            tokens8=c[-1]["n"], tokens14=peer[i]["n"] if i in peer else 0))
    out = {k:sum(r[k] for r in records) for k in ("initial","correct","explicit","valid","loose_valid","loose_right","tokens8","tokens14")}
    out.update(n=len(tasks), calls=len(calls), exits=dict(times),
               weighted=out["tokens8"]+PREMIUM*out["tokens14"],
               hashes={f:digest(ROOT/f) for f in ("live_8b.json","live_14b.json","weights.json","live.py")})
    dump("live.json",dict(out,records=records))
    print(out)


if __name__=="__main__":
    if sys.argv[1]=="score":
        score()
    else:
        dispatch(sys.argv[1])
