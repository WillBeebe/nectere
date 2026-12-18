"""Audit the post-hoc letter controls and direct-address follow-up separately."""
import json
from collections import Counter
from pathlib import Path

from audit_world import evidence, path
from controls import LIMITS
from direct import SEEDS, chain
from run import WEIGHTS, MAX, SMALL, digest, save
from score import stat, verify_row
from world import ROOMS, roots, world


def load(path):
    return json.loads(Path(path).read_text())


def positive(size):
    doc=load(f"controls_{size}.json")
    assert doc["size"]==size and doc["sha256"]==WEIGHTS[size]
    assert doc["copy"]==list(range(8))
    assert doc["files"]["readout"]==load(f"trial_{size}_full.json")["sources"]["readout"]
    assert digest("controls.py")==doc["files"]["controls.py"]
    out={}
    assert [r["cap"] for r in doc["results"]]==LIMITS
    for p in doc["results"]:
        counts={}
        for task in ("copy","adjacent"):
            xs=[r for r in p["rows"] if r["task"]==task]
            assert [r["key"] for r in xs]==list(range(8))
            for r in xs:
                assert r["used"]<p["cap"] and r["pred"]==r["logits"].index(max(r["logits"]))
            counts[task]=dict(used=xs[0]["used"],n=len(xs),
                right=sum(x["key"]==x["pred"] for x in xs),letters=[r["pred"] for r in xs])
        out[p["cap"]]=counts
    return out


def direct():
    docs={k:load(f"direct_{k}.json") for k in (14,8)}
    for k,d in docs.items():
        assert d["copy"]==list(range(8)) and [p["seed"] for p in d["panels"]]==SEEDS
        assert d["sources"]["readout"]==load(f"trial_{k}_full.json")["sources"]["readout"]
        assert all(d["sources"][f]==digest(f) for f in ("direct.py","run.py","world.py"))
    by_arm={"dense14":[],"graph8":[],"ordered8":[]}
    visible=[]
    for j,seed in enumerate(SEEDS):
        raw,graph=docs[14]["panels"][j],docs[8]["panels"][j]
        assert 2*MAX<=raw["tokens"]==graph["tokens"]<2*MAX+14
        assert raw["records"]==graph["records"]==graph["initial"]["rows"]
        w=world(seed,13)
        initial=w["first"]
        n=raw["records"]-len(initial)
        extra=[w["more"][i] for i in range(len(initial)) if (i+1)*n//len(initial)>i*n//len(initial)]
        assert n==len(extra) and not (set(dict(initial))&set(dict(extra)))
        log=[]
        for i,e in enumerate(initial):
            log.append(e)
            if (i+1)*n//len(initial)>i*n//len(initial):
                log.append(w["more"][i])
        base=dict(log)
        for i,q in enumerate(w["qs"]):
            room,ids=path(base,q["id"])
            expected=ROOMS.index(room) if room else 7
            assert (room,ids)==path(dict(initial),q["id"])
            have=set(dict(log[raw["offset"]:]))
            assert all(t in have for t in ids) or not have.intersection(ids)
            visible.append(q["id"] in have)
            for tag,r in zip(by_arm,(raw["rows"][i],graph["rows"][i],graph["paths"][i]),strict=True):
                verify_row(r,MAX if tag=="dense14" else SMALL)
                assert r["i"]==i
                if tag=="dense14":
                    assert r["used"]==MAX-1
                elif tag=="ordered8":
                    assert r["edges"]==[list(e) for e in chain(q["id"],base.items())]
                else:
                    assert [tuple(e) for e in r["edges"]]==evidence(q,base,roots(q,initial,seed),seed)
                by_arm[tag].append((r["pred"]==expected,r))
    out=dict(visible=sum(visible),tokens=[p["tokens"] for p in docs[14]["panels"]])
    for tag,records in by_arm.items():
        out[tag]=dict(n=len(records),right=sum(v for v,r in records),
            visible_right=sum(v for (v,_),s in zip(records,visible,strict=True) if s),
            letters=dict(Counter(r["pred"] for _,r in records)),
            median_input=stat([r["used"] for _,r in records])["median"],
            latency_ms=stat([r["wall_us"]/1000 for _,r in records]))
    return out


if __name__=="__main__":
    checks={k:positive(k) for k in (14,8)}
    for k,items in checks.items():
        print(k,[(cap,r["copy"]["right"],r["adjacent"]["right"]) for cap,r in items.items()])
    results=direct()
    print(results)
    save("supplement.json",dict(checks=checks,direct=results))
