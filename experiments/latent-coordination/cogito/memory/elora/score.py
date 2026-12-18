"""Independently score all routes after collecting the four panels."""
import json
import math
from collections import Counter
from pathlib import Path
from statistics import median, mean

from audit_world import audit, evidence, path, reverse_room
from run import GRAPH, WEIGHTS, digest, save
from world import BANDS, KINDS, MAX, SEEDS, SMALL, roots, world

ARMS = {"dense14":(14,"full","full"), "native14":(14,"native","full"), "graph8":(8,"graph","twice"),
        "dense8":(8,"full","full"), "graph14":(14,"graph","twice"),
        "recent8":(8,"graph","short"),"growth8":(8,"graph","twenty"),
        "restart8":(8,"graph","pruned")}


def stat(values):
    a=sorted(values)
    return dict(n=len(a),median=median(a),p95=a[math.ceil(.95*len(a))-1],mean=mean(a))


def collect(prefix="trial"):
    docs={}
    for sz,mode,_ in ARMS.values():
        if (sz,mode) in docs:
            continue
        name=Path(f"{prefix}_{sz}_{mode}.json")
        doc=json.loads(name.read_text())
        assert (doc["size"],doc["mode"],doc["sha256"])==(sz,mode,WEIGHTS[sz])
        assert doc["info"]["positions"]==doc["cap"]=={"full":MAX,"native":32768,"graph":SMALL}[mode]
        assert doc["info"]["limit"]==MAX and doc["copy"]==list(range(8))
        assert doc["seeds"]==SEEDS and [v["seed"] for v in doc["panels"]]==SEEDS
        if mode=="native":
            assert doc["sources"]["native.py"]==digest("native.py")
        for f in ("world.py","run.py","readout.cpp"):
            assert doc["sources"][f]==digest(f)
        assert len(set(doc["info"]["letters"]))==8
        docs[sz,mode]=doc
    for f in (GRAPH,"readout"):
        assert len({d["sources"][f] for d in docs.values()})==1
    assert len({d["width"] for d in docs.values()})==1
    assert len({tuple(d["info"]["letters"]) for d in docs.values()})==1
    return docs


def verify_row(x,cap):
    assert 0<=x["pred"]<8 and len(x["logits"])==8 and all(map(math.isfinite,x["logits"]))
    assert x["pred"]==x["logits"].index(max(x["logits"]))
    assert 0<=x["cached"]<x["used"]<cap and x["wall_us"]>=x["total_us"]>=x["encode_us"]>=0


def score(docs):
    width=docs[14,"full"]["width"]
    audit(width)
    rows=[]
    storage=[]
    for si,seed in enumerate(SEEDS):
        w=world(seed,width)
        base=w["first"]
        grow=base+w["more"]
        final=grow+w["updates"]
        states={"twice":dict(base),"twenty":dict(grow),"pruned":dict(final)}
        p=docs[8,"graph"]["panels"][si]
        assert p["stream_tokens"]==len(base)*width and p["grown_tokens"]==len(grow)*width
        assert (p["initial"]["rows"],p["growth"]["rows"],p["edit"]["rows"])==(len(base),len(grow),len(final))
        assert p["verified"]==dict(keys=len(dict(final)),live=sum(bool(v) for v in dict(final).values()))
        assert p["compact"]["rows"]==p["verified"]["live"]
        assert p["compact"]["head"]==p["restart"]["head"]
        storage.append(dict(seed=seed,**{k:p[k] for k in ("initial","growth","edit","compact","restart","verified")}))
        dense_n=docs[14,"full"]["panels"][si]["full"]["retained"]
        assert dense_n==docs[8,"full"]["panels"][si]["full"]["retained"]
        short_n=p["short"]["retained"]
        for i,q in enumerate(w["qs"]):
            src=q["id"]
            room,chain=path(states["twice"],src)
            assert reverse_room(base,src)==room==path(states["twenty"],src)[0]
            changed=path(states["pruned"],src)[0]
            assert changed==reverse_room(final,src)
            key=q["options"].index(room)
            new_key=q["options"].index(changed)
            status=("same" if key==new_key else "deleted" if not changed else
                    "restored" if not room else "moved")
            visible=src in dict(base[-dense_n:])
            short=src in dict(base[-short_n:])
            assert visible==(q["band"] in BANDS[-2:])
            entry=dict(seed=seed,i=i,kind=q["kind"],band=q["band"],key=key,new_key=new_key,
                       visible=visible,short=short,change=status,arms={})
            for name,(size,mode,phase) in ARMS.items():
                d=docs[size,mode]
                a=d["panels"][si]
                assert a["stream_tokens"]==len(base)*width and a["records"]==len(base)
                truth=new_key if phase=="pruned" else key
                dense=phase in ("full","short")
                panel=a[phase]["rows"] if dense else a[phase]
                assert len(panel)==len(w["qs"])
                rec=panel[i]
                assert rec["i"]==i
                verify_row(rec,d["cap"])
                if dense:
                    assert rec["used"]+1==d["cap"] and bool(rec["cached"])==(i!=0)
                    answer=reverse_room(base[-a[phase]["retained"]:],src)
                    assert answer==(room if (short if phase=="short" else visible) else 0)
                else:
                    assert rec["cached"]==0 and rec["prep_us"]>=rec["lookup_ns"]/1000
                    state=states[phase]
                    expected=evidence(q,state,roots(q,base,seed),seed)
                    assert expected==[tuple(e) for e in rec["edges"]]
                    assert p["before"][i]["edges"]==p["pruned"][i]["edges"]
                    assert p["twice"][i]["edges"]==p["twenty"][i]["edges"]
                    answer=path(dict(expected),src)[0]
                entry["arms"][name]=dict(hit=rec["pred"]==truth,guess=rec["pred"],
                    exact=q["options"].index(answer)==truth,unknown=q["options"][rec["pred"]]==0,
                    stale=(status!="same" and rec["pred"]==key) if phase=="pruned" else None)
            rows.append(entry)
    assert len(rows)==160 and sum(r["short"] for r in rows)==20
    return rows,storage


def count(rows,arm):
    return dict(n=len(rows),right=sum(r["arms"][arm]["hit"] for r in rows),
                exact=sum(r["arms"][arm]["exact"] for r in rows),
                unknown=sum(r["arms"][arm]["unknown"] for r in rows))


def breakdown(rows,arm):
    out=count(rows,arm)
    for field in ("kind","band","visible","short","seed","change"):
        out[field]={str(v):count([r for r in rows if r[field]==v],arm)
                    for v in sorted({r[field] for r in rows})}
    return out


def paired(rows,a,b):
    pairs=Counter((r["arms"][a]["hit"],r["arms"][b]["hit"]) for r in rows)
    return dict(both=pairs[True,True],only_a=pairs[True,False],
                only_b=pairs[False,True],neither=pairs[False,False])


def latency(doc,phase):
    dense=phase in ("full","short")
    xs=[r for s in doc["panels"] for r in (s[phase]["rows"] if dense else s[phase])]
    out=dict(input=stat([r["used"] for r in xs]),wall_ms=stat([r["wall_us"]/1000 for r in xs]),
             model_ms=stat([r["total_us"]/1000 for r in xs]))
    if dense:
        out.update(first_ms=stat([r["wall_us"]/1000 for r in xs if not r["cached"]]),
                   warm_ms=stat([r["wall_us"]/1000 for r in xs if r["cached"]]),
                   suffix=stat([r["used"]-r["cached"] for r in xs if r["cached"]]))
    else:
        out.update(lookup_us=stat([r["lookup_ns"]/1000 for r in xs]),
                   prepare_us=stat([r["prep_us"] for r in xs]))
    return out


def run():
    docs=collect()
    rows,storage=score(docs)
    counts={k:breakdown(rows,k) for k in ARMS}
    comparisons={}
    for a,b in (("graph8","dense14"),("graph8","native14"),("graph8","dense8"),("graph8","graph14"),("graph8","recent8")):
        comparisons[a+"_vs_"+b]=dict(all=paired(rows,a,b),
            visible=paired([r for r in rows if r["visible"]],a,b),
            expired=paired([r for r in rows if not r["visible"]],a,b))
    timings={k:latency(docs[s,m],p) for k,(s,m,p) in ARMS.items()}
    out=dict(tokens=[docs[8,"graph"]["panels"][0][k] for k in ("stream_tokens","grown_tokens")],
             counts=counts,paired=comparisons,latency=timings,storage=storage,
             stale=sum(r["arms"]["restart8"]["stale"] for r in rows),
             changed=sum(r["change"]!="same" for r in rows),
             growth_disagreement=sum(r["arms"]["graph8"]["guess"]!=r["arms"]["growth8"]["guess"] for r in rows),
             panels={f"{s}_{m}":digest(f"trial_{s}_{m}.json") for s,m in docs})
    save("results.json",out)
    save("cases.json",rows)
    for k,r in counts.items():
        t=timings[k]
        print(k,r["right"],"visible",r["visible"]["True"]["right"],"outside",r["visible"]["False"]["right"],
              "exact",r["exact"],"median_ms",round(t["wall_ms"]["median"],3),"mean_ms",round(t["wall_ms"]["mean"],3))
    print("stale",out["stale"],"of",out["changed"],"growth changes",out["growth_disagreement"])
    print(comparisons["graph8_vs_dense14"])


if __name__=="__main__":
    run()
