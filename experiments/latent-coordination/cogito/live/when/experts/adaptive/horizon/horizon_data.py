"""Validate the recorded pairs and expose only available 8B evidence to routing."""
import hashlib
import json
from functools import lru_cache
from pathlib import Path
from tasks import jobs, split

ROOT=Path(__file__).resolve().parent
LIMITS=(88,160,256,512,1024,2048,4096)
ACTIONS=("finish","continue","ask")
TYPES=("correct","unfinished","peer","unresolved")
MODES=("ordinary","paired","challenge")
PREMIUM=14/8


def read(name):
    return json.loads((ROOT/name).read_text())


def save(name,obj):
    (ROOT/name).write_text(json.dumps(obj,indent=2,allow_nan=False)+"\n")


def digest(path):
    return hashlib.sha256((ROOT/path).read_bytes()).hexdigest()


def validate(key):
    manifest=read(key+"_manifest.json")
    assert manifest["model"]==key[1:]+"B" and manifest["checkpoints"]==list(LIMITS)
    assert set(manifest["files"])=={"tasks.py","runner.py",*(key+"_"+m+".json" for m in MODES)}
    for path,expected in manifest["files"].items():
        assert digest(path)==expected,path
    return manifest


def answer(p):
    return p.index(max(p))


def at(row,cap):
    """One readout at cap. Only end status known so far is available."""
    i=min(LIMITS.index(cap),len(row["p"])-1)
    return row["p"][i]


def observe(row,mode,cap=256):
    # A generated prefix that ended early is carried forward unchanged.
    n=min(row["n"],cap)
    k=LIMITS.index(cap)+1
    return dict(used=n, active=n==cap, deep=mode!="ordinary",
                p=[at(row,t) for t in LIMITS[:k]],
                rep=[row["rep"][min(i,len(row["rep"])-1)] for i in range(k)],
                opened=[row["open"][min(i,len(row["open"])-1)] for i in range(k)])


def check_row(row,target,kind,where,i):
    assert (row["i"],row["target"],row["kind"],row["split"])==(i,target,kind,where)
    assert 0<=row["n"]<=LIMITS[-1]
    assert len(row["p"])==len(row["rep"])==len(row["open"])==1+sum(row["n"]>=x for x in LIMITS[:-1])
    assert all(len(p)==4 and min(p)>=0 and abs(sum(p)-1)<1e-5 for p in row["p"])
    assert all(0<=v<=1 for v in row["rep"]) and all(v in (0,1) for v in row["open"])


@lru_cache(None)
def cases(shard,only=None):
    data=[]
    for mode,items in jobs(shard):
        if only and only!=mode:continue
        a,b=[read(shard+size+"_"+mode+".json")["rows"] for size in ("8","14")]
        for i,((q,target,kind),x,y) in enumerate(zip(items,a,b,strict=True)):
            where=split(shard,mode,i)
            for row in (x,y):
                check_row(row,target,kind,where,i)
            obs=observe(x,mode)
            preds=[answer(obs["p"][-1]),answer(x["p"][-1]),answer(y["p"][-1])]
            h=[int(z==target) for z in preds]
            truth=TYPES[next((j for j,hit in enumerate(h) if hit),3)]
            data.append(dict(q=q,stem=q.splitlines()[0],target=target,kind=kind,mode=mode,
                i=i,split=where,x=x,y=y,obs=obs,pred=preds,hits=h,truth=truth,
                joint=4*h[0]+2*h[1]+h[2],
                tokens=[obs["used"],x["n"],obs["used"]+PREMIUM*y["n"]]))
    return data


def metrics(rows,actions):
    n=len(rows)
    right=fix=harm=wasted=missed=peer_wins=earlier=0
    small=large=0
    for r,a in zip(rows,actions,strict=True):
        h=r["hits"]
        right+=h[a]
        fix+=h[a]>h[0]
        harm+=h[a]<h[0]
        wasted+=a!=0 and h[0]==h[a]
        missed+=a==0 and not h[0] and h[1]
        peer_wins+=a==2 and r["truth"]=="peer"
        earlier+=a==0 and r["obs"]["active"]
        small+=r["x"]["n"] if a==1 else r["obs"]["used"]
        if a==2:large+=r["y"]["n"]
    assert right==sum(r["hits"][0] for r in rows)+fix-harm
    return dict(n=n,correct=right,counts=[actions.count(i) for i in range(3)],fixed=fix,spoiled=harm,
        more_work_same_correctness=wasted,early_stops=earlier,early_stops_missing_local_fix=missed,
        peer_only_rescued=peer_wins,tokens8=small,tokens14=large,weighted_tokens=small+PREMIUM*large)
