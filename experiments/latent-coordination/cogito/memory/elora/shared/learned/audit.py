"""Verify the FARI graph and independently grade every recorded shortcut choice."""
import collections
import gzip
import hashlib
import json
import statistics
import struct
from pathlib import Path

from language import root

POLICIES = ["native", "LRU", "LFU", "decay", "frozen", "learned", "direct"]
PHASES = ["steady", "cyclic", "shifting", "uniform"]
SEEDS = [873, 1337, 1907]


def load(name):
    return json.loads(Path(name+".json").read_text())


def sha(data):
    return hashlib.sha256(data).hexdigest()


def replay():
    # Independent six-digit event generator. Build in contributor order
    # from the owner of each path, plus its one or two peers.
    reserved = {root(a,j)+h*1000 for a in range(100) for j in range(128) for h in range(3)}
    reserved.update(range(190000,190100))
    reserved.add(199999)
    assert len(reserved)==38501
    filler=[100000+(i*723473+727)%800000 for i in range(800000)]
    filler=[k for k in filler if k not in reserved]
    choices=struct.unpack("<100I", Path("choices.bin").read_bytes())
    dest=[0]*800000
    digest=hashlib.sha256()
    for t in range(100):
        for i in range(100):
            a=(i+t)%100
            feed=[(199999,910001+(t+a)%7)]
            if not t:
                feed.append((190000+a,choices[a]))
            for depth in range(3):
                owner=(a-depth)%100
                for j in range(128):
                    k=root(owner,j)+1000*depth
                    if not j:
                        if not t and not depth:
                            feed.append((k,190000+owner))
                    elif depth<j%3 and not t:
                        feed.append((k,k+1000))
                    elif depth==j%3 and (t==0 or (j*17+owner+t)%19==(-2*owner)%19):
                        d=910001+(j*31+t+owner)%7
                        feed.append((k,0 if t and (j+t+owner)%13==0 else d))
            for u in range(len(feed),547):
                index=(100*t+a)*547+u
                d=0 if index%41==0 else 910001+(index*23+t+a)%7
                feed.append((filler[index%len(filler)],d))
            assert len(feed)==547
            blob=bytearray()
            for k,v in feed:
                dest[k-100000]=v
                blob.extend(struct.pack("<II",k,v))
            digest.update(blob)
    return digest.hexdigest(),dest


def check_graph(g):
    restart=load("restart")
    counts=load("counts")
    assert counts["rows"]==5470000 and counts["tokens"]==counts["rows"]*15
    assert len(g["history"])==100
    mixed=collections.Counter()
    size=0
    for t,r in enumerate(g["history"]):
        assert r["segment"]==t//10
        h=r["head"]
        assert h["Blocks"]==t%10+1 and h["Events"]==54700*h["Blocks"]
        assert h["Last"]==(t+1)*54700
        if t%10==9:
            size+=h["FileBytes"]
        if t:
            m=r["mixed"]
            assert m["Old"]>=1000 and m["Bad"]==0 and m["New"]==3000
            mixed.update(m)
    digest,state=replay()
    assert digest==g["feed_sha256"]
    state_digest=sha(struct.pack("<800000I",*state))
    assert Path("queries.bin").read_bytes()==Path("wide_queries.bin").read_bytes()
    assert Path("choices.bin").read_bytes()==Path("wide_choices.bin").read_bytes()
    items=list(struct.iter_unpack("<II",Path("queries.bin").read_bytes()))

    def follow(k):
        p=[]
        while 100000<=k<900000:
            k=state[k-100000]
            p.append(k)
            assert len(p)<=3
        return p+[0]*(3-len(p)),k

    answers=[follow(k) for target,k in items]
    for run in (g,restart):
        assert run["audit"]["sha256"]==state_digest
        assert run["audit"]["live"]==sum(map(bool,state)) and run["audit"]["checked"]==800000
        assert [p for p,d in answers]==run["queries"]["paths"]
        assert sum(d==follow(t)[1] for (p,d),(t,k) in zip(answers,items,strict=True))==run["queries"]["correct"]
        assert run["queries"]["selected"]==sum(k==t for t,k in items)
    return dict(mixed=mixed,bytes=size,tokens=counts["tokens"],live=g["audit"]["live"],
                projection_ms=statistics.median(r["project_ns"] for r in g["history"])/1e6,
                commit_ms=statistics.median(r["commit_ns"] for r in g["history"])/1e6)


def verify_decisions(d):
    data=gzip.decompress(Path("decisions.bin.gz").read_bytes())
    assert sha(data)==d["trace"] and len(data)==300*100*140
    assert len(d["rounds"])==300
    previous={}
    observed={}
    offset=0
    for i,r in enumerate(d["rounds"]):
        t=i//3
        assert r["Seed"]==SEEDS[i%3] and r["Round"]==t+1 and r["Phase"]==PHASES[t//25]
        calls=r["Calls"]
        assert [b["Name"] for b in calls]==POLICIES
        assert all(b["Correct"]==10000 for b in calls)
        tallies=[collections.Counter() for _ in range(5)]
        for a in range(100):
            slot=data[offset:offset+40]
            qs=data[offset+40:offset+140]
            offset+=140
            counts=collections.Counter(qs)
            assert max(counts)<128
            seen=observed.setdefault((r["Seed"],a),set())
            for m,total in enumerate(tallies):
                ids=slot[8*m:8*m+8]
                cache={x for x in ids if x!=255}
                assert len(cache)==(8 if t else 0) and cache<=seen
                k=(r["Seed"],a,m)
                old=previous.get(k,set())
                changed={j for j in cache&old if j and (j*17+a*3+t)%19==0}
                builds=cache-old|changed
                previous[k]=cache
                total["Hits"]+=sum(counts[j] for j in cache)
                total["Skipped"]+=sum(counts[j]*(2 if j==0 else 1+j%3) for j in cache)
                total["Cost"]+=sum(2 if j==0 else 1+j%3 for j in builds)
                total["Builds"]+=len(builds)
                total["Invalid"]+=len(changed)
                total["Added"]+=len(cache-old)
                total["Pruned"]+=len(old-cache)
                total["Kept"]+=len(cache&old)-len(changed)
            seen.update(qs)
        for total,b in zip(tallies,calls[1:6],strict=True):
            assert all(v==b[k] for k,v in total.items()),(t,b,total)


def summarize(records):
    out={}
    for i,mode in enumerate(POLICIES):
        panels=[r["Calls"][i] for r in records]
        def add(k):
            return sum(b[k] for b in panels)
        hits,builds=add("Hits"),add("Builds")
        fit=sum(r["FitNS"] for r in records if mode=="learned" or (mode=="frozen" and r["Round"]<=25))
        out[mode]=dict(queries=add("Correct"),hits=hits,builds=builds,evictions=add("Pruned"),
            invalidated=add("Invalid"),added=add("Added"),saved_edges=add("Skipped")-add("Cost"),
            net_saved_pct=(hits-builds)*100/add("Correct") if mode!="direct" else None,
            fit_ms=fit/1e6,prepare_ms=add("PrepareNS")/1e6,
            service_ms=(add("WallNS")+add("PrepareNS")+fit)/1e6)
    return out


def main():
    assert __debug__
    g=load("graph")
    d=load("policies")
    assert sha(Path("graph.json").read_bytes())==d["graph"]
    graph=check_graph(g)
    print("history verified",graph,flush=True)
    verify_decisions(d)
    rows=d["rounds"]
    summary=dict(graph=graph,all=summarize(rows),
        seed={s:summarize([r for r in rows if r["Seed"]==s]) for s in SEEDS},
        phase={p:summarize([r for r in rows if r["Phase"]==p]) for p in PHASES})
    Path("summary.json").write_text(json.dumps(summary,indent=2,sort_keys=True)+"\n")
    for k,v in summary["all"].items():
        print(k,v)


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main()
