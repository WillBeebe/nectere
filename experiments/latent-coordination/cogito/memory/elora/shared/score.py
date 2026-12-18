"""Recompute all model scores and replay committed state independently."""
import collections
import hashlib
import json
import math
import random
import re
import statistics
import struct
from pathlib import Path
from world import CHOICES, WIDTH, POOL, contribute, edits, note, render, requests
from run import digest, save


def stats(xs):
    ys=sorted(xs)
    return dict(n=len(ys),p50=statistics.median(ys),p95=ys[math.ceil(.95*len(ys))-1],
                p99=ys[math.ceil(.99*len(ys))-1],maximum=max(ys))


def trace(state,key):
    out=[]
    for _ in range(3):
        ptr=state.get(key,0)
        out.append(ptr)
        if ptr==0 or ptr>90000:
            return ptr,out+[0]*(3-len(out))
        key=ptr
    raise AssertionError("invalid target chain")


def rows(panel,n):
    assert panel["us"]>0 and len(panel["rows"])==n
    for d in panel["rows"]:
        ls=d["logits"]
        assert len(ls)==8 and all(map(math.isfinite,ls))
        assert d["pred"]==max(range(8),key=ls.__getitem__)
        assert 0<d["used"]+1<512
    return panel["rows"]


def audit(state,a):
    h=hashlib.sha256()
    for key in range(10000,90000):
        h.update(struct.pack("<I",state.get(key,0)))
    assert a["sha256"]==h.hexdigest() and a["live"]==sum(v!=0 for v in state.values())


def language_key(text):
    # Grade the literal request rather than trusting values from the generator.
    matches=re.findall(r"(?:moved to room|new location is room|is still in room|is in room) ([1-7])",text)
    if "Disregard" in text:
        assert len(matches)==2
        return int(matches[0])
    assert len(matches)==1
    return int(matches[0])


def replay(doc):
    state={}
    prev=doc["start"]["head"]
    assert prev["Events"]==0
    intended={}
    tokens=0
    writer_used=[]
    predicted=[]
    for t,entry in enumerate(doc["rounds"]+[doc["edit"]]):
        assert t==entry['t'] and entry['order']==[(t+i)%10 for i in range(10)]
        if t<10:
            assert entry["tokens"]==[WIDTH*13]*10
            tokens+=sum(entry["tokens"])
            writers=rows(entry["inference"],10)
            digits=[1+max(range(7),key=lambda j:x["logits"][j]) for x in writers]
            assert digits==entry["digits"]
            predicted.extend(digits)
            writer_used.extend(r["used"] for r in writers)
            for i in range(10):
                text,label=note(t,i)
                assert language_key(text)==label
                intended[CHOICES[t*10+i]]=91000+language_key(text)
            assert entry["correct"]==sum(91000+v==intended[CHOICES[t*10+i]] for i,v in enumerate(digits))
        for j,i in enumerate(entry["order"]):
            b=contribute(t,i,digits[i]) if t<10 else edits(i)
            assert len(b)==entry["rows"][j] and entry["feeds"][j]==hashlib.sha256(render(b).encode()).hexdigest()
            for k,v in b:
                state[k]=v
        commit=entry["commit"]
        assert prev["Digest"]==commit["previous"]
        h=commit["head"]
        assert h["Blocks"]==prev["Blocks"]+1 and h["Events"]==prev["Events"]+sum(entry["rows"])
        prev=h
        if t in (0,9,10):
            stage={0:"first",9:"grown",10:"edit"}[t]
            assert doc["audit"][stage]["head"]==h
            audit(state,doc["audit"][stage])
        if t==9:
            grown=state.copy()
    assert tokens==8203000
    assert doc["compact"]["from"]==prev
    assert doc["compact"]["head"]==doc["restart"]["head"]==doc["audit"]["restart"]["head"]
    assert doc["restart"]["head"]["Events"]==doc["audit"]["edit"]["live"]
    audit(state,doc["audit"]["restart"])
    relay=doc["relay"]
    assert sorted(relay["ids"])==sorted(CHOICES)
    faithful=right=0
    for key,p,row in zip(relay["ids"],relay["paths"],rows(relay["inference"],100),strict=True):
        assert (grown[key],p)==trace(grown,key)
        faithful+=91001+row["pred"]==grown[key]
        right+=91001+row["pred"]==intended[key]
    summary=dict(tokens=tokens,events=doc["audit"]["grown"]["head"]["Events"],
        unique=len(grown),live=doc["audit"]["grown"]["live"],correct=sum(grown[k]==v for k,v in intended.items()),
        predicted=dict(collections.Counter(predicted)),writer_input=stats(writer_used),
        relay_faithful=faithful,relay_correct=right,relay_ms=relay["wall_ns"]/1e6)
    return grown,state,summary


def mixed(doc):
    counts=collections.Counter()
    by_mode=collections.defaultdict(collections.Counter)
    for r in doc["rounds"][1:]+[doc["edit"]]:
        c=r["commit"]
        assert len(c["clients"])==100
        for data in c["clients"]:
            assert data["Old"]>0 and data["New"]==128
            assert data["BadOld"]==data["BadNew"]==data["Regressed"]==0
            counts.update(data)
            by_mode[c["mode"]].update(data)
    return dict(counts=counts,by_mode=by_mode,
                publish_ms=stats([x["commit"]["publish_ns"]/1e6 for x in doc["rounds"]]),
                project_ms=stats([x["commit"]["project_ns"]/1e6 for x in doc["rounds"]]))


def graph_metrics(records,n,widths):
    out={}
    assert len(records)==len(widths)*4*3
    for w in widths:
        for mode in ("native","directory","direct","memo"):
            group=[r for r in records if r["readers"]==w and r["mode"]==mode]
            assert sorted(r["rep"] for r in group)==[0,1,2]
            assert all(r["latency_ns"]["n"]==n and sum(x["n"] for x in r["groups"].values())==n for r in group)
            med=statistics.median
            out[f"{w}_{mode}"]=dict(qps=round(med([n*1e9/r["wall_ns"] for r in group])),
                build_ms=med([r["directory_ns"]/1e6 for r in group]), hits=med([r["hits"] for r in group]),
                latency_ns={p:med([r["latency_ns"][p] for r in group]) for p in ("p50","p95","p99")},
                group_p50_ns={k:med([r["groups"][k]["p50"] for r in group]) for k in group[0]["groups"]})
    return out

def decisions(doc,base,final):
    items=requests()
    assert len({i["key"] for i in items})==1000
    out={}
    for width in (1,10,100):
        bs=[b for b in doc["readers"] if b["width"]==width]
        expected=1000 if width==100 else 100
        assert [b["start"] for b in bs]==list(range(0,expected,width))
        records=[]
        for b in bs:
            assert b["wall_ns"]>=b["inference"]["us"]*1000
            for i,row in enumerate(rows(b["inference"],width)):
                idx=b["start"]+i
                q=items[idx]
                key=b["ids"][i]
                ids=list(map(int,re.findall(r"[1-8][0-9]{4}",q["text"])))
                assert ids[q["pos"]]==q["key"] and ids[0]//10000!=ids[1]//10000
                assert key==max(ids,key=lambda k:row["logits"][int(str(k)[0])-1])
                actual=trace(base,key)[0]
                want,chain=trace(base,q["key"])
                assert actual==b["rooms"][i] and sum(bool(x) for x in chain)==q["hops"]
                new=trace(final,q["key"])[0]
                after,p=trace(final,key)
                if width==100:
                    assert doc["retention"][idx]==p
                records.append(dict(correct=q["key"]==key,room=actual==want,
                    changed=want!=new,stale=want!=new and after==want,after=after==new,
                    age=q["age"],form=q["form"],pos=q["pos"],hops=q["hops"],
                    tokens=row["used"],digit=row["pred"]+1==q["key"]//10000))
        def counts(rs):
            return dict(n=len(rs),**{k:sum(r[k] for r in rs) for k in
                ("correct","room","digit","changed","stale","after")})
        durations=[b["wall_ns"]/1e6 for b in bs]
        results=dict(counts(records),inputs=stats([r["tokens"] for r in records]),
            burst_ms=stats(durations),first100=counts(records[:100]),
            first100_ms=sum(durations[:100//width]),rps=expected*1e3/sum(durations))
        if width==100:
            for field in ("age","form","pos","hops"):
                results[field]={v:counts([r for r in records if r[field]==v]) for v in sorted({r[field] for r in records})}
        out[width]=results
    return out


def verify_controls(d):
    digits=[1+(i*5+3)%8 for i in range(100)]
    random.Random(52188).shuffle(digits)
    for k in ("controls","end_control"):
        assert [r["pred"]+1 for r in rows(d[k],100)]==digits


def followup(d,base):
    from follow import fresh
    assert d["source"]==digest("trial.json") and d["script"]==digest("follow.py")
    verify_controls(d)
    assert all(language_key(text)==label for text,label in fresh())
    state=base.copy()
    out={}
    for k in ["plain","prefix","fresh"]:
        target=[v for _,v in fresh()] if k=="fresh" else [note(t,i)[1] for t in range(10) for i in range(10)]
        digits=[1+max(range(7),key=r["logits"].__getitem__) for r in rows(d[k],100)]
        out[k]=sum(a==b for a,b in zip(digits,target,strict=True))
    assert d["home"]["Digest"]==d["commit"]["previous"]
    for key,choice in zip(CHOICES,digits,strict=True):
        state[key]=91000+choice
    audit(state,d["audit"])
    assert d["commit"]["head"]==d["audit"]["head"]
    f=right=0
    assert sorted(d["relay"]["ids"])==sorted(CHOICES)
    for key,r in zip(d["relay"]["ids"],rows(d["relay"]["inference"],100),strict=True):
        f+=r["pred"]+91001==state[key]
        right+=r["pred"]+1==target[CHOICES.index(key)]
    out.update(faithful=f,end_correct=right)
    out["max_input"]=max(x["used"] for group in (d["plain"],d["prefix"],d["fresh"],d["relay"]["inference"]) for x in group["rows"])
    return out


def run():
    doc=json.loads(Path("trial.json").read_text())
    assert doc["mode"]=="trial" and len(doc["rounds"])==10
    for name,value in doc["files"].items():
        if name not in ("graph","batch"):
            assert digest(name)==value, name
    verify_controls(doc)
    base,final,writers=replay(doc)
    out=dict(source=digest("trial.json"),writers=writers,mixed=mixed(doc),
             readers=decisions(doc,base,final),broad=graph_metrics(doc["broad"],len(POOL),[100]))
    for name,panels in doc["measurements"].items():
        out[name]=graph_metrics(panels,120000,(1,10,100))
    if Path("follow.json").is_file():
        doc2=json.loads(Path("follow.json").read_text())
        assert doc2["home"]==doc["audit"]["grown"]["head"]
        out["followup"]=followup(doc2,base)
        print("followup",out["followup"])
    save("scores.json",out)
    for k in ("writers","mixed","broad"):
        print(k,out[k])
    for k,v in out["readers"].items():
        print("readers",k,{f:x for f,x in v.items() if f not in ("age","form","pos","hops")})


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    run()
