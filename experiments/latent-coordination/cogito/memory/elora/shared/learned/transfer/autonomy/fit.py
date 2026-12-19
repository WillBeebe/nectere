"""Small regression trees fit to paired final results. Keep both seats in one split."""
from collections import Counter
import json
from pathlib import Path
from statistics import mean
import os
import subprocess
import sys
import tempfile

FEATURES = "context stage urgency disagree regret legal tactical turn disagreements".split()
ARMS = "home more trust ask coin plan order three force adapt lottery fast".split()
GAMES = ("chess","checkers")


def learn(rows, depth=4, leaf=240):
    tree=[]
    def node(data,levels):
        n=len(data)
        total=sum(y for x,y in data)
        i=len(tree)
        tree.append([-1,0,0,0,total/n])
        if not levels or n<2*leaf:
            return i
        gain=1.e-10
        split=None
        for k in range(len(FEATURES)):
            groups={}
            for x,y in data:
                count,s=groups.get(x[k],(0,0.))
                groups[x[k]]=count+1,s+y
            m=0
            left=0.
            for t,(c,v) in sorted(groups.items()):
                m+=c
                left+=v
                if min(m,n-m)<leaf:
                    continue
                improvement=(left-m*total/n)**2*n/(m*(n-m))
                if improvement>gain:
                    gain,split=improvement,(k,t)
        if split:
            k,t=split
            a=node([r for r in data if r[0][k]<=t],levels-1)
            b=node([r for r in data if r[0][k]>t],levels-1)
            tree[i][:4]=k,t,a,b
        return i
    node(rows,depth)
    return tree


def predict(tree,x):
    i=0
    while True:
        f,t,l,r,v=tree[i]
        if f<0: return v
        i=l if x[f]<=t else r


def samples(work,game):
    first=1600000+game*1000000
    config=(work/f"config{game}").read_text()
    home,_,trust=[list(map(float,line.split())) for line in config.splitlines()]
    train=[[] for _ in range(5)]
    cal=[[] for _ in range(5)]
    seen=set()
    for row in (work/f"train{game}").read_text().splitlines():
        seed,side,opp,peer,*data=map(int,row.split())
        assert first<=seed<first+10000 and (seed,side,peer) not in seen
        seen.add((seed,side,peer))
        x=data[:9]
        result,cost,*others=data[9:]
        assert x[0]==3*x[1]+x[2] and cost>0
        out=train if seed<first+8000 else cal
        if peer:
            assert x[3] and len(others)==2 and others[1]==cost
            effect=(trust[x[0]]-home[x[0]])*(others[0]-result)/2
            out[0].append((x,effect))
        else:
            assert len(others)==4
            for k in (0,1):
                assert others[2*k+1]>cost
                out[1+k].append((x,(others[2*k]-result)/2))
                out[3+k].append((x,others[2*k+1]-cost))
    return config,train,cal


def fit(work,g):
    config,train,cal=samples(work,g)
    trees=[learn(data) for data in train]
    # Select a node price to allow up to about one extension in four.
    forecasts=[[predict(t,x) for t in trees[1:]] for x,_ in cal[1]]
    rates=sorted(max(d/nd,q/nq,0.) for d,q,nd,nq in forecasts)
    price=rates[len(rates)*3//4]
    def action(v):
        d,q,nd,nq=v
        a,b=d-price*nd,q-price*nq
        return 0 if max(a,b)<=0 else 1 if a>b else 2
    choices=[action(v) for v in forecasts]
    calls=[predict(trees[0],x)>0 for x,_ in cal[0]]
    rates=[mean(calls),choices.count(1)/len(choices),choices.count(2)/len(choices)]
    result=dict(features=FEATURES,models=trees,fit_rows=[len(r) for r in train[:2]],
                calibration_rows=[len(r) for r in cal[:2]],price=price,initial_rates=rates,
                changed_labels=[sum(y!=0 for x,y in r) for r in train[:3]],
                calibration_peer_gain=mean(y*a for a,(_,y) in zip(calls,cal[0])),
                calibration_extension_gain=mean(cal[a][i][1] if a else 0 for i,a in enumerate(choices)))
    (work/f"fit{g}.json").write_text(json.dumps(result,indent=2)+"\n")
    write_policy(work/f"pre{g}",config,result,rates)
    print(GAMES[g],result["fit_rows"],price,rates,flush=True)


def write_policy(path,config,data,rates):
    lines=[" ".join(map(str,[data["price"],*rates]))]
    for tree in data["models"]:
        lines.append(str(len(tree)))
        lines.extend(" ".join(map(str,r)) for r in tree)
    path.write_text(config+"\n".join(lines)+"\n")


def packet(path,text):
    wire=os.environ["WIRE"]
    raw=text.encode()
    words=[len(raw)]+[int.from_bytes(raw[i:i+4],"little")+1 for i in range(0,len(raw),4)]
    with tempfile.TemporaryDirectory() as tmp:
        f=Path(tmp)/"entries.tsv"
        f.write_text("".join(f"{i}\t{v}\n" for i,v in enumerate(words)))
        subprocess.run([wire,"write",path,f],check=True)
    output=subprocess.check_output([wire,"read",path],text=True)
    values=[tuple(map(int,s.split())) for s in output.splitlines()]
    assert values==list(enumerate(words))
    return b"".join((n-1).to_bytes(4,"little") for _,n in values[1:])[:values[0][1]].decode()


def seal(work,out,g):
    # Fresh calibration games for opportunity frequencies only. No W/D/L used.
    counts=Counter()
    for line in (work/f"rates{g}").read_text().splitlines():
        seed,seat,opp,arm,_,_,_,_,turns,gaps,asks,plans,d,q=line.split()
        if arm=="adapt":
            counts.update(eligible=int(turns),deep=int(d),tactical=int(q))
        else:
            assert arm=="ask"
            counts.update(gaps=int(gaps),asks=int(asks))
    rates=[counts["asks"]/counts["gaps"],counts["deep"]/counts["eligible"],
           counts["tactical"]/counts["eligible"]]
    result=json.loads((work/f"fit{g}.json").read_text())
    result.update(rates=rates,calibration_game_counts=counts)
    config=(work/f"config{g}").read_text()
    write_policy(work/f"raw{g}",config,result,rates)
    frozen=packet(out/GAMES[g],(work/f"raw{g}").read_text())
    (work/f"model{g}").write_text(frozen)
    (out/(GAMES[g]+".json")).write_text(json.dumps(result,indent=2)+"\n")
    print("Sealed",GAMES[g],rates,flush=True)


if __name__=="__main__":
    phase,w,d=sys.argv[1:]
    work,out=Path(w),Path(d)
    out.mkdir(exist_ok=True)
    for g in range(2):
        if phase=="fit": fit(work,g)
        elif phase=="seal": seal(work,out,g)
        else: raise ValueError(phase)
