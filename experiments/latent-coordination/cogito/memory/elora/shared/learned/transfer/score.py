"""Check observations against the frozen banks and compare held-out outcomes by seed."""
from collections import Counter
from hashlib import sha256
import gzip
import json
import math
from pathlib import Path
from statistics import mean, stdev
import sys

NAMES = ["chess", "checkers", "fleet", "four"]
PLAYERS = ["empty","own10","foreign30","shared40","own40"]


def verify(work, book):
    totals = {}
    for d,name in enumerate(NAMES):
        lines=(work/f"train{d}").read_text().splitlines()
        assert len(lines)==(40000 if d<2 else 10000)
        for j in range(1+(d<2)):
            src=name+("_extra" if j else "")
            rows=lines[10000:] if j else lines[:10000]
            cells=[[],[]]
            for i,line in enumerate(rows,10000*j):
                seed,value,plies,cap,acts=line.split()
                assert int(seed)==(1+d)*1000000+i and len(acts)==18
                for n,char in enumerate(acts):
                    if char!="0":
                        cells[int(char)-1].append((n%9)*3+1+(1 if n<9 else -1)*int(value))
            assert [len(c) for c in cells]==book["sources"][src]["observations"]
            totals[src]=[Counter(c[:len(c)//12*12]) for c in cells]
    for bank in book["banks"].values():
        for action,room in enumerate(bank["actions"]):
            snapshot=(work/"rooms"/room["room"]/(room["version"]+".json")).read_bytes()
            assert sha256(snapshot).hexdigest()==room["version"]
            counts=[sum(totals[k][action][i] for k in bank["ids"]) for i in range(27)]
            assert counts==json.loads(snapshot)["counts"]==room["counts"]
            for ctx in range(9):
                l,d,w=counts[ctx*3:ctx*3+3]
                assert abs((w+1+(d+1)/2)/(l+d+w+3)-room["expected"][ctx])<1e-12
        for i,p in enumerate(bank["probabilities"]):
            act=bank["actions"]
            assert abs(1/(1+math.exp((act[0]["expected"][i]-act[1]["expected"][i])/.05))-p)<1e-12


def delta(a,b):
    diffs=[x-y for x,y in zip(a,b,strict=True)]
    m=100*mean(diffs)
    half=252*stdev(diffs)/math.sqrt(len(diffs))
    return dict(pp=m,interval_pp=[m-half,m+half],better=sum(v>0 for v in diffs),
                worse=sum(v<0 for v in diffs),tied=diffs.count(0))


def score(work,d):
    pairs={k:[] for k in PLAYERS}
    games={k:Counter() for k in PLAYERS}
    rows=(work/f"eval{d}").read_text().splitlines()
    assert len(rows)==5000
    for i,line in enumerate(rows):
        seed,*xs=map(int,line.split())
        assert seed==1500000+d*1000000+i and len(xs)==50
        assert xs[0]==-xs[5] and xs[1:3]==xs[6:8]
        for j,player in enumerate(PLAYERS):
            total=0
            for side in range(2):
                k=10*j+5*side
                y,n,cap,choices,plan=xs[k:k+5]
                assert y in (-1,0,1) and n>0 and 0<=plan<=choices<=n and not (cap and y)
                counts=games[player]
                counts["cap" if cap else ["loss","draw","win"][y+1]]+=1
                counts.update(plies=n,planned=plan,choices=choices)
                total+=(y+1)/2
            pairs[player].append(total/2)
    for k in PLAYERS:
        games[k]["score_pct"]=mean(pairs[k])*100
        games[k]["planning_pct"]=100*games[k]["planned"]/games[k]["choices"]
    effects={a+"_minus_"+b:delta(pairs[a],pairs[b]) for a,b in [
        ("shared40","own10"),("shared40","own40"),("foreign30","empty"),
        ("own10","empty"),("shared40","empty"),("own40","own10")]}
    return dict(games=games,effects=effects,
                positive_transfer=all(effects["shared40_minus_"+k]["interval_pp"][0]>0 for k in ("own10","own40")))


def main(work,out):
    book=json.loads((work/"banks.json").read_text())
    verify(work,book)
    report={NAMES[d]:score(work,d) for d in range(2)}
    out.mkdir(exist_ok=True)
    for f in ("banks.json","policies0","policies1"):
        (out/f).write_bytes((work/f).read_bytes())
    for n in ("shared_now","shared_plan"):
        a=book["banks"]["shared"]["actions"][int(n=="shared_plan")]
        p=Path(n)/(a["version"]+".json")
        (out/"snapshots"/n).mkdir(parents=True,exist_ok=True)
        (out/"snapshots"/p).write_bytes((work/"rooms"/p).read_bytes())
    for stem in ("train0","train1","train2","train3","eval0","eval1"):
        (out/(stem+".txt.gz")).write_bytes(gzip.compress((work/stem).read_bytes(),mtime=0))
    (out/"results.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    for name,res in report.items():
        print(name,{k:round(c["score_pct"],3) for k,c in res["games"].items()})
        for k,v in res["effects"].items():
            print(k,round(v["pp"],3),[round(u,3) for u in v["interval_pp"]])


if __name__=="__main__":
    main(Path(sys.argv[1]),Path(sys.argv[2]))
