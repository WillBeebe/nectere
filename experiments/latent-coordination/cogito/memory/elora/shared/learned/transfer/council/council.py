"""Turn peer predictions into a frozen decision table and score it on later games."""
from collections import Counter
import gzip
import json
import math
from pathlib import Path
from statistics import mean, stdev
import sys

NAMES=("solo10","equal","trust","adjusted","rotated","solo40","vote","always")
OUT=Path("council")


def prob(gap):
    return 1/(1+math.exp(-gap/.05))


def align(row,base,frequency):
    # Adjust one intercept, preserving the order of preferences over situations.
    target=sum(p*n for p,n in zip(base,frequency))
    lo,hi=-32.,32.
    for _ in range(70):
        b=(lo+hi)/2
        shifted=[1/(1+math.exp(-b)*(1-p)/p) for p in row]
        if sum(p*n for p,n in zip(shifted,frequency))<target:
            lo=b
        else:
            hi=b
    assert abs(sum(p*n for p,n in zip(shifted,frequency))-target)<1e-6
    return shifted


def trust(response,target,owner):
    # Binomial variance bound for the difference of two mean scores.
    # Temper noisy evidence and weight agreement with separate calibration games.
    weights=[]
    for j,r in enumerate(response):
        if j==owner:
            weights.append(0.)
            continue
        n=min(r["counts"])
        variance=.0001+sum(.25/(x+3) for x in target["counts"]+r["counts"])
        distortion=(r["advantage"]-target["advantage"])**2/(2*variance)
        weights.append(n/(n+100)*math.exp(-min(60,distortion)))
    s=sum(weights)
    weights=[.5 if j==owner else .5*v/s for j,v in enumerate(weights)]
    return dict(weights=weights,choice=sum(x*prob(r["advantage"]) for x,r in zip(weights,response)))


def prepare(work):
    mail=json.loads((work/"advice.json").read_text())
    solo=json.loads(Path("evidence/banks.json").read_text())["banks"]
    for i,name in enumerate(mail["names"][:2]):
        rows=mail["replies"]
        own=solo[name]["probabilities"]
        assert all(abs(prob(r["advice"][i]["advantage"])-own[k])<1e-12 for k,r in enumerate(rows))
        frequency=[sum(r["calibration"][i]["counts"]) for r in rows]
        avg=[mean(prob(r["advantage"]) for r in c["advice"]) for c in rows]
        votes=[sum(r["vote"] for r in c["advice"]) for c in rows]
        majority=[1 if v>0 else 0 if v<0 else own[k] for k,v in enumerate(votes)]
        advice=[]; placebo=[]
        for k,req in enumerate(rows):
            advice.append(trust(req["advice"],req["calibration"][i],i))
            rotated=rows[(k+4)%9]["advice"].copy()
            rotated[i]=req["advice"][i]
            placebo.append(trust(rotated,req["calibration"][i],i))
        weighted=[r["choice"] for r in advice]
        fixed=align(weighted,own,frequency)
        fake=align([r["choice"] for r in placebo],own,frequency)
        table=[own,avg,weighted,fixed,fake,solo[name+"_more"]["probabilities"],majority,[1]*9]
        (work/f"policy{i}").write_text("".join(" ".join(map(str,row))+"\n" for row in table))
        mail[name]=dict(trust=advice,placebo=placebo,policies=dict(zip(NAMES,table)),vote_margin=votes)
    (work/"messages.json").write_text(json.dumps(mail,indent=2,sort_keys=True)+"\n")


def diff(a,b):
    v=[x-y for x,y in zip(a,b,strict=True)]
    m,h=100*mean(v),252*stdev(v)/math.sqrt(len(v))
    return dict(pp=m,interval_pp=[m-h,m+h])


def score(work):
    report={}
    for d,name in enumerate(("chess","checkers")):
        f=work/f"eval{d}"
        lines=f.read_text().splitlines()
        assert len(lines)==5000
        scores={n:[] for n in NAMES}
        counts={n:Counter() for n in NAMES}
        for i,line in enumerate(lines):
            seed,*data=map(int,line.split())
            assert seed==1520000+d*1000000+i and len(data)==80
            for j,k in enumerate(NAMES):
                pair=0
                for seat in (0,5):
                    pos=j*10+seat
                    y,ply,cap,choices,planned=data[pos:pos+5]
                    assert 0<=planned<=choices<=ply and y in (-1,0,1) and not (cap and y)
                    pair+=(y+1)/4
                    counts[k]["cap" if cap else ["loss","draw","win"][y+1]]+=1
                    counts[k].update(choices=choices,planned=planned)
                scores[k].append(pair)
        for k in NAMES:
            counts[k].update(score_pct=100*mean(scores[k]),planning_pct=100*counts[k]["planned"]/counts[k]["choices"])
        effects={a+"_minus_"+b:diff(scores[a],scores[b]) for a,b in [
            ("trust","solo40"),("adjusted","rotated"),("trust","solo10"),
            ("adjusted","solo10"),("equal","solo10"),("vote","always")]}
        report[name]=dict(players=counts,comparisons=effects)
        print(name,{k:round(100*mean(v),3) for k,v in scores.items()})
        print({k:[round(v["pp"],3),*[round(x,3) for x in v["interval_pp"]]] for k,v in effects.items()})
        (work/f"{name}.txt.gz").write_bytes(gzip.compress(f.read_bytes(),mtime=0))
    (work/"results.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    (prepare if sys.argv[1]=="prepare" else score)(Path(sys.argv[2]))
