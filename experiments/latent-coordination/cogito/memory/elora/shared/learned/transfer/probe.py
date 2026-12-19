"""Exploratory controls on new seeds. Calibrate constant policies on earlier planning frequency."""
import gzip
import json
from pathlib import Path
import sys

from score import NAMES,delta

POLICIES=("foreign30","constant_foreign","shared40","constant_shared","own10","constant_own","always")


def run(work,out):
    base=json.loads((out/"results.json").read_text())
    banks=json.loads((out/"banks.json").read_text())["banks"]
    for d,n in enumerate(NAMES[:2]):
        rows=[]
        for policy,key in zip(POLICIES[::2],(n+"_foreign","shared",n)):
            rows.extend([banks[key]["probabilities"], [base[n]["games"][policy]["planning_pct"]/100]*9])
        rows.append([1.0]*9)
        (work/f"probe_policy{d}").write_text("".join(" ".join(map(str,row))+"\n" for row in rows))


def summarize(work,out):
    results={}
    for d,name in enumerate(NAMES[:2]):
        path=work/f"probe{d}"
        lines=path.read_text().splitlines()
        assert len(lines)==5000
        scores={k:[] for k in POLICIES}
        calls={k:[0,0] for k in POLICIES}
        for i,line in enumerate(lines):
            seed,*values=map(int,line.split())
            assert seed==1510000+1000000*d+i and len(values)==70
            for j,k in enumerate(POLICIES):
                pair=0
                for h in (0,5):
                    y,ply,cap,choices,plan=values[10*j+h:10*j+h+5]
                    assert y in (-1,0,1) and 0<=plan<=choices<=ply and not (cap and y)
                    pair+=(y+1)/4
                    calls[k][0]+=plan
                    calls[k][1]+=choices
                scores[k].append(pair)
        assert calls["always"][0]==calls["always"][1]
        row={k:dict(score_pct=100*sum(v)/len(v),planning_pct=100*calls[k][0]/calls[k][1]) for k,v in scores.items()}
        for a,b in zip(POLICIES[::2],POLICIES[1::2]):
            row[a]["minus_constant"]=delta(scores[a],scores[b])
        results[name]=row
        (out/(path.name+".txt.gz")).write_bytes(gzip.compress(path.read_bytes(),mtime=0))
        print(name,{k:round(r["score_pct"],3) for k,r in row.items()})
    (out/"probe.json").write_text(json.dumps(results,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    (run if sys.argv[1]=="prepare" else summarize)(Path(sys.argv[2]),Path(sys.argv[3]))
