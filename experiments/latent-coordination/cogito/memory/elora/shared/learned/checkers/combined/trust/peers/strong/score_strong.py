"""Score the fallback sensitivity comparison from peers/strong."""
import json
from pathlib import Path
from statistics import mean
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from score import base, interval, SEEDS, contrast

if not __debug__:
    raise RuntimeError("Assertions must be enabled")
rows=json.loads(Path("results/batches.json").read_bytes())
lookup={(row["Arm"],row["Seed"]):row for row in rows}
assert len(lookup)==len(rows)==40
out={}
both=[]
for name in ("A","B"):
    groups=[]
    for arm in (name,name+"_taught"):
        batches=[lookup[(arm,seed)] for seed in SEEDS]
        games=[v for row in batches for v in base.inspect(row)]
        assert len(games)==10000
        groups.append(games)
        out[arm]=base.summary(batches,games)
    before,after=groups
    diff=[int(a[0]==1)-int(b[0]==1) for a,b in zip(after,before,strict=True)]
    both.append(diff)
    out[name+"_taught"]["vs_strong_before"]=dict(base.paired(after,before),**contrast(diff))
    print(name,out[name]["win_pct"],out[name+"_taught"]["win_pct"],interval(diff))
out["teaching"]=contrast([(a+b)/2 for a,b in zip(*both,strict=True)])
print("Mean effect",out["teaching"]["win_delta_pp"],out["teaching"]["paired_95_pp"])
Path("results/scores.json").write_text(json.dumps(out,sort_keys=True,indent=2)+"\n")
