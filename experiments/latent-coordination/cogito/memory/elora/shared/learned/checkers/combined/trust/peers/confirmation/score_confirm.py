"""Score only the locked 50k confirmation (run inside confirmation/)."""
import sys
import json
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
import score

if not __debug__:
    raise RuntimeError("Enable assertions")
score.SEEDS=range(250001,250051)
base=score.base
arms=("prior","A_taught","B_taught")
folder=Path("results")
assert (folder/"inputs.json").read_bytes()==Path("../results/inputs.json").read_bytes()
rows=json.loads((folder/"batches.json").read_bytes())
by={(r["Seed"],r["Arm"]):r for r in rows}
assert len(rows)==len(by)==150
result={}
records={}
for a in arms:
    batches=[by[s,a] for s in score.SEEDS]
    games=[g for r in batches for g in base.inspect(r)]
    result[a]=base.summary(batches,games)
    records[a]=games
    print(a,result[a]["win_pct"],result[a]["win_95_pct"])
diff=[]
for a in arms[1:]:
    x=[int(r[0]==1)-int(b[0]==1) for r,b in zip(records[a],records["prior"],strict=True)]
    diff.append(x)
    result[a]["vs_prior"]=dict(base.paired(records[a],records["prior"]),**score.contrast(x))
    print(a,result[a]["vs_prior"]["win_delta_pp"],result[a]["vs_prior"]["paired_95_pp"])
result["mean_vs_prior"]=score.contrast([(a+b)/2 for a,b in zip(*diff,strict=True)])
print("Mean",result["mean_vs_prior"]["win_delta_pp"],result["mean_vs_prior"]["paired_95_pp"],result["mean_vs_prior"]["seed_95_pp"])
(folder/"scores.json").write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")
