"""Local consistency check for the five panels, context sweep and two readout controls."""
import json
from pathlib import Path
import subprocess

from memory import GAPS, TRIALS, world
from summarize import load, run

def verify():
    subprocess.run(["bash", "provenance/verify.sh"], check=True)
    run()
    peer=load("results/peer.json")
    assert [r["gap"] for r in peer["gaps"]]==GAPS+[2048]
    assert all(r["correct"]==r["n"]==TRIALS and len(r["exchange_us"])==TRIALS for r in peer["gaps"])
    assert peer["overflow"]==[117] and peer["slot_reused"] and peer["forgotten"][0]==104
    for r in load("evidence.json"):
        assert r["gaps"]==GAPS
        for gap in r["gaps"]:
            events,q,truth=world(r["seed"],gap)
            current={a:b for _,a,b in events}
            assert q[1]==r["query"]
            assert all(current[a]==b for a,b in r["edges"])
            assert r["edges"]==[truth[1:3],truth[2:4]]
    for size in ("8B","14B"):
        folder=Path("results")/size
        meta=load(folder/"trained.json")
        per_token=2*2*meta["layers"]*meta["kv_heads"]*meta["head_dim"]
        for row in meta["profile"]:
            assert row["kv_bytes"]==row["tokens"]*per_token
            assert row["prefix_bytes"]==(row["tokens"]-16)*per_token
        recall=load(folder/"recall.json")["rows"]
        assert len(recall)==2*len(GAPS)
        for row in recall:
            assert sorted(v["seed"] for v in row["trials"])==list(range(TRIALS))
            assert row["correct"]==sum(v["predicted"]==v["expected"] for v in row["trials"])
            assert all(v["expected"]==world(v["seed"],row["gap"])[2][-1]-300 for v in row["trials"])
        projected=load(folder/"projection.json")
        for key,offset in [("correct",0),("shifted",1)]:
            assert len(projected[key])==TRIALS
            assert all(v["expected"]==world(v["seed"],0)[2][-1]-300
                       and v["predicted"]==(v["expected"]+offset)%4 for v in projected[key])
        print(size,"KV, recall, projection and shifted evidence verified")
    for f in Path(".").rglob("*.json"):
        json.loads(f.read_bytes())


if __name__=="__main__":
    verify()
