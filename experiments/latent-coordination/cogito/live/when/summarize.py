"""Verify the saved results and calculate matched, class-aware scores."""
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path

from policy import LABELS, normalized, training, validate, timer

PANELS = ["pause", "clarify", "repair", "yielding", "transfer"]


def load(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run():
    examples=[]
    predictions=defaultdict(list)
    train=set(map(normalized, training()))
    tiny=load("results/tiny-mac.json")
    receipts=[]
    for name in PANELS:
        packet=load(f"inbox/{name}.json")
        assert packet["status"]=="accepted"
        assert packet["sha256"]==sha(f"panels/{name}.json")
        rows=packet["rows"]
        assert rows==load(f"panels/{name}.json") and len(rows)==16
        validate(rows)
        assert not any(normalized(r) in train for r in rows)
        receipts.append({k:v for k,v in packet.items() if k!="rows"})
        examples.extend(rows)
        predictions["timer"].extend(map(timer,rows))
        assert tiny[name]==load("results/tiny-scores.json")[name]
        predictions["tiny"].extend(tiny[name]["predicted"])
        for size in ("8B","14B"):
            record=load(f"results/{size}/{name}.json")
            assert record["sha256"]==packet["sha256"] and not record["overlap"]
            for key,entries in record["predictions"].items():
                assert len(entries)==16
                pred=[v["action"] for v in entries]
                for r,v in zip(rows,entries):
                    assert v["action"] in (LABELS[3:] if r["playing"] else LABELS[:3])
                    assert abs(sum(v["p"])-1)<1e-4
                assert sum(a==r["label"] for a,r in zip(pred,rows))==record["counts"][key]
                predictions[size+"_"+key].extend(pred)
                if key in ("trained","base"):
                    predictions[size+"_"+key+"_raw"].extend(v["raw"] for v in entries)
    validate(examples)
    actual=[r["label"] for r in examples]
    results={}
    for key,guess in predictions.items():
        assert len(guess)==len(actual)==80
        ok=[int(a==b) for a,b in zip(guess,actual)]
        by_task={p:sum(ok[i*16:i*16+16]) for i,p in enumerate(PANELS)}
        confusion={k:dict(Counter(b for a,b in zip(actual,guess) if a==k)) for k in LABELS}
        results[key]=dict(total=sum(ok),by_task=by_task,by_truth=confusion)
        print(key,sum(ok),list(by_task.values()),"early",sum(a=="WAIT" and b!="WAIT" for a,b in zip(actual,guess)))
    for size in ["8B","14B"]:
        d=Path("results")/size
        assert sha(d/"adapter/adapter_model.safetensors")==load(d/"trained.json")["adapter_sha256"]
        assert sha("policy.py")==load(d/"trained.json")["source"]["policy.py"]
        a=predictions[size+"_trained"]
        results[size+"_trained"]["changes_when_fixing_gap"]=sum(x!=y for x,y in zip(a,predictions[size+"_fixed_gap"]))
    summary=dict(n=len(actual),class_counts=dict(Counter(actual)),results=results,panels=receipts)
    Path("results/summary.json").write_text(json.dumps(summary,indent=2)+"\n")
    print(summary["class_counts"])
    for x in ("tiny","8B_trained","14B_trained"):
        print(x,results[x]["by_truth"],results[x].get("changes_when_fixing_gap"))


if __name__=="__main__":run()
