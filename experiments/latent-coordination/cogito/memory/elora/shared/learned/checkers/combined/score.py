"""Reconstruct 8B requests and paired comparisons from the saved game records."""
from collections import Counter
import gzip
from hashlib import sha256
import json
import math
from pathlib import Path
import statistics

from audit import pair, read_games
from run import prompt


def read(path):
    return json.loads(Path(path).read_bytes())


def compare(a, b):
    delta = [int(i)-int(j) for i,j in zip(a,b,strict=True)]
    mean = 100 * statistics.mean(delta)
    radius = 196 * statistics.stdev(delta) / math.sqrt(len(delta))
    return dict(plus=delta.count(1), minus=delta.count(-1), pp=round(mean,2),
                approx95pp=[round(mean-radius,2), round(mean+radius,2)])


def inference(folder, data, template):
    cases = data["Cases"]
    arm = data["Arm"]
    raw = read(folder/(arm+"_inference.json"))
    req, res = raw["request"],raw["result"]
    assert req["fp"] == data["Precision"] and req["arm"] == arm and req["seed"] == data["Seed"]
    assert len(req["items"]) == data["Questions"] == res["resident"] == len(res["rows"])
    used = {}
    for q,r,text,k in zip(req["items"],res["rows"],raw["prompts"],raw["picks"],strict=True):
        c=cases[q["Game"]]
        assert c["Ready"] and not c["Hit"]
        assert all(math.isfinite(x) for x in r["logits"]) and 0 < r["used"] < 64
        assert q["Keys"] == list(pair(c)) and q["Rates"] == (
            [0,0] if arm=="blind" else [o["Rate"] for o in c["Options"]])
        assert prompt(q,arm=="blind",template) == text
        assert k == c["Pick"] == int(r["logits"][1] > r["logits"][0])
        key = pair(c) if arm=="hybrid" else q["Game"]
        assert key not in used
        used[key]=k
    for c in cases:
        if c["Ready"] and not c["Hit"]:
            assert used[pair(c) if arm=="hybrid" else c["Game"]] == c["Pick"]
    return dict(gpu=raw["gpu"], model_ms=res["us"]/1000,
                max_input=max(x["used"] for x in res["rows"]), n=len(used))


def panel(name,template):
    folder=Path(name)
    records = {}
    scores = {}
    picks = {}
    for path in sorted(folder.glob("*.json.gz")):
        arm=path.name.split(".")[0]
        data=read(folder/(arm+".json"))
        cases=data["Cases"]
        assert data["Arm"]==arm and all(c["Ready"] for c in cases)
        games=read_games(path)
        assert len(games)==len(cases) and sum(len(g["Moves"]) for g in games)==data["Plies"]
        wins,losses=[],[]
        for g,c in zip(games,cases,strict=True):
            won = "first_wins" if c["Side"]==1 else "second_wins"
            wins.append(g["Outcome"]==won)
            losses.append(g["Outcome"]!=won and g["Outcome"].endswith("_wins"))
        unsafe=[c["Options"][c["Pick"]]["Unsafe"] for c in cases]
        picks[arm]=[c["Pick"] for c in cases]
        records[arm]=(wins,unsafe,games)
        nonties=[c for c in cases if c["Options"][0]["Rate"]!=c["Options"][1]["Rate"]]
        scores[arm]=dict(
            wins=sum(wins), losses=sum(losses), stops=len(cases)-sum(wins)-sum(losses),
            endings=Counter(g["Outcome"] for g in games),
            unsafe=sum(unsafe), interventions=sum(c["Pick"]!=c["Base"] for c in cases),
            choices=len(cases), first_choice=picks[arm].count(0),
            lower_risk=sum(c["Options"][c["Pick"]]["Rate"] < c["Options"][1-c["Pick"]]["Rate"]
                           for c in nonties), unequal_rates=len(nonties),
            distinct_pairs=len(set(map(pair,cases))), plies=data["Plies"], hits=data["Hits"],
            ms=data["WallMS"], consult_ms=data["ConsultMS"], kernel_ms=data["KernelMS"])
        if data["Questions"]:
            scores[arm]["inference"]=inference(folder,data,template)
    for arm,(wins,unsafe,games) in records.items():
        scores[arm]["paired"]={}
        for ref in ("baseline","full","blind","rule"):
            if ref not in records or ref == arm:
                continue
            w,u,g=records[ref]
            scores[arm]["paired"][ref]=dict(
                wins=compare(wins,w), unsafe=compare(unsafe,u),
                same_pick=sum(a==b for a,b in zip(picks[arm],picks[ref],strict=True)),
                same_game=sum(a==b for a,b in zip(games,g,strict=True)))
        print(name, arm, "unsafe",sum(unsafe), "won",sum(wins),"ms",round(scores[arm]["ms"],2))
    return scores


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    meta=read("model.json")
    for path in ("weights.f32","games32.json.gz"):
        assert sha256((Path("..")/path).read_bytes()).hexdigest()==meta["sha256"][path]
    assert sha256(Path("run.py").read_bytes()).hexdigest()==meta["sha256"]["run.py"]
    assert meta["calibration"][-1]["correct"]>=15
    with gzip.open("pilot/pilot.json.gz","rt") as f:
        pilot=json.load(f)
    assert all(r["logits"][0]>=r["logits"][1] for r in pilot["first_panel"]["result"]["rows"])
    out={name:panel(name,meta["template"]) for name in ("trial16","fresh16","trial32")}
    Path("scores.json").write_text(json.dumps(out,indent=2,sort_keys=True)+"\n")
