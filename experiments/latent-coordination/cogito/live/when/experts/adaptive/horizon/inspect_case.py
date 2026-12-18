"""Inspect a held-out routing decision. Only tentative choices are recorded."""
import argparse
import json
from gate import choose, predict
from horizon_data import LIMITS, ACTIONS, TYPES, at, answer, cases
from evaluate import load_model


def inspect(mode,i):
    row=cases('b',mode)[i]
    models=load_model()
    table=[]
    for cap in LIMITS:
        step={"allowance":cap}
        for k,name in (("x","8B"),("y","14B")):
            draft=row[k]
            letter=answer(at(draft,cap))
            step[name]=dict(tokens=min(cap,draft["n"]),choice="ABCD"[letter],
                            ended=draft["n"]<cap,correct=letter==row["target"])
        table.append(step)
    decisions={}
    for name,model in models.items():
        out=predict(row["obs"],model)
        act=choose(out,model)
        decisions[name]=dict(projected={t:round(p,4) for t,p in zip(TYPES,out["classes"])},
            path=ACTIONS[act],answer="ABCD"[row["pred"][act]],correct=bool(row["hits"][act]))
    return dict(prompt=row["q"],key="ABCD"[row["target"]],mode=mode,observed=row["truth"],
                decisions=decisions,checks=table)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=("ordinary","paired","challenge"))
    p.add_argument("index",type=int)
    args=p.parse_args()
    if not 0<=args.index<(640 if args.mode=="ordinary" else 80):
        p.error("Expected a zero-based index for this panel")
    print(json.dumps(inspect(args.mode,args.index),indent=2))
