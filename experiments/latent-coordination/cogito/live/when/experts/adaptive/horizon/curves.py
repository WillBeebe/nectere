"""Paired caps on a single recorded generation, with all denominators visible."""
import statistics
from horizon_data import LIMITS, MODES, ROOT, save, cases, at, answer, validate


def curve(rows,key):
    n=len(rows)
    out=[]
    last=0
    before=None
    for cap in LIMITS:
        right=[int(answer(at(r[key],cap))==r["target"]) for r in rows]
        active=[i for i,r in enumerate(rows) if r[key]["n"]>=last]
        work=[min(cap,r[key]["n"]) for r in rows]
        current=[r for r in rows if r[key]["n"]>=cap]
        repeating=sum(r[key]["rep"][LIMITS.index(cap)]>=.5 for r in current)
        line=dict(cap=cap,n=n,correct=sum(right),active_at_cap=len(current),
                  tokens=sum(work),median_tokens=statistics.median(work),
                  high_repeat_at_cap=repeating)
        if before is not None:
            assert all(right[i]==before[i] for i,r in enumerate(rows) if r[key]["n"]<last)
            line.update(active_at_previous=len(active),
                right_before=sum(before[i] for i in active),
                right_after=sum(right[i] for i in active),
                fixed=sum(now>old for now,old in zip(right,before)),
                spoiled=sum(now<old for now,old in zip(right,before)),
                extra_tokens=sum(work)-out[-1]["tokens"])
        out.append(line)
        before=right
        last=cap
    return out


def families(rows):
    return {label:[r for r in rows if f(r)] for label,f in {
        "all":lambda r:True,
        "ordinary":lambda r:r["mode"]=="ordinary",
        "prior480":lambda r:r["mode"]=="ordinary" and r["i"]<480,
        "fresh160":lambda r:r["mode"]=="ordinary" and r["i"]>=480,
        "matched80":lambda r:r["mode"]=="ordinary" and 480<=r["i"]<560,
        "paired":lambda r:r["mode"]=="paired",
        "challenge":lambda r:r["mode"]=="challenge",
        "arithmetic":lambda r:r["kind"]==10,
        "reorder":lambda r:r["kind"]==11,
        "fresh_all":lambda r:r["mode"]!="ordinary" or r["i"]>=480,
    }.items()}


def curves(rows):
    groups=families(rows)
    assert [r["q"] for r in groups["matched80"]]==[r["q"] for r in groups["paired"]]
    return {name:{key:curve(group,key) for key in ("x","y")} for name,group in groups.items()}


def show(table):
    for name,line in table.items():
        for key,seq in line.items():
            print(name,key,seq[0]["n"],"correct",[r["correct"] for r in seq],
                  "still active",[r["active_at_cap"] for r in seq],
                  "high repeat",[r["high_repeat_at_cap"] for r in seq])


if __name__=="__main__":
    for key in ("b8","b14"):validate(key)
    data=curves(cases("b"))
    save("curves.json",data)
    show(data)
