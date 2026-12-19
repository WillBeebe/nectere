"""Post-hoc rule and policy selector on identical saved traces. No timing claims."""
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from audit import PHASES, SEEDS, load, sha


def pattern(past):
    # If one of the last eight profiles matches the latest one in at
    # least four items, try what came next. Otherwise repeat the last.
    if not past:
        return set()
    for lag in range(2,min(len(past),9)+1):
        if len(past[-1]&past[-lag])>=4:
            return past[1-lag]
    return past[-1]


def main():
    trace=gzip.decompress(Path("decisions.bin.gz").read_bytes())
    assert sha(trace)==load("policies")["trace"]
    offset=0
    history=defaultdict(list)
    cache=defaultdict(dict)
    scores=defaultdict(lambda:dict(decay=0.,learned=0.,pattern=0.,keep=0.))
    reports=defaultdict(lambda:defaultdict(Counter))
    selections=defaultdict(Counter)
    for t in range(100):
        for seed in SEEDS:
            for a in range(100):
                k=seed,a
                state=cache[k]
                payoff=scores[k]
                # Candidate key sets are cheap metadata. Only the winner
                # retains actual paths. All are scored after seeing requests.
                slots=trace[offset:offset+40]
                suggestions={"decay":set(slots[16:24])-{255},
                             "learned":set(slots[32:40])-{255},
                             "pattern":pattern(history[k]),
                             "keep":state.get("selector",set())}
                use=max(payoff,key=payoff.get)
                suggestions["selector"]=suggestions[use]
                selections[PHASES[t//25]][use]+=1
                counts=Counter(trace[offset+40:offset+140])
                offset+=140
                for method,cur in suggestions.items():
                    old=state.get("selector" if method=="keep" else method,set())
                    rebuilt={j for j in cur&old if j!=0 and (17*j+3*a+t)%19==0}
                    added=cur-old
                    n=sum(counts[j] for j in cur)
                    cost=len(added)+len(rebuilt)
                    if method!="selector":
                        payoff[method]=.65*payoff[method]+n-cost
                    if method!="keep":
                        state[method]=cur
                        for phase in (PHASES[t//25],"all"):
                            reports[phase][method].update(hits=n,builds=cost,pruned=len(old-cur),
                                refreshed=len(rebuilt),queries=100)
                history[k].append({x for x,n in counts.most_common(8)})
                history[k]=history[k][-9:]
    assert offset==len(trace)
    primary=load("summary")["all"]
    for method in ("decay","learned"):
        for metric in ("hits","builds"):
            assert reports["all"][method][metric]==primary[method][metric]
    for phase,panel in reports.items():
        for method,row in panel.items():
            row["net_pct"]=100*(row["hits"]-row["builds"])/row["queries"]
        print(phase,{m:round(v["net_pct"],3) for m,v in panel.items()})
    Path("replay.json").write_text(json.dumps(dict(results=reports,selections=selections),indent=2)+"\n")


if __name__=="__main__":
    main()
