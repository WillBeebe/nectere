"""Score paired openings, verify the original control and pack deterministic game logs."""
import gzip
import json
from pathlib import Path
from statistics import mean, median, stdev
import math
import sys

from fit import ARMS,GAMES


def delta(rows,other):
    d=[x-y for x,y in zip(rows,other,strict=True)]
    avg=100*mean(d)
    h=280*stdev(d)/math.sqrt(len(d))
    return dict(pp=avg,interval_pp=[avg-h,avg+h],better=sum(v>0 for v in d),worse=sum(v<0 for v in d))


def panel(path,opponent,arms,start,n):
    rows={k:[] for k in arms}
    for line in path.read_text().splitlines():
        seed,w,o,a,*fields=line.split()
        ix=len(rows[a])
        assert int(seed)==start+ix//2 and int(w)==ix%2 and int(o)==opponent
        z,ply,stop,nodes,turns,options,asks,plan,d,q=map(int,fields)
        assert z in (-1,0,1) and 4<=ply<=500 and stop in (0,1) and not (stop and z)
        assert 0<=asks<=options<=turns<=ply and 0<=plan<=options and 0<=d+q<=turns
        assert not asks or a in ("ask","coin","trust")
        assert a!="trust" or asks==options
        assert not d+q or a in ("adapt","lottery")
        rows[a].append((z,ply,stop,nodes,turns,options,asks,plan,d,q))
    table={}
    paired={}
    for a,games in rows.items():
        assert len(games)==2*n
        z,ply,stop,nodes,turns,options,asks,plan,d,q=zip(*games,strict=True)
        paired[a]=[(2+x+y)/4 for x,y in zip(z[::2],z[1::2],strict=True)]
        table[a]=dict(wins=z.count(1),losses=z.count(-1),draws=z.count(0)-sum(stop),stops=sum(stop),
                      points=sum(paired[a])*2,score_pct=100*mean(paired[a]),
                      mean_visits=mean(nodes),sum_visits=sum(nodes),mean_plies=mean(ply),
                      calls=sum(asks),disagreements=sum(options),turns_logged=sum(turns),
                      three=sum(d),forcing=sum(q),planning=sum(plan),
                      called_pct=100*sum(asks)/sum(options) if sum(options) else None,
                      extended_pct=100*sum(d+q)/sum(turns) if sum(turns) else None)
        if a in ("fast","order"):
            assert all(x[:3]==y[:3] for x,y in zip(games,rows["plan"],strict=True))
        if a=="plan" and opponent==1:
            assert all(x[0]==-y[0] and x[1:3]==y[1:3] for x,y in zip(games[::2],games[1::2]))
    if opponent>1:
        pairs=[(a,None) for a in arms]
    else:
        pairs=[("ask","trust"),("ask","home"),("ask","more"),("ask","coin"),
               ("adapt","plan"),("adapt","lottery"),("three","plan"),("force","plan")]
    effects={a+"_vs_"+(b or "even"):delta(paired[a],paired[b] if b else [.5]*n) for a,b in pairs}
    return dict(seeds=n,arms=table,effects=effects)


def main(work,out):
    study={}
    files=[]
    for game,name in enumerate(GAMES):
        cfg=json.loads((out/f"{name}.json").read_text())
        assert all(0<=r<=1 for r in cfg["rates"])
        g={}
        for opp in (0,1):
            f=work/f"eval{game}{opp}"
            arms=ARMS[:11 if game else 12]
            g[("mixed","planner")[opp]]=panel(f,opp,arms,1650000+game*1000000,5000)
            files.append(f)
        for o,arms in [(3,["force","combo","four"]),(2,["combo","four"]),(4,["four"])]:
            f=work/f"strong{game}{o}"
            g[{3:"vs_three",2:"vs_force",4:"vs_combo"}[o]]=panel(f,o,arms,1700000+game*1000000,1000)
            files.append(f)
        files.extend([work/f"train{game}",work/f"rates{game}"])
        study[name]=g
    for f in files:
        (out/(f.name+".txt.gz")).write_bytes(gzip.compress(f.read_bytes(),mtime=0))
    (out/"results.json").write_text(json.dumps(study,indent=2,sort_keys=True)+"\n")
    timing={k:{} for k in GAMES}
    for line in (work/"clock.txt").read_text().splitlines():
        game,rep,arm,ms,visits,score=line.split()
        timing[GAMES[int(game)]].setdefault(arm,[]).append(float(ms))
    for g in timing.values():
        assert len(g)>=7
        for k,v in g.items():
            assert len(v)==5
            g[k]=dict(samples_ms=v,median_ms=median(v))
    (out/"timing.json").write_text(json.dumps(timing,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    main(Path(sys.argv[1]),Path(sys.argv[2]))
