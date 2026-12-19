"""Compare both players' visits within each long game and validate earlier results."""
import gzip
import json
import math
from pathlib import Path
from statistics import mean,stdev
import sys


def compare(work,out):
    report={}
    for d,name in enumerate(("chess","checkers")):
        old=(work/f"strong{d}4").read_text().splitlines()
        path=work/f"long{d}"
        new=path.read_text().splitlines()
        assert len(new)==len(old)==2000
        scores=[]; four=[]; combo=[]
        stopping=wins=draws=losses=expanded=0
        for j,(oldrow,newrow) in enumerate(zip(old,new,strict=True)):
            seed,w,z,n,stop,own,rival=map(int,newrow.split())
            prev=oldrow.split()
            assert prev[:4]==[str(seed),str(w),"4","four"]
            assert seed==1700000+d*1000000+j//2 and w==j%2
            assert z in (-1,0,1) and stop in (0,1) and (not stop or z==0)
            if not int(prev[6]):
                assert [z,n,stop,own]==list(map(int,prev[4:8]))
            else:
                expanded+=1
                assert n>int(prev[5]) and own>=int(prev[7])
            assert n<=(500 if d else 512)
            # The logged player is the four-ply player. Report from its rival's side.
            scores.append((1-z)/2)
            wins+=z==-1
            losses+=z==1
            draws+=(not z and not stop)
            stopping+=stop
            four.append(own)
            combo.append(rival)
        pairs=[(a+b)/2 for a,b in zip(scores[::2],scores[1::2],strict=True)]
        pct=100*mean(pairs)
        half=280*stdev(pairs)/math.sqrt(len(pairs))
        report[name]=dict(extended=expanded,wins=wins,draws=draws,losses=losses,stops=stopping,
                          score_pct=pct,interval_pct=[pct-half,pct+half],
                          all_stops_lost_pct=pct-50*stopping/len(scores),
                          combo_visits_per_game=mean(combo),four_visits_per_game=mean(four),
                          visit_saving_pct=100*(1-sum(combo)/sum(four)))
        (out/(path.name+".txt.gz")).write_bytes(gzip.compress(path.read_bytes(),mtime=0))
    (out/"duel.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(report)


if __name__=="__main__":
    compare(Path(sys.argv[1]),Path(sys.argv[2]))
