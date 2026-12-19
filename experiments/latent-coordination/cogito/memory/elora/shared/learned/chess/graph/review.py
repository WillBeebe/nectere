"""Check frozen chess traces from the graph experiment and score by paired opening."""
import collections
import json
import math
import statistics as st
import sys
from pathlib import Path

import chess

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from score import replay

base = Path("graph")
def records(path):
    return [json.loads(line) for line in (base/path).read_text().splitlines()]

def ident(g):
    return g["opening"], g["white"]

def outcomes(games):
    n = len(games)
    wins = sum(g["result"]==1 for g in games)
    losses = sum(g["result"]==-1 for g in games)
    return dict(games=n,wins=wins, losses=losses, other=n-wins-losses, win_pct=round(100*wins/n,3),
                endings=dict(collections.Counter(g["termination"] for g in games)))

def compare(rows, baseline):
    """Cluster by the held-out opening. Each color pair has equal weight."""
    differences=[]
    for g in rows:
        old=baseline[ident(g)]
        assert old["moves"].split()[:6]==g["moves"].split()[:6]
        differences.append(int(g["result"]==1)-int(old["result"]==1))
    values=[sum(differences[i:i+2])/2 for i in range(0,len(differences),2)]
    avg=st.mean(values)
    radius={16:2.132,32:2.040,64:1.999}[len(values)]*st.stdev(values)/math.sqrt(len(values))
    return dict(net_wins=sum(differences), more=differences.count(1), fewer=differences.count(-1),
                delta_pp=round(100*avg,3), opening_95_pp=[round(100*(avg-radius),3),round(100*(avg+radius),3)])

def measure(gs, shallow):
    stats=outcomes(gs)
    trace=[r for g in gs for r in g["trace"]]
    stats["totals"]={name:sum(r[i] for r in trace) for i,name in enumerate(
        ("move","score","nodes","hits","returns","cutoffs","reduced","restored","null_cutoffs","us","roots")) if i>=2}
    stats["decisions"]=len(trace)
    stats["nodes_per_decision"]=round(st.mean(r[2] for r in trace))
    stats["median_ms"]=round(st.median(r[9] for r in trace)/1000,3)
    stats["p95_ms"]=round(sorted(r[9] for r in trace)[math.ceil(.95*len(trace))-1]/1000,3)
    stats["comparison"]={}
    for depth,b in shallow.items():
        matched=[b[ident(g)] for g in gs]
        result=outcomes(matched)
        result.update(compare(gs,b))
        stats["comparison"][depth]=result
    return stats

def graph_stats():
    raw=records("graphs.jsonl")
    assert len(raw)==18
    output=[]
    for i in range(193,199):
        part={(r['mode'],r['table']):r for r in raw if r['index']==i}
        off,on,fast=part["exact",False],part["exact",True],part["fast",True]
        assert off['choice']==on['choice'] and off['numbers'][0]==on['numbers'][0]
        for r in [off,on,fast]:
            assert r['fen']==on['fen'] and r['depth']==10
            legal={m.uci() for m in chess.Board(r['fen']).legal_moves}
            assert set(r['roots'])==legal and len(r['roots'])==len(legal) and r['choice'] in legal
        assert all(n==0 for r in [off,on] for n in r['numbers'][5:8])
        output.append(dict(opening=i,roots=len(legal),move=on["choice"],score=on['numbers'][0],
                           uncached=off["numbers"][1],cached=on["numbers"][1],
                           hits=on['numbers'][2],returns=on['numbers'][3],cutoffs=on['numbers'][4],
                           selective=fast['numbers'][1],selective_move=fast['choice']))
    totals={k:sum(r[k] for r in output) for k in ('uncached','cached','hits','returns','cutoffs','selective')}
    totals["saved_pct"]=round(100*(1-totals["cached"]/totals["uncached"]),3)
    totals["selective_changes"]=sum(x["move"]!=x["selective_move"] for x in output)
    return dict(rows=output,totals=totals)

def main():
    shallow={}
    for file,depth in (('eval.json',2),('deep.json',3)):
        shallow[depth]={ident(g):g for g in json.load(open(file))
                         if g["opponent"]=="sf1024" and g["arm"] in ("deep","search")}
        assert len(shallow[depth])==512
    openings=json.load(open('panel.json'))
    blocks=[('games',193,209),('repeat',209,225),('holdout',225,257)]
    allgames=[]
    report={"graph":graph_stats()}
    plies=0
    with (base/"games.pgn").open("w") as pgn:
        for name,start,end in blocks:
            rows=sorted(records(name+".jsonl"),key=ident)
            assert [ident(r) for r in rows]==[(i,w) for i in range(start,end) for w in (False,True)]
            for r in rows:
                plies+=replay(r,openings[r['opening']-193],pgn)
                b=chess.Board()
                it=iter(r['trace'])
                for j,m in enumerate(r['moves'].split()):
                    if j>=6 and b.turn==r['white']:
                        t=next(it)
                        assert t[0]==m and t[-1]==b.legal_moves.count() and t[2]>=t[-1]
                        assert t[2]>=t[3]>=t[4]>=0 and t[6]>=t[7]>=0
                    b.push_uci(m)
                assert next(it,None) is None
            allgames.extend(rows)
            report[name]=measure(rows,shallow)
    report["combined"]=measure(allgames,shallow)
    report["verified_plies"]=plies
    (base/"scores.json").write_text(json.dumps(report,indent=2)+"\n")
    print("Graph",report["graph"]["totals"])
    for n in ['games','repeat','holdout','combined']:
        r=report[n]
        print(n,r["wins"],r["losses"],r["other"],r["comparison"][3])

if __name__=="__main__":
    main()
