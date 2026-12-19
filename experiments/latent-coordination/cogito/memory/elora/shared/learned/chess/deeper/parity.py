"""Check full search and UCI tie resolution against the ordinary evaluator."""
import chess, os, subprocess, json
from pathlib import Path
base=Path(__file__).resolve().parent.parent
def stream(var):
    return subprocess.Popen([os.environ[var]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
a,b=stream('PLAYER'),stream('DEEPER')

def compare(board,d):
    for p in (a,b): print(d,2,board.fen(),file=p.stdin,flush=True)
    words=a.stdout.readline().split()
    moves={u:int(v) for u,v in zip(words[:-1:2],words[1:-1:2],strict=True)}
    assert set(moves)=={m.uci() for m in board.legal_moves}
    best=min(moves,key=lambda m:(-moves[m],m))
    chosen,score,nodes=b.stdout.readline().split()
    assert chosen==best and int(score)==moves[best],(board.fen(),chosen,score,best,moves[best],d)
    return int(words[-1]),int(nodes)

report={}
for d in (2,3,4):
    checked=orig=fast=0
    for g in json.load(open(base/'deep.json'))[:50 if d<4 else 5]:
        board=chess.Board()
        for j,m in enumerate(g['moves'].split()):
            if j>=6 and j%15==6:
                a1,b1=compare(board,d)
                checked+=1;orig+=a1;fast+=b1
            board.push_uci(m)
    report[d]=dict(positions=checked,original_nodes=orig,optimized_nodes=fast)
    print(d,report[d])
(base/'deeper/parity.json').write_text(json.dumps(report,indent=2)+'\n')
