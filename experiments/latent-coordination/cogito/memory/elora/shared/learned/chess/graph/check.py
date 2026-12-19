"""Check exact mode against the exhaustive reference at affordable depths."""
from pathlib import Path
import json
import os
import subprocess

import chess
from play import query


def main():
    test=json.loads(Path("deep.json").read_text())
    result={}
    with subprocess.Popen([os.environ["PLAYER"]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as base, \
         subprocess.Popen([os.environ["ENGINE"]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as player:
        for d in (2,3,4):
            n=original=cached=plain=0
            for game in test[:50 if d<4 else 5]:
                b=chess.Board()
                for i,m in enumerate(game['moves'].split()):
                    if i>=6 and i%15==6:
                        print(d,2,b.fen(),file=base.stdin,flush=True)
                        scores=base.stdout.readline().split()
                        original+=int(scores.pop())
                        values={u:int(v) for u,v in zip(scores[::2],scores[1::2],strict=True)}
                        assert set(values)=={move.uci() for move in b.legal_moves}
                        best=min(values,key=lambda name:(-values[name],name))
                        one=query(player,b,'exact',d,True)
                        two=query(player,b,'exact',d,False)
                        assert one[:2]==two[:2]==[best,values[best]],(b.fen(),best,one,two)
                        n+=1
                        cached+=one[2]
                        plain+=two[2]
                    b.push_uci(m)
            result[d]=dict(verified=n,reference_nodes=original,
                           exact_table_nodes=cached,exact_no_table_nodes=plain)
        base.stdin.close()
        player.stdin.close()
    Path("graph/parity.json").write_text(json.dumps(result,indent=2)+"\n")
    print(result)


if __name__=='__main__':
    main()
