"""Continue every capped game, without modifying the original comparison."""
import json
import os
import subprocess
import multiprocessing as mp
import sys
from pathlib import Path

import chess
import chess.engine
from play import query

def start():
    global baseline, player, sf
    baseline=subprocess.Popen([os.environ['PLAYER']],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
    player=subprocess.Popen([os.environ['ENGINE']],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
    sf=chess.engine.SimpleEngine.popen_uci(os.environ["STOCKFISH"])
    sf.configure({"Threads":1, "Hash":16})


def weaker(b,d):
    print(d,2,b.fen(),file=baseline.stdin,flush=True)
    words=baseline.stdout.readline().split()
    words.pop()
    values={m:int(v) for m,v in zip(words[::2],words[1::2],strict=True)}
    assert set(values)=={m.uci() for m in b.legal_moves}
    return min(values,key=lambda m:(-values[m],m))


def finish(job):
    d,g=job
    key=(d,g['opening'],g['white'])
    b=chess.Board()
    original=g['moves'].split()
    assert len(original)==180
    for i,m in enumerate(original):
        if i>=6 and b.turn!=g['white']:
            # Restore the opponent's pre-cap state, including previous searches.
            actual=sf.play(b,chess.engine.Limit(nodes=1024),game=key).move.uci()
            if actual!=m:
                raise RuntimeError((key,i,m,actual))
        b.push_uci(m)
    extra=[]
    while True:
        end=b.outcome()
        if end or b.is_repetition(3) or b.is_fifty_moves() or b.ply()>=512:
            break
        if b.turn!=g['white']:
            b.push(sf.play(b,chess.engine.Limit(nodes=1024),game=key).move)
        elif d==10:
            r=query(player,b)
            extra.append(r)
            b.push_uci(r[0])
        else:
            b.push_uci(weaker(b,d))
    winner=end.winner if end else None
    result=0 if winner is None else (1 if winner==g['white'] else -1)
    reason=end.termination.name if end else ('THREEFOLD' if b.is_repetition(3)
             else 'FIFTY' if b.is_fifty_moves() else 'CAP')
    return dict(depth=d,opening=g['opening'],white=g['white'],result=result,termination=reason,
                moves=' '.join(m.uci() for m in b.move_stack), extra=extra)


def panels():
    data={d:[g for g in json.load(open(fn)) if g["opening"]<257 and g["opponent"]=="sf1024" and g["arm"] in ("search","deep")]
          for d,fn in [(2,'eval.json'),(3,'deep.json')]}
    data[10]=[json.loads(line) for file in ('games','repeat','holdout')
              for line in Path('graph',file+'.jsonl').read_text().splitlines()]
    for rows in data.values():
        assert len(rows)==128
    return data


if __name__=='__main__':
    path=Path('graph/continued.jsonl')
    done=set()
    if path.exists():
        for line in path.read_text().splitlines():
            g=json.loads(line)
            done.add((g['depth'],g['opening'],g['white']))
    jobs=[(d,g) for d,gs in panels().items() for g in gs
          if g['termination']=='CAP' and (d,g['opening'],g['white']) not in done]
    with path.open('a') as f, mp.Pool(int(sys.argv[1]),initializer=start) as pool:
        for i,row in enumerate(pool.imap_unordered(finish,jobs),1):
            print(json.dumps(row,separators=(',',':')),file=f,flush=True)
            print(i,row["depth"],row["opening"],row["result"],row["termination"],flush=True)
