"""Recompute every challenger decision, treating Stockfish responses as recorded."""
import json
import multiprocessing as mp
import os
from pathlib import Path
import chess
import league


def check(g):
    if g['arm']=='training':
        job=('training','training',g['opening'],True,' '.join(g['moves'].split()[:6]))
        assert g==json.loads(json.dumps(league.play(job)))
        return 0
    b=chess.Board()
    calls=nodes=roots=eligible=hits=changed=0
    for ply,text in enumerate(g['moves'].split()):
        ours=b.turn==g['white']
        arm=g['arm'] if ours else g['opponent']
        move=chess.Move.from_uci(text)
        assert move in b.legal_moves
        if ply>=6 and not arm.startswith('sf'):
            depth={'greedy':1,'search':2,'taught':2,'deep':3}[arm]
            candidates,cost=league.options(b,depth,2 if depth>1 else 0)
            if ours:
                calls+=1
                nodes+=cost
                roots+=len(candidates)
            ranking=sorted(candidates,key=lambda m:(-candidates[m],str(m)))
            pick=ranking[0]
            if arm=='taught':
                items=[m for m in ranking if candidates[pick]-candidates[m]<=24]
                if len(items)>1:
                    bonuses=[league.book.get(league.key(b,m),0) for m in items]
                    eligible+=1
                    hits+=int(any(bonuses))
                    scores=[candidates[m]+v for m,v in zip(items,bonuses)]
                    pick=items[scores.index(max(scores))]
                    changed+=int(pick!=ranking[0])
            assert move==pick,(g['opening'],ply,pick,move)
        b.push(move)
    assert (calls,nodes,roots,eligible,hits,changed)==tuple(
        g[k] for k in ('calls','nodes','roots','eligible','hits','changed'))
    return calls


if __name__=='__main__':
    if not __debug__: raise RuntimeError('Keep assertions enabled')
    games=[]
    for path in ('train.json','eval.json','deep.json'):
        games.extend(json.loads(Path(path).read_bytes()))
    with mp.Pool(4,initializer=league.start,initargs=(league.read_packet(),)) as pool:
        total=sum(pool.imap(check,games))
    print('Reproduced self-play and',total,'challenger decisions from',len(games),'records')
