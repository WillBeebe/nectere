"""Two independent sets of matched, color-reversed games with no FARI tiebreaks."""
import argparse
import json
import multiprocessing as mp
import os
from pathlib import Path
import subprocess
import time
import chess
import chess.engine


def launch():
    global player, sf
    player = subprocess.Popen([os.environ['ENGINE']], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, text=True)
    sf = chess.engine.SimpleEngine.popen_uci(os.environ['STOCKFISH'])
    sf.configure({'Threads':1, 'Hash':16})


def query(player, board, mode='fast', depth=10, cache=True):
    print(mode, depth, int(cache), board.fen(), file=player.stdin, flush=True)
    data = player.stdout.readline().split()
    assert len(data)>10
    roots = {m.uci() for m in board.legal_moves}
    assert len(roots) == len(data)-10 and roots == set(data[10:])
    assert data[0] in roots
    return [data[0], *map(int,data[1:10]), len(roots)]


def play(job):
    idx, white, start = job
    t = time.monotonic()
    b = chess.Board()
    for s in start.split():
        b.push_uci(s)
    trace = []
    while True:
        end = b.outcome()
        if end or b.is_repetition(3) or b.is_fifty_moves() or b.ply()>=180:
            break
        if b.turn == white:
            r = query(player, b)
            trace.append(r)
            b.push_uci(r[0])
        else:
            m = sf.play(b, chess.engine.Limit(nodes=1024), game=job).move
            assert b.is_legal(m)
            b.push(m)
    winner = end.winner if end else None
    result = 0 if winner is None else 1 if winner==white else -1
    reason = end.termination.name if end else ('THREEFOLD' if b.is_repetition(3)
             else 'FIFTY' if b.is_fifty_moves() else 'CAP')
    return dict(opening=idx, white=white, result=result, termination=reason, arm='graph10',
        opponent='sf1024', moves=' '.join(m.uci() for m in b.move_stack),
        trace=trace, duration_s=time.monotonic()-t)


if __name__ == '__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--threads',type=int,default=4)
    p.add_argument('--first',type=int,default=193)
    p.add_argument('--count',type=int,default=16)
    p.add_argument('--out',default='graph/games.jsonl')
    a=p.parse_args()
    path=Path(a.out)
    panel=json.loads(Path('panel.json').read_text())
    done=set()
    if path.exists():
        for line in path.read_text().splitlines():
            g=json.loads(line)
            done.add((g['opening'],g['white']))
    jobs=[(i,w,panel[i-193]) for i in range(a.first,a.first+a.count)
          for w in (True, False) if (i,w) not in done]
    t=time.monotonic()
    with path.open('a') as f, mp.Pool(a.threads,initializer=launch) as pool:
        for i,row in enumerate(pool.imap_unordered(play,jobs),1):
            print(json.dumps(row,separators=(',',':')),file=f,flush=True)
            print(i,row['opening'],row['white'],row['result'],len(row['trace']),
                  round(row['duration_s'],1),round(time.monotonic()-t,1),flush=True)
