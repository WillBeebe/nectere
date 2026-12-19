"""Measure the transposition table on matched full-width root searches."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import chess

from play import query


def search(job):
    index, mode, enabled, fen = job
    with subprocess.Popen([os.environ["ENGINE"]], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as player:
        row=query(player, chess.Board(fen), mode, 10, enabled)
        player.stdin.close()
        assert player.wait()==0
    return dict(index=index,fen=fen,mode=mode,depth=10,table=enabled,choice=row[0],
                numbers=row[1:-1],roots=[m.uci() for m in chess.Board(fen).legal_moves])


if __name__=="__main__":
    positions=Path("graph/positions.txt").read_text().splitlines()
    tasks=[(193+i,mode,cache,fen) for i,fen in enumerate(positions)
           for mode,cache in (("fast",True),("exact",True),("exact",False))]
    with concurrent.futures.ThreadPoolExecutor(int(os.getenv("WORKERS",4))) as pool:
        with open("graph/graphs.jsonl","x") as out:
            for row in pool.map(search,tasks):
                print(json.dumps(row),file=out,flush=True)
