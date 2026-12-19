"""Create pass-level training examples entirely from the original self-play split."""
import json
import multiprocessing as mp
import os
from pathlib import Path
import sys

import chess
import chess.engine
import engine
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import labels


def start():
    global proc
    proc = engine.begin()
    labels.referee = chess.engine.SimpleEngine.popen_uci(os.environ["STOCKFISH"])
    labels.referee.configure({"Threads": 1, "Hash": 16})


def collect(job):
    idx, g = job
    b = chess.Board(g["fen"])
    result, history = engine.search(proc, b, engine.LIMIT)
    # Reuse earlier independent evaluations only when the exact position and move match.
    cache = {g[k]: g[k+"_ref"] for k in ("shallow","deep") if g[k+"_ref"] is not None}

    def value(move):
        if move not in cache:
            cache[move] = labels.judgment(b, move)
        return cache[move]

    rows = []
    for i, p in enumerate(history):
        if not p.ask:
            continue
        censored = i+1 == len(history)
        after = None if censored else history[i+1]
        gain = None
        if after:
            gain = 0 if after.move == p.move else value(after.move)-value(p.move)
        else:
            assert result.nodes == engine.LIMIT and result.waste > 0
        rows.append(dict(opening=g["opening"], position=idx, depth=p.depth, move=p.move,
                         next_move=after.move if after else None, x=engine.features(b, history[:i+1]),
                         cost=(after.nodes if after else result.nodes)-p.nodes,
                         censored=censored, gain=gain))
    return rows


if __name__ == "__main__":
    rows = list(map(json.loads, Path("../train.jsonl").read_text().splitlines()))
    assert len(rows)==6140 and set(r["opening"] for r in rows)==set(range(192))
    n = 0
    with open("samples.jsonl","x") as out, mp.Pool(int(sys.argv[1]), start) as pool:
        for i, group in enumerate(pool.imap(collect, enumerate(rows), chunksize=3), 1):
            for row in group:
                print(json.dumps(row, separators=(",",":"), allow_nan=False), file=out)
                n += 1
            if i % 200 == 0 or i == len(rows):
                out.flush()
                print(i, n, flush=True)
