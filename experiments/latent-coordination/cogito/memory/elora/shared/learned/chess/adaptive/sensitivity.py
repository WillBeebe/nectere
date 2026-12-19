"""Re-score the exact same choices with eight times the referee search target."""
import json
import multiprocessing as mp
from pathlib import Path
import sys

import chess
import diagnostic
import labels

NODES = 65536


def rescore(row):
    deep, uniform = [], []
    for t in row["turns"]:
        moves = dict.fromkeys(t["moves"])
        if len(moves) > 1:
            b = chess.Board(t["fen"])
            scores = {m: labels.judgment(b, m, nodes=NODES) for m in moves}
            t["values"] = [scores[m] for m in t["moves"]]
            lo, mid, hi = t["values"]
            t["high"], t["uniform"] = hi-lo, mid-lo
        deep.append(t["high"])
        uniform.append(t["uniform"])
    v = row["values"]
    v.update(uniform=sum(uniform)/4, always_deep=sum(deep)/4,
             random=sum(deep)/16, hindsight=max(deep)/4)
    for a in ("adaptive", "volatility"):
        selected, = [t for t in row["turns"] if t["spent"][a]]
        v[a] = selected["high"]/4
    return row


if __name__ == "__main__":
    rows = list(map(json.loads, Path("alternatives.jsonl").read_text().splitlines()))
    assert len(rows) == 256
    with mp.Pool(int(sys.argv[1]), initializer=labels.initialize) as pool:
        results = list(pool.imap(rescore, rows))
    stats = diagnostic.summary(results)
    stats["referee_nodes"] = NODES
    with open("sensitivity.json", "x") as out:
        print(json.dumps(stats, indent=2), file=out)
    with open("rescored.jsonl", "x") as out:
        for r in results:
            print(json.dumps(r, separators=(",", ":")), file=out)
    print(stats["selected"])
