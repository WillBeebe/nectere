"""Replay one sampled stop per game with one more pass at the same balance."""
import argparse
import json
import multiprocessing as mp
from pathlib import Path
import random
from statistics import mean

import chess
import audit
import engine
import samples


def select(path):
    for game in audit.rows(path):
        if game["arm"] not in ("learned", "cost"):
            continue
        candidates = [i for i,calls in enumerate(game["decisions"]) if calls and not calls[-1][-1]]
        if not candidates:
            continue
        seed = 851724 + 2*game["opening"] + game["white"]
        i = random.Random(seed).choice(candidates)
        _, board, t = next(row for row in audit.positions(game) if row[0] == i)
        yield dict(arm=game["arm"], opening=game["opening"], white=game["white"],
                   turn=i+1, fen=board.fen(), trace=t, prediction=game["decisions"][i][-1])


def replay(row):
    b = chess.Board(row["fen"])
    trace = row.pop("trace")
    depth = trace[2]
    r, h = engine.search(samples.proc, b, trace[3], lambda passes: len(passes) <= depth)
    # The original pass must be exactly reproduced before we consider the next one.
    p = h[depth-1]
    assert (p.move,p.score,p.nodes) == (trace[0],trace[10],trace[1])
    assert r.depth in (depth,depth+1)
    finished = r.depth > depth
    changed = r.move != p.move
    gain = None
    if finished:
        gain = 0 if not changed else samples.labels.judgment(b,r.move) - samples.labels.judgment(b,p.move)
    row.update(capacity=trace[3], before=p.move, after=r.move, finished=finished, changed=changed,
               additional_nodes=r.nodes-p.nodes, gain=gain)
    return row


def summary(rows):
    complete = [r for r in rows if r["finished"]]
    return dict(sampled_stops=len(rows), incomplete=len(rows)-len(complete), complete=len(complete),
                changed=sum(r["changed"] for r in rows),
                improved=sum(r["gain"]>0 for r in complete), worse=sum(r["gain"]<0 for r in complete),
                same_estimate=sum(r["gain"]==0 for r in complete),
                additional_nodes=sum(r["additional_nodes"] for r in rows),
                wasted_nodes=sum(r["additional_nodes"] for r in rows if not r["finished"]),
                mean_gain_counting_timeouts_as_zero=mean(r["gain"] or 0 for r in rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("workers",type=int)
    parser.add_argument("--fresh",action="store_true")
    args = parser.parse_args()
    jobs = list(select("fresh.jsonl" if args.fresh else "games.jsonl"))
    stem = "fresh_shadow" if args.fresh else "shadow"
    with mp.Pool(args.workers, samples.start) as pool:
        rows = list(pool.imap(replay, jobs))
    stats = {a:summary([r for r in rows if r["arm"]==a]) for a in sorted({r["arm"] for r in rows})}
    with open(stem+".jsonl","x") as out:
        for r in rows:
            print(json.dumps(r,separators=(",",":")),file=out)
    Path(stem+".json").write_text(json.dumps(stats,indent=2)+"\n")
    print(stats)
