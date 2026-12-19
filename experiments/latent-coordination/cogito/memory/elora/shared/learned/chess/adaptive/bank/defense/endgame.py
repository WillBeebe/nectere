"""Follow-up policy learned from complete games against the same limited opponent."""
import json
import multiprocessing as mp
from pathlib import Path
import sys
import time

import matches_defense as matches
import model


def plan(turn, left, cap, board, history, prediction):
    win, draw, duration = prediction
    value = history[2].score
    # Save earlier when materially behind. Protect the finishing search for
    # positions we are favored to convert. All rules depend only on live state.
    if turn < 42 and (win >= .04 or value > -165):
        return cap
    if turn < 55 and win > .5 and value > 80:
        return cap

    # Forecasts are averages. Add time for a long defense if there is a
    # reasonable chance of reaching the fifty-move threshold.
    planned = min(145, max(33, duration + 18 + 32*min(1.,draw*2)))
    remaining = max(0, left - matches.FLOOR*(253-turn))
    rate = matches.FLOOR + remaining/planned
    p, q = history[2], history[1]
    tactical = board.is_check() or abs(p.score-q.score) > 100
    stable = p.move == q.move == history[0].move and abs(p.score-q.score) < 35
    # Keep credit on routine moves, invest when the choice looks unstable.
    factor = 2.8 if tactical else (1.32 if stable else 1.87)
    if turn >= 42 and win < .02 and draw < .025:
        factor *= .8
    return min(cap,round(rate*factor))


def main(workers):
    import survival
    lines = []
    for p in ("../../openings.json","../openings.json","openings.json"):
        lines.extend(json.loads(Path(p).read_text()))
    jobs = [("survival",idx,w,line) for idx,line in enumerate(lines,449) for w in (True,False)]
    assert len(jobs)==768
    args = (model.load("../router"), None, survival.load())
    stamp = time.monotonic()
    with open("endgame.jsonl","x") as out, mp.Pool(workers,matches.start,args) as pool:
        for n,g in enumerate(pool.imap(matches.match,jobs),1):
            print(json.dumps(g,separators=(",",":"),allow_nan=False),file=out,flush=True)
            if n%32==0 or n==1:
                print(n,round(time.monotonic()-stamp,2),flush=True)


if __name__ == "__main__":
    main(int(sys.argv[1]))
