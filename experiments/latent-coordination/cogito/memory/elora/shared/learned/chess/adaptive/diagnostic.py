"""Offline comparison on identical boards. Scores are proxies, never wins."""
import json
import math
import multiprocessing as mp
from pathlib import Path
import random
from statistics import mean, stdev
import sys

import chess
import labels
import learn
import matches
import probe


def sample():
    seen = set()
    for raw in Path("games.jsonl").read_text().splitlines():
        g = json.loads(raw)
        if g["arm"] != "uniform":
            continue
        idx, white = g["opening"], g["white"]
        assert (idx, white) not in seen
        seen.add((idx, white))
        blocks = len(g["trace"]) // 4
        if not blocks:
            continue
        start = random.Random(772013 + 2 * idx + white).randrange(blocks) * 4
        b = chess.Board()
        cases = []
        for uci in g["moves"].split():
            turn = (b.ply() - 6) // 2
            if b.turn == white and start <= turn < start + 4:
                cases.append((b.fen(), g["trace"][turn]))
            b.push_uci(uci)
        assert len(cases) == 4
        yield idx, white, start, cases
    assert len(seen) == 256


def init(frozen, thresholds):
    global model, calibration
    model, calibration = frozen, thresholds
    labels.initialize()


def compare(job):
    idx, white, start, cases = job
    routes = {a: matches.Schedule(a, idx, white, model, calibration)
              for a in ("adaptive", "volatility")}
    out = []
    for fen, t in cases:
        board = chess.Board(fen)
        p = probe.observe(labels.engine, board)
        assert (p["choice"], p["depth"], p["value"]) == tuple(t[5:8])
        spent = {a: s.choose(p["x"])[0] == probe.HIGH for a, s in routes.items()}
        r = probe.finish(labels.engine, p, probe.HIGH)
        moves = [p["choice"], t[0], r["move"]]
        # Identical actions have zero relative effect. Save referee calls when possible.
        if len(set(moves)) == 1:
            vals = [None] * 3
            uniform = high = 0
        else:
            judgment = {m: labels.judgment(board, m) for m in dict.fromkeys(moves)}
            vals = [judgment[m] for m in moves]
            uniform, high = vals[1] - vals[0], vals[2] - vals[0]
        out.append(dict(fen=fen, moves=moves, values=vals, spent=spent,
                        uniform=uniform, high=high))
    gains = [row["high"] for row in out]
    # A common baseline is always playing the probe. Random is an exact average over slots.
    values = dict(cheap=0.0, uniform=mean(r["uniform"] for r in out),
                  random=mean(gains)/4, hindsight=max(gains)/4, always_deep=mean(gains))
    for a in routes:
        picks = [r["high"] for r in out if r["spent"][a]]
        assert len(picks) == 1
        values[a] = picks[0]/4
    return dict(opening=idx, white=white, start_turn=start, turns=out, values=values)


def summary(data):
    by_id = {}
    for row in data:
        by_id.setdefault(row["opening"], []).append(row["values"])

    def diff(a, b):
        paired = [mean(g[a]-g[b] for g in group) for group in by_id.values()]
        assert 64 <= len(paired) <= 128
        m = mean(paired)
        h = 2 * stdev(paired) / math.sqrt(len(paired))
        return dict(mean=m, approx_95=[m-h, m+h])

    turns = [t for block in data for t in block["turns"]]
    signed = {}
    for key in ("uniform", "high"):
        signed[key] = dict(positive=sum(t[key] > 0 for t in turns),
                           negative=sum(t[key] < 0 for t in turns),
                           changed=sum(t["moves"][0] != t["moves"][1 if key == "uniform" else 2]
                                       for t in turns))
    selected = {}
    for arm in ("adaptive", "volatility"):
        chosen = [t["high"] for t in turns if t["spent"][arm]]
        selected[arm] = dict(positive=sum(x > 0 for x in chosen),
                             negative=sum(x < 0 for x in chosen), neutral=chosen.count(0))
    return dict(blocks=len(data), positions=len(turns), openings=len(by_id),
                blocks_with_positive_option=sum(g["values"]["hindsight"] > 0 for g in data),
                selected=selected,
                different_from_probe=signed,
                gain_over_probe={a: diff(a, "cheap") for a in data[0]["values"]},
                adaptive_minus={a: diff("adaptive", a) for a in ("random", "uniform", "volatility")})


if __name__ == "__main__":
    jobs = list(sample())
    with mp.Pool(int(sys.argv[1]), init, (learn.load(), matches.distributions())) as pool:
        data = list(pool.imap(compare, jobs))
    stats = summary(data)
    with open("diagnostic.json", "x") as fp:
        print(json.dumps(stats, indent=2), file=fp)
    with open("alternatives.jsonl", "x") as fp:
        for row in data:
            print(json.dumps(row, separators=(",", ":")), file=fp)
    print(json.dumps(stats, indent=2))
