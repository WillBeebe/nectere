"""Paired fixed-budget games. See PROTOCOL.md for policy and endpoint definitions."""
import bisect
import json
import multiprocessing as mp
import os
from pathlib import Path
import random
import sys
import time

import chess
import chess.engine
import learn
import probe

ARMS = ("uniform", "random", "volatility", "adaptive")
CONTROLS = ("cheap", "always_deep")
FIRST = 449


def volatility(x):
    return x[12] + 40 * x[16]


def distributions():
    rows = [json.loads(line) for line in Path("train.jsonl").read_text().splitlines()]
    vol = sorted(volatility(r["x"]) for r in rows if 160 <= r["opening"] < 192)
    scores = json.loads(Path("sorted.json").read_text())
    assert len(vol) == len(scores) == 1024 and scores == sorted(scores)
    return {"adaptive": scores, "volatility": vol}


class Schedule:
    def __init__(self, arm, idx, white, model, calibration):
        self.arm = arm
        self.rng = random.Random(680371 + 2 * idx + white)
        self.model = model
        self.calibration = calibration
        self.turn = 0

    def choose(self, x):
        slot = self.turn % 4
        self.turn += 1
        if self.arm == "uniform":
            return probe.EVEN, None
        if self.arm in CONTROLS:
            return (probe.LOW if self.arm == "cheap" else probe.HIGH), None
        if slot == 0:
            self.available = True
            self.random_slot = self.rng.randrange(4)
        score = None
        if self.arm == "random":
            spend = slot == self.random_slot
        else:
            score = learn.predict(self.model, x) if self.arm == "adaptive" else volatility(x)
            values = self.calibration[self.arm]
            remaining = 4 - slot
            enough = bisect.bisect_left(values, score) * remaining >= len(values) * (remaining - 1)
            spend = self.available and (slot == 3 or (not x[-1] and enough))
        if spend:
            self.available = False
        return (probe.HIGH if spend else probe.LOW), score


def start(model, calibration):
    global engine, sf, frozen, rankings
    engine = probe.begin()
    sf = chess.engine.SimpleEngine.popen_uci(os.environ["STOCKFISH"])
    sf.configure({"Threads": 1, "Hash": 16})
    frozen, rankings = model, calibration


def play(job):
    arm, idx, white, line = job
    schedule = Schedule(arm, idx, white, frozen, rankings)
    board = chess.Board()
    for move in line.split():
        board.push_uci(move)
    trace = []
    while True:
        end = board.outcome()
        if end or board.is_repetition(3) or board.is_fifty_moves() or board.ply() >= 512:
            break
        if board.turn == white:
            p = probe.observe(engine, board)
            allowance, score = schedule.choose(p["x"])
            r = probe.finish(engine, p, allowance)
            trace.append([r["move"], r["nodes"], r["depth"], allowance, r["us"],
                          p["choice"], p["depth"], p["value"], score, r["waste"], r["value"]])
            board.push_uci(r["move"])
        else:
            m = sf.play(board, chess.engine.Limit(nodes=1024), game=job).move
            assert m in board.legal_moves
            board.push(m)
    if end:
        reason, winner = end.termination.name, end.winner
    else:
        reason = "THREEFOLD" if board.is_repetition(3) else ("FIFTY" if board.is_fifty_moves() else "CAP")
        winner = None
    result = 0 if winner is None else (1 if white == winner else -1)
    return dict(arm=arm, opening=idx, white=white, opponent="sf1024", trace=trace,
                moves=" ".join(map(str, board.move_stack)), result=result, termination=reason)


def main(workers, controls=False):
    lines = json.loads(Path("openings.json").read_text())
    assert len(lines) == 128
    arms = CONTROLS if controls else ARMS
    filename = "controls.jsonl" if controls else "games.jsonl"
    jobs = [(a, i, w, line) for i, line in enumerate(lines, FIRST)
            for w in (True, False) for a in arms]
    model, calibration = learn.load(), distributions()
    started = time.monotonic()
    with open(filename, "x") as out, mp.Pool(workers, start, (model, calibration)) as pool:
        for n, record in enumerate(pool.imap(play, jobs), 1):
            print(json.dumps(record, separators=(",", ":"), allow_nan=False), file=out, flush=True)
            if n % 32 == 0 or n == 1:
                print(n, len(jobs), round(time.monotonic()-started, 2), flush=True)


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2:] == ["--controls"])
