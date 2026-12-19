"""Bank nodes within a game. Charge work whether or not the iteration finishes."""
import argparse
import json
import multiprocessing as mp
import os
from pathlib import Path
import time

import chess
import chess.engine
import engine
import model
from policy import decide


def start(m):
    global proc, sf, frozen
    frozen = m
    proc = engine.begin()
    sf = chess.engine.SimpleEngine.popen_uci(os.environ["STOCKFISH"])
    sf.configure({"Threads": 1, "Hash": 16})


def take_turn(arm, board, available):
    steps = []
    def next_pass(history):
        pred = model.predict(frozen, engine.features(board, history))
        go = decide(arm, available, history, *pred)
        steps.append([history[-1].depth, history[-1].nodes, *pred, go])
        return go

    start_ns = time.perf_counter_ns()
    f = next_pass if arm in ("learned", "cost") else None
    r, history = engine.search(proc, board, available, f)
    elapsed = (time.perf_counter_ns()-start_ns)/1000
    first = history[min(3,len(history))-1] if history else r
    trace = [r.move, r.nodes, r.depth, available, round(elapsed,2), first.move,
             first.depth, first.score, steps[-1][3] if steps else None, r.waste, r.score]
    return trace, steps


def play(job):
    arm, idx, white, line = job
    board = chess.Board()
    for move in line.split():
        board.push_uci(move)
    trace, decisions = [], []
    balance = 0
    unissued = 430847247 // 256
    fixed = {"uniform": engine.BASE, "always_deep": 106496}.get(arm)
    while True:
        end = board.outcome()
        if end or board.is_repetition(3) or board.is_fifty_moves() or board.ply() >= 512:
            break
        if board.turn == white:
            credit = engine.BASE
            if arm == "strict":
                # Hold a 256-node reserve for every possible later turn (512-ply safety cap).
                future_turns = 252 - len(trace)
                credit = min(credit, max(1024, unissued // 10), unissued - 256 * future_turns)
                assert credit >= 256
                unissued -= credit
            available = fixed or min(engine.LIMIT, credit+balance)
            t, steps = take_turn("learned" if arm == "strict" else arm, board, available)
            trace.append(t)
            decisions.append(steps)
            balance = available - t[1]
            assert balance >= 0
            board.push_uci(t[0])
        else:
            move = sf.play(board, chess.engine.Limit(nodes=1024), game=job).move
            assert move in board.legal_moves
            board.push(move)
    if end:
        reason, winner = end.termination.name, end.winner
    else:
        reason = "THREEFOLD" if board.is_repetition(3) else ("FIFTY" if board.is_fifty_moves() else "CAP")
        winner = None
    result = 0 if winner is None else (1 if white == winner else -1)
    return dict(arm=arm, opening=idx, white=white, opponent="sf1024", trace=trace,
                decisions=decisions, moves=" ".join(map(str, board.move_stack)),
                result=result, termination=reason)


def main(workers, fresh, strict=False):
    first, op, output, arms = (577, "openings.json", "fresh.jsonl", ("learned","uniform","always_deep")) if fresh else (
        449, "../openings.json", "games.jsonl", ("learned","cost","carry"))
    if strict:
        arms = ("strict",)
        output = "fresh_strict.jsonl" if fresh else "strict.jsonl"
    lines = json.loads(Path(op).read_text())
    assert len(lines) == 128
    jobs = [(a,i,w,line) for i,line in enumerate(lines,first) for w in (True,False) for a in arms]
    m = model.load()
    started = time.monotonic()
    with open(output, "x") as out, mp.Pool(workers, start, (m,)) as pool:
        for n, record in enumerate(pool.imap(play, jobs),1):
            print(json.dumps(record,separators=(",",":"),allow_nan=False),file=out,flush=True)
            if n % 24 == 0 or n == 1:
                print(n, len(jobs), round(time.monotonic()-started, 2), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("workers", type=int)
    parser.add_argument("--fresh", action="store_true")
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()
    main(args.workers,args.fresh,args.strict)
