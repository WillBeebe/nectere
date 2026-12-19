"""Pause a selective graph search at the boundaries of completed iterations."""
import math
import os
import subprocess
from typing import NamedTuple

BASE, LIMIT = 32768, 196608

class Pass(NamedTuple):
    move: str
    depth: int
    score: int
    nodes: int
    hits: int
    returns: int
    cuts: int
    reductions: int
    restores: int
    nulls: int
    leaders: int
    ask: int


class Result(NamedTuple):
    move: str
    depth: int
    score: int
    nodes: int
    waste: int


def begin():
    return subprocess.Popen([os.environ["PASSES"]], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, text=True)


def search(proc, board, cap, decide=None):
    print(cap, board.fen(), file=proc.stdin, flush=True)
    passes = []
    while True:
        r = proc.stdout.readline().split()
        if not r:
            raise RuntimeError("Search process stopped")
        if r[0] == "R":
            result = Result(r[1], *map(int, r[2:]))
            assert result.nodes <= cap and result.depth == len(passes)
            assert result.nodes - result.waste == (passes[-1].nodes if passes else 0)
            if passes:
                assert (result.move, result.score) == (passes[-1].move, passes[-1].score)
            return result, passes
        assert r[0] == "P"
        p = Pass(r[1], *map(int, r[2:]))
        passes.append(p)
        if p.ask:
            go = decide(passes) if decide else True
            print(int(go), file=proc.stdin, flush=True)


def features(b, history):
    # The final three complete passes, never a peek at the iteration to be predicted.
    a, prev, p = history[-3:]
    delta = p.nodes-prev.nodes
    before = prev.nodes-a.nodes
    older = a.nodes-(history[-4].nodes if len(history)>3 else 0)
    move = b.parse_uci(p.move)
    legal = b.legal_moves.count()
    clip = lambda v: max(-1000, min(v, 1000))
    score, back, old = map(clip, (p.score, prev.score, a.score))
    f = [math.log(delta), math.log(before), math.log(older), math.log(p.nodes),
         math.log(delta/before), math.log(before/older), p.depth, p.depth % 2,
         min(120,b.fullmove_number), b.occupied.bit_count(), legal,
         b.pieces_mask(5, True).bit_count()+b.pieces_mask(5, False).bit_count(),
         int(b.is_check()), int(b.is_capture(move)), int(b.gives_check(move)),
         score, abs(score), abs(score-back), abs(score-old), abs(back-old),
         int(abs(score)<120), int(p.move!=prev.move), int(prev.move!=a.move),
         int(p.move!=a.move), p.leaders, prev.leaders,
         (p.hits-prev.hits)/delta, (p.returns-prev.returns)/delta,
         (p.cuts-prev.cuts)/delta, (p.reductions-prev.reductions)/delta,
         (p.restores-prev.restores)/max(1,p.reductions-prev.reductions),
         (p.nulls-prev.nulls)/delta, delta/p.nodes, prev.nodes/p.nodes]
    return [round(v,7) if isinstance(v, float) else v for v in f]
