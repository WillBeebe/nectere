"""Features available before the optional call to the defender."""
import json
import math
from pathlib import Path
import sys
import chess.engine

DEFENSE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(DEFENSE))
import matches_defense as trial
import engine
import guard
import model
import play
import policy
import positions


def weights():
    return model.load("../../router"), guard.load("../guard")


def features(b, turn, spent, cap, history, forecast, paced):
    x = positions.features(b,history)
    cost,gain,positive = forecast
    p = history[2]
    margin = (paced-p.nodes)/cost
    return x + [turn, spent/trial.TOTAL, cap/engine.BASE,
                math.log(max(1, paced)), p.nodes/paced, math.log(cost),
                gain, positive, max(-5.,min(8.,margin)),
                int(policy.decide("learned",paced,history,cost,gain,positive)),
                int(b.is_repetition(2))]


def end(b):
    result = b.outcome()
    if result:
        return (result.termination.name,result.winner)
    if b.is_repetition(3):
        return "THREEFOLD",None
    if b.is_fifty_moves():
        return "FIFTY",None
    if b.ply()>=512:
        return "CAP",None
    return None


def opponent(b, key):
    m = play.sf.play(b,chess.engine.Limit(nodes=1024),game=key).move
    assert m in b.legal_moves
    b.push(m)


def board(line):
    b = chess.Board()
    for m in line.split():
        b.push_uci(m)
    return b


def records(path):
    with open(path) as src:
        for line in src:
            yield json.loads(line)
