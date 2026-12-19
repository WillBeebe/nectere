"""Audit credits, all pass approvals, all teacher outcomes and sampled live model calls."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import random

import chess
import matches_defense as trial
import guard
import model
import survival
from score_defense import endpoint, legal
from holdout import previous, validate_openings


def rows(path):
    with open(path) as src:
        for line in src:
            yield json.loads(line)


def digest(*paths):
    h = hashlib.sha256()
    for path in paths:
        h.update(Path(path).read_bytes())
    return h.hexdigest()


def inputs():
    for stem, sources in [("guard",["samples.jsonl","balanced.jsonl"]),("survival",["teacher.jsonl"])]:
        metadata = json.loads(Path(stem+".json").read_text())
        assert digest(*sources)==metadata["input_sha256"]
        assert digest(stem+"/teachers.ftm")==metadata["packet_sha256"]
    lines = previous()+json.loads(Path("openings.json").read_text())
    validate_openings(lines)
    held = set()
    for line in lines[449:]:
        b = chess.Board()
        for uci in line.split():
            b.push_uci(uci)
        held.add(b.board_fen())
    split = [set(),set()]
    for file in ["samples.jsonl","balanced.jsonl"]:
        for g in rows(file):
            i = g["opening"]
            assert -6400 <= i <= 448 and i!=192
            where = int(i < -5200 or 160<=i<192 or i>=401)
            position = g["fen"].split()[0]
            assert position not in held
            split[where].add(position)
    overlap = len(split[0]&split[1])
    seen = set()
    plies = 0
    for g in rows("teacher.jsonl"):
        idx = g["opening"]
        key = idx,g["white"]
        assert 193<=idx<449 and key not in seen
        seen.add(key)
        moves = g["moves"].split()
        assert moves[:6]==lines[idx].split()
        b = chess.Board()
        for m in moves:
            assert endpoint(b)==(None,None)
            b.push(legal(b,m))
        end,winner = endpoint(b)
        assert end==g["termination"] and g["result"]==(0 if winner is None else (1 if winner==g["white"] else -1))
        plies += b.ply()
    assert len(seen)==512
    return dict(teacher_games=len(seen),verified_teacher_plies=plies,
                distinct_test_openings=len(held),common_training_test_start_boards=0,
                train_calibration_common_placements=overlap)


def verify(g):
    arm = g["arm"]
    rng = random.Random(34127+g["opening"]*2+g["white"])
    trips = list(zip(g["trace"],g["decisions"],g["guard"],strict=True))
    after = [i for i,(_,steps,_) in enumerate(trips) if i>=42 and steps]
    selected = rng.choice(after) if after else None
    count = Counter()
    spent = bank = 0
    for i,(t, steps, info) in enumerate(trips):
        cap = min(196608,bank+32768,1682997-spent-256*(252-i))
        assert t[3]==cap and t[1]<=cap
        count["decisions"] += 1
        assert bool(info)==bool(steps)
        if info:
            soft, prediction = info
            assert 0<soft<=cap
            if prediction is not None:
                assert arm in ("guard","survival") and len(prediction)==3
                count["predictions"] += 1
            if i>=42:
                count["late_turns"] += 1
                count["late_visits"] += t[1]
            for depth,used,cost,gain,positive,go in steps:
                margin = 1.10 if gain>=.0145 else 1.28 if gain>=.004 else (2.35 if gain<0 or positive<.03 else 1.65)
                margin = 1+(margin-1)*(1-.8*max(0,(soft-65536)/131072))
                assert (soft-used >= margin*cost)==go
                count["pass_checks"] += 1
        if i==selected:
            b = chess.Board()
            for uci in g["moves"].split()[:6+2*i+int(not g["white"])]:
                b.push_uci(uci)
            actual,calls,logged = trial.take_turn(arm,b,i,spent,bank)
            assert actual[:4]==t[:4] and actual[5:]==t[5:] and calls==steps
            assert json.loads(json.dumps(logged))==info
            count["replayed_defensive_turns"] += 1
        spent += t[1]
        bank = cap-t[1]
    assert spent<=1682997
    return count


if __name__=="__main__":
    report = inputs()
    trial.start(model.load("../router"),guard.load(),survival.load())
    stats = {a:Counter() for a in ("guard","pace","survival")}
    try:
        for file in ("games.jsonl","holdout.jsonl","endgame.jsonl"):
            for g in rows(file):
                if g["arm"] in stats:
                    stats[g["arm"]].update(verify(g))
    finally:
        trial.play.proc.stdin.close()
        trial.play.proc.wait()
        trial.play.sf.quit()
    report["arms"] = stats
    Path("audit.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(report)
