"""Replay the labels and verify the projection from logged observations to the live gate."""
from collections import Counter
import json
from pathlib import Path

import chess
import common
import learner
import routes
import rollouts


def verify(b, moves, reason, result, white):
    for uci in moves:
        assert common.end(b) is None
        b.push_uci(uci)
    actual, winner = common.end(b)
    assert actual==reason
    assert result==(0 if winner is None else 1 if winner==white else -1)
    return len(moves)


def main():
    stats = Counter()
    panel = json.loads(Path("../../../../panel.json").read_text())
    for g in common.records("states.jsonl"):
        moves = g["moves"].split()
        assert panel[g["opening"]-193].split()==moves[:6]
        stats["state_games"] += 1
        stats["state_plies"] += verify(chess.Board(), moves, g["termination"],g["result"],g["white"])
        for c in g["cases"]:
            j = 6+2*c["turn"]+int(not g["white"])
            assert moves[j]==c["guard_move" if c["used_guard"] else "pace_move"]
            stats["eligible"]+=1
            stats["different_move"]+=int(c["guard_move"]!=c["pace_move"])
            stats["different_cost"]+=int(c["guard_nodes"]!=c["pace_nodes"])
    frozen = learner.load()
    config = json.loads(Path("config.json").read_text())
    router, protector = common.weights()
    common.trial.start(router,protector)
    try:
        for label, (idx,w,line,observed,c) in zip(common.records("labels.jsonl"),rollouts.jobs(),strict=True):
            assert (idx,w)==(label["opening"],label["white"]) and all(label[k]==v for k,v in c.items())
            stats["examples"]+=1
            stats["fit" if idx<401 else "calibration"]+=1
            b=common.board(line)
            assert b.turn==w and c["turn"]>=42
            if "guard_line" not in label:
                assert c["pace_move"]==c["guard_move"] and c["pace_nodes"]==c["guard_nodes"]
                assert label["guard_result"]==label["pace_result"]==observed
                stats["identical"]+=1
            else:
                stats["forks"]+=1
                for arm in ("guard","pace"):
                    tail=label[arm+"_line"]
                    moves = tail["moves"].split()
                    assert moves[0]==c[arm+"_move"]
                    assert c["spent"]+c[arm+"_nodes"]<=tail["spent"]<=common.trial.TOTAL
                    stats["continuation_plies"]+=verify(b.copy(),moves,tail["termination"],label[arm+"_result"],w)
                stats["result_changes"]+=int(label["guard_result"]!=label["pace_result"])
            if idx>=401:
                stats["calibration_awake"]+=int(learner.predict(frozen,[c["x"][j] for j in learner.INPUTS])>=config["threshold"])
            if stats["examples"]%31==1:
                def first(history):
                    x=common.engine.features(b,history)
                    pred=common.model.predict(router,x)
                    soft=common.trial.target("pace",c["turn"],common.trial.TOTAL-c["spent"],c["cap"],b,history,None)
                    assert routes.inputs(x,c["turn"],c["spent"],history,pred,soft)==[c["x"][j] for j in learner.INPUTS]
                    stats["projection_checks"]+=1
                    return False
                common.engine.search(common.play.proc,b,c["cap"],first)
    finally:
        common.play.proc.stdin.close()
        common.play.proc.wait()
        common.play.sf.quit()
    assert stats["state_games"]==512
    assert stats["calibration_awake"]/stats["calibration"]==config["fraction"]
    Path("label_audit.json").write_text(json.dumps(stats,indent=2,sort_keys=True)+"\n")
    print(stats)


if __name__=="__main__":
    main()
