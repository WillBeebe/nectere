"""Run one research cycle, verify every game, and store either result."""
import argparse
import json
from pathlib import Path

import controller
from controller import OUT, freeze, report
import check
import memory
from score_gate import reference_draws, defense


def decision(lock, fresh):
    c = fresh[lock["candidate"]]
    paired = c["vs_gate"]
    lower, upper = paired["score_delta_pp"]["opening_95_pct"]
    requirements = dict(tuning_passed=lock["eligible"],
                        kept_wins=paired["wins_lost"]==0, lower_above_zero=lower>0)
    promote = all(requirements.values())
    if promote:
        question = 1
    elif not requirements["kept_wins"]:
        question = 2
    elif c["rate"] < fresh["gate"]["rate"] and upper >= 0:
        question = 3
    else:
        question = 4
    return dict(requirements=requirements,promote=promote,
                retain=lock["candidate"] if promote else "gate",
                question=question,next_question=memory.QUESTIONS[question])


def history(target):
    # The original target is descriptive. It is never passed to decision().
    original = {(g["opening"],g["white"]):g for g in controller.common.records("../../games.jsonl")
                if g["arm"]=="learned" and 449<=g["opening"]<=576}
    assert len(original)==256
    results = report(target)
    for arm,rows in target.items():
        matched = [original[g["opening"],g["white"]] for g in rows]
        assert all((g["result"]==1)==(b["result"]==1)
                   for g,b in zip(target["gate"],matched,strict=True))
        results[arm]["reference_draws"] = reference_draws(rows,matched)
        assert results[arm]["reference_draws"]["total"]==20
        results[arm]["retained_original_wins"] = defense.compare(rows,matched)["retained_wins"]
    assert results["gate"]["wins"]==38 and results["gate"]["reference_draws"]["kept_draws"]==7
    return results


def main(workers, audit_workers):
    lock = controller.plan(workers)
    fresh,target = controller.challenge(lock, workers)
    check.main(audit_workers)
    results = report(fresh)
    verdict = decision(lock, results)
    freeze("results.json",dict(fresh=results, target=history(target), decision=verdict))
    memory.record(lock,results,verdict)
    print(json.dumps(verdict,indent=2))


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workers",type=int,default=0,help="Run missing matches. Default verifies existing records only.")
    p.add_argument("--audit-workers",type=int,default=4)
    a = p.parse_args()
    if a.workers<0 or a.audit_workers<1 or not __debug__:
        p.error("Require nonnegative match workers, positive audit workers and enabled assertions")
    main(a.workers,a.audit_workers)
