"""Single-process CPU times for frozen heads on calibration inputs, excluding search."""
from itertools import permutations
import json
from pathlib import Path
from statistics import median
from time import process_time_ns

import common
import learner


def main():
    gate = learner.load()
    defender = common.guard.load("../guard")
    params = json.loads(Path("config.json").read_text())
    data = [(tuple(row["x"][j] for j in learner.INPUTS), tuple(row["x"][:49]))
            for row in common.records("labels.jsonl") if row["opening"]>=401]
    threshold = params["threshold"]
    def run(method):
        calls = 0
        start = process_time_ns()
        for x,y in data:
            if method=="always":
                use = True
            else:
                approved = learner.predict(gate,x) >= threshold
                use = method=="switched" and approved
            if use:
                common.guard.predict(defender,y)
                calls += 1
        return (process_time_ns()-start)/1000/len(data),calls

    methods = ("always","switch_only","switched")
    times = {m:[] for m in methods}
    visits = {}
    for m in methods:
        run(m)
    for ordering in permutations(methods):
        for m in ordering:
            us,n = run(m)
            times[m].append(us)
            visits[m] = n
    assert visits["switched"]/len(data)==params["fraction"]
    report = dict(examples=len(data),calls=visits,median_cpu_us={k:median(v) for k,v in times.items()},
                  passes_cpu_us=times,
                  scope="Frozen neural heads only on precomputed calibration features. "
                        "No search, common pass model, feature extraction or opponent.")
    Path("inference.json").write_text(json.dumps(report,indent=2)+"\n")
    print(report["median_cpu_us"])


if __name__=="__main__":
    main()
