"""Run or replay one bounded research cycle and carry its outcome forward in FARI."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

import audit_discovery
from discover import D, save
import judge
import play_trials


def remember(results):
    plan = json.loads((D/"plan.json").read_text())
    notes = []
    for hypothesis,test in zip(plan["rules"],results["tests"],strict=True):
        c = test["comparisons"]["intervention"]
        notes.append(dict(condition=hypothesis["tests"],prediction=hypothesis["expected"],
                          change=hypothesis["intervention"],n=c["inside"],helped=c["gains"],
                          hurt=c["harm"],verdict=test["verdict"]))
    p = results["pooled"]
    lesson = dict(version=1, pause_advantage=p["pause_vs_gate"]["points"],
                  replicated=p["pause_vs_gate"]["bounds"][0]>0,
                  over_thinning=p["pause_vs_thinning"]["points"],hypotheses=notes)
    save("lesson.json",lesson)
    # Frame the compact JSON as a length and positive little-endian 32-bit words.
    blob=json.dumps(lesson,separators=(",",":"),sort_keys=True).encode()
    words=[len(blob)] + [int.from_bytes(blob[i:i+4],"little")+1 for i in range(0,len(blob),4)]
    wire=os.environ["WIRE"]
    if not (D/"memory"/"teachers.ftm").exists():
        with tempfile.TemporaryDirectory() as tmp:
            f=Path(tmp)/"words.tsv"
            f.write_text("".join(f"{i}\t{v}\n" for i,v in enumerate(words)))
            subprocess.run([wire,"write",D/"memory",f],check=True)
    table = subprocess.check_output([wire,"read",D/"memory"],text=True)
    rows = [tuple(map(int,line.split())) for line in table.splitlines()]
    assert rows==list(enumerate(words))
    restored=b"".join((v-1).to_bytes(4,"little") for _,v in rows[1:])[:rows[0][1]]
    assert json.loads(restored)==lesson
    print(json.dumps(lesson,indent=2))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--play",action="store_true",help="Generate the planned games in a clean study directory")
    p.add_argument("--workers",type=int,default=5)
    a=p.parse_args()
    if a.workers<1 or not __debug__:
        p.error("Use positive worker count and enabled assertions")
    if a.play:
        play_trials.run(a.workers)
    audit_discovery.main(a.workers)
    remember(judge.score())
