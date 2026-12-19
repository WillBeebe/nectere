"""Compact, versioned research record. A second process can read it without chess."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path("research")
QUESTIONS = {
    1: "Does the gain replicate on a new opening distribution?",
    2: "Can an early exit from the window preserve wins when the probe score swings?",
    3: "Can a lower call rate preserve game score within a predeclared tolerance on a larger panel?",
    4: "Does choosing the duration from board volatility help at the same call rate?"
}
FIELDS = ("version", "hold", "duration", "tuning_passed", "fresh_games", "gate_wins",
          "gate_draws", "candidate_wins", "candidate_draws", "wins_lost", "calls", "eligible",
          "gate_calls", "gate_eligible", "promote", "question")


def read():
    text = subprocess.check_output([os.environ["WIRE"],"read",ROOT/"memory"], text=True)
    rows = [tuple(map(int, line.split())) for line in text.splitlines()]
    if [i for i,_ in rows] != list(range(len(FIELDS))) or any(v<1 for _,v in rows):
        raise ValueError("Invalid research packet")
    r = dict(zip(FIELDS,[v-1 for _,v in rows],strict=True))
    if r["version"] != 1 or r["question"] not in QUESTIONS:
        raise ValueError("Unknown research record")
    return r


def record(lock, data, verdict):
    c = lock["candidate"]
    trial, base = data[c], data["gate"]
    values = (1, c.startswith("hold"), int(c[4:]), lock["eligible"], trial["games"],
              base["wins"], base["draws"], trial["wins"], trial["draws"],
              trial["vs_gate"]["wins_lost"], trial["calls"], trial["eligible"],
              base["calls"], base["eligible"], verdict["promote"], verdict["question"])
    if not (ROOT/"memory"/"teachers.ftm").exists():
        with tempfile.TemporaryDirectory() as work:
            rows = Path(work)/"lesson.tsv"
            rows.write_text("".join(f"{i}\t{int(v)+1}\n" for i,v in enumerate(values)))
            subprocess.run([os.environ["WIRE"],"write",ROOT/"memory",rows],check=True)
    if read() != dict(zip(FIELDS,map(int,values),strict=True)):
        raise ValueError("FARI research record differs from scored study")


if __name__=="__main__":
    r = read()
    r["next_question"] = QUESTIONS[r["question"]]
    print(json.dumps(r,indent=2))
