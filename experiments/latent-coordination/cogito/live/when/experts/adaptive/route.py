"""Replay an example offline, or route a new four-option question on a CUDA host."""
import argparse
import hashlib
import json
from pathlib import Path

from policy import decide, gains
from tasks import build, SKILLS

ROOT = Path(__file__).resolve().parent
NAMES = ("finish", "continue_8b", "consult_14b")


def model():
    files = json.loads((ROOT/"frozen.json").read_text())["files"]
    for f in ("engine.py", "weights.json", "tasks.py", "policy.py"):
        if hashlib.sha256((ROOT/f).read_bytes()).hexdigest() != files[f]:
            raise ValueError(f"File differs from training manifest: {f}")
    return json.loads((ROOT/"weights.json").read_text())["history"]


def select(obs, controller, allow_peer=True):
    scores = gains(obs, controller)
    costs = list(controller["cost"])
    if not allow_peer:
        costs[1] = float("inf")
    action = decide(scores, costs, obs["used"])
    return action, dict(path=NAMES[action], predicted_gains=scores,
                         tentative_choices=["ABCD"[p.index(max(p))] for p in obs["p"]])


def replay(index, controller, allow_peer):
    row = json.loads((ROOT/"test.json").read_text())["rows"][index]
    obs = {k: row[k] for k in ("kind","nt","used","p")}
    action, info = select(obs, controller, allow_peer)
    if allow_peer:
        assert action == row["route"]
    info.update(mode="replay", question=build()["test"][index][0],
                answer="ABCD"[row["pred"][action]], key="ABCD"[row["target"]])
    return info


def solve(question, kind, controller, allow_peer):
    import torch
    from engine import Model, early_pass, branch, top
    with torch.inference_mode():
        small = Model("8B")
        prompt = [small.encode(question)]
        work, p0, p8, p24 = early_pass(small, prompt)
        obs = dict(kind=kind, nt=len(prompt[0]), used=len(work[0]),
                   p=[[round(x,7) for x in p[0]] for p in (p0,p8,p24)])
        action, info = select(obs, controller, allow_peer)
        if action == 0:
            answer = top(p24[0])
        elif action == 1:
            answer = branch(small, prompt, work, [0], False)[0][1]
        else:
            large = Model("14B")
            answer = branch(large, [large.encode(question)], work, [0], True)[0][1]
        info.update(mode="inference", answer="ABCD"[answer])
        return info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--replay", type=int, help="Index from 0 to 799 in the held-out set.")
    mode.add_argument("--question", help="A question without the answer choices.")
    parser.add_argument("--options", nargs=4)
    parser.add_argument("--skill", choices=SKILLS, help="Omit to mark the task type unknown.")
    parser.add_argument("--local-only", action="store_true", help="Disable the 14B branch.")
    args = parser.parse_args()
    controller = model()
    if args.replay is not None:
        if not 0 <= args.replay < 800 or args.options or args.skill:
            parser.error("Replay requires a test index 0–799 and uses the saved question.")
        result = replay(args.replay, controller, not args.local_only)
    else:
        if not args.question.strip() or not args.options or len(set(args.options)) != 4:
            parser.error("Supply a question and four different choices with --options.")
        choices = " ".join(f"{c}. {s}" for c,s in zip("ABCD",args.options))
        kind = SKILLS.index(args.skill) if args.skill else -1
        result = solve(args.question+"\n"+choices, kind, controller, not args.local_only)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
