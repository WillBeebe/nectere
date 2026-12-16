"""Bounded live agy experiment. Reporting never sends model requests."""
import argparse
import json
import os
from pathlib import Path
import random
import subprocess
import tempfile

from verify import verify

PROMPT = "This is a controlled coding benchmark. Use no tools, files, or network. You will implement a Python function in the next turn. Requirement: merge_spans(spans) accepts any iterable of pairs of integer endpoints. Discard pairs with end <= start. Sort and merge overlapping or touching intervals transitively. Return a new list of tuples and never mutate inputs. Use O(n log n) time and no imports. For this turn only, reply with a one-sentence plan under 30 words."
IMPLEMENT = "Use no tools and no imports. Now implement the specified function. Return only its complete Python definition, no example or Markdown. Keep it concise."
ARMS = ("steady", "taper", "compact", "both")
COUNTERS = ("input_tokens", "output_tokens", "thinking_tokens", "cache_read_tokens", "total_tokens")
SONNET = "claude-sonnet-5-5"
CARBON = "gemini-4-carbon"
BLOCKS = ("short", "long")


def read(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def ledger(rows):
    """A conversation's counters are cumulative. Failed sends can cost zero."""
    latest, grouped = {}, {}
    families = set()
    for row in rows:
        key = row["block"], row["arm"]
        cid = row["conversation_id"]
        if not cid or key[1] not in ARMS or key[0] not in BLOCKS + ("pilot",):
            raise ValueError("Invalid trial identity")
        family, _, effort = row["model"].rpartition("-")
        families.add(family)
        tapered = row["arm"] in ("both", "taper") and row["stage"] != "plan"
        if family not in (SONNET, CARBON) or len(families) > 1 or effort != ("low" if tapered else "medium"):
            raise ValueError("Model family or effort mismatch")
        if (row["status"] == "SUCCESS") != (row["exit_code"] == 0):
            raise ValueError("Conflicting CLI status")
        prev = latest.get(cid)
        if prev and (prev["block"], prev["arm"]) != key:
            raise ValueError("A conversation crossed arms")
        usage = row["usage"]
        for field in COUNTERS:
            if type(usage.get(field)) is not int or usage[field] < 0:
                raise ValueError("Missing or invalid usage: " + field)
            if prev and usage[field] < prev["usage"][field]:
                raise ValueError("Usage counter reset: " + field)
        if prev and row["num_turns"] < prev["num_turns"]:
            raise ValueError("Turn count regressed")
        if prev and row["num_turns"] == prev["num_turns"] and row == prev:
            continue
        if row["num_turns"] != (prev["num_turns"] + 1 if prev else 1):
            raise ValueError("Missing turn or reused conversation")
        if row["status"] == "SUCCESS" and usage["total_tokens"] <= (prev["usage"]["total_tokens"] if prev else 0):
            raise ValueError("Unmetered successful turn, cannot attribute savings")
        latest[cid] = row
        group = grouped.setdefault(key, [])
        if group and group[-1]["conversation_id"] != cid:
            raise ValueError("Each assignment requires its own single conversation")
        expected = state(group)[0]
        if expected in ("accepted", "rejected") or row["stage"] != expected:
            raise ValueError("Out-of-order experiment turn")
        if row["stage"] == "compact" and row["status"] == "SUCCESS" and not row.get("native_expanded"):
            raise ValueError("Unverified checkpoint")
        group.append(row)
    return grouped


def state(group):
    good = [r for r in group if r["status"] == "SUCCESS"]
    if not good:
        return "plan", ""
    last = good[-1]
    if last["stage"] == "plan":
        return ("compact" if last["arm"] in ("compact", "both") else "implement"), ""
    if last["stage"] == "compact":
        if not last.get("native_expanded"):
            raise ValueError("Native slash expansion not verified")
        return "implement", ""
    if last["stage"] not in ("implement", "repair"):
        raise ValueError("Unexpected stage")
    ok, detail = verify(last["response"])
    if ok:
        return "accepted", detail
    return ("rejected" if last["stage"] == "repair" else "repair"), detail


def report(rows, expected):
    groups = ledger(rows)
    out = {"tasks": [], "arms": {}, "savings_pct_vs_steady": {},
           "interrupted": any(row["status"] != "SUCCESS" for row in rows)}
    for (block, arm), group in groups.items():
        outcome, detail = state(group)
        done = outcome in ("accepted", "rejected")
        task = {"block": block, "arm": arm, "outcome": outcome if done else "incomplete",
                "next": None if done else outcome, "check": detail,
                "errors": sum(r["status"] != "SUCCESS" for r in group),
                "repairs": sum(r["stage"] == "repair" and r["status"] == "SUCCESS" for r in group)}
        task["turns"] = []
        previous = dict.fromkeys(COUNTERS, 0)
        for row in group:
            delta = {k: row["usage"][k] - previous[k] for k in COUNTERS}
            task["turns"].append({"stage": row["stage"], "status": row["status"],
                                  "model": row["model"], **delta})
            previous = row["usage"]
        task["tokens"] = previous["total_tokens"]
        task["including_cache_reads"] = task["tokens"] + previous["cache_read_tokens"]
        out["tasks"].append(task)
    for arm in ARMS:
        tasks = [t for t in out["tasks"] if t["arm"] == arm]
        if not tasks:
            continue
        a = sum(t["outcome"] == "accepted" for t in tasks)
        stats = {"started": len(tasks), "accepted": a,
                 "first_pass_accepts": sum(t["outcome"] == "accepted" and not t["repairs"] for t in tasks),
                 "errors": sum(t["errors"] for t in tasks),
                 "repairs": sum(t["repairs"] for t in tasks),
                 "complete": {t["block"] for t in tasks} == set(expected)
                 and all(t["outcome"] in ("accepted", "rejected") for t in tasks)}
        for metric in ("tokens", "including_cache_reads"):
            total = sum(t[metric] for t in tasks)
            stats[metric] = total
            stats[metric + "_per_accept"] = total / a if a else None
        out["arms"][arm] = stats
    baseline = out["arms"].get("steady")
    for arm, stats in out["arms"].items():
        if arm == "steady":
            continue
        pair = None
        if baseline and all(s["complete"] and s["accepted"] for s in (baseline, stats)):
            pair = {k: round(100 * (1 - stats[k] / baseline[k]), 3)
                    for k in ("tokens_per_accept", "including_cache_reads_per_accept")}
        out["savings_pct_vs_steady"][arm] = pair
    return out


def plan(block):
    if block != "long":
        return PROMPT
    # Synthetic, irrelevant-to-the-answer context. No workspace files or user data.
    samples = "\n".join(f"Case {i}: merge_spans([({i}, {i+3}), ({i+2}, {i+5})]) == [({i}, {i+5})]"
                        for i in range(400))
    return PROMPT + "\nIllustrative tests only. Do not repeat them.\n" + samples


def next_turn(group, block, arm, family):
    stage, detail = state(group)
    if stage in ("accepted", "rejected"):
        return None
    prompts = {"plan": plan(block), "compact": "/compact", "implement": IMPLEMENT,
               "repair": "The implementation failed these checks: " + detail[:240] + ". " + IMPLEMENT}
    effort = "low" if arm in ("taper", "both") and stage != "plan" else "medium"
    return stage, family + "-" + effort, prompts[stage]


def quota(family, cwd):
    raw = subprocess.check_output(["agy", "usage", "--json"], cwd=cwd, timeout=45)
    buckets = [b for g in json.loads(raw)["command"]["data"]["groups"] for b in g["buckets"]]
    prefix = "3p" if family == SONNET else "gemini"
    for name, reserve in (("weekly", 0.02), ("5h", 0.05)):
        b = next(b for b in buckets if b["id"] == prefix + "-" + name)
        if b.get("disabled") or b["remaining_fraction"] < reserve:
            raise SystemExit("Stopped at quota reserve for " + b["id"] + ". No additional turn sent.")


def turn(path, group, block, arm, stage, model, prompt, cwd):
    logfile = Path(cwd) / "agy.log"
    logfile.unlink(missing_ok=True)
    cmd = ["agy", "--sandbox", "--log-file", str(logfile), "--print-timeout", "120s",
           "--output-format", "json", "--model", model]
    if group:
        cmd += ["--conversation", group[-1]["conversation_id"]]
    proc = subprocess.run(cmd + ["-p", prompt], capture_output=True, cwd=cwd, timeout=150)
    response = json.loads(proc.stdout)
    if group and response["conversation_id"] != group[-1]["conversation_id"]:
        raise ValueError("Unexpected conversation switch")
    expanded = False
    if stage == "compact" and logfile.exists():
        expanded = 'expanded slash command "compact" (system)' in logfile.read_text(errors="replace")
    row = {**response, "stage": stage, "arm": arm, "block": block, "model": model,
           "exit_code": proc.returncode, "native_expanded": expanded}
    with path.open("a") as fp:
        fp.write(json.dumps(row) + "\n")
        fp.flush()
        os.fsync(fp.fileno())
    if proc.returncode or response["status"] != "SUCCESS":
        raise SystemExit("Stopped after recording a CLI error. Check quota before resuming.")
    if stage == "compact" and not expanded:
        raise SystemExit("Native /compact could not be verified. Stopping.")
    print(block, arm, stage, response["usage"]["total_tokens"], flush=True)


def run(path, family, pilot):
    import fcntl
    os.umask(0o077)
    path.parent.mkdir(parents=True, exist_ok=True)
    if pilot and (not path.is_file() or family != SONNET):
        raise ValueError("Pilot resume requires the existing Sonnet ledger")
    with path.open("a") as lock, tempfile.TemporaryDirectory(prefix="nectere-agy-") as cwd:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rows = read(path)
        groups = ledger(rows)
        if pilot and set(groups) != {("pilot", "steady"), ("pilot", "both")}:
            raise ValueError("Wrong pilot ledger")
        if any(not r["model"].startswith(family + "-") or
               r["block"] not in (("pilot",) if pilot else BLOCKS) for r in rows):
            raise ValueError("Use one model family and design per file")
        order = list(ARMS)
        random.Random(635906).shuffle(order)
        for block in (("pilot",) if pilot else BLOCKS):
            for arm in (("steady", "both") if pilot else order):
                while True:
                    rows = read(path)
                    groups = ledger(rows)
                    group = groups.get((block, arm), [])
                    active = next_turn(group, block, arm, family)
                    if not active:
                        break
                    if len(group) >= 6 or sum(g[-1]["usage"]["total_tokens"] for g in groups.values()) >= 450000:
                        raise SystemExit("Stopped at benchmark budget")
                    quota(family, cwd)
                    turn(path, group, block, arm, *active, cwd)
            order.reverse()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("report", "run"))
    parser.add_argument("path", type=Path)
    parser.add_argument("--pilot", action="store_true", help="resume or report the original interrupted pair")
    parser.add_argument("--family", choices=(SONNET, CARBON), default=SONNET)
    args = parser.parse_args()
    if args.action == "run":
        run(args.path, args.family, args.pilot)
    print(json.dumps(report(read(args.path), ("pilot",) if args.pilot else BLOCKS), indent=2))
