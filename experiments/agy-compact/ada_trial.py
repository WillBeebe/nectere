"""Matched Ada Chat Completions experiment. Only --live sends requests."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import json
import os
from pathlib import Path
import urllib.error
import urllib.request

from trial import ARMS, IMPLEMENT, SONNET, plan
from verify import verify

FAMILIES = ("sonnet", "glm")
BLOCKS = ("short", "long", "short-revision", "long-revision")
CHECKPOINT = (
    "Write a checkpoint for another coding assistant who will see only this summary. "
    "Keep the exact function name, requirements, constraints and plan. Omit examples, "
    "repetition and code. Use at most 120 words."
)
REVISION = (
    "The caller now supplies any iterable, including a one-shot generator, not just a list. "
    "Also merge touching intervals transitively. The other requirements remain. " + IMPLEMENT
)
REPAIR = (
    "The checker rejected the submission ({reason}). Correct it. "
    "Use simple Python with no annotations, docstrings, lambdas or helpers. "
    "Only sorted, min, max, len, append and argument-free sort are available. "
    "Use a single sweep over sorted valid pairs. " + IMPLEMENT
)


def route(family, arm, stage):
    taper = arm in ("taper", "both") and stage != "plan"
    if family == "sonnet":
        return SONNET, "low" if taper else "medium"
    return ("glm-5.3-flash" if taper else "glm-5.3"), "low"


def spec(block):
    prompt = plan(block.split("-")[0])
    if block.endswith("-revision"):
        prompt = prompt.replace("any iterable", "a list").replace(
            "overlapping or touching intervals transitively",
            "overlapping intervals transitively but leave touching intervals separate")
    return prompt


def counts(usage):
    """One aggregate per API request, even when the receipt includes multiple legs."""
    p, c = usage.get("prompt_tokens"), usage.get("completion_tokens")
    if any(type(n) is not int or n < 0 for n in (p, c)) or p+c == 0:
        raise ValueError("missing usage")
    if usage.get("total_tokens", p+c) != p+c:
        raise ValueError("inconsistent usage")
    legs = usage.get("calls") or [usage]
    if usage.get("calls"):
        for key in ("prompt_tokens", "completion_tokens"):
            nums = [leg.get(key) for leg in legs]
            if any(type(v) is not int or v < 0 for v in nums) or sum(nums) != usage[key]:
                raise ValueError("incomplete retry accounting")
    cached = [l.get("prompt_tokens_details", {}).get("cached_tokens")
              if l.get("cache_usage_source") == "provider" else None for l in legs]
    reasoning = [l.get("completion_tokens_details", {}).get("reasoning_tokens") for l in legs]
    def subtotal(values, limit):
        if any(v is None for v in values):
            return None
        if any(type(v) is not int or v < 0 for v in values) or sum(values) > limit:
            raise ValueError("invalid usage detail")
        return sum(values)
    return dict(prompt=p, completion=c, total=p+c, cached=subtotal(cached, p),
                reasoning=subtotal(reasoning, c), provider_attempts=len(legs),
                cost_status=usage.get("cost_status"), cost_usd=usage.get("cost_usd"),
                written_off_usd=usage.get("cost_written_off_usd"))


class Direct(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def request(body):
    req = urllib.request.Request("https://ada.containerlabs.io/v1/chat/completions",
        data=json.dumps(body).encode(), headers={"Content-Type": "application/json",
        "Authorization": "Bearer " + os.environ["ADA_API_KEY"]})
    try:
        with urllib.request.build_opener(Direct).open(req, timeout=110) as r:
            obj = json.load(r)
            status = r.status
    except urllib.error.HTTPError as exc:
        status = exc.code
        try:
            obj = json.load(exc)
        except ValueError:
            obj = {}
    usage = obj.get("usage") or {}
    if status != 200:
        return dict(status=status, accounting=usage.get("cost_status"),
                    usage=counts(usage) if usage.get("prompt_tokens") else None)
    choice = obj["choices"][0]
    return dict(status=status, returned=obj.get("model"), usage=counts(usage),
                text=choice["message"].get("content") or "", finish=choice.get("finish_reason"))


def run_task(directory, family, block, arm, live, send=request):
    path = directory / f"{family}-{block}-{arm}.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    calls = []
    history = []

    def ask(stage, content):
        model, effort = route(family, arm, stage)
        history.append({"role": "user", "content": content})
        body = dict(model=model, messages=history, reasoning_effort=effort, max_tokens=2048)
        digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        if len(calls) < len(rows):
            row = rows[len(calls)]
            if row["digest"] != digest or row["stage"] != stage:
                raise ValueError("Request changed. Use a fresh results directory.")
        elif live:
            row = dict(digest=digest, stage=stage, model=model, effort=effort, **send(body))
            with path.open("a") as fp:
                fp.write(json.dumps(row) + "\n")
                fp.flush()
                os.fsync(fp.fileno())
        else:
            raise ValueError(f"Incomplete assignment {path.stem} at {stage}")
        if row["status"] != 200 or row["returned"] != model:
            raise ValueError(f"{path.stem} {stage} HTTP {row['status']} or model mismatch")
        if not row.get("usage") or row["usage"]["total"] <= 0:
            raise ValueError("Unmetered call")
        if stage in ("plan", "summary") and (not row["text"].strip() or row["finish"] != "stop"):
            raise ValueError(f"{path.stem} incomplete {stage}")
        calls.append({k: v for k, v in row.items() if k not in ("text", "digest")})
        history.append({"role": "assistant", "content": row["text"]})
        return row["text"]

    ask("plan", spec(block))
    if arm in ("compact", "both"):
        summary = ask("summary", CHECKPOINT)
        history[:] = [{"role": "system", "content": "Prior conversation summary:\n" + summary}]
    revision = block.endswith("-revision")
    if revision:
        ask("draft", IMPLEMENT)
    candidate = ask("revision" if revision else "implement", REVISION if revision else IMPLEMENT)
    first, reason = verify(candidate)
    accepted = first
    if not first:
        candidate = ask("repair", REPAIR.format(reason=reason))
        accepted, _ = verify(candidate)
    if len(calls) < len(rows):
        raise ValueError("Unaccounted calls")
    return dict(family=family, block=block, arm=arm, calls=calls, first_pass=first,
                initial_check=reason, accepted=accepted, tokens=sum(c["usage"]["total"] for c in calls))


def summarize(tasks):
    result = {}
    for arm in ARMS:
        subset = [t for t in tasks if t["arm"] == arm]
        keys = [(t["family"], t["block"]) for t in subset]
        if not keys or len(set(keys)) != len(keys):
            raise ValueError("Incomplete or duplicate arm")
        if arm == "steady":
            controls = set(keys)
        elif set(keys) != controls:
            raise ValueError("Unmatched arms")
        calls = [c for t in subset for c in t["calls"]]
        total = sum(t["tokens"] for t in subset)
        accepted = sum(t["accepted"] for t in subset)
        per = total / accepted if accepted else None
        base = per if arm == "steady" else result["steady"]["tokens_per_accept"]
        result[arm] = dict(tasks=len(subset), accepted=accepted, tokens=total,
            first_pass=sum(t["first_pass"] for t in subset), calls=len(calls),
            repairs=sum(c["stage"] == "repair" for c in calls),
            repair_tokens=sum(c["usage"]["total"] for c in calls if c["stage"] == "repair"),
            summary_tokens=sum(c["usage"]["total"] for c in calls if c["stage"] == "summary"),
            revision_tokens=sum(c["usage"]["total"] for c in calls if c["stage"] == "revision"),
            tokens_per_accept=per, savings_pct=100*(1-per/base) if base and per else None)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--live", action="store_true", help="Use the metered Ada API for missing turns")
    args = parser.parse_args()
    os.umask(0o077)
    root = args.directory
    root.mkdir(parents=True, exist_ok=True)
    # Rotate arm order and run at most one assignment per model family at once.
    def series(family):
        results = []
        for i, block in enumerate(BLOCKS):
            order = ARMS[i:] + ARMS[:i]
            for arm in order if family == "sonnet" else reversed(order):
                task = run_task(root, family, block, arm, args.live)
                results.append(task)
                print(family, block, arm, task["tokens"], task["initial_check"], task["accepted"], flush=True)
        return results

    with (root / ".lock").open("a") as lock, ThreadPoolExecutor(2) as pool:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        tasks = [task for series_result in pool.map(series, FAMILIES) for task in series_result]
        report = {"overall": summarize(tasks), "tasks": tasks}
        for key in ("block", "family"):
            report[key] = {val: summarize([t for t in tasks if t[key] == val])
                           for val in sorted({t[key] for t in tasks})}
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report["overall"], indent=2))


if __name__ == "__main__":
    main()
