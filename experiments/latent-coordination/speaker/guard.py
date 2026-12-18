"""Offline selective prediction on the bundled speaker's emitted frames."""

import hashlib
import json
from collections import Counter

import numpy as np

import speaker

MATCH = [speaker.VOCAB["match"]]
DISPUTE = [speaker.VOCAB["dispute"]]
SLOTS = speaker.VOCAB["slots"]
VALUES = speaker.VOCAB["values"]
FAMILIAR = VALUES[:-1]  # 108 is legal but never present in training


def proposed(frames):
    final = frames[-1]
    if final["kind"] == "refer":
        if final["tokens"] == MATCH:
            return "match"
        if final["tokens"] == DISPUTE:
            return "dispute"
    return "abstain"


def guard(frames, memory, *, familiar_only=False):
    """Check the local transcript. The peer's private record is unavailable."""
    # Scope is one synthetic dialogue. A later match cannot erase an objection.
    if any(f["kind"] == "refer" and f["tokens"] == DISPUTE for f in frames):
        return "dispute"
    if len(frames) not in (2, 4) or proposed(frames) != "match":
        return "abstain"
    for i, frame in enumerate(frames):
        if frame["sender"] != "ab"[i % 2] or frame.get("ref") != (i or None):
            return "abstain"
    if frames[0]["kind"] != "say" or len(frames[0]["tokens"]) != len(SLOTS):
        return "abstain"

    current = frames[0]["tokens"].copy()
    observed = current + memory
    if len(frames) == 4:
        question, answer = frames[1:3]
        if question["kind"] != "which" or answer["kind"] != "clarify":
            return "abstain"
        query, result = question["tokens"], answer["tokens"]
        if len(query) != 1 or query[0] not in SLOTS or len(result) != 2 or query[0] != result[0]:
            return "abstain"
        current[SLOTS.index(query[0])] = result[1]
        observed.append(result[1])
    allowed = FAMILIAR if familiar_only else VALUES
    if current != memory or any(term not in allowed for term in observed):
        return "abstain"
    return "match"


def hidden_twins():
    """Identical observations in paired worlds, one stale source per pair."""
    memory = speaker.scenes("pairs")[0][::3].repeat(2, axis=0)
    record = memory.copy()
    record[1::2, 0] = (record[1::2, 0] + 1) % 7
    return memory, memory.copy(), record


def score(params, scene, check_twins=False):
    local, _, record = scene
    counts = {name: Counter() for name in ("model", "literal", "familiar_only")}
    previous = None
    for i, dialogue in enumerate(speaker.render(params, scene)):
        frames = dialogue["frames"]
        if check_twins and i % 2 and previous != frames:
            raise ValueError("hidden source change was observable")
        previous = frames
        memory = (local[i] + 101).tolist()
        decisions = (
            proposed(frames),
            guard(frames, memory),
            guard(frames, memory, familiar_only=True),
        )
        # Only the scorer sees the full private record.
        conflict = not np.array_equal(local[i], record[i])
        for bucket, decision in zip(counts.values(), decisions):
            bucket[decision] += 1
            if decision == "match" and conflict:
                bucket["false"] += 1

    summary = {"dialogues": len(local), "conflicts": int((local != record).any(axis=1).sum())}
    for name, bucket in counts.items():
        matches, wrong = bucket["match"], bucket["false"]
        summary[name] = {
            "matches": matches,
            "false_matches": wrong,
            "disputes": bucket["dispute"],
            "abstentions": bucket["abstain"],
            "match_precision": round((matches - wrong) / matches, 6) if matches else None,
        }
    return summary


def report():
    params = speaker.load()
    results = {
        "bundle_sha256": hashlib.sha256((speaker.ROOT / "speaker.npz").read_bytes()).hexdigest()
    }
    for name in ("pairs", "new", "two"):
        results[name] = score(params, speaker.scenes(name))
    results["hidden_twins"] = score(params, hidden_twins(), check_twins=True)
    return results


if __name__ == "__main__":
    print(json.dumps(report(), indent=2))
