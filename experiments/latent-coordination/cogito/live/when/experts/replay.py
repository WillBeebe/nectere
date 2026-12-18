"""Post-hoc routing replay on the earlier five 16-row panels. Standard library only."""
from collections import Counter
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
PANELS = ("pause", "clarify", "repair", "yielding", "transfer")
ACTIONS = ("WAIT", "SPEAK", "ASK", "YIELD", "CONTINUE")
SHRINK = 4
THRESHOLD = 0.15


@dataclass(frozen=True)
class Row:
    small: str
    large: str
    truth: str
    confidence: float
    tie: str

    @property
    def gain(self):
        return int(self.large == self.truth) - int(self.small == self.truth)


def examples(name):
    src = (ROOT / "panels" / f"{name}.json").read_bytes()
    items = json.loads(src)
    predictions = []
    for size in ("8B", "14B"):
        folder = ROOT / "results" / size
        assert tuple(json.loads((folder/"trained.json").read_text())["actions"]) == ACTIONS
        results = json.loads((folder/f"{name}.json").read_text())
        assert results["panel"] == name and results["sha256"] == sha256(src).hexdigest()
        assert len(items) == results["n"] == len(results["predictions"]["trained"]) == 16
        predictions.append(results["predictions"]["trained"])
    rows = []
    for item, a, b in zip(items, *predictions):
        valid = ACTIONS[3:] if item["playing"] else ACTIONS[:3]
        assert all(x in valid for x in (a["action"], b["action"], item["label"]))
        allowed = [a["p"][ACTIONS.index(k)] for k in valid]
        assert sum(allowed) > 0
        obs = {k:item[k] for k in ("context", "heard", "quiet_ms", "playing")}
        tie = sha256(json.dumps(obs,sort_keys=True).encode()).hexdigest()
        rows.append(Row(a["action"], b["action"], item["label"], max(allowed)/sum(allowed), tie))
    return rows


def fit(train):
    table = {}
    for action in ACTIONS:
        gains = [r.gain for r in train if r.small == action]
        value = sum(gains) / (len(gains) + SHRINK)
        table[action] = dict(support=len(gains), net_gain=sum(gains),
                             shrunk_gain=round(value, 6), escalate=value > THRESHOLD)
    return table


def counts(rows, calls):
    out = Counter(dict(n=len(rows), calls_14b=0, correct=0, rescues=0, harm=0,
                       premature=0, missed_yield=0, unnecessary_ask=0, missed_ask=0))
    for i, row in enumerate(rows):
        use = i in calls
        pred = row.large if use else row.small
        out["calls_14b"] += use
        out["correct"] += pred == row.truth
        out["rescues"] += use and row.gain == 1
        out["harm"] += use and row.gain == -1
        out["premature"] += pred != row.truth == "WAIT"
        out["missed_yield"] += pred != row.truth == "YIELD"
        out["unnecessary_ask"] += pred == "ASK" and row.truth != "ASK"
        out["missed_ask"] += pred != row.truth == "ASK"
    return out


def replay():
    data = {name:examples(name) for name in PANELS}
    folds, overall = {}, {}
    for held, rows in data.items():
        train = [r for name in PANELS if name != held for r in data[name]]
        table = fit(train)
        learned = {i for i, r in enumerate(rows) if table[r.small]["escalate"]}
        k = len(learned)
        ranking = sorted(range(len(rows)), key=lambda i:(rows[i].confidence, rows[i].tie))
        tied = 0 < k < len(rows) and rows[ranking[k-1]].confidence == rows[ranking[k]].confidence
        routes = {
            "always_8b": set(),
            "always_14b": set(range(len(rows))),
            "learned": learned,
            "ask_only": {i for i,r in enumerate(rows) if r.small == "ASK"},
            "confidence_matched": set(ranking[:k]),
            "oracle": {i for i,r in enumerate(rows) if r.gain > 0},
        }
        scores = {key:counts(rows, calls) for key,calls in routes.items()}
        for key, result in scores.items():
            assert result["correct"] == scores["always_8b"]["correct"] + result["rescues"] - result["harm"]
            assert result["correct"] <= scores["oracle"]["correct"]
            overall.setdefault(key, Counter()).update(result)
        folds[held] = dict(fit_n=len(train), fit_table=table, confidence_tie_at_cutoff=tied,
                           evaluated=scores, selected_indices_zero_based={
                               key:sorted(v) for key,v in routes.items() if not key.startswith("always")})
    assert overall["confidence_matched"]["calls_14b"] == overall["learned"]["calls_14b"]
    return dict(
        interpretation="Exploratory post-hoc replay of synthetic, independent snapshots. No time trajectories, live calls, cold starts, or latency measurements.",
        protocol="For each held-out panel fit a fresh 8B action table on the other four panels only. Use 14B if (rescues - harm)/(support + 4) > 0.15. The threshold and ASK-only comparator were selected after examining this dataset. Confirm on new data.",
        reference="Correctness uses the saved trained actions constrained by playback state. A rescue fixes an 8B error. Harm replaces a correct 8B choice with an error. Calls count simulated 14B choices, including all rows for direct 14B.",
        confidence="Offline budget comparator. Within each held-out panel take the k lowest 8B top probabilities renormalized over legal actions, where k is the count selected by the learned policy. This requires batch access. Stored probabilities are rounded. Ties break by SHA-256 of the input excluding the label.",
        oracle="Hindsight upper bound for these two choices only. Uses the true answer and both model outputs, paying for 14B only where it changes an error to a success. Not deployable.",
        shrink=SHRINK, threshold=THRESHOLD, overall=overall, by_panel=folds)


if __name__ == "__main__":
    report = replay()
    (HERE/"replay.json").write_text(json.dumps(report, indent=2)+"\n")
    for k,v in report["overall"].items():
        print(k,dict(v))
    print("Confidence ties at cutoff", [k for k,v in report["by_panel"].items() if v["confidence_tie_at_cutoff"]])
