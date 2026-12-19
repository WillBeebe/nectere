"""Refresh recall.html with the recorded goal-only retrieval scores."""
import argparse
import json
from pathlib import Path
import math

ROOT = Path(__file__).resolve().parent
PAGE = ROOT / "recall.html"


def read(path):
    return json.loads(path.read_bytes())


def build(scores):
    bank = [item["goal"] for split in ("replication", "test", "dev")
            for item in read(ROOT.parent / "testdata" / f"teacher-{split}.json")]
    cases = read(ROOT / "reasks.json")
    if len(bank) != 36 or len(set(bank)) != 36 or len(cases) != 16:
        raise ValueError("Unexpected number of goals")
    rows = {}
    for r in read(scores):
        key = r["source"], r["kind"]
        score, gap, index = r["similarity"], r["margin"], r["index"]
        if (key in rows or not 0 <= index < len(bank) or not math.isfinite(score)
                or not math.isfinite(gap) or not 0 <= gap <= score <= 1):
            raise ValueError("Duplicate or invalid result")
        rows[key] = dict(score=score, gap=gap, index=index)
    if set(rows) != {(i, k) for i in range(16) for k in ("repeat", "different")}:
        raise ValueError("Expected one pair per source")
    return dict(bank=bank, cases=[{k: dict(query=c[k], **rows[i, k]) for k in ("repeat", "different")}
                                  for i, c in enumerate(cases)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scores", nargs="?", type=Path, default=ROOT / "cross.json")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    data = json.dumps(build(args.scores), ensure_ascii=False, separators=(",", ":")).replace("<", r"\u003c")
    marker = '<script type="application/json" id="data">'
    before, rest = PAGE.read_text(encoding="utf-8").split(marker, 1)
    after = rest.split("</script>", 1)[1]
    output = (before + marker + "\n" + data + "\n</script>" + after).encode()
    if args.check:
        if output != PAGE.read_bytes():
            raise SystemExit("Recorded inputs differ. Regenerate recall.html.")
    else:
        PAGE.write_bytes(output)
