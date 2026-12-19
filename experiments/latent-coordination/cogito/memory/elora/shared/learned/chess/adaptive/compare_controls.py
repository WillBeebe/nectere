"""Add paired descriptive contrasts after independently scoring both files."""
from pathlib import Path
import json
import score_matches

if __name__ == "__main__":
    arms = ["adaptive", "uniform", "cheap", "always_deep"]
    games = {}
    for source in ("games.jsonl", "controls.jsonl"):
        for line in Path(source).read_text().splitlines():
            g = json.loads(line)
            if g["arm"] in arms:
                key = (g["arm"], g["opening"], g["white"])
                assert key not in games
                games[key] = g
    result = score_matches.report(games, range(449, 577), arms, "adaptive")
    # Match the persisted representation of depth, slot and allowance keys.
    result = json.loads(json.dumps(result))
    for filename in ("scores.json", "control_scores.json"):
        verified = json.loads(Path(filename).read_text())["combined"]["arms"]
        for arm in set(arms).intersection(verified):
            assert verified[arm] == result["arms"][arm]
    Path("contrasts.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
