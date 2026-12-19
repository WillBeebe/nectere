"""Score the switch and benchmark arms on paired chess openings."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import chess

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import score_defense as defense
from score_defense import COLORS, GAME_LIMIT, check, legal

PANELS = {
    "original": (449, "../../../openings.json"),
    "second": (577, "../../openings.json"),
    "third": (705, "../openings.json"),
    "unseen": (833, "openings.json"),
}
SWITCHES = ("gate", "random")
EXPERTS = ("pace", "guard")
CONTROLS = ("strict", "learned")
ARMS = (*SWITCHES, *EXPERTS, *CONTROLS)


def openings(original_only):
    lines, seen, groups = {}, set(), {}
    for name, (start, path) in PANELS.items():
        if original_only and name == "unseen":
            continue
        panel = json.loads(Path(path).read_text())
        check(len(panel) == 128, f"incomplete opening panel in {path}")
        groups[name] = range(start, start + 128)
        for i, line in enumerate(panel, start):
            board = chess.Board()
            for uci in line.split():
                board.push(legal(board, uci))
            check(board.ply() == 6 and not board.is_game_over() and board.board_fen() not in seen,
                  f"duplicate or malformed opening {i}")
            lines[i] = line
            seen.add(board.board_fen())
    return lines, groups


def ingest(games, lines, path, ids, arms, *, live=False, skip=()):
    """Check membership, color, opening and cap for every row. Replay new games."""
    count = plies = 0
    records = []
    with Path(path).open() as src:
        for n, raw in enumerate(src, 1):
            try:
                g = json.loads(raw)
                a, i, w = key = g["arm"], g["opening"], g["white"]
                if a in skip:
                    continue
                check(a in arms and type(i) is int and i in ids and type(w) is bool,
                      f"invalid key {key}")
                check(key not in games and g["opponent"] == "sf1024", f"duplicate or wrong opponent {key}")
                check(g["moves"].split()[:6] == lines[i].split(), f"wrong opening {key}")
                check(type(g["result"]) is int and g["result"] in (-1, 0, 1), f"invalid result {key}")
                if a != "learned":
                    check(sum(t[1] for t in g["trace"]) <= GAME_LIMIT, f"over budget {key}")
                if live:
                    replay = defense.bank.replay if a in CONTROLS else defense.replay
                    record, k = replay(g, lines[i])
                    records.append(record)
                    plies += k
                games[key] = g
                count += 1
            except (KeyError, TypeError, ValueError, IndexError) as exc:
                raise ValueError(f"{path} line {n}: {exc}") from exc
    check(count == len(ids)*len(COLORS)*len(arms), f"incomplete matches in {path}")
    return records, plies


def references(games, lines):
    for stem, start in [("", 449), ("fresh_", 577)]:
        ids = range(start, start+128)
        ingest(games, lines, f"../../{stem}strict.jsonl", ids, ("strict",))
        path = "../../fresh.jsonl" if stem else "../../games.jsonl"
        skip = ("uniform", "always_deep") if stem else ("cost", "carry")
        ingest(games, lines, path, ids, ("learned",), skip=skip)
    ingest(games, lines, "../games.jsonl", range(449, 705), EXPERTS)
    ingest(games, lines, "../holdout.jsonl", range(705, 833), (*EXPERTS, *CONTROLS))
    for a in CONTROLS:
        wins = {(i, w) for i in range(449, 577) for w in COLORS if games[a, i, w]["result"] == 1}
        check(len(wins) == 38, f"unexpected original wins for {a}")
        if a == "strict":
            original_wins = wins
        else:
            check(wins == original_wins, "inconsistent original win identities")
    check(sum(defense.category(games["learned", i, w]) == "draw"
              for i in range(449, 577) for w in COLORS) == 20, "unexpected original draw count")


def reference_draws(rows, baseline):
    """Track every uncapped draw, including any that strict still held."""
    cases = [dict(opening=r["opening"], white=r["white"], outcome=defense.category(r))
             for r, b in zip(rows, baseline, strict=True) if defense.category(b) == "draw"]
    counts = Counter(c["outcome"] for c in cases)
    return dict(total=len(cases), kept_draws=counts["draw"], upgraded_to_win=counts["win"],
                lost=counts["loss"], stops=counts["stop"], games=cases)


def panel(games, ids):
    data = {a: [games[a, i, w] for i in ids for w in COLORS] for a in ARMS}
    pairs = {a+"_minus_"+b: defense.compare(data[a], data[b]) for a in ARMS for b in ARMS if a != b}
    return dict(first_opening=ids[0], last_opening=ids[-1], openings=len(ids),
                arms={a: defense.summarize(data[a]) for a in ARMS}, paired=pairs,
                recovered={a: defense.recovery(data[a], data["strict"], data["learned"]) for a in ARMS},
                reference_draws={a: reference_draws(data[a], data["learned"]) for a in ARMS})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-only", action="store_true", help="Score the three earlier panels only.")
    args = parser.parse_args()
    lines, groups = openings(args.original_only)
    games = {}
    references(games, lines)
    historical_games = len(games)
    original, original_plies = ingest(games, lines, "games.jsonl", range(449, 833), SWITCHES, live=True)
    new, new_plies = [], 0
    if not args.original_only:
        new, new_plies = ingest(games, lines, "holdout.jsonl", groups["unseen"], ARMS, live=True)
    groups["pooled"] = range(min(lines), max(lines)+1)
    check(len(games) == len(lines)*len(ARMS)*len(COLORS), "incomplete panel")
    summary = dict(games=len(original)+len(new), verified_plies=original_plies+new_plies,
                   historical_games=historical_games, original_verified_plies=original_plies,
                   unseen_verified_plies=new_plies, per_game_cap=GAME_LIMIT, uncapped_arm="learned",
                   method="Paired 95% Student t intervals over opening means for both colors. "
                          "Transition rows represent the comparator and columns represent the first arm. "
                          "Reference draws track the uncapped player. Recovery tracks its draws lost by strict. "
                          "Stops count as half a point and are excluded from draw counts.")
    for name, ids in groups.items():
        stats = summary[name] = panel(games, ids)
        print(name, {a: (s["wins"],s["draws"],s["nodes"]) for a,s in stats["arms"].items()},
              "kept draws", stats["reference_draws"]["gate"]["kept_draws"])
    output = Path("primary_scores.json" if args.original_only else "scores.json")
    output.write_text(json.dumps(summary, indent=2, sort_keys=True, allow_nan=False)+"\n")
    Path("games.pgn").write_text("\n\n".join(original)+"\n\n")
    if new:
        Path("holdout.pgn").write_text("\n\n".join(new)+"\n\n")
    print("Verified", summary["games"], "games and", summary["verified_plies"], "plies")


if __name__ == "__main__":
    main()
