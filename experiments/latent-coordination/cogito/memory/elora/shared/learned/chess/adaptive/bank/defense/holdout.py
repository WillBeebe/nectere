"""Generate and verify a new paired chess panel after opening ID 704."""
import argparse
import json
from pathlib import Path
import sys

import chess

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.append(str(HERE.parents[2]))

FIRST = 705
COUNT = 128
ARMS = ("guard", "pace", "strict", "learned")
CAP = 430847247 // 256


def check(ok, why):
    if not ok:
        raise ValueError(why)


def validate_openings(lines):
    check(len(lines) == FIRST + COUNT, "incorrect number of openings")
    seen = set()
    for i, line in enumerate(lines):
        b = chess.Board()
        for token in line.split():
            b.push_uci(token)
        check(b.ply() == 6 and not b.is_game_over() and b.board_fen() not in seen,
              f"malformed or repeated opening {i}")
        seen.add(b.board_fen())


def previous():
    # The initial 256 lines include 63 boards repeated in the second file.
    initial = json.loads(Path("../../../openings.json").read_text())
    trial = json.loads(Path("../../../panel.json").read_text())
    a = json.loads(Path("../../openings.json").read_text())
    b = json.loads(Path("../openings.json").read_text())
    check((len(initial), len(trial), len(a), len(b)) == (256, 256, 128, 128),
          "prior opening file incomplete")
    check(initial[193:] == trial[:63], "original opening panels disagree")
    return initial[:193] + trial + a + b


def panel():
    import league
    league.start({})
    try:
        lines = list(league.openings(FIRST + COUNT))
    finally:
        league.player.stdin.close()
        status = league.player.wait()
    check(status == 0, "opening generator failed")
    check(lines[:FIRST] == previous(), "opening generator prefix changed")
    validate_openings(lines)
    with open("openings.json", "x") as stream:
        print(json.dumps(lines[FIRST:], indent=2), file=stream)
    print("Verified", FIRST, "prior openings and generated", COUNT, "new openings")


def score_panel():
    import score_defense as defense
    from score_defense import bank

    lines = json.loads(Path("openings.json").read_text())
    validate_openings(previous() + lines)
    ids = range(FIRST, FIRST + COUNT)
    games, records = {}, []
    plies = 0
    with open("holdout.jsonl") as source:
        for n, raw in enumerate(source, 1):
            g = json.loads(raw)
            arm, i, white = key = g["arm"], g["opening"], g["white"]
            check(arm in ARMS and type(i) is int and i in ids and type(white) is bool
                  and g["opponent"] == "sf1024" and key not in games,
                  f"invalid or repeated game {key} on line {n}")
            try:
                replay = bank.replay if arm in ("learned", "strict") else defense.replay
                pgn, k = replay(g, lines[i-FIRST])
                if arm != "learned":
                    check(sum(t[1] for t in g["trace"]) <= CAP, "hard limit exceeded")
            except (KeyError, IndexError, TypeError, ValueError) as exc:
                raise ValueError(f"holdout.jsonl line {n} {key}: {exc}") from exc
            games[key] = g
            records.append(pgn)
            plies += k
    check(len(games) == len(ARMS)*2*COUNT, "missing holdout games")
    result = dict(games=len(games), verified_plies=plies, previous_openings=FIRST,
                  per_game_cap=CAP, uncapped_arm="learned",
                  method="Mean over both colors per opening. Paired 95% Student t intervals.")
    for name, span in (("combined", ids), ("first", ids[:COUNT//2]), ("second", ids[COUNT//2:])):
        report = defense.report(games, span, ["guard", "pace"])
        result[name] = report
        print(name, {a: (r["wins"], r["draws"], r["nodes"]) for a, r in report["arms"].items()})
    Path("holdout_scores.json").write_text(json.dumps(result, indent=2, sort_keys=True,
                                                       allow_nan=False)+"\n")
    Path("holdout.pgn").write_text("\n\n".join(records)+"\n\n")
    print("Verified", plies, "plies in", len(games), "games")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("panel", "score"))
    command = parser.parse_args().command
    if command == "panel":
        panel()
    else:
        score_panel()

