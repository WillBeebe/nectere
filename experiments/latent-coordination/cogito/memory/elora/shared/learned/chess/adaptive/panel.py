"""Extend the previous opening sequence, checking that its prefix is identical."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import league

if __name__ == "__main__":
    league.start({})
    try:
        lines = list(league.openings(577))
    finally:
        league.player.stdin.close()
        league.player.wait()
    assert json.loads(Path("../openings.json").read_text()) == lines[:256]
    assert json.loads(Path("../panel.json").read_text()) == lines[193:449]
    with open("openings.json", "x") as out:
        print(json.dumps(lines[449:], indent=2), file=out)
