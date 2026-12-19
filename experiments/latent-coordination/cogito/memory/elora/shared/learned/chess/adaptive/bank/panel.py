"""Generate an independent replication after checking the complete opening prefix."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
import league

if __name__ == "__main__":
    league.start({})
    try:
        lines = list(league.openings(705))
    finally:
        league.player.stdin.close()
        league.player.wait()
    assert json.loads(Path("../../openings.json").read_text()) == lines[:256]
    assert json.loads(Path("../../panel.json").read_text()) == lines[193:449]
    assert json.loads(Path("../openings.json").read_text()) == lines[449:577]
    with open("openings.json","x") as out:
        print(json.dumps(lines[577:],indent=2),file=out)
