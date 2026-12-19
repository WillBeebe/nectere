"""Continue the pinned opening sequence. Check every earlier board."""
import json
from pathlib import Path
import sys

import common
sys.path.insert(0,str(Path(__file__).resolve().parents[4]))
import league


if __name__ == "__main__":
    league.start({})
    try:
        lines=list(league.openings(961))
    finally:
        league.player.stdin.close()
        assert league.player.wait()==0
    for start,path in [(0,"../../../../openings.json"),(193,"../../../../panel.json"),
                       (449,"../../../openings.json"),(577,"../../openings.json"),
                       (705,"../openings.json")]:
        previous = json.loads(Path(path).read_text())
        assert lines[start:start+len(previous)]==previous
    assert len(lines)==961
    placements=set()
    for line in lines:
        b=common.board(line)
        assert b.ply()==6 and b.board_fen() not in placements
        placements.add(b.board_fen())
    with open("openings.json","x") as f:
        print(json.dumps(lines[833:],indent=2),file=f)
