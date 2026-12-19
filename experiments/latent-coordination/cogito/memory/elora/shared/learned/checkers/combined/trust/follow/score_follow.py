"""Run from follow/ after verifying all the game records."""
import sys
import json
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import score

score.ARMS = ("exact","trust","draft","blind","exchange","paired","route","local")
score.SEEDS = range(150001,150011)
if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    rows=json.loads(Path("selection/ablations.json").read_text())
    draft=json.loads(Path("../memory/draft.json").read_text())
    selected=json.loads(Path("selection/paired.json").read_text())
    assert rows[0]["Removed"]==0 and len(rows)==31
    assert {str(row["Removed"]) for row in rows[1:]}=={k for k in draft if k.startswith("1")}
    expected={}
    for row in rows[1:]:
        assert len(row["BySeed"])==4 and sum(row["BySeed"])==row["Wins"]
        net=row["Gains"]-row["Losses"]
        assert net==rows[0]["Wins"]-row["Wins"]
        if net>0:
            k=str(row["Removed"])
            expected[k]=draft[k]
    assert expected==selected
    print("Retained",len(selected),"rules")
    score.main()
