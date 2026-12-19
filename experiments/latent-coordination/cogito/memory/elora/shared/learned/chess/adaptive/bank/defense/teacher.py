"""Generate whole-game supervision on openings earlier than either challenge."""
import json
import multiprocessing as mp
from pathlib import Path
import sys

import positions
import play
import model

if __name__ == "__main__":
    lines = json.loads(Path("../../../panel.json").read_text())
    assert len(lines)==256
    jobs = [("learned",i,w,line) for i,line in enumerate(lines,193) for w in (True,False)]
    m = model.load("../router")
    with open("teacher.jsonl","x") as fp, mp.Pool(int(sys.argv[1]),play.start,(m,)) as pool:
        for n,g in enumerate(pool.imap(play.play,jobs),1):
            g["nodes"] = sum(t[1] for t in g.pop("trace"))
            g.pop("decisions")
            print(json.dumps(g,separators=(",",":")),file=fp,flush=True)
            if n%32==0:
                print(n,flush=True)
