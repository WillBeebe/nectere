"""Project signed answers to two supporting links. The downstream model never sees the gold label."""
import json
from pathlib import Path
from memory import Peer, world, GAPS, TRIALS


def collect():
    report=[]
    for seed in range(TRIALS):
        links=[]
        for gap in GAPS:
            writes,query,_ = world(seed,gap)
            peer=Peer()
            try:
                for w in writes:
                    assert peer.ask(w)[0]==101
                reply=peer.ask(query)
                assert reply[0]==102 and reply[1]==query[1]
                links.append(list(zip(reply[1:-1],reply[2:])))
            finally:
                peer.close()
        assert all(l==links[0] for l in links)
        report.append(dict(seed=seed,query=query[1],edges=links[0],gaps=GAPS))
    Path("evidence.json").write_text(json.dumps(report,indent=2)+"\n")


if __name__=="__main__": collect()
