"""Copy a reviewed panel into an immutable evaluation packet bound to its report."""
import hashlib
import json
from pathlib import Path
import sys
from policy import validate

def stage(root, name, sha, swarm, task, status, witness, report):
    assert status == "accepted" and witness
    raw = (Path(root)/"panels"/(name+".json")).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == sha
    rows = json.loads(raw)
    validate(rows)
    assert len(rows)==16 and all(len(r["context"])+len(r["heard"])<=250 for r in rows)
    Path("panels",name+".json").write_bytes(raw)
    packet = dict(swarm=swarm,task=task,status=status,sha256=sha,witness=witness,
                  report_sha256=report,rows=rows)
    Path("inbox",name+".json").write_text(json.dumps(packet, ensure_ascii=False,indent=2)+"\n")
    print("validated",name,sha[:10])

if __name__=="__main__":
    stage(*sys.argv[1:])
