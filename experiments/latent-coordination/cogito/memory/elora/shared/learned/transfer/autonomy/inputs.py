"""Freeze the previous local, larger local and peer policies."""
import json
from pathlib import Path
import sys

source = Path(__file__).resolve().parents[1]/"council"/"messages.json"
data = json.loads(source.read_text())
for i,name in enumerate(("chess","checkers")):
    p = data[name]["policies"]
    text = "".join(" ".join(map(str,p[k]))+"\n" for k in ("solo10","solo40","trust"))
    (Path(sys.argv[1])/f"config{i}").write_text(text)
