"""Bundle a no-download prediction demo from outputs of bash verify.sh."""
import json
import sys
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

build = Path("build")
delivery = Path(sys.argv[1])
root = Path((build/"extended-root").read_text().strip())
with ZipFile(delivery/"Shared-memory.zip", "w", ZIP_DEFLATED) as z:
    z.write(build/"Memory.html","Memory.html")
    z.write(build/"collective.cjs")
    z.writestr("START.md", """# Shared memory in Fari

Open **Memory.html** locally. You can select a writer count and switch between rooms that saw the same sequence. The stored Qwen decisions are from the recorded experiment. Reveal the outcome before moving to the next pair.

For a live memory read in a fresh process, use Node 22 or later in the extracted directory.

```sh
node share.cjs predict memory second00 CABBAC
```

Try a different room from second00 to second31. These are read-only snapshots from 4,096 simulated contributors each. They work without downloads. Use a separate directory for writes with your own agents. See README.md for the format and experiments. To rebuild the generated code, install the Fari compiler and point FARIC at it. Regeneration of model outputs is optional and requires the pinned model, which is excluded from this archive.
""")
    for p in Path('.').iterdir():
        if p.is_file() and not p.name.startswith('.'):
            z.write(p)
    for p in Path('results').rglob('*'):
        if p.is_file():
            z.write(p)
    for key,vs in json.loads((build/"scale/build/tree.json").read_text()).items():
        v = vs["4096"]
        for name in ("current",v+".json"):
            z.write(root/key/name,"memory/"+key+"/"+name)
with ZipFile(delivery/"Shared-memory.zip") as z:
    assert z.testzip() is None
    print("Archive",len(z.namelist()),"entries")
