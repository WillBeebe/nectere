#!/usr/bin/env bash
# Linux integration check with a disposable, user-owned private mount.
set -euo pipefail
umask 077
if [[ $# -ne 4 ]]; then
  echo "usage: $0 /absolute/nectere-decisions ./decisionfs pins.json nodes.json" >&2
  exit 2
fi
verifier=$1
view=$2
pins=$3
nodes=$4
point=$(mktemp -d)
pid=
cleanup(){
  if mountpoint -q "$point"; then fusermount3 -u "$point"; fi
  if [[ -n "$pid" ]]; then
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" || true
  fi
  if mountpoint -q "$point"; then fusermount3 -u "$point"; fi
  rmdir "$point"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
"$view" -verifier "$verifier" -pins "$pins" -nodes "$nodes" -mount "$point" &
pid=$!
for i in {1..100};do
  if mountpoint -q "$point"; then break; fi
  kill -0 "$pid"
  sleep .05
done
mountpoint -q "$point"
"$verifier" -pins "$pins" < "$nodes" | python3 -c '
import errno, hashlib, json, os, pathlib, sys
report=json.load(sys.stdin)
path=pathlib.Path(sys.argv[1])
assert os.statvfs(path).f_flag & os.ST_RDONLY
assert sorted(p.name for p in path.iterdir())==["heads","nodes","root"]
assert (path/"root").read_text().strip()==report["root"]
assert {p.name:p.read_text().strip() for p in (path/"heads").iterdir()}==report["heads"]
files=list((path/"nodes").iterdir())
assert len(files)==report["nodes"]
for p in files:
    assert p.stat().st_mode & 0o777 == 0o400
    assert hashlib.sha256(p.read_bytes()).hexdigest()==p.name
try:
    (path/"root").open("ab").close()
except OSError as e:
    assert e.errno in (errno.EROFS,errno.EACCES)
else:
    raise RuntimeError("write unexpectedly accepted")
print("Read-only snapshot verified",len(files),"nodes and",len(report["heads"]),"heads")
' "$point"
fusermount3 -u "$point"
wait "$pid"
pid=
echo 'Unmount confirmed'
