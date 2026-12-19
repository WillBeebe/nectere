"""Run python3 test.py with an optional path to an existing wire executable."""
import random
import subprocess
import sys
import tempfile
from pathlib import Path

source = Path(__file__).resolve().parent
wire = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(
    subprocess.check_output(["sh", source / "build.sh"], text=True).strip()
)


def tsv(rows):
    return "".join(f"{key}\t{value}\n" for key, value in rows).encode()


with tempfile.TemporaryDirectory() as scratch:
    root = Path(scratch)
    path = root / "entries.tsv"
    packet = root / "packet"
    rng = random.Random(883)
    maximum = (1 << 64) - 1
    rows = [(0, maximum), (maximum, 1)]
    rows.extend((rng.getrandbits(64), rng.getrandbits(64) or 1) for _ in range(65534))
    rng.shuffle(rows)
    expected = tsv(sorted(rows))
    path.write_bytes(tsv(rows))
    subprocess.run([wire, "write", packet, path], check=True)
    assert subprocess.check_output([wire, "read", packet]) == expected
    assert (packet / "teachers.ftm").read_bytes().startswith(b"FTG2")
    for dest, data in [
        (packet, b"1\t77\n"),
        (root / "duplicate", b"1\t1\n1\t2\n"),
        (root / "zero", b"1\t0\n"),
        (root / "overflow", tsv([(0, maximum + 1)])),
        (root / "large", expected + b"1\t2\n"),
    ]:
        path.write_bytes(data)
        result = subprocess.run([wire, "write", dest, path], capture_output=True)
        assert result.returncode != 0, dest
    assert subprocess.check_output([wire, "read", packet]) == expected
    print("65,536 FARI observations round-tripped exactly. Invalid writes rejected.")
