"""Run python3 exact.py /path/to/small/full.json > exact.json on macOS with clang++."""

import argparse
import ctypes as ct
import json
import subprocess
import tempfile
from pathlib import Path


def run(fixture):
    data = json.loads(fixture.read_bytes())
    x, y = data["inputs"], data["targets"]
    if not x or len(x) != len(y) or any(t not in (0, 1, 2) for t in y):
        raise ValueError("Missing inputs or invalid targets")
    for rows in x:
        if len(rows) != 3 or any(
            len(row) != 32 or row[:8] != rows[0][:8] or any(v not in (0, 1) for v in row)
            for row in rows
        ):
            raise ValueError("Expected three 32-flag moves with a common initial state")

    n, repeats = len(x), 1000
    inputs = (ct.c_float * (96 * n))(*(v for rows in x for row in rows for v in row))
    targets = (ct.c_uint8 * n)(*y)
    times = (ct.c_double * 6)()
    with tempfile.TemporaryDirectory() as tmp:
        library = Path(tmp) / "exact.dylib"
        subprocess.run(
            [
                "clang++",
                "-std=c++20",
                "-O3",
                "-mcpu=native",
                "-dynamiclib",
                Path(__file__).with_suffix(".cpp"),
                "-o",
                library,
            ],
            check=True,
        )
        bench = ct.CDLL(str(library)).bench
        bench.argtypes = [
            ct.POINTER(ct.c_float),
            ct.POINTER(ct.c_uint8),
            ct.c_int,
            ct.c_int,
            ct.POINTER(ct.c_double),
        ]
        bench.restype = ct.c_bool
        if not bench(inputs, targets, n, repeats, times):
            raise RuntimeError("Oracle mismatch during benchmark")

    report = {"fixtures": n, "correct": n, "timed_sweeps": repeats, "transitions_per_decision": 39}
    for j, mode in enumerate(("prepacked", "from_float32")):
        mean, p50, p95 = times[3 * j : 3 * j + 3]
        report[mode] = {
            "mean_ns": mean,
            "sweep_p50_ns_per_decision": p50,
            "sweep_p95_ns_per_decision": p95,
            "decisions_per_second": 1e9 / mean,
        }
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("fixture", type=Path)
    print(json.dumps(run(p.parse_args().fixture), indent=2))
