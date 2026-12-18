"""Check a native graph CLI using only new temporary stores and synthetic fixtures."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def exercise(binary, path, commands):
    payload = "".join(json.dumps(cmd) + "\n" for cmd in commands)
    result = subprocess.run([binary, path], input=payload, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    records = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(records) == len(commands)
    for i, record in enumerate(records):
        assert not record.get("error")
        assert record["ns"] >= 0
        assert ("open_ns" in record) == (i == 0)
    assert records[-1]["bytes"] == (path/"graph.ftm").stat().st_size
    return records


def main(binary):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"small"
        get = dict(op="get", ids=[1, 2, 6, 8, 9, 10, 99, 2], depth=2)
        revise = dict(op="append", edges=[[2, 3], [4, 1], [6, 0], [8, 8]])
        cmds = [dict(op="append", edges=[[1, 2], [2, 7], [3, 4], [6, 11], [10, 6]]),
                revise, get, dict(op="get", ids=[1], depth=9)]
        first, second, actual, cycle = exercise(binary, path, cmds)
        assert first["rows"] == 5 and second["rows"] == 9
        assert actual["edges"] == [[1, 2], [2, 3], [3, 4], [6, 0], [8, 8], [10, 6]]
        assert cycle["edges"] == [[1, 2], [2, 3], [3, 4], [4, 1]]
        reopened, compact, after = exercise(binary, path, [get, {"op":"compact"}, get])
        assert reopened["head"] == second["head"] and reopened["edges"] == actual["edges"]
        assert compact["rows"] == 6
        assert after["edges"] == [e for e in actual["edges"] if e[1]]
        again, revived, now = exercise(binary, path, [get, dict(op="append", edges=[[6, 7]]), get])
        assert again["head"] == after["head"] and again["edges"] == after["edges"]
        assert now["edges"] == [[1, 2], [2, 3], [3, 4], [6, 7], [8, 8], [10, 6]]
        assert revived["rows"] == 7

        empty = Path(tmp)/"empty"
        _, gone, no_edges = exercise(binary, empty, [
            dict(op="append", edges=[[1, 2], [1, 0]]), dict(op="compact"), get])
        assert gone["rows"] == gone["bytes"] == 0
        assert not no_edges["edges"]
        assert not exercise(binary, empty, [get])[0]["edges"]

        # Distinct keys across a 65,536-row FARI 2 block boundary. Supersede
        # every key once, including deletions. Verify all edges after restart.
        large = Path(tmp)/"large"
        n = 65540
        before = [[k, k+1] for k in range(1, n+1)]
        updates = [[k, k+n if k%4 else 0] for k in range(1, n+1)]
        probe = dict(op="get", ids=list(range(1, n+1)), depth=1)
        initial, changed, compact = exercise(binary, large, [
            dict(op="append", edges=before + updates), probe, dict(op="compact")])
        assert initial["rows"] == 2*n and changed["edges"] == updates
        live = [e for e in updates if e[1]]
        assert compact["rows"] == len(live) and compact["bytes"] < initial["bytes"]
        reopened = exercise(binary, large, [probe])[0]
        assert reopened["edges"] == live and reopened["head"] == compact["head"]
        print(f'Passed. {initial["rows"]:,} events -> {compact["rows"]:,} live edges, '
              f'{initial["bytes"]:,} -> {compact["bytes"]:,} bytes. All {n:,} keys checked.')

        # A corrupted copy must fail before serving any response.
        ftm = large/"graph.ftm"
        with ftm.open("r+b") as f:
            f.seek(-1, 2)
            last = f.read(1)
            f.seek(-1, 2)
            f.write(bytes([last[0] ^ 1]))
        bad = subprocess.run([binary, large], input=json.dumps(get)+"\n",
                             text=True, capture_output=True, timeout=30)
        assert bad.returncode != 0 and not bad.stdout and "digest mismatch" in bad.stderr
        print("Corrupt timeline rejected on reopen.")


if __name__ == "__main__":
    main(str(Path(sys.argv[1]).resolve()))
