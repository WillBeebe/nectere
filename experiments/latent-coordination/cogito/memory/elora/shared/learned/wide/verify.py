"""Check that 1,000 independent streams retained every evaluated prompt.

Run in the benchmark directory containing the paired language panels.
"""
import json
from pathlib import Path


def read(name):
    return json.loads(Path(name).read_text())


def verify():
    wide = read("wide_language.json")
    queued = read("language.json")
    assert wide["width"] == 1000 and len(wide["waves"]) == 1
    assert queued["width"] == 100 and len(queued["waves"]) == 10
    assert wide["readers"] == queued["readers"] and wide["writers"] == queued["writers"]
    model = wide["model"]
    assert model["max_seq"] == 1024 and model["clients"] == 1000
    assert model["slots"] == 64 and model["positions"] == 64_000
    wide_wave, = wide["waves"]
    for panel in (wide["pre"], wide_wave["inference"], wide["post"]):
        assert panel["resident"] == len(panel["rows"]) == 1000
        assert all(0 < r["used"] < model["slots"] for r in panel["rows"])
    assert wide["writing"]["resident"] == 100
    targets = [item["target"] for item in wide["readers"]]
    got = wide_wave["keys"]
    base = [key for wave in queued["waves"] for key in wave["keys"]]
    assert len(got) == len(base) == len(targets) == 1000
    same = sum(a == b for a, b in zip(got, base))
    hits = sum(a == b for a, b in zip(got, targets))
    wall = wide_wave["completion_ns"] / 1e9
    ref = queued["waves"][-1]["completion_ns"] / 1e9
    print(dict(resident=1000, selections_matching_queue=same, selected_correctly=hits,
               seconds=wall, queue_seconds=ref, completions_per_second=1000/wall))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    verify()
