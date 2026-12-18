"""Embed the two public synthetic checkpoints in the offline demo."""

import json
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent
BEGIN = '<script type="application/json" id="weights">'
END = "</script>"


def refresh(page):
    with np.load(ROOT / "speaker/speaker.npz", allow_pickle=False) as params:
        speaker = [params[key].tolist() for key in ("w", "b", "v", "c")]
    dialect = json.loads((ROOT / "dialect/model.json").read_bytes())
    document = json.dumps(
        {"speaker": speaker, "dialect": dialect}, separators=(",", ":"), allow_nan=False
    )
    front, rest = page.split(BEGIN, 1)
    _, back = rest.split(END, 1)
    return front + BEGIN + document.replace("<", "\\u003c") + END + back


if __name__ == "__main__":
    path = ROOT / "demo.html"
    path.write_text(refresh(path.read_text()))
