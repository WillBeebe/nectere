"""Refresh phone.html from the frozen world, then check the browser engine in Node."""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

import torch

from export import fixtures, load
from study import oracle

PAGE = Path(__file__).with_name("phone.html")
MARK = '<script type="application/json" id="model">'
ENGINE = '<script id="engine">'


@torch.no_grad()
def build(checkpoint):
    torch.set_num_threads(1)
    _, world = load(checkpoint)
    x, labels = fixtures()
    states, targets = oracle(x)
    # First 12 unique winners with a strictly worse immediate count than greedy.
    # Selecting by the simulator means the chosen examples do not depend on model quality.
    now = states[0].sum(-1)
    hard = now.amax(1) > now.gather(1, labels[:, None]).squeeze(1)
    cases = torch.where(hard)[0][:12].tolist()
    params = world.state_dict()
    if len(cases) != 12 or sum(p.numel() for p in params.values()) != 2521:
        raise ValueError("Expected twelve strict greedy misses and a width-24 transition model")
    data = {
        "weights": {k: v.flatten().tolist() for k, v in params.items()},
        "cases": [{"index": i, "x": x[i].int().tolist()} for i in cases],
        "source_sha256": hashlib.sha256(checkpoint.read_bytes()).hexdigest(),
    }
    page = PAGE.read_text()
    front, rest = page.split(MARK, 1)
    after = rest.split("</script>", 1)[1]
    engine = after.split(ENGINE, 1)[1].split("</script>", 1)[0]
    script = (
        engine
        + """
const [weights, inputs] = JSON.parse(require("fs").readFileSync(0,"utf8"));
const run = makeForward(weights);
console.log(JSON.stringify(inputs.map(x => [Array.from(run(x)), Array.from(exact(x).scores)])));
"""
    )
    checked = subprocess.run(
        ["node", "-e", script],
        text=True,
        input=json.dumps([data["weights"], x.int().tolist()]),
        capture_output=True,
        check=True,
    )
    result = torch.tensor(json.loads(checked.stdout))
    scores = torch.cat([world(t) for t in x.split(32)])
    torch.testing.assert_close(result[:, 1], targets, rtol=0, atol=0)
    torch.testing.assert_close(result[:, 0], scores, rtol=0, atol=0.0001)
    torch.testing.assert_close(result[:, 0].argmax(1), scores.argmax(1))
    raw = json.dumps(data, separators=(",", ":"), allow_nan=False)
    PAGE.write_text(front + MARK + raw + "</script>" + after)
    error = float((result[:, 0] - scores).abs().max())
    print(f"Node matched all {len(x)} picks and exact utilities. Max neural score error {error:g}.")
    print("Embedded zero-based fixture IDs", cases)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path, help="Path to run-109.pt")
    build(parser.parse_args().checkpoint)
