"""Export fixed-size batches of structured decisions for on-device profiling."""

import argparse
import json
from pathlib import Path

import numpy as np
import torch

from study import Pruned, Ranker, World, draw, oracle


def load(checkpoint):
    state = torch.load(checkpoint, map_location="cpu", weights_only=True)
    direct = Ranker(state["direct"])
    world = World(state["width"])
    direct.load_state_dict(state["ranker"])
    world.load_state_dict(state["world"])
    return direct.eval(), world.eval()


def fixtures():
    # A fresh CPU split, with only unique winners to avoid precision-sensitive ties in ground truth.
    x = draw(4096, "cpu", torch.Generator().manual_seed(8441), True)
    _, values = oracle(x)
    chosen = ((values == values.amax(-1, keepdim=True)).sum(-1) == 1).nonzero().flatten()[:1024]
    return x[chosen], values[chosen].argmax(-1)


@torch.no_grad()
def export_model(net, name, out, skip, fp32=False):
    net.eval()
    x, targets = fixtures()
    pred = torch.cat([net(t) for t in x.split(32)]).argmax(-1)
    fixture = {"inputs": x.int().tolist(), "picks": pred.tolist(), "targets": targets.tolist()}
    (out / f"{name}.json").write_text(json.dumps(fixture, separators=(",", ":")) + "\n")
    print(name, "correct", int((pred == targets).sum()), "of", len(pred), flush=True)
    if skip:
        return
    convert_model(net, x[:1], out / f"{name}.mlpackage", fp32)


@torch.no_grad()
def convert_model(net, x, destination, fp32=False):
    """Use the same arithmetic for a single decision and a tensor of independent rows."""
    import coremltools as ct

    traced = torch.jit.trace(net.eval(), x)
    model = ct.convert(
        traced,
        inputs=[ct.TensorType(name="candidates", shape=(len(x), 3, 32), dtype=np.float32)],
        outputs=[ct.TensorType(name="scores", dtype=np.float32)],
        convert_to="mlprogram",
        minimum_deployment_target=ct.target.iOS17,
        compute_precision=ct.precision.FLOAT32 if fp32 else ct.precision.FLOAT16,
        skip_model_load=True,
    )
    model.short_description = "Rank three synthetic Fari proposals over a three-move horizon."
    model.input_description["candidates"] = (
        "Per voice, 8 current flags, 8 prerequisites, 8 gains and 8 losses."
    )
    model.output_description["scores"] = (
        "Three predicted utilities. Highest score wins. No authority to act."
    )
    model.save(str(destination))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--names", nargs="+", default=["direct", "full", "beam"])
    parser.add_argument("--fp32", action="store_true")
    parser.add_argument("--fixtures-only", action="store_true")
    args = parser.parse_args()
    args.out.mkdir(exist_ok=True)
    torch.set_num_threads(1)
    ranker, world = load(args.checkpoint)
    for name in args.names:
        export_model(
            {"direct": ranker, "full": world, "beam": Pruned(world)}[name],
            name,
            args.out,
            args.fixtures_only,
            args.fp32,
        )
