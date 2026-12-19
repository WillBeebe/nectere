"""Export the frozen listener in Go layer order and emit reference logits for tests."""
from pathlib import Path

import torch

from model import HERE, load

net = load(HERE / "models/109.pt")[2]
output = Path(__file__).resolve().parents[4] / "internal/cogitamus/listener.f32"
with output.open("wb") as file:
    for layer in (net.encode[0], net.encode[2], net.decide[0], net.decide[2]):
        for tensor in (layer.weight, layer.bias):
            file.write(tensor.numpy().astype("<f4").tobytes())
q = torch.tensor([[[1, 1], [4, 1], [1, 4], [4, 4], [7, 7]]])
for second_label in (1, 2):
    lessons = torch.tensor([[[[3, 0, 0], [4, 0, 1]], [[0, 3, 0], [0, 4, second_label]]]])
    print(net(lessons, q, torch.ones((1, 2), dtype=torch.bool))[0].tolist())
