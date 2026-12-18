"""An isolated spoken digit becomes 32 16-bit Fari tokens. No transcript."""
import wave
from pathlib import Path

import numpy as np
import torch
from torch import nn

ROOT = Path(__file__).resolve().parent
RATE, STEPS, BANDS = 8000, 32, 24
CAPTURE_FRAMES = int(1.6 * RATE)
WINDOW = np.hanning(200).astype('f')
EDGES = 700 * np.expm1(np.linspace(np.log1p(65/700), np.log1p(3900/700), BANDS+2))
HZ = np.fft.rfftfreq(256, 1/RATE)[:, None]
a, b, c = EDGES[:-2], EDGES[1:-1], EDGES[2:]
MEL = np.maximum(0, np.minimum((HZ-a)/(b-a), (c-HZ)/(c-b))).astype('f')


def read_pcm(path):
    with wave.open(str(path), 'rb') as w:
        if (w.getnchannels(), w.getframerate(), w.getsampwidth()) != (1, RATE, 2):
            raise ValueError('Expected mono 8 kHz PCM16 WAV')
        return w.readframes(w.getnframes())


def capture_features(raw):
    """Center short clips in the same window as a browser recording."""
    n = len(raw) // 2
    if len(raw) % 2 or not 640 <= n <= CAPTURE_FRAMES:
        return None
    missing = CAPTURE_FRAMES - n
    start = 2 * (missing // 2)
    return features(bytes(start) + raw + bytes(2*missing - start), capture=True)


def features(raw, *, capture=False):
    """Trim low energy margins, then normalize a complete word in time."""
    x = np.frombuffer(raw, '<i2').astype('f') / 32768
    if len(x) < 640 or len(x) > RATE * 3:
        return None
    frames = np.lib.stride_tricks.sliding_window_view(x, len(WINDOW))[::64]
    energy = (frames**2).mean(1)
    if energy.max() < 0.003**2:
        return None
    cutoff = max(energy.max() * .0015, np.min(energy) * 1.02)
    if capture:
        # A microphone window has room tone around one short word. A trimmed
        # dataset clip may contain only speech, so it cannot estimate this floor.
        floor = np.quantile(energy, .10)
        if energy.max() < 10 * floor:
            return None
        cutoff = max(cutoff, 3 * floor)
    active = np.flatnonzero(energy >= cutoff)
    if len(active) < 4:
        return None
    frames = frames[max(0, active[0]-2):active[-1]+3]
    spec = np.abs(np.fft.rfft(frames * WINDOW, n=256))**2 @ MEL
    y = np.log(np.maximum(spec / spec.max(), 1e-6))
    p = np.linspace(0, len(y)-1, STEPS)
    lo, alpha = p.astype(int), (p % 1)[:, None]
    y = y[lo] * (1-alpha) + y[np.minimum(lo+1, len(y)-1)] * alpha
    y -= .5 * y.mean(0)
    return torch.from_numpy(((y-y.mean()) / (y.std()+1e-6)).astype('f'))


def nearest(x, centers):
    return (centers.square().sum(-1, keepdim=True).transpose(1, 2)
            - 2 * torch.bmm(x, centers.transpose(1, 2))).argmin(-1)


def groups(x):
    # Four nonoverlapping spectral regions. Each has its own 16 prototypes.
    return x.reshape(-1, 4, 6).transpose(0, 1).contiguous()


def fit_book(train):
    data = groups(train)
    centers = data[:, torch.randperm(data.size(1))[:16]].clone()
    for _ in range(24):
        ids = nearest(data, centers)
        for x, idx, table in zip(data, ids, centers):
            count = torch.bincount(idx, minlength=16)
            total = torch.zeros_like(table).index_add_(0, idx, x)
            table.copy_(torch.where(count[:, None] > 0, total / count[:, None].clamp_min(1), table))
    return centers


SHIFTS = torch.arange(4) * 4


def encode(x, centers):
    ids = nearest(groups(x), centers).T
    return (ids << SHIFTS).sum(-1).reshape(*x.shape[:-1])


def decode(tokens, centers):
    ids = (tokens[..., None] >> SHIFTS) & 15
    return centers[torch.arange(4), ids].flatten(-2)


def reader(classes=10):
    layers = []
    for i, j in [(1, 12), (12, 24), (24, 40)]:
        layers.extend([nn.Conv2d(i, j, 3, padding=1, bias=False), nn.BatchNorm2d(j),
                       nn.ReLU(), nn.MaxPool2d(2)])
    return nn.Sequential(nn.Unflatten(1, (1, STEPS)), *layers, nn.Flatten(),
                         nn.Dropout(.25), nn.Linear(4*3*40, classes))


def load(path=ROOT/'ear.pt'):
    state = torch.load(path, map_location='cpu', weights_only=True)
    model = reader(state.get('classes', 10))
    model.load_state_dict(state['weights'])
    return state['book'], model.eval().requires_grad_(False), state['threshold']
