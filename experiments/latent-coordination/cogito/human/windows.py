"""Replay human recordings inside simulated 1.6 s capture windows."""
import json
import os
from collections import Counter
from pathlib import Path

import numpy as np
import torch

from ear import ROOT, RATE, CAPTURE_FRAMES, STEPS, BANDS, read_pcm, features, load, encode, decode
from pipeline import AudioWire
from train import NAMES

SAMPLES = CAPTURE_FRAMES
SEED = 7903


def windows(pcm, rng):
    word = np.frombuffer(pcm, '<i2')[:SAMPLES].astype(float)
    start = rng.integers(min(RATE//2, SAMPLES-len(word))+1)
    gain = rng.uniform(.35, .90) * 32767 / np.max(np.abs(word))
    word *= gain
    noise = rng.normal(0, 1, SAMPLES)
    rms = np.sqrt((word**2).mean())
    window = np.zeros(SAMPLES)
    window[start:start+len(word)] = word
    yield 'quiet', window
    yield 'white_30dB', window + noise * rms / 10**1.5
    yield 'white_20dB', window + noise * rms / 10
    yield 'noise_only', noise * rms / 10


@torch.inference_mode()
def evaluate():
    rng = np.random.default_rng(SEED)
    totals = {}
    wire = AudioWire()
    try:
        for name in NAMES:
            book, ear, threshold = load(Path(os.environ['FOLDS'])/f'{name}.pt')
            data = {}
            for digit in range(10):
                for n in range(50):
                    pcm = read_pcm(Path(os.environ['FSDD'])/'recordings'/f'{digit}_{name}_{n}.wav')
                    for case, x in windows(pcm, rng):
                        raw = np.rint(x.clip(-32768,32767)).astype('<i2').tobytes()
                        for method in ('original', 'gated'):
                            key = f'{method}_{case}'
                            data.setdefault(key, []).append(features(raw, capture=method == 'gated'))
            labels = torch.arange(10).repeat_interleave(50)
            for case, xs in data.items():
                found = torch.tensor([x is not None for x in xs])
                spectra = torch.stack([x if x is not None else torch.zeros(STEPS, BANDS) for x in xs])
                codes = wire.batch(encode(spectra, book))
                scores, guess = ear(decode(codes, book)).softmax(-1).max(-1)
                accepted = found & (scores >= threshold) & (guess >= 1) & (guess <= 7)
                row = Counter(windows=len(xs), detected=int(found.sum()), accepted=int(accepted.sum()))
                if not case.endswith('noise_only'):
                    row.update(correct=int((found & (guess == labels)).sum()),
                               accepted_correct=int((accepted & (guess == labels)).sum()))
                totals.setdefault(case, Counter()).update(row)
    finally:
        wire.close()
    return totals


if __name__ == '__main__':
    report = dict(seed=SEED, samples=SAMPLES, snr_reference='RMS of the unpadded clip capped at 1.6 s',
                  totals=evaluate())
    output = json.dumps(report, indent=2)
    print(output)
    (ROOT/'windows.json').write_text(output + '\n')
