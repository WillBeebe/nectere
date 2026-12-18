"""A separate corpus for testing the demo checkpoint, with no new fitting."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile
import wave

import numpy as np
import torch

from ear import ROOT, capture_features, load, encode, decode
from pipeline import AudioWire

SHA = 'cc2a00c1147c2254e9be3fa0f779d8c17421dc349b86366567a8edfa9acd51df'
WORDS = 'zero one two three four five six seven eight nine'.split()
# Centered low-pass FIR before 16 to 8 kHz decimation.
LOWPASS = np.sinc(np.arange(-32, 33) * .45) * np.hamming(65)
LOWPASS /= LOWPASS.sum()


def capture(data):
    with wave.open(io.BytesIO(data)) as wav:
        assert (wav.getframerate(), wav.getsampwidth(), wav.getnchannels()) == (16000, 2, 1)
        pcm = np.frombuffer(wav.readframes(wav.getnframes()), '<i2')
    x = np.convolve(pcm, LOWPASS, mode='same')[::2]
    return capture_features(np.clip(np.rint(x), -32768, 32767).astype('<i2').tobytes())


def corpus(path):
    with path.open('rb') as data:
        if hashlib.file_digest(data, 'sha256').hexdigest() != SHA:
            raise ValueError('Expected the TensorFlow Speech Commands v0.02 test archive')
    with tarfile.open(path) as files:
        for member in files:
            if not member.isfile() or not member.name.endswith('.wav'):
                continue
            name = Path(member.name)
            word = name.parent.name
            if word == '_unknown_':
                # The published test filenames retain the original keyword.
                word = name.name.split('_')[0]
            yield word, capture(files.extractfile(member).read())


@torch.inference_mode()
def evaluate(path, checkpoint):
    torch.set_num_threads(1)
    book, ear, threshold = load(checkpoint)
    words, spectra = zip(*corpus(path))
    assert len(words) == 4890
    keep = torch.tensor([x is not None for x in spectra])
    labels = torch.tensor([WORDS.index(w) if w in WORDS else -1 if w == '_silence_' else -2
                           for w in words])
    wire = AudioWire()
    try:
        received = wire.batch(encode(torch.stack([x for x in spectra if x is not None]), book))
    finally:
        wire.close()
    score, digit = ear(decode(received, book)).softmax(-1).max(-1)
    guess = torch.full_like(labels, -3)
    guess[keep] = digit
    accepted = torch.zeros_like(keep)
    accepted[keep] = (score >= threshold) & (digit >= 1) & (digit <= 7)
    valid = (labels >= 1) & (labels <= 7)
    results = {}
    for group, mask in [('digits', labels >= 0), ('in_range', valid),
                        ('out_of_range', (labels >= 0) & ~valid),
                        ('other_words', labels == -2), ('background', labels == -1)]:
        row = dict(recordings=int(mask.sum()), accepted=int((mask & accepted).sum()))
        if group in ('digits', 'in_range', 'out_of_range'):
            row.update(correct=int(((guess == labels) & mask).sum()),
                       accepted_correct=int(((guess == labels) & mask & accepted).sum()))
        results[group] = row
    return dict(dataset='Speech Commands v0.02 test', sha256=SHA, threshold=threshold,
                checkpoint=checkpoint.name, parameters=sum(p.numel() for p in ear.parameters()),
                ear_sha256=hashlib.sha256(checkpoint.read_bytes()).hexdigest(), groups=results)


if __name__ == '__main__':
    for filename in ('ear.pt', 'expanded.pt'):
        checkpoint = ROOT/filename
        if checkpoint.exists():
            report = json.dumps(evaluate(Path(sys.argv[1]), checkpoint), indent=2)
            (ROOT/f'transfer-{checkpoint.stem}.json').write_text(report + '\n')
            print(report)
