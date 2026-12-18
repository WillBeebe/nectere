"""Six speaker-disjoint folds. The test microphone never fits the vocabulary."""
import hashlib
import os
import subprocess
from pathlib import Path

import torch
from torch.nn import functional as F

from ear import STEPS, BANDS, read_pcm, features, fit_book, encode, decode, reader

SEED = 10469
NAMES = ['george', 'jackson', 'lucas', 'nicolas', 'theo', 'yweweler']
REV = '26eb9aaf76e81b692f806f9140c2d2777410d7a1'
EPOCHS = 26


def corpus():
    fsdd = Path(os.environ['FSDD'])
    assert subprocess.check_output(['git', '-C', fsdd, 'rev-parse', 'HEAD'], text=True).strip() == REV
    spectra, seen = [], set()
    for speaker in NAMES:
        for d in range(10):
            for n in range(50):
                name = f'{d}_{speaker}_{n}.wav'
                pcm = read_pcm(fsdd/'recordings'/name)
                h = hashlib.sha256(pcm).digest()
                assert h not in seen, name
                seen.add(h)
                x = features(pcm)
                if x is None:
                    raise ValueError(f'No speech in {name}')
                spectra.append(x)
    print('Unique human recordings', len(seen), flush=True)
    return torch.stack(spectra).reshape(6, 500, STEPS, BANDS)


def augment(x):
    # Vary vocal tract scale and word boundaries. Keep evaluation deterministic.
    n = len(x)
    affine = torch.eye(2, 3).expand(n, -1, -1).clone()
    affine[:, 0, 0].uniform_(.90, 1.10)
    affine[:, 1, 1].uniform_(.85, 1.18)
    affine[:, 0, 2].uniform_(-.10, .10)
    affine[:, 1, 2].uniform_(-.13, .13)
    grid = F.affine_grid(affine, x[:, None].size(), align_corners=False)
    x = F.grid_sample(x[:, None], grid, padding_mode='border', align_corners=False)[:, 0]
    return x + .07 * torch.randn_like(x) + .12 * torch.randn(n, 1, BANDS)


def fit(x, labels, book, classes=10):
    model = reader(classes)
    opt = torch.optim.AdamW(model.parameters(), lr=.003)
    schedule = torch.optim.lr_scheduler.CosineAnnealingLR(opt, EPOCHS, eta_min=.00015)
    for _ in range(EPOCHS):
        for i in torch.randperm(len(x)).split(96):
            batch = decode(encode(augment(x[i]), book), book)
            loss = F.cross_entropy(model(batch), labels[i])
            opt.zero_grad()
            loss.backward()
            opt.step()
        schedule.step()
    return model.eval()


def choose_threshold(probs, y):
    # Reject uncertain and out-of-range replies. Choose only on calibration speech.
    s, pred = probs.max(-1)
    good = (y >= 1) & (y <= 7)
    def utility(t):
        accept = (pred >= 1) & (pred <= 7) & (s >= t)
        right = accept & (pred == y) & good
        return int(right.sum()) - 6 * int((accept & ~right).sum())
    return max([.6, .7, .8, .85, .9, .95, .97, .99], key=utility)


def main():
    torch.set_num_threads(2)
    torch.use_deterministic_algorithms(True)
    data = corpus()
    labels = torch.arange(10).repeat_interleave(50)
    for k, speaker in enumerate(NAMES):
        dev = (k + 1) % 6
        train = [i for i in range(6) if i not in (dev, k)]
        x = data[train].flatten(0, 1)
        torch.manual_seed(SEED + k)
        book = fit_book(x)
        net = fit(x, labels.repeat(len(train)), book)
        with torch.inference_mode():
            dev_data = decode(encode(data[dev], book), book)
            threshold = choose_threshold(net(dev_data).softmax(-1), labels)
            state = {'book':book, 'weights':net.state_dict(), 'threshold':threshold,
                     'test':speaker, 'calibration':NAMES[dev]}
            torch.save(state, Path(os.environ['FOLDS'])/f'{speaker}.pt')
            print('fit', speaker, 'threshold', threshold, flush=True)
    print('Done. Score separately using the Fari bridge.', flush=True)


if __name__ == '__main__':
    main()
