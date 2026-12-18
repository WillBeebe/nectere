"""A causal dialogue-act classifier. Each advance consumes 320 fresh 16 kHz samples."""
import math
import torch
from torch import nn
from torch.nn import functional as F

RATE, HOP, WIN, FFT, BANDS = 16000, 320, 400, 512, 40
DILATIONS, WIDTH = (1, 2, 4, 8, 16), 88


def mel_bank():
    hz = torch.linspace(0, RATE/2, FFT//2 + 1)[:,None]
    boundaries = 700*(torch.linspace(math.log1p(60/700), math.log1p(7600/700), BANDS+2).exp()-1)
    low, center, high = boundaries[:-2], boundaries[1:-1], boundaries[2:]
    return torch.minimum((hz-low)/(center-low), (high-hz)/(high-center)).clamp_min(0)


class Listener(nn.Module):
    def __init__(self):
        super().__init__()
        self.register_buffer('window', torch.hann_window(WIN))
        self.register_buffer('bank', mel_bank())
        self.proj = nn.Linear(BANDS, WIDTH)
        self.blocks = nn.ModuleList(nn.Sequential(
            nn.Linear(WIDTH*3, WIDTH), nn.LayerNorm(WIDTH), nn.GELU(), nn.Dropout(0.12)
        ) for _ in DILATIONS)
        self.head = nn.Linear(WIDTH, 7)

    def features(self, windows):
        power = torch.fft.rfft(windows*self.window, n=FFT).abs().square()
        return (torch.log10((power @ self.bank).clamp_min(1e-7))+3.0)/4.0

    def frames(self, audio):
        # Discard a last incomplete 20 ms chunk. No right padding or clip statistics.
        return self.features(F.pad(audio,(WIN-HOP,0)).unfold(-1, WIN, HOP))

    def forward(self, features):
        h = self.proj(features)
        for d, block in zip(DILATIONS, self.blocks):
            taps = F.pad(h, (0,0,2*d,0))
            h = h + block(torch.cat((h, taps[:,d:-d], taps[:,:-2*d]), dim=-1))
        return self.head(h).cumsum(1)/torch.arange(1, h.shape[1]+1)[None,:,None]


class Stream:
    def __init__(self, net):
        assert not net.training
        self.net = net
        self.tail = torch.zeros(WIN-HOP)
        self.history = [torch.zeros(2*d, WIDTH) for d in DILATIONS]
        self.total, self.n = torch.zeros(7), 0

    @torch.inference_mode()
    def advance(self, samples):
        if samples.shape != (HOP,):
            raise ValueError('Expected 320 mono float32 samples')
        feature = self.net.features(torch.cat((self.tail, samples)))
        self.tail.copy_(samples[-(WIN-HOP):])
        h = self.net.proj(feature)
        for d, block, hist in zip(DILATIONS, self.net.blocks, self.history):
            slot = self.n % (2*d)
            taps = torch.cat((h, hist[(self.n-d)%(2*d)], hist[slot]))
            hist[slot].copy_(h)
            h = h + block(taps)
        self.total += self.net.head(h)
        self.n += 1
        return (self.total / self.n).softmax(-1)
