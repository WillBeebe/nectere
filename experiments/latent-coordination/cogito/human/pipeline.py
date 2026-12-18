"""In-memory Fari audio delivery, a frozen Cogitamus listener and phoneme output."""
import base64
import json
import os
import subprocess
import sys
from pathlib import Path

import torch

import ear
from ear import ROOT, capture_features, encode, decode

sys.path.insert(0, str(ROOT.parent / 'lessons'))
import model as lab

CONTEXTS = [[4657, 3478], [13921, 2320], [4657, 3479]]


class Pipe:
    def __init__(self, *args):
        self.proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def send(self, obj):
        self.proc.stdin.write(json.dumps(obj) + '\n')
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError('Local audio worker stopped')
        response = json.loads(line)
        if 'error' in response:
            raise ValueError(response['error'])
        return response

    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=10)
        self.proc.stdout.close()


class AudioWire(Pipe):
    def __init__(self):
        super().__init__(os.environ['BRIDGE'])

    def deliver(self, tokens, wave=False):
        result = self.send(dict(tokens=tokens, wave=wave))
        if tokens != result['tokens']:
            raise ValueError('Fari payload changed')
        return result

    def batch(self, tokens):
        # Bound every transmission to 4096 unsigned tokens.
        return torch.cat([torch.tensor(self.deliver(chunk.tolist())['tokens'])
                          for chunk in tokens.flatten().split(4096)]).reshape(tokens.shape)


def listener():
    return lab.load(lab.HERE/'models'/'109.pt')[2]


def pack(examples):
    # Each teaching triple has 8 * 8 * 3 possible values, so two fit in 16 bits.
    triple = examples @ torch.tensor([24, 3, 1])
    return triple @ torch.tensor([192, 1])


def unpack(packed):
    p = torch.as_tensor(packed).reshape(-1, 2)
    t = torch.stack([p // 192, p % 192], -1)
    return torch.stack([t // 24, t // 3 % 8, t % 3], -1)


def decide(net, lessons, pairs):
    present = torch.ones(lessons.shape[:2], dtype=torch.bool)
    return net(lessons, pairs[None].expand(len(lessons), -1, -1), present).argmax(-1)


class Conversation:
    def __init__(self, speak=True):
        self.book, self.net, self.threshold = ear.load(ROOT/'expanded.pt')
        self.listener = listener()
        self.wire = AudioWire()
        self.phonemes = json.loads((ROOT/'voice/voice-map.json').read_text())
        self.synth = None
        if speak and os.environ.get('SYNTH'):
            self.synth = Pipe(os.environ['SYNTH'], '-B', str(ROOT/'voice.py'), '--pipe')

    def close(self):
        self.wire.close()
        if self.synth:
            self.synth.close()

    def hear(self, pcm):
        x = capture_features(pcm)
        if x is None:
            return None, 0.0, False, []
        tokens = self.wire.deliver(encode(x, self.book).tolist())['tokens']
        # Only recovered 16-bit values cross this boundary into the reader.
        received = decode(torch.tensor([tokens]), self.book)
        score, label = self.net(received).softmax(-1)[0].max(0)
        digit = int(label)
        return (digit if digit < 10 else None), float(score), 1 <= digit <= 7 and float(score) >= self.threshold, tokens

    @torch.inference_mode()
    def listen(self, clips, world):
        if type(world) is not int or not 0 <= world < len(CONTEXTS) or len(clips) != 2:
            raise ValueError('Two clips and a valid lesson set are required')
        lessons = self.wire.deliver(CONTEXTS[world])['tokens']
        digits, scores, accepted, tokens = map(list, zip(*(self.hear(c) for c in clips)))
        result = dict(digits=digits, scores=scores, accepted=accepted, tokens=tokens,
                      lessons=lessons, route=None, voice=None, native=None)
        if not all(accepted):
            return result
        choice = int(decide(self.listener, unpack(lessons), torch.tensor([digits]))[0, 0])
        answer = self.wire.deliver([choice], wave=True)
        route = answer['tokens'][0]
        # Separate the compact route from its speech vocabulary. No speech transcript.
        phones = self.wire.deliver(list(map(ord, self.phonemes[str(route)])))['tokens']
        if self.synth:
            voice = self.synth.send({'phones': phones})['wav']
        else:
            voice = base64.b64encode((ROOT/f'voice/{route}.wav').read_bytes()).decode()
        result.update(route=route, voice=voice, native=answer['wav'], phones=phones,
                      output='phonemes' if self.synth else 'pre-rendered')
        return result
