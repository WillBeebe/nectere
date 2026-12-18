"""An isolated conversation with the native peer."""
import io
import json
import os
from pathlib import Path
import subprocess
import time
import wave

import numpy as np

from english import English

ROOT = Path(__file__).resolve().parent
DEMO = [
    'My keys are in the blue bag.',
    'The blue bag is in the kitchen.',
    'Where are my keys?',
    'Actually, the blue bag is in the office.',
    'Where are my keys?',
    'How do you know?',
]


def samples(wav):
    with wave.open(io.BytesIO(wav)) as reader:
        assert (reader.getsampwidth(),reader.getnchannels()) == (2,1)
        return reader.getframerate(), np.frombuffer(reader.readframes(reader.getnframes()), '<i2')


def input_pcm(wav):
    rate, data = samples(wav)
    if rate == 16000:
        return data.tobytes()
    if rate != 24000:
        raise ValueError('Expected a 24 or 16 kHz clip')
    # Upsample to 48 kHz and decimate to 16 kHz after anti-alias filtering.
    kernel = np.sinc(np.arange(-48,49) * .31) * np.hamming(97)
    padded = np.zeros(2 * len(data))
    padded[::2] = data
    result = np.convolve(padded, 2 * kernel/kernel.sum(), mode='same')[::3]
    return np.rint(np.clip(result,-32768,32767)).astype('<i2').tobytes()


class Dialogue:
    def __init__(self):
        self.lang = English()
        self.turn = 0
        self.updated = time.monotonic()
        self.process = subprocess.Popen([os.environ['TALK_MIND']], text=True,
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        try:
            self.process.stdin.close()
            self.process.wait(timeout=3)
        except (subprocess.TimeoutExpired, BrokenPipeError):
            self.process.kill()
            self.process.wait()
        finally:
            self.process.stdout.close()

    def talk(self, heard, pronunciation=None):
        tokens = self.lang.parse(heard, pronunciation)
        # Only numeric token IDs enter the peer. No ASR, prompts or language model.
        self.process.stdin.write(json.dumps({'tokens':tokens}) + '\n')
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError('Conversation ended')
        packet = json.loads(line)
        if (not packet.get('verified') or packet.get('heard') != tokens
                or packet.get('turn') != self.turn + 1 or not packet.get('root')):
            raise RuntimeError('Could not verify the returned Fari frame')
        text = self.lang.render(packet)
        self.turn = packet['turn']
        self.updated = time.monotonic()
        relations = dict(packet.get('relations') or [])
        facts = [[self.lang.label(k),self.lang.at(v,relations.get(k,0))]
                 for k,v in packet['facts']]
        attributes = [[self.lang.label(k),self.lang.label(v)]
                      for k,v in packet['attributes']]
        return dict(heard=heard, reply=text, tokens=tokens,
                    answer=packet['tokens'], root=packet['root'], verified=True,
                    turn=self.turn, facts=facts, attributes=attributes)
