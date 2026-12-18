"""Offline behavior and causality checks. No audio devices or synthesis required."""
import hashlib
import json
from pathlib import Path
import unittest
import torch
from acoustic import HOP, Listener, Stream
from corpus import ACTS, PHRASES, VOICES

HERE = Path(__file__).resolve().parent


class TestAcoustic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        torch.set_num_threads(2)
        torch.manual_seed(913)
        cls.net = Listener().eval()
        if (HERE/'listener.pt').is_file():
            checkpoint = torch.load(HERE/'listener.pt', map_location='cpu', weights_only=True)
            cls.net.load_state_dict(checkpoint['state'])
            assert checkpoint['acts'] == ACTS

    def test_splits(self):
        people = sum(VOICES.values(), [])
        self.assertEqual(len(people),len(set(people)))
        texts = [p.lower() for split in PHRASES.values() for group in split for p in group]
        self.assertEqual(len(texts),len(set(texts)))

    @torch.inference_mode()
    def test_no_future(self):
        samples = torch.randn(HOP*120)*.03
        changed = samples.clone()
        changed[77*HOP:] = 1.
        out = self.net(self.net.frames(torch.stack((samples,changed))))
        torch.testing.assert_close(out[0,:77],out[1,:77],rtol=0,atol=0)

    @torch.inference_mode()
    def test_incremental(self):
        samples = torch.randn(HOP*130)*.03
        stream = Stream(self.net)
        direct = self.net(self.net.frames(samples)[None])[0].softmax(-1)
        steps = torch.stack([stream.advance(hop) for hop in samples.unfold(0,HOP,HOP)])
        torch.testing.assert_close(steps,direct,atol=1e-5,rtol=1e-5)
        with self.assertRaises(ValueError):
            stream.advance(torch.zeros(HOP-1))

    def test_checkpoint(self):
        if not (HERE/'results.json').exists():
            self.skipTest('run training before checking saved data')
        result=json.loads((HERE/'results.json').read_text())
        self.assertEqual(result['sha256'],hashlib.sha256((HERE/'listener.pt').read_bytes()).hexdigest())
        self.assertEqual(sum(p.numel() for p in self.net.parameters()),result['parameters'])
        for split in ('train','dev','test','known_text'):
            data=result[split]
            confusion=data['confusion']
            counts=data['final']
            self.assertEqual(sum(row[i] for i,row in enumerate(confusion[:6])),counts['known_correct'])
            self.assertEqual(sum(confusion[-1][:6]),counts['unknown_accepted'])
            self.assertEqual(sum(sum(row) for row in confusion),counts['known']+counts['unknown'])


if __name__ == '__main__':
    unittest.main()
