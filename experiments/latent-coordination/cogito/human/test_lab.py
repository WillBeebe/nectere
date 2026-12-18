"""Offline checks of the complete voice loop, the codec and the local HTTP API."""
import base64
from http.client import HTTPConnection
import io
import json
import socket
from threading import Thread
import unittest
import wave

import numpy as np
import torch

from ear import ROOT, STEPS
from pair import split_words
from pipeline import CONTEXTS, Conversation, lab, pack, unpack
from server import LocalServer, samples


class VoiceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        torch.set_num_threads(1)
        cls.chat = Conversation()
        cls.addClassCleanup(cls.chat.close)
        cls.pcm = samples()

    def audio(self, encoded, rate, channels):
        with wave.open(io.BytesIO(base64.b64decode(encoded))) as wav:
            self.assertEqual((wav.getframerate(), wav.getnchannels(), wav.getsampwidth()),
                             (rate, channels, 2))
            frames = wav.getnframes()
            self.assertTrue(any(wav.readframes(frames)))
            return frames

    def test_hear_and_reply(self):
        frozen = lab.fingerprint(self.chat.listener)
        self.assertEqual(frozen, json.loads((ROOT/'results.json').read_text())['listener_sha256'])
        same = None
        for k, route in enumerate([2, 1, 0]):
            reply = self.chat.listen(self.pcm, k)
            self.assertEqual(reply['digits'], [3, 7])
            self.assertEqual(reply['accepted'], [True, True])
            self.assertEqual(list(map(len, reply['tokens'])), [STEPS, STEPS])
            same = same or reply['tokens']
            self.assertEqual(same, reply['tokens'])
            self.assertEqual(reply['route'], route)
            self.assertEqual(reply['lessons'], CONTEXTS[k])
            self.assertEqual(self.chat.wire.send({'wav': reply['native']})['tokens'], [route])
            self.assertEqual(self.audio(reply['native'], 32000, 2), 256)
            self.assertGreater(self.audio(reply['voice'], 24000, 1), 6000)
            self.assertEqual(''.join(map(chr, reply['phones'])), self.chat.phonemes[str(route)])
        self.assertEqual(frozen, lab.fingerprint(self.chat.listener))

    def test_four_real_examples(self):
        _, held = lab.worlds()
        teachers = [lab.load(lab.HERE/'models'/f'{seed}.pt')[i]
                    for i, seed in enumerate([263, 587])]
        examples = lab.teach(teachers, lab.traces(held))
        recovered = unpack(self.chat.wire.batch(pack(examples)))
        self.assertTrue(torch.equal(examples, recovered))
        for context in CONTEXTS:
            self.assertIn(context, pack(examples).tolist())

    def test_no_route_on_silence_or_cutoff(self):
        noise = np.random.default_rng(79).normal(0, 1000, 12800).astype('<i2').tobytes()
        for pcm in (b'', bytes(25600), self.pcm[0][:400], noise):
            result = self.chat.listen([pcm, self.pcm[1]], 0)
            self.assertEqual(result['accepted'], [False, True])
            self.assertEqual(result['tokens'][0], [])
            for field in ('voice', 'route', 'native'):
                self.assertIsNone(result[field])
        for invalid in (-1, 3, True, 0.1):
            with self.assertRaises(ValueError):
                self.chat.listen(self.pcm, invalid)

    def test_two_word_capture(self):
        a, b = self.pcm
        pause = bytes(5600)
        separate = split_words((pause+a+pause+b).ljust(48000, b'\0'))
        with torch.inference_mode():
            self.assertEqual([self.chat.hear(w)[0] for w in separate], [3,7])
        for wrong in (b'', a, a+pause+b+pause+a):
            with self.assertRaises(ValueError):
                split_words(wrong.ljust(48000, b'\0'))

    def test_wire_bounds_and_decode(self):
        tokens = [0, 1, 65535, 32768]
        encoded = self.chat.wire.deliver(tokens, wave=True)['wav']
        self.assertEqual(self.chat.wire.send({'wav':encoded})['tokens'], tokens)
        for values in ([], [65536], [None], [-1], [0]*4097):
            with self.assertRaises(ValueError):
                self.chat.wire.send({'tokens':values})
        with self.assertRaises(ValueError):
            self.chat.wire.send({'wav':encoded[:100]})

    def test_local_server(self):
        with LocalServer(0, self.chat) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            def send(body=None, origin=None, path='/listen'):
                conn = HTTPConnection(*server.server_address, timeout=10)
                try:
                    headers = {'Content-Type': 'application/json'}
                    if origin:
                        headers['Origin'] = origin
                    if body is None:
                        conn.request('GET', '/sample', headers=headers)
                    else:
                        conn.request('POST', path, json.dumps(body), headers)
                    r = conn.getresponse()
                    self.assertEqual(r.getheader('Cache-Control'), 'no-store')
                    return r.status, json.loads(r.read())
                finally:
                    conn.close()
            try:
                with socket.create_connection(server.server_address, timeout=10):
                    status, body = send()
                    self.assertEqual(status, 200)
                    self.assertEqual(send(origin='https://example.org')[0], 403)
                    body['world'] = 1
                    self.assertEqual(send(body)[1]['route'], 1)
                    pcm = bytes(4000) + self.pcm[0] + bytes(6000) + self.pcm[1]
                    take = base64.b64encode(pcm.ljust(48000,b'\0')).decode()
                    code, parts = send({'recording':take}, path='/split')
                    self.assertEqual(code, 200)
                    self.assertEqual(send(dict(world=0, **parts))[1]['digits'], [3,7])
                    self.assertEqual(send({'recording':''}, path='/split')[0], 400)
                    for clips in ([], ['AQ==', ''], ['~~~',''], [None,None]):
                        self.assertEqual(send(dict(clips=clips, world=0))[0], 400)
            finally:
                server.shutdown()
                thread.join()


if __name__ == '__main__':
    unittest.main(verbosity=2)
