"""Run local streaming checks with the cached Mothers voice interpreter. No audio I/O."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from statistics import median
import sys
import time
import unittest
from unittest.mock import patch

from speech import IN_RATE, OUT_RATE, Speech, input_pcm, phrases

DEMO = Path(__file__).resolve().parent.parent / "talk" / "demo"
PACKET = 40 * IN_RATE // 1000 * 2


def fixtures():
    turns = json.loads((DEMO / "trace.json").read_text())["turns"]
    return [(input_pcm((DEMO / f"prompt-{i}.wav").read_bytes()), turn["heard"])
            for i, turn in enumerate(turns)]


def transcribe(engine, raw, width=PACKET):
    partials = []
    start = time.perf_counter_ns()
    stream = engine.stream()
    for i in range(0, len(raw), width):
        text = stream.feed(raw[i:i + width])
        if text and (not partials or partials[-1][1] != text):
            partials.append((min(i+width, len(raw))*500/IN_RATE, text))
    before_finish = time.perf_counter_ns()
    final = stream.finish()
    end = time.perf_counter_ns()
    return dict(text=final, partials=partials, audio_ms=len(raw)*500/IN_RATE,
                feed_ms=(before_finish-start)/1e6, finish_ms=(end-before_finish)/1e6)


class SpeechChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.speech = Speech()
        cls.prompts = fixtures()

    def test_partial_before_finish(self):
        for pcm, target in self.prompts:
            with self.subTest(target=target):
                t = transcribe(self.speech, pcm)
                self.assertEqual(t["text"], target)
                self.assertTrue(t["partials"])
                self.assertLess(t["partials"][0][0], t["audio_ms"])
                self.assertNotEqual(t["partials"][0][1], target)

    def test_two_turns_and_unaligned_vad_frames(self):
        left, right = self.prompts[0], self.prompts[3]
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(transcribe, self.speech, left[0], 886)
            b = pool.submit(transcribe, self.speech, right[0], 1024)
            self.assertEqual(a.result()["text"], left[1])
            self.assertEqual(b.result()["text"], right[1])

    def test_silence_and_finalization(self):
        for sample in [b"\0\0", b"\x12\x12"]:
            st = self.speech.stream()
            with self.assertRaises(ValueError):
                st.feed(b"1")
            self.assertEqual(st.feed(sample * IN_RATE), "")
            self.assertFalse(st.voiced)
            self.assertEqual(st.silence_ms, 1000)
            self.assertEqual(st.finish(), "")
            with self.assertRaises(RuntimeError):
                st.feed(sample)
            with self.assertRaises(RuntimeError):
                st.finish()
        st = self.speech.stream()
        st.feed(self.prompts[2][0])
        st.feed(bytes(2*IN_RATE))
        self.assertTrue(st.voiced)
        self.assertGreaterEqual(st.silence_ms, 550)
        self.assertEqual(st.finish(), self.prompts[2][1])

    def test_phrases_are_lazy_and_cancellable(self):
        text = "In the kitchen. Inside your blue bag."
        self.assertEqual(list(phrases(text)), ["In the kitchen.", "Inside your blue bag."])
        with patch.object(self.speech, "synthesize", return_value=bytes(2000)) as synth:
            stream = self.speech.chunks(text)
            self.assertEqual(len(next(stream)), 1920)
            self.assertEqual(len(next(stream)), 80)
            stream.close()
            synth.assert_called_once_with("In the kitchen.", "af_heart")
        with self.assertRaises(ValueError):
            list(self.speech.chunks(text, chunk_ms=0))

    def test_synthesis(self):
        for voice in ["espeak", "af_heart", "espeak"]:
            packets = list(self.speech.chunks("Your keys.", voice=voice))
            self.assertGreater(len(packets), 1)
            self.assertTrue(all(len(block) == 1920 for block in packets[:-1]))
            self.assertTrue(0 < len(packets[-1]) <= 1920)
            self.assertTrue(any(b"".join(packets)))
            self.assertTrue(self.speech.pronunciation("keys"))
        for text in ("  ", "foo\0bar"):
            with self.assertRaises(ValueError):
                self.speech.synthesize(text)
        with self.assertRaises(ValueError):
            self.speech.synthesize("Ready.", "invalid")


def benchmark():
    t0 = time.perf_counter_ns()
    engine = Speech()
    load_ms = (time.perf_counter_ns()-t0)/1e6
    engine.warmup()
    engine.synthesize("Ready.", voice="espeak")
    clips = fixtures()
    asr = []
    for _ in range(3):
        for pcm, target in clips:
            cpu = time.process_time_ns()
            result = transcribe(engine, pcm)
            result["cpu_ms"] = (time.process_time_ns()-cpu)/1e6
            if result["text"] != target or not result["partials"]:
                raise AssertionError(result)
            asr.append(result)
    def med(items):
        return round(median(items), 3)
    summary = dict(load_ms=round(load_ms, 2),
                   partials_first_pass=[r["partials"] for r in asr[:len(clips)]],
                   asr_turns=len(asr),
                   first_partial_audio_ms=med(r["partials"][0][0] for r in asr),
                   input_audio_ms=med(r["audio_ms"] for r in asr),
                   full_asr_cpu_ms=med(r["cpu_ms"] for r in asr),
                   feed_wall_ms=med(r["feed_ms"] for r in asr),
                   finish_wall_ms=med(r["finish_ms"] for r in asr))
    for voice in ["af_heart", "espeak"]:
        samples = []
        for text in ["Yes.", "In the office.", "Your keys are in the blue bag."]:
            runs = []
            for _ in range(3):
                packets = engine.chunks(text, voice)
                tc, t0 = time.process_time_ns(), time.perf_counter_ns()
                packet = next(packets)
                first_ms = (time.perf_counter_ns()-t0)/1e6
                size = len(packet) + sum(len(chunk) for chunk in packets)
                cpu_ms = (time.process_time_ns()-tc)/1e6
                runs.append((first_ms, size*500/OUT_RATE, cpu_ms))
            first, audio, cpu = zip(*runs)
            samples.append(dict(text=text, first_packet_wall_ms=med(first),
                                audio_ms=med(audio), process_cpu_ms=med(cpu)))
        summary[voice] = samples
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    if sys.argv[1:] == ["--benchmark"]:
        benchmark()
    else:
        unittest.main()
