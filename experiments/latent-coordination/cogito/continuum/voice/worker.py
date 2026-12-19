"""Private, local, newline-delimited pipe for the existing speech models."""
import base64
import importlib.util
import json
import os
from pathlib import Path
import sys


VOICES = {"atlas": "am_michael", "lumen": "af_heart", "nova": "af_nova"}
streams = {}


class English:
    """Resident models shared under the existing single worker slot."""

    def __init__(self, directory):
        import onnxruntime as ort
        import sherpa_onnx
        config = ort.SessionOptions()
        config.intra_op_num_threads = 1
        config.inter_op_num_threads = 1
        self.detector = ort.InferenceSession(
            str(directory / "silero_vad.onnx"), config, providers=["CPUExecutionProvider"])
        path = directory / "sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8"
        self.asr = sherpa_onnx.OfflineRecognizer.from_transducer(
            encoder=str(path / "encoder.int8.onnx"), decoder=str(path / "decoder.int8.onnx"),
            joiner=str(path / "joiner.int8.onnx"), tokens=str(path / "tokens.txt"),
            num_threads=4, model_type="nemo_transducer")

    def decode(self, samples):
        stream = self.asr.create_stream()
        stream.accept_waveform(16000, samples)
        self.asr.decode_stream(stream)
        return stream.result.text.strip()


class EnglishTurn:
    """Per-stream detector state. The fast model supplies previews only."""

    def __init__(self, models, preview):
        import numpy as np
        self.models = models
        self.preview = preview
        self.h = np.zeros((2, 1, 64), dtype=np.float32)
        self.c = np.zeros_like(self.h)
        self.pcm = bytearray()
        self.cursor = self.last_voice = self.votes = 0
        self.voiced = False

    @property
    def silence_ms(self):
        return (len(self.pcm) - self.last_voice) // 32

    def detect(self, flush=False):
        import numpy as np
        # The pinned Silero model consumes new 32 ms windows, independent of HTTP batching.
        # Right padding on flush does not count toward turn duration.
        while self.cursor + 1024 <= len(self.pcm) or (flush and self.cursor < len(self.pcm)):
            block = self.pcm[self.cursor:self.cursor + 1024]
            self.cursor += len(block)
            x = np.frombuffer(block.ljust(1024, b"\0"), dtype="<i2").astype(np.float32) / 32768
            prob, self.h, self.c = self.models.detector.run(
                None, {"x": x.reshape(1, -1), "h": self.h, "c": self.c})
            active = prob.item() >= (0.35 if self.voiced else 0.5)
            self.votes = ((self.votes << 1) | int(active)) & 31
            if active:
                self.last_voice = self.cursor
                if self.votes.bit_count() >= 3:
                    self.voiced = True

    def feed(self, pcm):
        self.pcm.extend(pcm)
        self.detect()
        text = self.preview.feed(pcm)
        return text if self.voiced else ""

    def finish(self):
        import numpy as np
        self.detect(flush=True)
        if not self.voiced:
            return ""
        samples = np.frombuffer(self.pcm, dtype="<i2").astype(np.float32) / 32768
        return self.models.decode(samples)


def initialize():
    primary, fallback = map(Path, sys.argv[1:3])
    source = primary if (primary / "speech.py").is_file() else fallback
    if not (source / "speech.py").is_file():
        raise RuntimeError("Set COGITAMUS to a checkout containing lab/talk")
    sys.path.insert(0, str(source.resolve()))
    if source == primary:
        from assets import prepare
        prepare(download=False)
    import speech
    if source == fallback:
        speech.ASSETS = Path(os.getenv("COGITAMUS_VOICE_DIR", "~/.cache/cogitamus/voice-v1")).expanduser()
        if not all((speech.ASSETS / name).is_file() for name in (
                "tokens.txt", "encoder.onnx", "decoder.onnx", "joiner.onnx",
                "kokoro.onnx", "voices.bin")):
            raise RuntimeError("Missing local models in COGITAMUS_VOICE_DIR")
    model = speech.Speech()
    if "--streaming" not in sys.argv[3:]:
        for voice in VOICES.values():
            model.say("Hello.", voice)
    # Reuse the established streaming VAD and transducer. The two speech.py
    # modules have distinct names so the existing batch adapter stays intact.
    live_path = Path(os.getenv("COGITO_LIVE_SPEECH", fallback.parent / "live" / "speech.py"))
    if not live_path.is_file():
        if "--streaming" in sys.argv[3:]:
            raise RuntimeError("Set COGITO_LIVE_SPEECH to the local live/speech.py")
        # A deployment containing only the original batch adapter can still
        # use Transcribe and Speak. Feed will return an error.
        return model, None
    spec = importlib.util.spec_from_file_location("live_speech", live_path)
    live = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(live)
    stream = live.Stream(model)
    stream.feed(bytes(32000))
    stream.finish()
    directory = os.getenv("COGITAMUS_SPEECH_MODELS")
    if directory and "--streaming" in sys.argv[3:]:
        import numpy as np
        models = English(Path(directory))
        turn = EnglishTurn(models, live.Stream(model))
        turn.feed(bytes(32000))
        turn.finish()
        models.decode(np.zeros(16000, dtype=np.float32))
        return model, lambda engine: EnglishTurn(models, live.Stream(engine))
    return model, live.Stream


def handle(model, req):
    if req["op"] == "discard":
        streams.pop(req["id"], None)
        return {}
    if req["op"] == "feed":
        if Stream is None:
            return {"error": "Set COGITO_LIVE_SPEECH to the local live/speech.py"}
        for old in req.get("expired", ()):
            streams.pop(old, None)
        key = req["id"]
        turn = Stream(model) if req.get("begin") else streams.pop(key)
        text = turn.feed(base64.b64decode(req.get("pcm", ""), validate=True))
        if req.get("final"):
            text = turn.finish()
        else:
            streams[key] = turn
        return {"text": text, "voiced": turn.voiced, "quietMS": turn.silence_ms}
    if req["op"] == "listen":
        return {"text": model.listen(base64.b64decode(req["pcm"], validate=True))}
    if req["op"] == "say":
        wav = model.say(req["text"], VOICES[req["mind"]])
        return {"wav": base64.b64encode(wav).decode("ascii")}
    raise ValueError("Unknown operation")


try:
    engine, Stream = initialize()
except (Exception, SystemExit) as exc:
    print(json.dumps({"error": f"Check VOICE_PYTHON and local speech assets. {exc}"}))
    sys.exit(1)
print('{"ready":true}')
for line in sys.stdin.buffer:
    try:
        print(json.dumps(handle(engine, json.loads(line))))
    except Exception:
        # Do not propagate a transcript or recording through an error message.
        print('{"error":"Unable to process this audio turn"}')
    finally:
        del line
