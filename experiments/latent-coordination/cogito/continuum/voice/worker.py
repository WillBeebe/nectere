"""Private, local, newline-delimited pipe for the existing speech models."""
import base64
import importlib.util
import json
import os
from pathlib import Path
import sys


VOICES = {"atlas": "am_michael", "lumen": "af_heart", "nova": "af_nova"}
streams = {}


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
