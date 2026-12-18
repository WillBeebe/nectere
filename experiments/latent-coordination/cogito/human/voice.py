"""Render three local Kokoro replies directly from the listener's route IDs."""
import argparse
import base64
import io
import json
from pathlib import Path
import sys
import wave

import numpy as np
import onnxruntime as ort
from kokoro_onnx import Kokoro

ASSETS = Path.home() / "Library/Caches/mothers/voice-v1"
PHONES = {0: "ɹˈaʊt zˈiəɹoʊ.", 1: "ɹˈaʊt wˌʌn.", 2: "ɹˈaʊt tˈuː."}


def synthesizer():
    ort.disable_telemetry_events()
    ort.set_seed(109)
    options = ort.SessionOptions()
    options.intra_op_num_threads = 3
    options.log_severity_level = 3
    session = ort.InferenceSession(str(ASSETS / "kokoro.onnx"), sess_options=options,
                                   providers=["CPUExecutionProvider"])
    return Kokoro.from_session(session, str(ASSETS / "voices.bin"))


def speak(voice, phones):
    if phones not in PHONES.values() or voice.tokenizer.known(phones) != phones:
        raise ValueError("Unknown phoneme sequence")
    samples, rate = voice.create(phones, voice="af_heart", is_phonemes=True)
    if rate != 24000 or not np.isfinite(samples).all() or not np.any(samples):
        raise ValueError("Invalid voice output")
    pcm = np.rint(np.clip(samples, -1, 1) * 32767).astype("<i2")
    data = io.BytesIO()
    with wave.open(data, "wb") as wav:
        wav.setparams((1, 2, rate, 0, "NONE", "not compressed"))
        wav.writeframes(pcm.tobytes())
    return data.getvalue()


def worker():
    voice = synthesizer()
    for line in sys.stdin:
        try:
            phones = ''.join(map(chr, json.loads(line)["phones"]))
            result = {"wav":base64.b64encode(speak(voice, phones)).decode()}
        except (KeyError, ValueError, TypeError, OverflowError):
            result = {"error":"Invalid speech tokens"}
        print(json.dumps(result), flush=True)


def render(output):
    voice = synthesizer()
    output.mkdir(parents=True, exist_ok=True)
    for route, phones in PHONES.items():
        (output / f"{route}.wav").write_bytes(speak(voice, phones))
    mapping = json.dumps(PHONES, ensure_ascii=False, indent=2)
    (output / "voice-map.json").write_text(mapping + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("outputdir", type=Path, nargs="?")
    parser.add_argument("--pipe", action="store_true")
    args = parser.parse_args()
    if args.pipe:
        worker()
    elif args.outputdir:
        render(args.outputdir)
    else:
        parser.error("Choose an output directory or --pipe")
