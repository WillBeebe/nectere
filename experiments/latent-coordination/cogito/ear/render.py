"""Write short synthetic mono WAVs to a caller-supplied temporary directory."""
import hashlib
import json
import subprocess
import sys
import wave
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DIGITS = "one two three four five six seven".split()
VOICES = {
    "fit": ["Samantha", "Daniel", "Moira", "Fred", "Eddy (English (US))", "Flo (English (US))",
            "Grandma (English (UK))", "Grandpa (English (UK))"],
    "calibrate": ["Tessa", "Reed (English (US))"],
    "test": ["Rishi", "Karen", "Sandy (English (UK))", "Rocko (English (US))"],
}
UNKNOWN = {
    "fit": [],
    "calibrate": "red light start stop hello read".split(),
    "test": "zero eight nine won to for yes no cancel repeat".split(),
}
RATES = [130, 175, 220]


def synthesize(job):
    for attempt in range(3):
        try:
            return render_one(job)
        except (RuntimeError, subprocess.SubprocessError, wave.Error, EOFError):
            if attempt == 2:
                raise


def render_one(job):
    path, split, voice, speed, word = job
    subprocess.run(["say", "-v", voice, "-r", str(speed), "-o", str(path), "--file-format=WAVE",
                    "--data-format=LEI16@16000", word], check=True, timeout=12)
    return examine(job)


def examine(job):
    path, split, voice, speed, word = job
    with wave.open(str(path)) as f:
        assert (f.getframerate(), f.getnchannels(), f.getsampwidth()) == (16000, 1, 2)
        pcm = f.readframes(f.getnframes())
        if len(pcm) <= 800 or not any(pcm):
            raise RuntimeError('silent or short rendering')
        return dict(file=path.name, split=split, voice=voice, speed=speed, word=word,
                    sha256=hashlib.sha256(pcm).hexdigest(), frames=len(pcm)//2)


def render(directory):
    directory.mkdir(exist_ok=True)
    jobs = []
    for split, voices in VOICES.items():
        for voice in voices:
            for speed in RATES:
                for word in DIGITS + UNKNOWN[split]:
                    jobs.append((directory/f"{len(jobs):04d}.wav", split, voice, speed, word))
    with ThreadPoolExecutor(max_workers=3) as pool:
        rows = list(pool.map(synthesize,jobs))
    seen = {}
    for r in rows:
        owner = seen.setdefault(r["sha256"],r["voice"])
        if owner != r["voice"]:
            raise ValueError(f"Duplicate recordings across voices {owner!r} and {r['voice']!r}")
    (directory/"manifest.json").write_text(json.dumps(rows))
    print(len(rows), "utterances rendered, no identical PCM across voices", file=sys.stderr)


if __name__ == "__main__":
    render(Path(sys.argv[1]))
