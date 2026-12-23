"""Self-contained eSpeak NG adapter, one length-prefixed 24 kHz PCM16 response per JSON line."""
import ctypes as ct
import json
import struct
import sys

import espeakng_loader
import numpy as np

OUT_RATE = 24000
VOICES = {
    "atlas": b"en-us",
    "lumen": b"en-us+f4",
    "nova": b"en+f3",
    "orion": b"en-us+m2",
    "vega": b"en-us+f2",
    "lyra": b"en+f2",
    "cyrus": b"en+m1",
    "echo": b"en-us+f1",
    "solis": b"en-us+m3",
    "kepler": b"en+m3",
    "mira": b"en+f4",
    "zenith": b"en-us+m4",
}


class BoundedVoice:
    def __init__(self):
        self.lib = espeakng_loader.load_library()
        if self.lib is None:
            raise RuntimeError("eSpeak NG is unavailable")
        init = self.lib.espeak_Initialize
        init.argtypes = [ct.c_int, ct.c_int, ct.c_char_p, ct.c_int]
        # 2 = AUDIO_OUTPUT_SYNCHRONOUS (buffer callback only, no audio device).
        self.rate = init(2, 20, str(espeakng_loader.get_data_path()).encode(), 0)
        self.lib.espeak_SetVoiceByName.argtypes = [ct.c_char_p]
        if self.rate <= 0 or self.lib.espeak_SetVoiceByName(b"en-us") != 0:
            raise RuntimeError("Could not load eSpeak NG voice")
        callback = ct.CFUNCTYPE(ct.c_int, ct.POINTER(ct.c_short), ct.c_int, ct.c_void_p)
        self._receive = callback(self._collect)
        self.lib.espeak_SetSynthCallback.argtypes = [callback]
        self.lib.espeak_SetSynthCallback.restype = None
        self.lib.espeak_SetSynthCallback(self._receive)
        self.lib.espeak_Synth.argtypes = [
            ct.c_char_p, ct.c_size_t, ct.c_uint, ct.c_int,
            ct.c_uint, ct.c_uint, ct.c_void_p, ct.c_void_p,
        ]
        self._parts = []
        self.samples = 0

    def _collect(self, data, count, events):
        self.samples += max(0, count)
        if self.samples > self.rate * 40:
            return 1
        if data and count > 0:
            self._parts.append(ct.string_at(data, count * 2))
        return 0

    def say(self, mind, text):
        self.samples = 0
        self._parts = []
        if self.lib.espeak_SetVoiceByName(VOICES[mind]) != 0:
            raise ValueError("Voice unavailable")
        encoded = text.encode("utf-8")
        try:
            # Plain UTF-8 only; no SSML or embedded phoneme directives.
            result = self.lib.espeak_Synth(encoded, len(encoded) + 1, 0, 1, 0, 1, None, None)
            if result or not self._parts:
                raise RuntimeError("eSpeak NG generated no audio")
            if self.samples > self.rate * 40:
                raise ValueError("Too much audio")
            source = np.frombuffer(b"".join(self._parts), dtype=np.int16)
        finally:
            self._parts = []
        if not source.any():
            raise ValueError("Silent speech output")
        if self.rate == OUT_RATE:
            return source.astype("<i2", copy=False).tobytes()
        positions = np.arange(0, len(source), self.rate / OUT_RATE)
        return np.rint(np.interp(positions, np.arange(len(source)), source)).astype("<i2").tobytes()


speaker = BoundedVoice()
for line in sys.stdin.buffer:
    try:
        audio = speaker.say(*json.loads(line))
        sys.stdout.buffer.write(struct.pack("<I", len(audio)))
        sys.stdout.buffer.write(audio)
    except Exception:
        sys.stdout.buffer.write(b"\0" * 4)
    finally:
        del line
        audio = None
