"""Private eSpeak adapter, one length-prefixed PCM response per text line."""
import json
import struct
import sys

sys.path.insert(0, sys.argv[1])
from speech import _QuickVoice

VOICES = {"atlas": b"en-us", "lumen": b"en-us+f4", "nova": b"en+f3"}


class BoundedVoice(_QuickVoice):
    def _collect(self, data, count, events):
        self.samples += max(0, count)
        if self.samples > self.rate * 40:
            return 1
        return super()._collect(data, count, events)

    def say(self, mind, text):
        self.samples = 0
        if self.lib.espeak_SetVoiceByName(VOICES[mind]) != 0:
            raise ValueError("Voice unavailable")
        pcm = self.render(text)
        if self.samples > self.rate * 40:
            raise ValueError("Too much audio")
        return pcm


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
