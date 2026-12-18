"""Offline English speech for complete turns. No recording, playback or networking."""
import io
from pathlib import Path
import threading
import wave

import numpy as np
import onnxruntime as ort
import sherpa_onnx
import webrtcvad
from kokoro_onnx import Kokoro

ASSETS = Path.home() / "Library/Caches/mothers/voice-v1"
IN_RATE = 16000
OUT_RATE = 24000


def _has_voice(pcm, samples):
    """Require at least 100 ms of voiced frames above the noise floor."""
    vad = webrtcvad.Vad(2)
    width = IN_RATE // 50  # WebRTC accepts 20 ms frames.
    voiced = 0
    for start in range(0, len(samples) - width + 1, width):
        end = start + width
        if vad.is_speech(pcm[start * 2:end * 2], IN_RATE):
            # Removing each frame's DC bias also rejects stuck microphones.
            if samples[start:end].std() > 0.002:
                voiced += 1
                if voiced >= 5:
                    return True
    return False


class Speech:
    """Keep one local recognizer and synthesizer resident across HTTP requests."""

    def __init__(self):
        ort.disable_telemetry_events()
        ort.set_seed(109)
        opts = ort.SessionOptions()
        opts.enable_cpu_mem_arena = False
        opts.intra_op_num_threads = 3
        opts.inter_op_num_threads = 1
        opts.log_severity_level = 3
        opts.add_session_config_entry("session.intra_op.allow_spinning", "0")
        model = ort.InferenceSession(str(ASSETS / "kokoro.onnx"), sess_options=opts,
                                     providers=["CPUExecutionProvider"])
        self._tts = Kokoro.from_session(model, str(ASSETS / "voices.bin"))
        self._asr = sherpa_onnx.OnlineRecognizer.from_transducer(
            tokens=str(ASSETS / "tokens.txt"), encoder=str(ASSETS / "encoder.onnx"),
            decoder=str(ASSETS / "decoder.onnx"), joiner=str(ASSETS / "joiner.onnx"),
            num_threads=2, sample_rate=IN_RATE, feature_dim=80)
        self._listen_lock = threading.Lock()
        self._say_lock = threading.Lock()

    def listen(self, pcm_bytes: bytes) -> str:
        """Transcribe mono 16 kHz little-endian PCM16. Silence returns an empty string."""
        if len(pcm_bytes) % 2:
            raise ValueError("Expected whole PCM16 samples")
        samples = np.frombuffer(pcm_bytes, dtype="<i2").astype(np.float32) / 32768
        if not _has_voice(pcm_bytes, samples):
            return ""
        # Lift soft speech only after the absolute noise gate has passed.
        peak = np.max(np.abs(samples))
        if peak < 0.2:
            samples *= min(16.0, 0.2 / peak)
        with self._listen_lock:
            stream = self._asr.create_stream()
            # Supply quiet context even when a prepared clip starts at the first syllable.
            stream.accept_waveform(IN_RATE, np.zeros(IN_RATE // 10, dtype=np.float32))
            stream.accept_waveform(IN_RATE, samples)
            # Flush the transducer's trailing context so it can emit the final word.
            stream.accept_waveform(IN_RATE, np.zeros(9600, dtype=np.float32))
            stream.input_finished()
            while self._asr.is_ready(stream):
                self._asr.decode_stream(stream)
            return self._asr.get_result(stream).strip().lower()

    def say(self, text: str, voice: str = "af_heart") -> bytes:
        """Synthesize English text into a mono 24 kHz PCM16 WAV in memory."""
        if not text.strip():
            raise ValueError("Expected non-empty speech text")
        language = "en-gb" if voice.startswith("b") else "en-us"
        with self._say_lock:
            samples, rate = self._tts.create(text, voice=voice, lang=language)
        if rate != OUT_RATE or not np.isfinite(samples).all() or not np.any(samples):
            raise ValueError("Invalid speech output")
        pcm = np.rint(np.clip(samples, -1, 1) * 32767).astype("<i2")
        output = io.BytesIO()
        with wave.open(output, "wb") as wav:
            wav.setparams((1, 2, rate, 0, "NONE", "not compressed"))
            wav.writeframes(pcm.tobytes())
        return output.getvalue()

    def pronunciation(self, name):
        """Sound out a candidate label locally, using the same voice vocabulary."""
        with self._say_lock:
            phones = self._tts.tokenizer.phonemize(name, lang='en-us')
        return phones.translate(str.maketrans('', '', 'ˈˌː '))
