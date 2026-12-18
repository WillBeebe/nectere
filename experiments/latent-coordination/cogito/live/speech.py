"""Resident CPU speech adapters. No devices, recording files or network access."""
from collections import deque
import ctypes as ct
import io
from pathlib import Path
import re
import threading
import wave

import numpy as np
import onnxruntime as ort
import sherpa_onnx
import webrtcvad
from kokoro_onnx import Kokoro

ASSETS = Path.home() / "Library/Caches/mothers/voice-v1"
IN_RATE, OUT_RATE = 16000, 24000
FRAME_MS = 20
FRAME = IN_RATE * FRAME_MS // 1000
_LEAD = np.zeros(IN_RATE // 10, dtype=np.float32)
_TAIL = np.zeros(9600, dtype=np.float32)
_FILTER = np.sinc(np.arange(-48, 49) * .31) * np.hamming(97)


def input_pcm(wav_bytes: bytes) -> bytes:
    """Convert complete mono 16/24 kHz PCM16 WAV fixtures to raw ASR input."""
    with wave.open(io.BytesIO(wav_bytes)) as wav:
        rate = wav.getframerate()
        if (wav.getsampwidth(), wav.getnchannels()) != (2, 1) or rate not in (IN_RATE, OUT_RATE):
            raise ValueError("Expected a 16 or 24 kHz mono PCM16 WAV")
        raw = wav.readframes(wav.getnframes())
        if len(raw) != 2 * wav.getnframes():
            raise ValueError("Truncated WAV")
    if rate == IN_RATE or not raw:
        return raw
    # Same 24 -> 48 -> 16 kHz low-pass conversion as ../talk/dialogue.py.
    data = np.frombuffer(raw, dtype="<i2")
    padded = np.zeros(2 * len(data))
    padded[::2] = data
    filtered = np.convolve(padded, 2 * _FILTER / _FILTER.sum(), mode="full")
    out = filtered[48:48 + len(padded):3]
    return np.rint(np.clip(out, -32768, 32767)).astype("<i2").tobytes()


def phrases(text: str, max_words: int = 8):
    """Split ready text into bounded natural phrases, preserving word order."""
    if max_words < 1:
        raise ValueError("max_words must be positive")
    current = []
    for word in text.split():
        current.append(word)
        if (len(current) >= max_words or re.search(r'[.!?;:,…][”"’)]*$', word)):
            yield " ".join(current)
            current = []
    if current:
        yield " ".join(current)


class Stream:
    """One turn. Feed new samples exactly once, then finish or discard on cancel."""

    def __init__(self, engine):
        self._engine = engine
        self._lock = threading.Lock()
        self._vad = webrtcvad.Vad(2)
        self._votes = deque(maxlen=10)
        self._residual = b""
        self.voiced = False
        self.silence_ms = 0
        self.partial = ""
        with engine._listen_lock:
            self._stream = engine._asr.create_stream()
            self._stream.accept_waveform(IN_RATE, _LEAD)

    def _decode(self, samples, final=False):
        model = self._engine._asr
        stream = self._stream
        with self._engine._listen_lock:
            stream.accept_waveform(IN_RATE, samples)
            if final:
                stream.input_finished()
            while model.is_ready(stream):
                model.decode_stream(stream)
            return model.get_result(stream).strip().lower() if self.voiced else ""

    def feed(self, pcm_bytes: bytes) -> str:
        """Accept any number of whole 16 kHz LE PCM16 samples. Return the latest hypothesis."""
        with self._lock:
            if self._stream is None:
                raise RuntimeError("Turn already finished")
            if len(pcm_bytes) % 2:
                raise ValueError("Expected whole PCM16 samples")
            if not pcm_bytes:
                return self.partial
            # Residual bytes are for the 20 ms VAD only. ASR sees the entire new block once.
            frames = self._residual + bytes(pcm_bytes)
            width = FRAME * 2
            end = len(frames) // width * width
            for i in range(0, end, width):
                raw = frames[i:i + width]
                active = (self._vad.is_speech(raw, IN_RATE) and
                          np.frombuffer(raw, dtype="<i2").std() > 0.002 * 32768)
                self._votes.append(bool(active))
                self.voiced = self.voiced or sum(self._votes) >= 5
                self.silence_ms = 0 if active else self.silence_ms + FRAME_MS
            self._residual = frames[end:]
            samples = np.frombuffer(pcm_bytes, dtype="<i2").astype(np.float32) / 32768
            self.partial = self._decode(samples)
            return self.partial

    def finish(self) -> str:
        """Flush only right context. Never decode the original audio a second time."""
        with self._lock:
            if self._stream is None:
                raise RuntimeError("Turn already finished")
            try:
                if self.voiced:
                    self.partial = self._decode(_TAIL, final=True)
                return self.partial
            finally:
                self._stream = None
                self._residual = b""


class _QuickVoice:
    """Optional formant voice from Mothers' local eSpeak NG library. Never use a device."""

    def __init__(self):
        import espeakng_loader
        self.lib = espeakng_loader.load_library()
        if self.lib is None:
            raise RuntimeError("eSpeak NG is unavailable")
        init = self.lib.espeak_Initialize
        init.argtypes = [ct.c_int, ct.c_int, ct.c_char_p, ct.c_int]
        # 2 = AUDIO_OUTPUT_SYNCHRONOUS. Buffer callback only, no audio playback.
        self.rate = init(2, 20, str(espeakng_loader.get_data_path()).encode(), 0)
        self.lib.espeak_SetVoiceByName.argtypes = [ct.c_char_p]
        if self.rate <= 0 or self.lib.espeak_SetVoiceByName(b"en-us") != 0:
            raise RuntimeError("Could not load eSpeak NG voice")
        callback = ct.CFUNCTYPE(ct.c_int, ct.POINTER(ct.c_short), ct.c_int, ct.c_void_p)
        self._receive = callback(self._collect)
        self.lib.espeak_SetSynthCallback.argtypes = [callback]
        self.lib.espeak_SetSynthCallback.restype = None
        self.lib.espeak_SetSynthCallback(self._receive)
        self.lib.espeak_Synth.argtypes = [ct.c_char_p, ct.c_size_t, ct.c_uint, ct.c_int,
                                         ct.c_uint, ct.c_uint, ct.c_void_p, ct.c_void_p]

    def _collect(self, data, count, events):
        if data and count > 0:
            self._parts.append(ct.string_at(data, count * 2))
        return 0

    def render(self, text):
        encoded = text.encode("utf-8")
        self._parts = []
        try:
            # Input is plain UTF-8 only. No SSML or embedded phoneme directives.
            result = self.lib.espeak_Synth(encoded, len(encoded)+1, 0, 1, 0, 1, None, None)
            if result or not self._parts:
                raise RuntimeError("eSpeak NG generated no audio")
            source = np.frombuffer(b"".join(self._parts), dtype=np.int16)
        finally:
            self._parts = []
        if not source.any():
            raise ValueError("Silent speech output")
        positions = np.arange(0, len(source), self.rate / OUT_RATE)
        return np.rint(np.interp(positions, np.arange(len(source)), source)).astype("<i2").tobytes()


_quick = None
_quick_lock = threading.Lock()


def _quick_speech(text):
    # Native callback and voice selection are process-global. The phonemizer
    # bundled with Kokoro initializes a separate private copy of the library.
    global _quick
    with _quick_lock:
        if _quick is None:
            _quick = _QuickVoice()
        return _quick.render(text)


class Speech:
    """Share the resident models between turns. Keep one Stream per active listener."""

    def __init__(self, assets=ASSETS):
        assets = Path(assets)
        ort.disable_telemetry_events()
        opts = ort.SessionOptions()
        opts.enable_cpu_mem_arena = False
        opts.intra_op_num_threads = 3
        opts.inter_op_num_threads = 1
        opts.log_severity_level = 3
        opts.add_session_config_entry("session.intra_op.allow_spinning", "0")
        session = ort.InferenceSession(str(assets / "kokoro.onnx"), sess_options=opts,
                                       providers=["CPUExecutionProvider"])
        self._tts = Kokoro.from_session(session, str(assets / "voices.bin"))
        self._asr = sherpa_onnx.OnlineRecognizer.from_transducer(
            tokens=str(assets / "tokens.txt"), encoder=str(assets / "encoder.onnx"),
            decoder=str(assets / "decoder.onnx"), joiner=str(assets / "joiner.onnx"),
            num_threads=2, sample_rate=IN_RATE, feature_dim=80, provider="cpu")
        self._listen_lock = threading.Lock()
        self._say_lock = threading.Lock()
        self._styles = {}

    def stream(self) -> Stream:
        return Stream(self)

    def warmup(self):
        """Optional startup work. No cached speech or transcript returned to clients."""
        self.synthesize("Ready.")
        turn = self.stream()
        turn.feed(bytes(IN_RATE * 2))
        turn.finish()

    def synthesize(self, text: str, voice: str = "af_heart") -> bytes:
        """Render a single ready phrase to raw mono 24 kHz LE PCM16, without a WAV header."""
        if not text.strip() or "\x00" in text:
            raise ValueError("Expected non-empty speech text without NUL")
        if voice == "espeak":
            return _quick_speech(text)
        language = "en-gb" if voice.startswith("b") else "en-us"
        with self._say_lock:
            if voice not in self._styles:
                if voice not in self._tts.get_voices():
                    raise ValueError("Unknown voice")
                self._styles[voice] = self._tts.get_voice_style(voice)
            samples, rate = self._tts.create(text, voice=self._styles[voice], lang=language)
        if rate != OUT_RATE or not np.isfinite(samples).all() or not np.any(samples):
            raise ValueError("Invalid speech output")
        return np.rint(np.clip(samples, -1, 1) * 32767).astype("<i2").tobytes()

    def chunks(self, text: str, voice: str = "af_heart", chunk_ms: int = 40):
        """Generate a phrase only as needed. Closing the iterator skips all future phrases."""
        if not isinstance(chunk_ms, int) or not 1 <= chunk_ms <= 1000:
            raise ValueError("chunk_ms must be an integer from 1 through 1000")
        width = 2 * OUT_RATE * chunk_ms // 1000
        for phrase in phrases(text):
            pcm = self.synthesize(phrase, voice)
            for start in range(0, len(pcm), width):
                yield pcm[start:start + width]

    def pronunciation(self, name):
        with self._say_lock:
            phones = self._tts.tokenizer.phonemize(name, lang="en-us")
        return phones.translate(str.maketrans("", "", "ˈˌː "))
