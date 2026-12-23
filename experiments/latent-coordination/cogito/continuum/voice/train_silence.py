"""Train the Cogito neural speech-vs-silence/cough/noise frame classifier.

Generates realistic training and held-out validation audio using:
  - 20 distinct local Kokoro English voices (male/female, US/UK) + lab WAVs
    at 0 dB, -10 dB, -20 dB, -30 dB, -36 dB, clean and with ambient room noise
  - Pure silence, white/pink/brown room noise, HVAC hum
  - Multi-phase human coughs (single, double, triple bouts; close and distant),
    throat clears, heavy breathing/sighs, keyboard clicks, mic pops, door thuds
  - All passed through the exact 16x decaying-peak AGC from lab/input.go!

Trains a compact 2-layer MLP (14 -> 24 -> 1, ~385 float32 weights, ~20 us/frame
in pure NumPy) with Adam and L2 regularization, evaluates on held-out voices and
held-out cough/noise seeds, and prints compact weights for voice/worker.py.
"""
from __future__ import annotations

import json
import math
import os
import wave
from pathlib import Path

import numpy as np
import onnxruntime as ort
import webrtcvad
from kokoro_onnx import Kokoro

IN_RATE = 16000
FRAME_SAMPLES = 320  # 20 ms
VOICE_DIR = Path(os.path.expanduser(os.environ.get("COGITAMUS_VOICE_DIR", "~/.cache/cogitamus/voice-v1")))
LAB_WEB = Path(__file__).resolve().parent.parent / "lab" / "web"

TRAIN_VOICES = [
    "am_michael", "af_heart", "af_nova", "am_adam", "af_bella", "bf_emma",
    "bm_george", "af_sky", "am_echo", "bm_daniel", "bf_alice", "am_onyx",
    "af_sarah", "am_liam", "bf_lily", "bm_lewis",
]
VAL_VOICES = [
    "af_jessica", "am_eric", "bf_isabella", "bm_fable",
]

SENTENCES = [
    "My keys are in the green bag.",
    "Actually the bag is in the car.",
    "Where are my keys?",
    "Put the passport in the top drawer.",
    "Wait, no, I moved it to the kitchen counter.",
    "Tell Atlas and Lumen where the charger is.",
    "Yes.",
    "No.",
    "Where did I leave the spare battery?",
    "The blue folder is on the shelf behind the monitor.",
]


def resample_to_16k(samples: np.ndarray, src_rate: int) -> np.ndarray:
    if src_rate == IN_RATE:
        return samples.astype(np.float32)
    n_out = int(round(len(samples) * IN_RATE / src_rate))
    x_old = np.linspace(0.0, 1.0, len(samples), endpoint=False)
    x_new = np.linspace(0.0, 1.0, n_out, endpoint=False)
    return np.interp(x_new, x_old, samples).astype(np.float32)


def load_wav_16k(path: Path) -> np.ndarray:
    with wave.open(str(path), "rb") as w:
        sr = w.getframerate()
        raw = w.readframes(w.getnframes())
    pcm = np.frombuffer(raw, dtype="<i2").astype(np.float32) / 32768.0
    return resample_to_16k(pcm, sr)


def apply_input_agc(samples: np.ndarray) -> np.ndarray:
    """Exact match of lab/input.go microphone.prepare() 16x decaying-peak AGC."""
    n = (len(samples) // FRAME_SAMPLES) * FRAME_SAMPLES
    i16 = np.clip(np.round(samples[:n] * 32768.0), -32768, 32767).astype(np.int16)
    out = i16.copy()
    peak = 0.0
    for off in range(0, n, FRAME_SAMPLES):
        blk = out[off:off + FRAME_SAMPLES]
        peak *= 0.98
        m = float(np.max(np.abs(blk.astype(np.float64))))
        if m > peak:
            peak = m
        gain = min(16.0, 0.12 * 32768.0 / max(peak, 1.0))
        if gain > 1.0:
            out[off:off + FRAME_SAMPLES] = np.clip(np.round(blk.astype(np.float64) * gain), -32768, 32767).astype(np.int16)
    return out


def pink_noise(rng: np.random.Generator, n: int) -> np.ndarray:
    w = rng.standard_normal(n).astype(np.float32)
    f = np.fft.rfft(w)
    freqs = np.fft.rfftfreq(n, d=1.0 / IN_RATE)
    scale = 1.0 / np.maximum(freqs, 30.0) ** 0.55
    scale[0] = 0.0
    y = np.fft.irfft(f * scale, n=n).astype(np.float32)
    return y / (np.std(y) + 1e-6)


def brown_noise(rng: np.random.Generator, n: int) -> np.ndarray:
    w = rng.standard_normal(n).astype(np.float32)
    f = np.fft.rfft(w)
    freqs = np.fft.rfftfreq(n, d=1.0 / IN_RATE)
    scale = 1.0 / np.maximum(freqs, 40.0) ** 1.0
    scale[0] = 0.0
    y = np.fft.irfft(f * scale, n=n).astype(np.float32)
    return y / (np.std(y) + 1e-6)


def band_shape(rng: np.random.Generator, sig: np.ndarray, lo: float, hi: float) -> np.ndarray:
    f = np.fft.rfft(sig)
    freqs = np.fft.rfftfreq(len(sig), d=1.0 / IN_RATE)
    mask = np.exp(-0.5 * ((freqs - 0.5 * (lo + hi)) / max(80.0, 0.45 * (hi - lo))) ** 2)
    y = np.fft.irfft(f * mask, n=len(sig)).astype(np.float32)
    return y / (np.max(np.abs(y)) + 1e-6)


def synth_cough(rng: np.random.Generator, gain: float = 0.45) -> np.ndarray:
    """Realistic 3-phase human cough (explosive burst + turbulent expiration + decay)."""
    burst_ms = int(rng.integers(25, 65))
    exp_ms = int(rng.integers(90, 240))
    tail_ms = int(rng.integers(40, 120))
    n_b = burst_ms * 16
    n_e = exp_ms * 16
    n_t = tail_ms * 16
    # Phase 1: explosive broadband glottal release
    t1 = np.linspace(0.0, 1.0, n_b, dtype=np.float32)
    env1 = np.maximum(0.0, np.sin(np.pi * t1)) ** 0.5 * np.exp(-2.2 * t1)
    lo1 = float(rng.uniform(250, 700))
    hi1 = float(rng.uniform(2200, 5500))
    b1 = band_shape(rng, rng.standard_normal(n_b).astype(np.float32), lo1, hi1) * env1
    # Optional harsh voiced chest thump (heavily jittered glottal pulse + harmonics)
    f_thump = float(rng.uniform(95, 240))
    phase = np.cumsum(2 * np.pi * (f_thump + rng.normal(0, 28, n_b)) / IN_RATE)
    glottal = (np.sin(phase) + 0.5 * np.sin(2 * phase) + 0.25 * np.sin(3 * phase)).astype(np.float32)
    b1 = b1 + float(rng.uniform(0.10, 0.55)) * glottal * env1

    # Phase 2: turbulent broadband unvoiced expiration (high spectral flatness, broad 500-4500 Hz)
    t2 = np.linspace(0.0, 1.0, n_e, dtype=np.float32)
    env2 = (t2 ** 0.3) * np.exp(-3.2 * t2)
    raw2 = rng.standard_normal(n_e).astype(np.float32)
    b2 = band_shape(rng, raw2, float(rng.uniform(400, 1000)), float(rng.uniform(2800, 6800))) * env2 * float(rng.uniform(0.55, 0.95))
    # Slight raspy modulation (irregular, non-harmonic)
    if rng.random() < 0.5:
        b2 += 0.25 * band_shape(rng, rng.standard_normal(n_e).astype(np.float32), 180, 700) * env2

    # Phase 3: breathy tail
    t3 = np.linspace(0.0, 1.0, n_t, dtype=np.float32)
    env3 = np.exp(-4.5 * t3)
    b3 = band_shape(rng, rng.standard_normal(n_t).astype(np.float32), 700, 5500) * env3 * 0.25

    y = np.concatenate([b1, b2, b3])
    y = y / (np.max(np.abs(y)) + 1e-6) * gain
    return y.astype(np.float32)


def synth_throat_clear(rng: np.random.Generator, gain: float = 0.32) -> np.ndarray:
    """Gravelly double-pulse throat clear (aperiodic + noisy mid-low burst)."""
    dur = int(rng.integers(140, 320)) * 16
    t = np.linspace(0.0, 1.0, dur, dtype=np.float32)
    # Two rough humps
    env = (np.exp(-((t - 0.25) / 0.14) ** 2) + 0.85 * np.exp(-((t - 0.68) / 0.16) ** 2)).astype(np.float32)
    noise = band_shape(rng, rng.standard_normal(dur).astype(np.float32), 200, 3600)
    # Strong jittered low rumble (no clean stable pitch)
    jitter = np.cumsum(2 * np.pi * (float(rng.uniform(70, 140)) + rng.normal(0, 45, dur)) / IN_RATE)
    y = (0.7 * noise + 0.3 * np.sign(np.sin(jitter)).astype(np.float32)) * env
    return (y / (np.max(np.abs(y)) + 1e-6) * gain).astype(np.float32)


def synth_breath_or_click(rng: np.random.Generator) -> np.ndarray:
    kind = int(rng.integers(0, 3))
    if kind == 0:  # heavy sigh / exhale
        dur = int(rng.integers(250, 650)) * 16
        t = np.linspace(0.0, 1.0, dur, dtype=np.float32)
        env = np.maximum(0.0, np.sin(np.pi * t)) ** 1.2
        y = band_shape(rng, rng.standard_normal(dur).astype(np.float32), 800, 6000) * env
        return (y * float(rng.uniform(0.03, 0.18))).astype(np.float32)
    if kind == 1:  # keyboard click / snap
        dur = int(rng.integers(15, 45)) * 16
        t = np.linspace(0.0, 1.0, dur, dtype=np.float32)
        env = np.exp(-10.0 * t)
        y = rng.standard_normal(dur).astype(np.float32) * env
        return (y / (np.max(np.abs(y)) + 1e-6) * float(rng.uniform(0.08, 0.5))).astype(np.float32)
    # door thud / mic bump (low frequency impulse)
    dur = int(rng.integers(40, 110)) * 16
    t = np.linspace(0.0, 1.0, dur, dtype=np.float32)
    env = np.exp(-6.0 * t)
    y = band_shape(rng, rng.standard_normal(dur).astype(np.float32), 40, 320) * env
    return (y / (np.max(np.abs(y)) + 1e-6) * float(rng.uniform(0.1, 0.6))).astype(np.float32)


class FeatureExtractor:
    """Causal 14-feature acoustic + temporal speech/cough/noise extractor.

    MUST match CogitoVAD.extract() inside continuum/voice/worker.py bit-for-bit.
    """

    def __init__(self):
        self._vad = webrtcvad.Vad(3)
        self._window = np.hanning(FRAME_SAMPLES).astype(np.float32)
        freqs = np.fft.rfftfreq(FRAME_SAMPLES, d=1.0 / IN_RATE)
        self._low_mask = (freqs >= 80) & (freqs < 300)
        self._mid_mask = (freqs >= 300) & (freqs < 2500)
        self._high_mask = (freqs >= 3000) & (freqs <= 8000)
        self._flat_mask = (freqs >= 100) & (freqs <= 7500)
        self.reset()

    def reset(self):
        self.noise_rms = 0.0025
        self.speaker_rms = 0.0
        self.prev_mag = None
        self.prev_db = -60.0
        self.harm_hist = [0.0] * 5
        self.harm_idx = 0
        self.frame_num = 0

    def step(self, raw_i16: np.ndarray, update_speaker: bool | None = None) -> np.ndarray:
        x = raw_i16.astype(np.float32) / 32768.0
        rms = float(np.sqrt(np.mean(x * x) + 1e-12))
        peak = float(np.max(np.abs(x)))
        log_rms = math.log10(rms + 1e-6)
        rms_db = 20.0 * log_rms

        # Zero crossing rate
        zcr = float(np.mean((x[1:] >= 0.0) != (x[:-1] >= 0.0)))
        crest = min(peak / (rms + 1e-6), 12.0) / 12.0

        # Power spectrum
        spec = np.fft.rfft(x * self._window)
        mag = np.abs(spec)
        power = mag * mag + 1e-12
        total_p = float(np.sum(power)) + 1e-12
        low_ratio = float(np.sum(power[self._low_mask])) / total_p
        mid_ratio = float(np.sum(power[self._mid_mask])) / total_p
        high_ratio = float(np.sum(power[self._high_mask])) / total_p

        fp = power[self._flat_mask]
        flatness = float(math.exp(float(np.mean(np.log(fp)))) / (float(np.mean(fp)) + 1e-12))
        flatness = max(0.0, min(1.0, flatness))

        # Normalized autocorrelation peak in human pitch range 75..420 Hz (lags 38..213)
        xm = x - float(np.mean(x))
        energy = float(np.dot(xm, xm)) + 1e-12
        if rms > 1e-4:
            # FFT-based autocorrelation is O(N log N) and ~10 us
            f_ac = np.fft.rfft(xm, n=512)
            ac = np.fft.irfft(f_ac * np.conj(f_ac), n=512)[38:214]
            pitch_corr = max(0.0, min(1.0, float(np.max(ac)) / energy))
        else:
            pitch_corr = 0.0

        # Positive spectral flux (normalized)
        if self.prev_mag is None:
            flux = 0.0
        else:
            diff = np.maximum(0.0, mag - self.prev_mag)
            flux = float(np.sum(diff)) / (float(np.sum(mag)) + 1e-5)
        self.prev_mag = mag

        delta_db = max(-30.0, min(30.0, rms_db - self.prev_db)) / 30.0
        self.prev_db = rms_db

        # WebRTC VAD aggressive mode 3
        try:
            vad3 = 1.0 if self._vad.is_speech(raw_i16.tobytes(), IN_RATE) else 0.0
        except Exception:
            vad3 = 0.0

        # Harmonicity rolling average (100 ms)
        harm = pitch_corr * (1.0 - flatness)
        self.harm_hist[self.harm_idx] = harm
        self.harm_idx = (self.harm_idx + 1) % len(self.harm_hist)
        harm_sustained = sum(self.harm_hist) / len(self.harm_hist)

        # Adaptive minimum-statistics room noise floor
        if self.frame_num < 3:
            self.noise_rms = min(self.noise_rms, max(rms, 1e-5)) if self.frame_num > 0 else max(rms, 1e-5)
        elif rms < self.noise_rms:
            self.noise_rms = 0.85 * self.noise_rms + 0.15 * rms
        elif harm < 0.20 and flatness > 0.30:
            # Slowly track rising stationary background noise (HVAC/fan/AGC ramp)
            self.noise_rms = 0.96 * self.noise_rms + 0.04 * rms
        else:
            self.noise_rms = 0.995 * self.noise_rms + 0.005 * min(rms, self.noise_rms * 2.0)

        snr_db = max(-10.0, min(45.0, 20.0 * math.log10((rms + 1e-6) / (self.noise_rms + 1e-6)))) / 45.0

        if self.speaker_rms > 1e-5:
            rel_spk_db = max(-35.0, min(10.0, 20.0 * math.log10((rms + 1e-6) / (self.speaker_rms + 1e-6)))) / 35.0
        else:
            rel_spk_db = 0.0

        if update_speaker is True or (update_speaker is None and pitch_corr > 0.45 and flatness < 0.25 and rms > self.noise_rms * 2.5):
            if self.speaker_rms == 0.0:
                self.speaker_rms = rms
            else:
                self.speaker_rms = 0.94 * self.speaker_rms + 0.06 * rms

        self.frame_num += 1
        return np.array([
            (log_rms + 4.0) / 4.0,  # ~[-0.5, 1.0]
            snr_db,
            rel_spk_db,
            zcr,
            crest,
            flatness,
            pitch_corr,
            low_ratio,
            mid_ratio,
            high_ratio,
            min(flux, 2.0) / 2.0,
            delta_db,
            vad3,
            harm_sustained,
        ], dtype=np.float32)


def extract_labeled_clip(samples_f32: np.ndarray, frame_labels: np.ndarray, apply_agc: bool = True) -> tuple[np.ndarray, np.ndarray]:
    i16 = apply_input_agc(samples_f32) if apply_agc else np.clip(np.round(samples_f32 * 32768.0), -32768, 32767).astype(np.int16)
    n_frames = min(len(i16) // FRAME_SAMPLES, len(frame_labels))
    ext = FeatureExtractor()
    feats = np.zeros((n_frames, 14), dtype=np.float32)
    for idx in range(n_frames):
        blk = i16[idx * FRAME_SAMPLES:(idx + 1) * FRAME_SAMPLES]
        feats[idx] = ext.step(blk)
    return feats, frame_labels[:n_frames].astype(np.float32)


def build_dataset(kokoro: Kokoro, voices: list[str], seed: int, include_lab: bool) -> tuple[np.ndarray, np.ndarray, list[dict]]:
    rng = np.random.default_rng(seed)
    all_x, all_y = [], []
    eval_scenarios = []

    speech_clips: list[np.ndarray] = []
    if include_lab:
        for name in ("sample0.wav", "sample1.wav", "sample2.wav", "car.wav"):
            p = LAB_WEB / name
            if p.exists():
                speech_clips.append(load_wav_16k(p))

    for v in voices:
        st = kokoro.get_voice_style(v)
        lang = "en-gb" if v.startswith("b") else "en-us"
        chosen = rng.choice(SENTENCES, size=3, replace=False)
        for text in chosen:
            audio, sr = kokoro.create(str(text), voice=st, speed=float(rng.uniform(0.92, 1.12)), lang=lang)
            speech_clips.append(resample_to_16k(np.asarray(audio, dtype=np.float32), sr))

    # 1. Clean + attenuated speech (0, -15, -30, -36 dB) with leading/trailing silence & optional coughs during trailing silence!
    for clip in speech_clips:
        # True speech mask based on clean un-noised energy (above -34 dB of clip peak)
        clip_peak = float(np.max(np.abs(clip))) + 1e-6
        n_c = (len(clip) // FRAME_SAMPLES) * FRAME_SAMPLES
        clip = clip[:n_c]
        c_frames = clip.reshape(-1, FRAME_SAMPLES)
        c_rms = np.sqrt(np.mean(c_frames * c_frames, axis=1) + 1e-12)
        c_speech = (c_rms > clip_peak * 0.018).astype(np.float32)
        # Smooth tiny 1-frame intra-word dips
        for k in range(1, len(c_speech) - 1):
            if c_speech[k - 1] > 0.5 and c_speech[k + 1] > 0.5:
                c_speech[k] = 1.0

        for db in (0, -20, -30, -36):
            scale = 10.0 ** (db / 20.0)
            lead_f = int(rng.integers(5, 25))
            tail_f = int(rng.integers(40, 95))
            lead = np.zeros(lead_f * FRAME_SAMPLES, dtype=np.float32)
            tail = np.zeros(tail_f * FRAME_SAMPLES, dtype=np.float32)

            # Inject 1-3 coughs / throat clears / clicks into the trailing silence 60% of the time!
            has_cough = rng.random() < 0.65
            if has_cough:
                pos = int(rng.integers(8, 22)) * FRAME_SAMPLES
                n_events = int(rng.integers(1, 4))
                for _ in range(n_events):
                    ev_kind = rng.random()
                    # Vary event loudness from distant (-20 dB) to loud close-mic (+0 dB)
                    ev_gain = float(rng.uniform(0.08, 0.75)) * max(scale, 0.08)
                    if ev_kind < 0.60:
                        ev = synth_cough(rng, gain=ev_gain)
                    elif ev_kind < 0.82:
                        ev = synth_throat_clear(rng, gain=ev_gain)
                    else:
                        ev = synth_breath_or_click(rng) * max(scale, 0.15)
                    end = min(len(tail), pos + len(ev))
                    if end > pos:
                        tail[pos:end] += ev[:end - pos]
                    pos += len(ev) + int(rng.integers(6, 20)) * FRAME_SAMPLES
                    if pos >= len(tail) - 4 * FRAME_SAMPLES:
                        break

            sig = np.concatenate([lead, clip * scale, tail])
            labels = np.concatenate([np.zeros(lead_f, dtype=np.float32), c_speech, np.zeros(tail_f, dtype=np.float32)])

            # Add realistic ambient room noise on 50% of examples
            if rng.random() < 0.5:
                snr_room = float(rng.uniform(16.0, 34.0))
                n_type = rng.random()
                bg = pink_noise(rng, len(sig)) if n_type < 0.5 else (brown_noise(rng, len(sig)) if n_type < 0.85 else rng.standard_normal(len(sig)).astype(np.float32))
                sp_rms = float(np.sqrt(np.mean((clip * scale) ** 2) + 1e-12))
                bg_rms = sp_rms * (10.0 ** (-snr_room / 20.0))
                sig = sig + bg * bg_rms

            X, y = extract_labeled_clip(sig, labels, apply_agc=True)
            all_x.append(X)
            all_y.append(y)
            if db == 0 and has_cough and len(eval_scenarios) < 12:
                eval_scenarios.append({"sig": sig, "labels": labels, "speech_end_frame": lead_f + len(c_speech)})

    # 2. Pure negative controls (silence, Gaussian noise matching checkmic, pink/brown HVAC, cough-only bouts!)
    for i in range(60):
        dur_f = int(rng.integers(60, 130))
        n_samp = dur_f * FRAME_SAMPLES
        kind = i % 6
        if kind == 0:
            # Pure digital silence
            sig = np.zeros(n_samp, dtype=np.float32)
        elif kind == 1:
            # Exact checkmic white Gaussian noise (sigma ~ 32..256 out of 32768)
            sigma = float(rng.uniform(24.0, 260.0)) / 32768.0
            sig = (rng.standard_normal(n_samp) * sigma).astype(np.float32)
        elif kind == 2:
            # Pink + brown room fan / HVAC + 60 Hz hum
            t = np.arange(n_samp, dtype=np.float32) / IN_RATE
            sig = (
                pink_noise(rng, n_samp) * float(rng.uniform(0.001, 0.025))
                + brown_noise(rng, n_samp) * float(rng.uniform(0.001, 0.02))
                + np.sin(2 * np.pi * 60.0 * t) * float(rng.uniform(0.0, 0.01))
            ).astype(np.float32)
        elif kind == 3:
            # Cough-only bouts in a quiet room (1-4 coughs)
            sig = pink_noise(rng, n_samp) * float(rng.uniform(0.0005, 0.006))
            pos = int(rng.integers(5, 20)) * FRAME_SAMPLES
            for _ in range(int(rng.integers(1, 5))):
                c = synth_cough(rng, gain=float(rng.uniform(0.05, 0.75)))
                end = min(n_samp, pos + len(c))
                if end > pos:
                    sig[pos:end] += c[:end - pos]
                pos += len(c) + int(rng.integers(5, 25)) * FRAME_SAMPLES
        elif kind == 4:
            # Throat clears + sighs + clicks
            sig = pink_noise(rng, n_samp) * float(rng.uniform(0.0005, 0.005))
            pos = int(rng.integers(5, 18)) * FRAME_SAMPLES
            for _ in range(int(rng.integers(2, 6))):
                ev = synth_throat_clear(rng, gain=float(rng.uniform(0.08, 0.5))) if rng.random() < 0.5 else synth_breath_or_click(rng)
                end = min(n_samp, pos + len(ev))
                if end > pos:
                    sig[pos:end] += ev[:end - pos]
                pos += len(ev) + int(rng.integers(4, 18)) * FRAME_SAMPLES
        else:
            # White noise + loud coughs
            sig = (rng.standard_normal(n_samp) * (64.0 / 32768.0)).astype(np.float32)
            pos = int(rng.integers(8, 25)) * FRAME_SAMPLES
            for _ in range(int(rng.integers(1, 4))):
                c = synth_cough(rng, gain=float(rng.uniform(0.15, 0.8)))
                end = min(n_samp, pos + len(c))
                if end > pos:
                    sig[pos:end] += c[:end - pos]
                pos += len(c) + int(rng.integers(8, 22)) * FRAME_SAMPLES
        labels = np.zeros(dur_f, dtype=np.float32)
        X, y = extract_labeled_clip(sig, labels, apply_agc=True)
        all_x.append(X)
        all_y.append(y)

    return np.vstack(all_x), np.concatenate(all_y), eval_scenarios


def train_mlp(X_tr: np.ndarray, y_tr: np.ndarray, X_va: np.ndarray, y_va: np.ndarray, hidden: int = 24, epochs: int = 90) -> dict:
    # Standardize features on train split
    mean = X_tr.mean(axis=0)
    std = np.maximum(X_tr.std(axis=0), 1e-4)
    Xt = (X_tr - mean) / std
    Xv = (X_va - mean) / std

    rng = np.random.default_rng(109)
    d = Xt.shape[1]
    W1 = (rng.standard_normal((d, hidden)) * math.sqrt(2.0 / d)).astype(np.float32)
    b1 = np.zeros(hidden, dtype=np.float32)
    W2 = (rng.standard_normal((hidden, 1)) * math.sqrt(1.0 / hidden)).astype(np.float32)
    b2 = np.zeros(1, dtype=np.float32)

    params = [W1, b1, W2, b2]
    m = [np.zeros_like(p) for p in params]
    v = [np.zeros_like(p) for p in params]

    # Weight negatives slightly higher (1.25x) so cough/noise false triggers stay ultra-low
    pos_frac = float(np.mean(y_tr))
    w_pos = 0.5 / max(pos_frac, 1e-4)
    w_neg = 0.62 / max(1.0 - pos_frac, 1e-4)
    sample_w = np.where(y_tr > 0.5, w_pos, w_neg).astype(np.float32)

    lr = 0.008
    wd = 2e-4
    batch = 512
    step = 0
    best_loss = 1e9
    best_params = None

    def forward(X, p):
        w1, bb1, w2, bb2 = p
        z1 = X @ w1 + bb1
        h1 = np.tanh(z1)
        logits = (h1 @ w2 + bb2).reshape(-1)
        probs = 1.0 / (1.0 + np.exp(-np.clip(logits, -20.0, 20.0)))
        return h1, probs

    n = len(Xt)
    for ep in range(epochs):
        perm = rng.permutation(n)
        for off in range(0, n, batch):
            idx = perm[off:off + batch]
            xb, yb, wb = Xt[idx], y_tr[idx], sample_w[idx]
            h1, p = forward(xb, params)
            dlog = ((p - yb) * wb / len(xb)).reshape(-1, 1)
            gW2 = h1.T @ dlog + wd * params[2]
            gb2 = np.sum(dlog, axis=0)
            dh1 = (dlog @ params[2].T) * (1.0 - h1 * h1)
            gW1 = xb.T @ dh1 + wd * params[0]
            gb1 = np.sum(dh1, axis=0)
            grads = [gW1, gb1, gW2, gb2]
            step += 1
            for i in range(4):
                m[i] = 0.9 * m[i] + 0.1 * grads[i]
                v[i] = 0.999 * v[i] + 0.001 * (grads[i] * grads[i])
                mh = m[i] / (1.0 - 0.9 ** step)
                vh = v[i] / (1.0 - 0.999 ** step)
                params[i] -= lr * mh / (np.sqrt(vh) + 1e-8)

        _, pv = forward(Xv, params)
        eps = 1e-6
        val_loss = float(-np.mean(y_va * np.log(pv + eps) + (1.0 - y_va) * np.log(1.0 - pv + eps)))
        if val_loss < best_loss:
            best_loss = val_loss
            best_params = [p.copy() for p in params]
        if ep in (40, 70):
            lr *= 0.4

    assert best_params is not None
    _, pv = forward(Xv, best_params)
    pred = (pv >= 0.55).astype(np.float32)
    tp = float(np.sum((pred == 1) & (y_va == 1)))
    fp = float(np.sum((pred == 1) & (y_va == 0)))
    fn = float(np.sum((pred == 0) & (y_va == 1)))
    tn = float(np.sum((pred == 0) & (y_va == 0)))
    print(f"Validation: loss={best_loss:.4f} acc={(tp+tn)/len(y_va):.4f} speech_recall={tp/(tp+fn):.4f} neg_specificity={tn/(tn+fp):.4f} fpr={fp/(tn+fp):.4f}")

    return {
        "version": 1,
        "features": 14,
        "hidden": hidden,
        "mean": [round(float(x), 6) for x in mean],
        "std": [round(float(x), 6) for x in std],
        "w1": [[round(float(x), 5) for x in row] for row in best_params[0]],
        "b1": [round(float(x), 5) for x in best_params[1]],
        "w2": [round(float(x), 5) for x in best_params[2].reshape(-1)],
        "b2": round(float(best_params[3][0]), 5),
    }


def main():
    ort.set_default_logger_severity(3)
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 0
    opts.inter_op_num_threads = 1
    opts.add_session_config_entry("session.intra_op.allow_spinning", "0")
    sess = ort.InferenceSession(str(VOICE_DIR / "kokoro.onnx"), sess_options=opts, providers=["CPUExecutionProvider"])
    kokoro = Kokoro.from_session(sess, str(VOICE_DIR / "voices.bin"))

    print("Synthesizing training dataset (16 voices + lab fixtures + cough/noise/silence + 16x AGC)...")
    X_tr, y_tr, _ = build_dataset(kokoro, TRAIN_VOICES, seed=109, include_lab=True)
    print(f"Train frames: {len(y_tr)} (speech={int(y_tr.sum())}, non-speech={int((1-y_tr).sum())})")

    print("Synthesizing held-out validation dataset (4 unseen voices + unseen cough/noise seeds)...")
    X_va, y_va, scenarios = build_dataset(kokoro, VAL_VOICES, seed=263, include_lab=False)
    print(f"Val frames:   {len(y_va)} (speech={int(y_va.sum())}, non-speech={int((1-y_va).sum())})")

    model = train_mlp(X_tr, y_tr, X_va, y_va, hidden=24, epochs=90)
    out_path = Path(__file__).resolve().parent / "silence_model.json"
    out_path.write_text(json.dumps(model, separators=(",", ":")) + "\n")
    print(f"Saved trained Cogito silence model -> {out_path} ({out_path.stat().st_size} bytes)")

    # Quick sanity check on held-out cough-during-silence scenarios vs old webrtcvad!
    mean = np.array(model["mean"], dtype=np.float32)
    std = np.array(model["std"], dtype=np.float32)
    w1 = np.array(model["w1"], dtype=np.float32)
    b1 = np.array(model["b1"], dtype=np.float32)
    w2 = np.array(model["w2"], dtype=np.float32)
    b2 = float(model["b2"])

    def score_frame(feat):
        z = (feat - mean) / std
        h = np.tanh(z @ w1 + b1)
        logit = float(h @ w2 + b2)
        return 1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, logit))))

    hits_800_old = 0
    hits_800_new = 0
    for sc in scenarios:
        i16 = apply_input_agc(sc["sig"])
        sp_end = sc["speech_end_frame"]
        # Old webrtcvad(2)
        old_vad = webrtcvad.Vad(2)
        old_sil = 0
        old_ep = None
        for f in range(len(i16) // FRAME_SAMPLES):
            blk = i16[f * FRAME_SAMPLES:(f + 1) * FRAME_SAMPLES]
            act = old_vad.is_speech(blk.tobytes(), IN_RATE) and float(blk.std()) > 0.002 * 32768
            old_sil = 0 if act else old_sil + 20
            if f >= sp_end and old_sil >= 800 and old_ep is None:
                old_ep = (f - sp_end) * 20
        if old_ep is not None and old_ep <= 1050:
            hits_800_old += 1

        # New CogitoVAD + hysteresis (streak >= 5 required to reset silence)
        ext = FeatureExtractor()
        new_sil = 0
        streak = 0
        new_ep = None
        for f in range(len(i16) // FRAME_SAMPLES):
            blk = i16[f * FRAME_SAMPLES:(f + 1) * FRAME_SAMPLES]
            p = score_frame(ext.step(blk))
            if p >= 0.55:
                streak += 1
                if streak >= 5:
                    new_sil = 0
                else:
                    new_sil += 20
            else:
                streak = 0
                new_sil += 20
            if f >= sp_end and new_sil >= 800 and new_ep is None:
                new_ep = (f - sp_end) * 20
        if new_ep is not None and new_ep <= 1050:
            hits_800_new += 1
    print(f"Held-out cough-during-silence 800ms endpoint reliability: old WebRTC={hits_800_old}/{len(scenarios)}, CogitoVAD={hits_800_new}/{len(scenarios)}")


if __name__ == "__main__":
    main()
