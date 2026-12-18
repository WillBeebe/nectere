"""Find exactly two isolated words in a single three-second recording."""
import numpy as np

from ear import CAPTURE_FRAMES, RATE

HOP = RATE // 100


def split_words(pcm):
    samples = np.frombuffer(pcm, '<i2')
    if len(samples) != RATE * 3:
        raise ValueError('Expected a three-second recording')
    power = (samples.astype(float).reshape(-1, HOP)**2).mean(1)
    floor = np.quantile(power, .10)
    cutoff = max(floor * 4, power.max() * .0025, (32768 * .003)**2)
    active = np.flatnonzero(power > cutoff)
    # Bridge short consonant breaks. A word must have at least 70 ms of
    # activity. Never discard a third word to manufacture a valid pair.
    groups = np.split(active, np.flatnonzero(np.diff(active) > 18) + 1)
    groups = [g for g in groups if len(g) >= 7]
    if len(groups) != 2:
        raise ValueError('Say two digits with a short pause between them.')
    middle = (int(groups[0][-1]) + int(groups[1][0]) + 1) * HOP // 2
    clips = []
    for group, left, right in zip(groups, (0, middle), (middle, len(samples))):
        lo = max(left, (int(group[0]) - 8) * HOP)
        hi = min(right, (int(group[-1]) + 9) * HOP)
        if hi - lo > CAPTURE_FRAMES:
            raise ValueError('Try shorter words or record the digits separately.')
        clips.append(samples[lo:hi].tobytes())
    return clips
