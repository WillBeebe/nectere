"""Online pass admission. Gain thresholds are rounded calibration quantiles."""
from engine import BASE, LIMIT


def decide(arm, available, history, median, gain, p):
    remaining = available - history[-1].nodes
    if arm == "cost":
        margin = 1.5
    elif arm == "learned":
        # Require greater confidence of finishing when extra search has little value.
        if gain >= .0145:
            margin = 1.10
        elif gain >= .004:
            margin = 1.28
        elif gain < 0 or p < .03:
            margin = 2.35
        else:
            margin = 1.65
        # Ease the safety margin as unused credit approaches the storage limit.
        fullness = max(0., (available - 2*BASE)/(LIMIT - 2*BASE))
        margin = 1 + (margin - 1)*(1 - .8*fullness)
    else:
        raise ValueError(arm)
    return remaining >= margin * median
