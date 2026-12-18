"""Small CPU controller. Public entry point step() only sees observed 8B checks."""
import math
from worker import CAPS

FIRST = CAPS.index(4096)
LAST = len(CAPS) - 1
PREMIUM = 14 / 8
UNIT = 8192
RIDGE = 64.
TARGETS = ("gain_wait", "gain_call", "remaining", "peer_length", "unfinished", "peer_only")


def choice(c):
    return max(range(len(c["p"])), key=c["p"].__getitem__)


def entropy(p):
    return -sum(v*math.log(v) for v in p if v) / math.log(len(p))


def summary(c):
    p = c["p"]
    high, second = sorted(p, reverse=True)[:2]
    return [high, high-second, entropy(p), -math.log(max(1-high, 1e-7))/16]


def features(checks, j, history):
    if not FIRST <= j <= LAST or not 1 <= len(checks) <= j+1:
        raise ValueError("expected only the observed prefix at a decision checkpoint")
    c = checks[-1]
    if c["n"] > CAPS[j] or (c["active"] and c["n"] != CAPS[j]):
        raise ValueError("unexpected draft length")
    vec = summary(c) + [float(c["active"]), float(c["open"]), float(c["mark"] is not None),
                        c["n"]/CAPS[j], c["rep"]]
    if not history:
        return vec
    a = choice(c)
    earlier = checks[:-1] or [c]
    pairs = list(zip(checks, checks[1:]))
    def distance(left, right):
        return sum(abs(x-y) for x,y in zip(left["p"], right["p"])) / 2
    changes = [float(choice(x) != choice(y)) for x,y in pairs] or [0.]
    shifts = [distance(x,y) for x,y in pairs] or [0.]
    return vec + [
        max(earlier[-1]["p"]), max(earlier[0]["p"]),
        earlier[-1]["p"][a], earlier[0]["p"][a],
        c["rep"] - earlier[-1]["rep"], max(x["rep"] for x in checks),
        min(max(x["p"]) for x in checks),
        sum(max(x["p"]) for x in checks)/len(checks),
        sum(changes)/len(changes), changes[-1], shifts[-1],
        sum(shifts)/len(shifts), max(shifts), len({choice(x) for x in checks})/len(checks)
    ]


def predict(checks, j, policy):
    model = policy["models"][str(CAPS[j])]
    raw = features(checks, j, policy["history"])
    z = [max(-4., min(4., (x-m)/s))
         for x,m,s in zip(raw, model["mean"], model["scale"], strict=True)]
    return [b + sum(x*w for x,w in zip(z,row,strict=True))
            for b,row in zip(model["bias"], model["weights"], strict=True)]


def action(c, j, pred, price, fee):
    # Compare the gain over finishing at this check, in units of one right answer.
    wait, ask, left, length = pred[:4]
    values = {"finish": 0.}
    if c["active"] and j < LAST:
        values["wait"] = wait - price * max(0., left)
    values["call"] = ask - price * PREMIUM * max(0., length) - fee
    return max(values, key=values.get)


def step(checks, j, policy):
    """Apply to one 8B prefix. 'wait' advances exactly one milestone."""
    pred = predict(checks, j, policy)
    return action(checks[-1], j, pred, **policy["prices"])


def path(checks, policy):
    """Replay one 8B prefix in order, including the first stop and no later state."""
    for j in range(FIRST, LAST+1):
        obs = checks[:j+1]
        decision = step(obs, j, policy)
        yield j, decision
        if decision != "wait":
            return


def labels(current, local, peer):
    """Only for training and post-hoc diagnostics. No labels enter step()."""
    return [int(local)-int(current), int(peer)-int(current),
            int(not current and local), int(not current and not local and peer)]
