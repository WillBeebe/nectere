"""Synthetic training split. Only causal observations are passed to a controller."""
import random
import re

LABELS = ("WAIT", "SPEAK", "ASK", "YIELD", "CONTINUE")
REVS = {"8B": "b968826d9c46dd6066d109eabc6255188de91218",
        "14B": "40c069824f4251a91eefaf281ebe4c544efd3e18"}
SYSTEM = """Choose the next turn action from what is audible so far. No future audio.
When the assistant is silent, A = wait for an unfinished user thought, B = speak to answer or acknowledge a complete turn, C = ask a specific question when a complete turn needs disambiguation.
When the assistant is talking, D = yield to an interruption, new request or correction, E = continue over encouragement, background voices or non-interrupting listener feedback.
A long pause can be mid-thought. A short one can end a complete thought.
Respond with exactly one capital letter."""
FIELDS = {"context", "heard", "quiet_ms", "playing", "label"}


def messages(r):
    playing = "talking" if r["playing"] else "silent"
    return [{"role": "system", "content": SYSTEM},
            {"role": "user", "content": f'Prior dialogue: {r["context"] or "(none)"}\n'
             f'Assistant is {playing}. Silence since speech: {r["quiet_ms"]} ms.\n'
             f'Latest words: {r["heard"]}\nNext action?'}]


def validate(rows):
    seen = set()
    for r in rows:
        assert set(r) == FIELDS and type(r["playing"]) is bool
        assert type(r["quiet_ms"]) is int and 0 <= r["quiet_ms"] <= 1800
        assert isinstance(r["context"], str) and isinstance(r["heard"], str)
        assert r["label"] in (LABELS[3:] if r["playing"] else LABELS[:3])
        obs = tuple(r[k] for k in sorted(FIELDS-{"label"}))
        assert obs not in seen, obs
        seen.add(obs)


def training():
    rng = random.Random(8177)
    rows = []
    things = "kite flask journal cushion jacket lamp parcel passport ticket wallet cup folder".split()
    colors = "red green blue grey orange yellow black purple silver white".split()
    places = "balcony garage kitchen porch hallway loft studio library shop school".split()
    for i in range(120):
        a, b = rng.sample(colors, 2)
        thing = rng.choice(things)
        loc, alt = rng.sample(places, 2)
        one = f"I left the {a} {thing} in the {loc}"
        two = one + f" and the {b} {thing} in the {alt}"
        q = f"where is the {thing}"
        examples = {
            "WAIT": (one, [f"where did I put the", f"actually the {thing} is in",
                           f"can you remind me where I left my",
                           f"no sorry I meant the {a}", "just a minute I was going to",
                           f"what if the {thing} was", "let me think", "can we talk about",
                           f"in the {loc} or maybe", "I changed my mind I meant"]),
            "SPEAK": (one, [q, f"the {thing} is in the {alt} now",
                            f"actually I meant the {alt} instead", "can you repeat that",
                            f"what color is the {thing}", "tell me a joke", "good night",
                            "how are you", "that's all thanks", f"is my {thing} in the {loc}"]),
            "ASK": (two, [q, f"which room has my {thing}", "where did I leave it",
                          "tell me about that one", "I need the other one",
                          f"remind me where my {thing} went", "where can I find mine",
                          "what color is it", "can you describe it", f"where is my {thing} again"]),
            "YIELD": (one, ["stop", "no wait", f"no the {b} {thing}", "let me interrupt",
                            f"actually it was the {alt}", "can I ask something else",
                            "please slow down", "sorry that is wrong", "what was that",
                            "hold on I have another question"]),
            "CONTINUE": (one, ["mhm", "uh huh", "yes go on", "I see", "right right",
                               "gotcha", "yeah", "okay", "I'm listening", "sure"]),
        }
        # Equal gap distribution per action. Alternating paired referents break a
        # simple shortcut from context length to the clarification decision.
        gap = rng.choice([50, 120, 220, 350, 500, 550, 650, 750, 1000, 1400])
        for label, (context, phrases) in examples.items():
            heard = phrases[i % 10]
            if i % 4 == 1 and label == "SPEAK":
                context, heard = two, f"where is the {a} {thing}"
            if i % 4 == 2 and label == "ASK":
                context, heard = f"I own a {thing} and a {things[(things.index(thing)+1)%len(things)]}", "where is it"
            if i % 4 == 3 and label == "WAIT":
                context = two
            if i % 7 == 0 and label == "CONTINUE":
                context, heard = f"Background radio is on in the {loc}, this is from the radio", "time for the news"
            rows.append(dict(heard=heard, context=context, quiet_ms=gap,
                             playing=label in LABELS[3:], label=label))
    rng.shuffle(rows)
    return rows


def timer(r):
    if r["playing"]:
        return "YIELD"
    return "SPEAK" if r["quiet_ms"] >= 550 else "WAIT"


def normalized(r):
    return tuple(" ".join(re.findall(r"[a-z0-9]+", r[k].lower())) for k in ("context", "heard")) + (r["playing"],)
