"""Synthetic prefix observations for fitting a controller over frozen expert outputs.

Each family gives four observations per action. The same words can require
different actions given different conversation histories or playback states.
No row number, family identifier, or continuation reaches the model.
"""
from collections import Counter
from random import Random

# Common noun | two modifiers | two predicates | question about either | new topic.
# Different families and language constructions are reserved for calibration.
_FIT = """
planter|basil|rosemary|sits by the sink|sits on the porch|Where did I put the @|How often should I water basil
invoice|catering|lighting|was paid by May|was paid by Lee|Who paid the @|What is a line item
tent|orange|olive|sleeps two|sleeps four|How many people fit in the @|How does a tent stay dry
puppy|spotted|fluffy|is called Pepper|is called Rusty|What did we name the @|Why do puppies chase their tails
cake|carrot|ginger|needs forty minutes|needs an hour|How long should the @ bake|How do I soften butter quickly
parcel|square|round|is going to Leeds|is going to York|Where is the @ headed|What is a postal code
lesson|piano|violin|starts at five|starts at six|When does the @ start|What is a musical scale
sweater|wool|cotton|belongs to Pat|belongs to Chris|Whose is the @|Why does wool shrink
report|annual|quarterly|has nine pages|has twenty pages|How many pages are in the @|What is an executive summary
shelf|top|bottom|holds the maps|holds the games|What do I keep on the @|How should I organize a closet
match|tennis|soccer|ended in a draw|was won by the home team|What was the result of the @|What is a tie break
flight|morning|evening|leaves from gate four|leaves from gate nine|Which gate serves the @|How do planes turn
mug|striped|plain|came from Lima|came from Quito|Where did the @ come from|What makes a cup insulated
project|website|database|is due Monday|is due Friday|When is the @ due|What does a database index do
cabin|lake|forest|costs ninety dollars|costs a hundred dollars|What is the price of the @|Why does a lake freeze at the top
course|history|physics|meets in room ten|meets in room six|Where does the @ meet|What is a semester
recipe|soup|bread|calls for garlic|calls for cinnamon|Which ingredient goes in the @|Why does dough rise
lamp|desk|floor|has a brass base|has a wooden base|What is the base of the @ made from|What is a dimmer switch
book|mystery|fantasy|was written by Quinn|was written by Robin|Who wrote the @|What makes a story suspenseful
meeting|budget|staff|runs for an hour|runs for ten minutes|How long is the @|How do I write an agenda
"""
_CAL = """
ferry|island|harbor|docks at pier two|docks at pier eight|Which pier should I head to for the @|Why does the tide change
microscope|digital|optical|magnifies sixty times|magnifies thirty times|What magnification will I get with the @|How do lenses bend light
permit|visitor|resident|expires in June|expires in August|In what month will the @ expire|What counts as proof of address
podcast|science|comedy|is hosted by Drew|is hosted by Ellis|Who is the host of the @|Why do microphones pick up wind
quilt|patchwork|floral|measures five feet across|measures seven feet across|What width did I give for the @|How is batting used in sewing
"""

# Short interjections come from both sides of the decision boundary.
_FEEDBACK = (
    "mm", "ah I see", "right", "that makes sense", "I follow", "sure",
    "okay go on", "yeah yeah", "I'm with you", "uh huh", "sounds reasonable",
    "got it so far", "yes that's the one", "all right", "mm hmm", "of course",
    "that's interesting", "yeah I'm listening", "exactly", "I understand",
)
_CUT_IN = (
    "one second please", "hang on a moment", "that's backwards", "could you slow down",
    "sorry I have a question", "actually can I jump in", "no that's wrong",
    "can you say that again", "give me a second", "let me correct something",
    "hold that thought", "stop right there", "sorry I missed that bit", "a little slower please",
    "could we switch topics", "I need to say something", "pause please",
    "back up a bit", "could you start over", "no I mixed those up",
)


def _build(calibration):
    rng = Random(992 if calibration else 991)
    source = _CAL if calibration else _FIT
    rows = []
    for i, spec in enumerate(source.strip().splitlines()):
        noun, a, b, left, right, template, topic = spec.split("|")
        if rng.randrange(2):
            a, b, left, right = b, a, right, left
        first, second = f"{a} {noun}", f"{b} {noun}"
        vague = template.replace("@", noun)
        specific = template.replace("@", first)
        other = template.replace("@", second)
        partial = " ".join(topic.split()[:-1])
        begin = " ".join(specific.split()[:-2])
        if calibration:
            single = f"You heard me say that my {first} {left}."
            pair = f"My {first} {left}, whereas my {second} {right}."
            prompted = f"Do you want to hear about the {first} or the {second}?"
            focused = f"We are discussing the {first}, which {left}."
            rename = f"Scratch that, the {second}"
            unfinished = f"Scratch that, the"
            ask = f"Could I have the details for my {noun}"
            repeat = f"Let's go back to the {noun}"
            unspecified = f"I need information on one of those two but I lost the name"
            feedback = ("oh okay", "that's clear", "I'm following you", "makes sense to me",
                        "indeed", "sounds good so far", "fair enough", "uh yes", "that's correct", "carry on")
            interruption = ("just a second", "back up please", "can I add something", "not quite", "let me take over")
            starter = ("oh yes", "fine", "okay then", "hmm", "I get it")[i]
        else:
            single = f"The {first} {left}."
            pair = f"The {first} {left}. The {second} {right}."
            prompted = f"Which did you mean, the {first} or the {second}?"
            focused = f"Tell me about my {first}. The {first} {left}."
            rename = (f"No I meant the {second}", f"Actually make that the {second}",
                      f"Sorry the {second}", f"The {first} I mean the {second}")[i % 4]
            unfinished = " ".join(rename.split()[:-2])
            ask = (f"Tell me about the {noun}", f"What do you remember about my {noun}",
                   f"Remind me about the {noun}", f"Can we review the {noun}")[i % 4]
            repeat = (f"Can you describe my {noun} again", f"What did I tell you about the {noun}",
                      f"Can you go over the {noun}", f"Give me the details on the {noun}")[i % 4]
            unspecified = ("The one I was pointing at", "Whichever one my friend wanted",
                           "I only need one and I haven't decided which",
                           "The one in my note that you can't see")[i % 4]
            feedback, interruption = _FEEDBACK, _CUT_IN
            starter = ("yes", "yeah", "okay", "right", "sure")[i % 5]

        # The same delay appears once per action in this family at each index.
        gaps = rng.sample(range(40, 1641, 40), 4)
        # Contrast identical questions under one and two possible referents.
        # Vary the second matched pair between a short request and a longer one.
        request = ask if i % 2 else repeat
        examples = {
            "WAIT": [(single, begin), (prompted, unfinished), ("", partial),
                     (pair, f"{other} actually I meant the" if not calibration else f"{other} or perhaps")],
            "SPEAK": [(single, vague), (prompted, rename), ("", topic), (single, request)],
            "ASK": [(pair, vague), (prompted, unspecified), (pair, ask if i % 2 == 0 else repeat), (pair, request)],
            "YIELD": [(focused, interruption[i]), (prompted, rename), (single, topic),
                      (pair, f"{starter} {specific}")],
            "CONTINUE": [(focused, feedback[i]), (prompted, feedback[(i+3) % len(feedback)]),
                         (single, feedback[(i+7) % len(feedback)]),
                         (pair, f"{starter} {feedback[(i+9) % len(feedback)]}")],
        }
        for action, cases in examples.items():
            for gap, (context, heard) in zip(gaps, cases):
                rows.append(dict(context=context, heard=heard, quiet_ms=gap,
                                 playing=action in ("YIELD", "CONTINUE"), label=action))
    rng.shuffle(rows)
    return rows


def splits():
    return _build(False), _build(True)


if __name__ == "__main__":
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from policy import LABELS, normalized, validate
    fit, cal = splits()
    validate(fit + cal)
    for group, count in ((fit,80), (cal,20)):
        assert Counter(r["label"] for r in group)==Counter({k:count for k in LABELS})
        assert max(len(r["context"])+len(r["heard"]) for r in group)<=250
        assert all(r["heard"].strip() for r in group)
        assert len(set(map(normalized, group)))==len(group)
        gaps = [Counter(r["quiet_ms"] for r in group if r["label"]==k) for k in LABELS]
        assert all(g==gaps[0] for g in gaps)
    assert not set(map(normalized, fit)) & set(map(normalized, cal))
    print("Verified",len(fit),"fit and",len(cal),"calibration observations")
