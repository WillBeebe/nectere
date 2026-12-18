"""Extra spoken forms for the live preview. The original comparison uses Brain directly."""
import re

from brain import Brain
from english import English, LINK, normalize, valid

DAY = r"(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)"
NUMBER = r"(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|[1-9][0-9]?)"


class SpokenEnglish(English):
    """Translate a few additional forms into existing peer operations."""

    def __init__(self):
        super().__init__()
        self.last_date = None

    def _parse(self, text):
        s = normalize(text)
        previous, self.last_date = self.last_date, None
        if self.options:
            return super()._parse(text)
        if "?" not in text:
            # Keep the quantifier in the subject, so the existing suffix resolver
            # can match both "the four books" and "the books".
            m = re.fullmatch(r"there (?:is|are) (" + NUMBER + r" .+?) " + LINK + r" (.+)", s)
            if m and valid(m[1]) and valid(m[3]):
                return self.request(1, "the " + m[1], m[3], link=m[2])
            m = re.fullmatch(r"i (?:prefer|like) (.+?) (?:to|over|more than) (.+)", s)
            if m and valid(m[1]) and valid(m[2]):
                return [16, self.intern("my preference", "topic"), self.intern(m[1], "value")]
            m = re.fullmatch(r"(my [a-z -]+?) is (?:on )?(" + DAY + ")", s)
            if m and valid(m[1]):
                return self.date(m[1], m[2])
            if previous:
                topic, old = previous
                m = re.fullmatch(r"(?:i meant |make that )?(" + DAY + r")(?: not (" + DAY + r"))?", s)
                if m and (not m[2] or old == m[2]):
                    return self.date(topic, m[1])
        m = re.fullmatch(r"(?:what|which) day is (my .+)", s)
        if m and valid(m[1]):
            return [17, self.intern(m[1], "topic")]
        return super()._parse(text)

    def date(self, topic, value):
        return [16, self.intern(topic, "topic"), self.intern(value, "value")]

    def render(self, received):
        text = super().render(received)
        # Only the immediately preceding confirmed write may anchor a correction.
        op, *args = received["tokens"]
        if op == 119:
            topic, value = (self.words[j].name for j in args[:2])
            if topic.startswith("my ") and re.fullmatch(DAY, value):
                self.last_date = topic, value
        return text


class LiveBrain(Brain):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.chat.lang = SpokenEnglish()
