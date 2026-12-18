"""Local English boundary. This file encodes requests and voices verified replies.
The Fari peer owns the facts, focus, retrieval, clarification and corrections.
"""
import re
from dataclasses import dataclass

PRONOUNS = {'it', 'them', 'they', 'that', 'those', 'that one'}
PLACES = {'home', 'work', 'school', 'college', 'church', 'camp', 'town', 'bed'}
PLURAL = {'keys', 'glasses', 'headphones', 'sunglasses', 'scissors', 'pants', 'shoes'}
LINK = r'(inside of|in|inside|into|at|on top of|on|underneath|under|next to|beside)'
REL = {'on top of':1, 'on':1, 'underneath':2, 'under':2, 'next to':3, 'beside':3}
INVALID = re.compile(r"\b(?:and|or|if|unless|not|never|no|maybe|might|possibly|is|are|aren't|isn't|"
                     r"was|were|did|where|when|what|who|which|how|why|please|remember|forget|"
                     r"put|tell|move|moved|left|would|could|can|should|don't|dont|in|inside|into|"
                     r"under|behind|on|beside|underneath|near|at|out|from|instead|now|somewhere|something|somebody|"
                     r"there|here|with|by|but|then|about|that|than|to)\b")
ATTRS = ('my name', 'my favorite ', 'my favourite ', 'my preferred ', 'my birthday',
         'my home town', 'my hometown', 'my job', 'my project', 'my plan', 'my hobby')
SELF = {'i', 'me', 'myself', 'you', 'yourself', 'we', 'us', 'he', 'she', 'him', 'her'}


def normalize(line):
    s = line.lower().replace('’', "'").replace('‘', "'")
    s = ' '.join(re.sub("[^a-z0-9' -]", " ", s).split())
    # The recognizer can change spelling or word boundaries across turns.
    for src, dst in (('favourite','favorite'), ('colour','color'), ('grey','gray'),
                     ('back pack','backpack'), ('book case','bookcase'), ('bed room','bedroom'),
                     ('head phones','headphones'), ('sun glasses','sunglasses'),
                     ('cell phone','phone'), ('key chain','keychain')):
        s = re.sub(r'\b' + src + r'\b', dst, s)
    s = re.sub(r"^(where|what|who)'?s ", r"\1 is ", s)
    s = re.sub(r"^it'?s ", "it is ", s)
    s = re.sub(r"^they'?re ", "they are ", s)
    s = re.sub(r"'s " + LINK + " ", r" is \1 ", s)
    s = re.sub(r"^(?:(?:hey cogitamus|okay|ok|please|um|well|actually|naturally|honestly|sorry|no|wait|so|and|"
               r"also|oh|now|instead|correction|i mean|can you|could you|would you) )+", "", s)
    return re.sub(r"(?: (?:please|for me|now|instead|again|today please))+$", "", s).strip()


def canonical(s):
    return re.sub('^(?:my|the|an|a|our|your|some|this|that) ', '', s.strip())


def capital(s):
    return s[:1].upper() + s[1:]


def join(items, link='and'):
    if len(items) < 2:
        return ''.join(items)
    return ', '.join(items[:-1]) + ' ' + link + ' ' + items[-1]


def valid(s):
    return (bool(s) and 0 < len(s.split()) <= 6 and len(s) <= 48 and
            s not in SELF | {'my', 'a', 'an', 'the', 'your', 'our'} and
            not INVALID.search(s) and all(re.fullmatch("[a-z0-9]+(?:[-'][a-z0-9]+)*", x)
                                           for x in s.split()))


@dataclass(frozen=True)
class Word:
    name: str
    label: str
    role: str


class English:
    def __init__(self):
        self.words = {}
        self.ids = {}
        self.active = set()
        self.subjects = set()
        self.options = []
        self.next_id = 100

    def intern(self, raw, role='thing'):
        name = canonical(raw) if role == 'thing' else raw
        if not valid(name) or name in PRONOUNS:
            raise ValueError('Unclear reference')
        key = (role, name)
        if key in self.ids:
            return self.ids[key]
        if role == 'thing':
            if raw == name:
                label = name if name in PLACES or name.endswith('s') else name.title()
            else:
                label = ('your ' if raw.startswith(('my ', 'our ')) else 'the ') + name
        elif role == 'topic':
            label = re.sub('^my ', 'your ', raw)
        else:
            label = raw
        code = self.next_id
        if code > 4000:
            raise ValueError('Too many vocabulary items')
        self.next_id += 1
        self.ids[key] = code
        self.words[code] = Word(name, label, role)
        return code

    def candidates(self, raw):
        name = canonical(raw)
        if not name or not valid(name):
            raise ValueError('Missing name')
        exact = self.ids.get(('thing', name))
        if exact in self.active:
            return [exact]
        if not raw.startswith(('a ', 'an ')):
            matches = sorted(k for k in self.active if self.words[k].name.endswith(' ' + name))
            if matches:
                return matches
        return [self.intern(raw)]

    def request(self, op, *slots, link='in'):
        rel = REL.get(link, 0)
        tag = [rel] if rel else []
        if rel:
            op = {1:20,7:21,6:22}[op]
        args = [0, 0]
        question = []
        for idx, raw in enumerate(slots):
            if raw in PRONOUNS:
                continue
            options = self.candidates(raw)
            if len(options) == 1:
                args[idx] = options[0]
            elif question or len(options) > 6:
                return [10]
            else:
                question = [14, op, idx + 1, options]
        if question:
            return [*question[:3], *args, *tag, *question[3]]
        return [op, *args[:len(slots)], *tag]

    def parse(self, text, pronunciation=None):
        try:
            tokens = self._parse(text)
            # If a spoken question names an unknown object one sound away
            # from a known one, offer both. Only the user can resolve it.
            if (pronunciation is not None and tokens[0] in (2, 7, 21)
                    and tokens[1] and tokens[1] not in self.active and self.subjects):
                query = self.words[tokens[1]].name
                sounds = pronunciation(query)
                near = []
                if len(sounds) >= 3:
                    for key in sorted(self.subjects):
                        name = self.words[key].name
                        if len(name.split()) != len(query.split()):
                            continue
                        other = pronunciation(name)
                        if len(other)==len(sounds) and sum(a!=b for a,b in zip(sounds,other)) <= 1:
                            near.append(key)
                if 0 < len(near) <= 3:
                    return [14,tokens[0],1,0,*(tokens[2:] or [0]),*near,tokens[1]]
            return tokens
        except ValueError:
            return [10]

    def _parse(self, text):
        s = normalize(text)
        match = lambda pat: re.fullmatch(pat, s)
        if self.options:
            ans = re.sub(r"^(?:i meant |i mean |it is |it's )", '', s)
            ans = re.sub(r' (?:ones?|please)$', '', canonical(ans))
            if ans in ('first', 'second', 'last'):
                return [15, self.options[{'first':0, 'second':1, 'last':-1}[ans]]]
            choices = [k for k in self.options if self.words[k].name == ans or
                       self.words[k].name.startswith(ans + ' ')]
            if len(choices) == 1:
                return [15, choices[0]]
        if match(r"(hi|hello|hey|good (morning|afternoon|evening)|how are you)( there| cogitamus)?"):
            return [9]
        if match(r"(help|what can (?:you|i) (?:do|say)|who are you|what (?:are you|is cogitamus)|how do you work)"):
            return [12]
        if match(r"(thank you|thanks|great|perfect|that's right|that is right)( very much| a lot)?"):
            return [13]
        if match(r"(why|why is that|how (?:do|did) you know(?: that)?|how come|explain(?: that| your answer)?|what makes you (?:say|think) that)"):
            return [3]
        if match(r"(say that|repeat(?: that)?|what did you say|one more time)"):
            return [11]
        if match(r"(forget (?:everything|it all|all of that)|clear (?:your |the )?memory|start (?:over|again)|reset)"):
            return [5]
        if match(r"(what (?:do you (?:remember|know)|did i tell you) about me|my profile|what are my preferences)"):
            return [19]
        if match(r"(what (?:do you (?:remember|know)|did i tell you|have i told you)|recap|where is everything|what do you remember about my things)"):
            return [8]

        if match(r"(what do i (?:like|prefer)|what is my preference)"):
            return [17, self.intern('my preference', 'topic')]
        if match(r"(who am i|do you (?:know|remember) my name|what do you call me)"):
            return [17, self.intern('my name', 'topic')]
        if m := match(r"(?:call me|my name is|i go by) (.+)"):
            return [16, self.intern('my name', 'topic'), self.intern(m[1], 'value')]
        if m := match(r"i (?:like|prefer|love) (.+)"):
            return [16, self.intern('my preference', 'topic'), self.intern(m[1], 'value')]
        if m := match(r"(?:forget|remove)(?: about)? (.+)"):
            topic = m[1]
            if topic.startswith(ATTRS) or ('topic', topic) in self.ids:
                return [18, self.intern(topic, 'topic')]
            return self.request(4, topic)

        if m := match(r"(?:what(?: is| are| do i have)|which things are) " + LINK + " (.+)"):
            return self.request(6, m[2], link=m[1])
        if m := match(r"(?:is|are) (.+?) (?:still )?" + LINK + " (.+)"):
            return self.request(7, m[1], m[3], link=m[2])
        if m := match(r"(?:tell me |do you (?:know|remember) |remind me )?where (?:can i find |should i look for |(?:did i |i )(?:put|leave|keep|store|place) |(?:is|are) )?(.+?)(?: (?:is|are|located|is located|are located))?"):
            return self.request(2, m[1])
        if m := match(r"(?:find|locate|look for|help me find|what about|how about) (.+)"):
            return self.request(2, m[1])
        if m := match(r"(?:what is|who is|when is|tell me about|what do you remember about|what did i tell you about) (.+)"):
            return [17, self.intern(m[1], 'topic')]

        if '?' in text:
            return [10]
        s = re.sub(r'^(?:remember(?: that)?|keep in mind that|do remember|i told you that) ', '', s)
        s = re.sub(r"^(?:it'?s|they'?re) ", lambda m:'it is ' if m[0][0]=='i' else 'they are ', s)
        if m := match(LINK + " (.+)"):
            return self.request(1, 'it', m[2], link=m[1])
        move = LINK[:-1] + "|to)"
        if m := match(r"(?:i (?:just )?(?:left|put|placed|keep|hid|stored|moved|took|packed|dropped) |move |put )(.+?) " + move + " (.+)"):
            return self.request(1, m[1], m[3], link=m[2])
        if m := match(r"(.+?) (?:is|are|goes|go|belongs|belong|lives|live|moved) (?:now )?" + move + " (.+)"):
            return self.request(1, m[1], m[3], link=m[2])
        if m := match(r"(.+?) (?:is|means) (.+)"):
            if m[1].startswith(('why ', 'who ', 'which ', 'how ', 'what ', 'if ', 'where ')):
                return [10]
            return [16, self.intern(m[1], 'topic'), self.intern(m[2], 'value')]
        return [10]

    def label(self, i):
        return self.words[i].label if i else 'it'

    def verb(self, i):
        last = self.words[i].name.split()[-1]
        plural = last in PLURAL or (last.endswith('s') and not last.endswith(('ss', 'us', 'is', 'as')))
        return 'are' if plural else 'is'

    def at(self, code, relation=0):
        if relation:
            return ['', 'on ', 'under ', 'beside '][relation] + self.label(code)
        return ('at ' if self.words[code].name in {'work', 'home', 'school', 'college', 'church', 'camp'}
                else 'in ') + self.label(code)

    def route(self, chain, links=None):
        links = links or [0]*(len(chain)-1)
        parts = [self.at(i, rel) for i,rel in zip(chain[1:4], links)]
        relation = ', '.join(parts)
        if len(chain) > 4:
            relation += ', and ultimately ' + self.at(chain[-1], links[-1])
        return f'{self.label(chain[0])} {self.verb(chain[0])} {relation}'

    def profile(self, key, value):
        k, v = self.label(key), self.label(value)
        if k == 'your name':
            return 'your name is ' + v.title()
        if k == 'your preference':
            return 'you like ' + v
        return k + ' is ' + v

    def render(self, received):
        op, *a = received['tokens']
        facts = received.get('facts') or []
        self.active = {n for edge in facts for n in edge}
        self.subjects = {k for k, _ in facts}
        self.options = a if op == 118 else []
        if op == 106:
            next_id = self.next_id
            self.__init__()
            self.next_id = next_id
        if op in (101,126):
            item, dest, old = a[:3]
            rel = a[3] if op == 126 else 0
            if old:
                return f"Got it. {capital(self.label(item))} {self.verb(item)} now {self.at(dest,rel)}."
            return capital(self.route([item, dest], [rel])) + '. I’ll remember that.'
        links = None
        if op in (127,128,129,130):
            op = {127:102,128:103,129:109,130:110}[op]
            links, a = a[1::2], a[::2]
        if op == 102:
            return capital(self.route(a, links)) + '.'
        if op == 103:
            steps = [self.route(a[i:i+2], links[i:i+1] if links else None) for i in range(min(len(a)-1, 4))]
            if len(a)>5:
                return 'I followed the locations you gave me. ' + capital(self.route(a,links)) + '.'
            return 'You told me ' + join(steps) + '.'
        if op == 104 and a[0]:
            return f"I don’t know where {self.label(a[0])} {self.verb(a[0])} yet. Where should I look?"
        if op == 104:
            return 'Which object do you mean?'
        if op in (105,122):
            return 'I’ve forgotten ' + self.label(a[0]) + '.'
        if op in (107,131):
            where = self.at(a[0], a[1] if op == 131 else 0)
            names = [self.label(i) for i in a[2 if op == 131 else 1:]]
            if not names:
                return "I don’t know of anything " + where + '.'
            return 'I have ' + self.enumerate(names) + ' ' + where + '.'
        if op in (108,123,132):
            if not a:
                return 'I don’t have any notes about you yet.' if op == 123 else 'I don’t remember anything yet.'
            if op == 132:
                triples = zip(a[::3],a[1::3],a[2::3])
            else:
                triples = ((i, 4 if self.words[i].role == 'topic' else 0, j) for i,j in zip(a[::2],a[1::2]))
            claims = [self.profile(i,j) if r == 4 else self.route([i,j],[r]) for i,r,j in triples]
            return self.enumerate([capital(q) for q in claims], sentence=True) + '.'
        if op in (109,110):
            return ('Yes. ' if op == 109 else 'I have a different location. ') + capital(self.route(a,links)) + '.'
        if op == 118:
            return 'Do you mean ' + join([self.label(n) for n in a], 'or') + '?'
        if op in (119,120):
            fact = self.profile(a[0],a[1])
            if op == 120:
                return capital(fact) + '.'
            if self.label(a[0]) == 'your name' and a[2] == 0:
                return 'Nice to meet you, ' + self.label(a[1]).title() + '.'
            return ('Got it. ' if a[2] else 'I’ll remember that. ') + capital(fact) + '.'
        if op == 121:
            return 'You haven’t told me about ' + self.label(a[0]) + ' yet.'
        return {
            106: 'I’ve cleared my memory. We can start fresh.',
            111: 'That would create a loop in the locations. I kept the previous information.',
            112: 'Ask me where something is first. Then I can explain how I found it.',
            113: 'Hi, I’m Cogitamus. What would you like me to remember?',
            114: 'I missed that. Try telling me where something is, or ask what I remember.',
            115: 'I’m Cogitamus. I can remember facts and trace where things are. Try saying, my keys are in my bag.',
            116: 'You’re welcome.',
            117: 'My memory is full. Ask me to forget something first.',
        }[op]

    @staticmethod
    def enumerate(items, sentence=False):
        short = items[:4]
        summary = '. '.join(short) if sentence else join(short)
        if len(items) > 4:
            summary += f', plus {len(items)-4} more'
        return summary
