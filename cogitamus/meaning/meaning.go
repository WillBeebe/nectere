// Package meaning maps one English transcript clause to a proposed memory
// operation. A frozen neural classifier chooses the intent. A typed grammar
// then copies literal spans for that intent; unsupported forms abstain.
package meaning

import (
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning/internal/rules"
)

// Frame is data only. For give/plan, Subject is the giver, Object the item,
// Extra the recipient. For relation, Subject is Object's Extra. For locate,
// Extra is the canonical spatial preposition. For who with a relationship,
// Subject is the anchor person and Extra is the role being sought. Confidence is
// the intent softmax score, not a probability that a fact is true.
type Frame struct {
	Op         string  `json:"op"`
	Subject    string  `json:"subject,omitempty"`
	Object     string  `json:"object,omitempty"`
	Extra      string  `json:"extra,omitempty"`
	Time       string  `json:"time,omitempty"`
	Uncertain  bool    `json:"uncertain,omitempty"`
	Confidence float64 `json:"confidence"`
}

var (
	prefix       = regexp.MustCompile(`(?i)^(?:well|okay|ok|uh|um|hey|actually|no actually|correction|sorry|please|remember(?: that)?|just so you know|i mean) `)
	hedge        = regexp.MustCompile(`(?i)^(?:i think|i guess|maybe|perhaps|i believe|probably|i am not sure but|i suspect) `)
	tentative    = regexp.MustCompile(`(?i)\b(?:may|might|could|probably|possibly|would)\b`)
	negated      = regexp.MustCompile(`(?i)\b(?:never|not|if|unless|without|instead|or|and|but|no longer)\b|n't\b`)
	question     = regexp.MustCompile(`(?i)^(?:do|did|does|is|are|was|were|has|have|had|can|will|would|should|could|what|why|who|where|how|when|whose|which) `)
	articles     = regexp.MustCompile(`(?i)^(?:a|an|the|my|our|your) `)
	articleOnly  = regexp.MustCompile(`(?i)^(?:a|an|the|my|our|your|his|her own|some|to|in|at|on|with|of|all|everything|anything|nothing)$`)
	contractions = regexp.MustCompile(`(?i)\b(where|who|what|that|it|there|he|she|here)'s\b`)
	future       = regexp.MustCompile(`(?i)\b(i|she|he|you|we|they|[\p{L}-]+)'ll\b`)
	spacing      = regexp.MustCompile(`[\s,:]+\s*`)
	split        = regexp.MustCompile(`[.!?;]\s+|[\r\n]`)
	spoken       = strings.NewReplacer("I'm ", "I am ", "i'm ", "i am ", "they're ", "they are ", "They're ", "They are ")
	now          = regexp.MustCompile(`(?i) (?:right )?now$`)
)

const day = `(?:today|yesterday|tomorrow|last night|this morning|this afternoon|tonight|(?:on |last |next )?(?:mon|tues|wednes|thurs|fri|satur|sun)day)`

var startDay = regexp.MustCompile(`(?i)^` + day + ` `)
var endDay = regexp.MustCompile(`(?i) ` + day + `$`)

// Parse consumes a single clause. Resolve pronouns and entity identities
// separately against the speaker's authorized memory.
func Parse(text string) Frame {
	reject := Frame{Op: "unknown", Uncertain: true}
	text = strings.TrimSpace(text)
	if len(text) == 0 || len(text) > 1024 || split.MatchString(text) {
		return reject
	}
	asked := strings.Contains(text, "?")
	s := strings.ReplaceAll(strings.Trim(text, ".,?!;: "), "’", "'")
	s = strings.TrimSpace(spacing.ReplaceAllString(s, " "))
	s = contractions.ReplaceAllString(s, "$1 is")
	s = future.ReplaceAllString(s, "$1 will")
	s = spoken.Replace(s)
	var f Frame
	for {
		before := s
		s = prefix.ReplaceAllString(s, "")
		if hedge.MatchString(s) {
			f.Uncertain = true
			s = hedge.ReplaceAllString(s, "")
		}
		if t := startDay.FindString(s); t != "" && f.Time == "" {
			f.Time = strings.TrimSpace(t)
			s = strings.TrimPrefix(s, t)
		}
		if before == s {
			break
		}
	}
	if t := endDay.FindString(s); t != "" && f.Time == "" {
		f.Time = strings.TrimSpace(t)
		s = strings.TrimSuffix(s, t)
	}
	s = now.ReplaceAllString(s, "")
	if len(s) == 0 || len(strings.Fields(s)) > 48 || negated.MatchString(s) {
		return reject
	}
	_, p, k := frozen.predict(features(s))
	f.Op, f.Confidence = labels[k], p[k]
	score := uint64(f.Confidence * 1000)
	f.Uncertain, _ = rules.Clarify(f.Uncertain || tentative.MatchString(s), score)
	switch f.Op {
	case "locate", "give", "has", "relation", "plan", "forget", "undo", "confirm", "deny":
		if asked || question.MatchString(s) {
			return reject
		}
	}
	ok, _ := rules.Accept(f.decode(s), score)
	if !ok {
		return reject
	}
	return f
}

// A role describes the destination of each copied capture, in order.
// No other grammar is tried if the predicted intent has no valid form.
type pattern struct {
	roles string
	re    *regexp.Regexp
}

func form(roles, expr string) pattern {
	re := regexp.MustCompile("(?i)^(?:" + expr + ")$")
	if re.NumSubexp() != len(roles) {
		panic(expr)
	}
	return pattern{roles, re}
}

const (
	place      = `(?:in|on|at|inside(?: of)?|within|into|onto|under(?:neath)?|near|beside|by|above|over|outside|against|below|behind|next to|in front of|to)`
	kin        = `(brother|sister|father|mother|parent|daughter|son|child|friend|partner|wife|husband|uncle|aunt|cousin|boss|manager|colleague|coworker|dad|mom|roommate)`
	placed     = `(?:put|placed|stored|left|keeps?|moved|hid|set|dropped)`
	possession = `(?:has|had|have|holds?|keeps?|carries|owns?|took|got|(?:is|are|am) (?:holding|carrying))`
	gave       = `(?:(?:has |have )?given|gave|handed|passed|lent|loaned|sent|returned)`
	planned    = `(?:will|may|might|could|would|plans? to|wants? to|intends? to|promised to|(?:is|are|am) going to) (?:give|hand|pass|lend|loan|send|return)`
)

func transfer(verb string) []pattern {
	return []pattern{
		form("soe", `(.+?) `+verb+` (.+?) to (.+)`),
		form("seo", `(.+?) `+verb+` (.+?) ((?:a|an|the|my|our|his|her|your|their) .+)`),
		form("seo", `(.+?) `+verb+` (\S+) (.+)`),
	}
}

var grammar = map[string][]pattern{
	"locate": {
		form("seo", `.+? `+placed+` (.+?) (`+place+`) (.+)`),
		form("seo", `(.+?) (?:is|are|was|were|might be|may be|could be) (?:(?:now|still|probably|right) )?(`+place+`) (.+)`),
	},
	"has": {
		form("os", `.+? left (.+?) with (.+)`),
		form("os", `(.+?) (?:is|are|was|were) with (.+)`),
		form("so", `(.+?) `+possession+` (.+?)(?: with (?:him|her|me|them))?`),
	},
	"give": transfer(gave),
	"plan": transfer(planned),
	"relation": {
		form("soe", `(.+?) is (.+?)'s `+kin),
		form("oes", `(.+?)'s `+kin+` is (.+)`),
		form("seo", `(.+?) is (?:the )?`+kin+` of (.+)`),
		form("soe", `(.+?) is (my|his|her|their|our|your) `+kin),
		form("oes", `(my|his|her|their|our|your) `+kin+` is (.+)`),
	},
	"where": {
		form("s", `where (?:is|are|was|were) (.+?)(?: now| right now| last seen)?`),
		form("s", `where (?:did|do|does|can) .+? (?:put|leave|keep|store|find|hide|place|move) (.+?)(?: to)?`),
		form("s", `(?:do you know|can you tell me|tell me) where (.+?) (?:is|are)`),
		form("s", `(?:find|locate) (.+)`),
	},
	"who": {
		form("se", `who is (.+?)'s `+kin),
		form("se", `who is (my|his|her|their|our|your) `+kin),
		form("es", `who is (?:the )?`+kin+` of (.+)`),
		form("s", `who (?:has|had|is holding|is carrying|owns|holds|took|keeps|is) (.+?)(?: with)?`),
		form("s", `who did .+? (?:give|hand|pass|lend|loan|send|return) (.+?) to`),
	},
	"what": {
		form("s", `what (?:is|are) (?:`+place+`|with) (.+)`),
		form("s", `what (?:does|do) (.+?) (?:have|hold|carry|own|keep)`),
		form("s", `what is (.+?) (?:holding|carrying)`),
		form("s", `what did .+? give to (.+)`),
		form("s", `(?:what do you (?:know|remember)|tell me) about (.+)`),
		form("s", `what is (.+)`),
	},
	"why": {
		form("s", `why (?:is|are) (.+?) (?:there|`+place+` .+)`),
		form("", `why(?: .+)?|how do you know(?: .+)?|what is your source`),
	},
	"history": {
		form("s", `(?:where (?:was|were)|who had|what happened to|(?:show me the |show )?history of) (.+?)(?: before| earlier| previously)?`),
		form("s", `(?:where did .+? keep|when did .+? move) (.+?)(?: before)?`),
		form("s", `where did (.+?) use[d]? to be`),
	},
	"forget":  {form("s", `forget where (.+) (?:is|are)`), form("s", `(?:forget(?: about)?|remove|delete|erase) (.+)`)},
	"undo":    {form("", `undo(?: that| the last change| my last statement)?|go back|take that back|cancel that`)},
	"confirm": {form("", `(?:yes )?(?:yes|yeah|yep|please|that is correct|that is right|that is it|correct|right|sure|confirm)`)},
	"deny":    {form("", `no|nope|(?:no )?that is wrong|wrong|deny|cancel|no thanks`)},
}

func (f *Frame) decode(s string) bool {
	for _, pat := range grammar[f.Op] {
		m := pat.re.FindStringSubmatch(s)
		if m == nil {
			continue
		}
		for i, role := range pat.roles {
			slot := m[i+1]
			if f.Op == "relation" && role == 'o' || f.Op == "who" && pat.roles == "se" && role == 's' {
				switch strings.ToLower(slot) {
				case "my":
					slot = "I"
				case "her":
					slot = "she"
				case "his":
					slot = "he"
				case "their":
					slot = "they"
				}
			}
			slot = articles.ReplaceAllString(slot, "")
			preposition := f.Op == "locate" && role == 'e'
			if (!preposition && articleOnly.MatchString(slot)) || len(strings.Fields(slot)) > 9 {
				return false
			}
			switch role {
			case 's':
				f.Subject = slot
			case 'o':
				f.Object = slot
			case 'e':
				f.Extra = slot
				if f.Op != "give" && f.Op != "plan" {
					f.Extra = strings.ToLower(slot)
				}
				if f.Op == "locate" {
					switch f.Extra {
					case "into":
						f.Extra = "in"
					case "onto":
						f.Extra = "on"
					case "within", "inside of":
						f.Extra = "inside"
					case "underneath":
						f.Extra = "under"
					case "to":
						f.Extra = "at"
					}
				}
			}
		}
		return true
	}
	return false
}
