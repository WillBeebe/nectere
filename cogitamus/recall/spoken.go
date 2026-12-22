package recall

import (
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

// SpokenSession supports naming an object, then giving its location as
// a short answer. A mention only sets conversational focus. It never
// establishes a location or identifies an object in the physical world.
type SpokenSession struct {
	Session
	awaitingPlace bool
}

const spokenPlace = `(?:in|inside|on|at|under|behind|beside|near|above|below|by|next to|in front of) (?:the|my|our|a|an) `

var introduction = regexp.MustCompile(`^(?:(this|that) is|(these|those) are) (?:the|my|our) ([a-z]+(?:[ -][a-z]+){0,2})[.!]?$`)
var shortPlace = regexp.MustCompile(`^` + spokenPlace + `[a-z]+(?:[ -][a-z]+){0,3}[.!]?$`)
var spokenLocation = regexp.MustCompile(`\b` + spokenPlace + `\S`)
var qualified = regexp.MustCompile(`\b(?:no|not|never|maybe|probably|might|if|or|and|but|that|which|with|on|at|in|under|near|by|is|are|was|were|here|there|now|yesterday|tomorrow)\b`)

// A speaker can pick up a conversation mid-thought. Only remove markers at
// the turn boundary, before checking for introductions or splitting clauses.
// Keep the original case, hedges, question marks and any internal conjunction.
var spokenLead = regexp.MustCompile(`(?i)^(?:(?:well|okay|ok|uh|um|hey|actually|so|and(?:[, \t]+then)?)[, \t]+)+`)
var connective = regexp.MustCompile(`(?i)\b(?:and|so)\b`)

func (s *SpokenSession) Turn(b *Bank, text string, now int64) Result {
	return s.Interpret(b, text, now, SpeechOptions{})
}

// SpeechOptions is per turn. Review uses the Fari clarification path even
// when the original grammar considers the transcript unambiguous.
type SpeechOptions struct {
	Review   bool
	Fallback func() meaning.Frame
	Check    func(string, meaning.Frame) meaning.Frame
}

// Interpret preserves the ordinary spoken parser. A second pass can only
// request a lookup or propose a location for explicit confirmation. Neither
// the model nor another listener receives the session or any saved facts.
func (s *SpokenSession) Interpret(b *Bank, text string, now int64, opts SpeechOptions) Result {
	text = strings.TrimSpace(text)
	lead := spokenLead.FindString(text)
	text = text[len(lead):]
	input := key(text)
	waiting := s.awaitingPlace
	s.awaitingPlace = false
	if m := introduction.FindStringSubmatch(input); m != nil && !qualified.MatchString(m[3]) {
		item := m[3]
		verb := "is"
		if m[2] != "" {
			verb = "are"
		}
		// Do not attach an ambiguous label to a previously mentioned object.
		if _, ok := b.resolve(item); !ok {
			s.pending, s.last, s.Focus = nil, nil, ""
			return ask()
		}
		s.pending, s.last, s.Focus = nil, nil, item
		s.awaitingPlace = true
		return say("clarify", "Where "+verb+" "+name(item)+"?")
	}
	short := waiting && shortPlace.MatchString(input)
	if short {
		// Re-enter the ordinary parser, reference resolution and Fari write
		// policy. The short answer has no special authority to save a fact.
		text = name(s.Focus) + " " + copula(s.Focus) + " " + input
	}
	r := s.Session.turn(b, text, now, connective.MatchString(lead), opts.Review)
	var f meaning.Frame
	if opts.Review && opts.Check != nil && !short && r.Op == "confirm" {
		direct := meaning.Parse(text)
		if direct.Op == "locate" && s.ref(direct.Subject) == direct.Subject && s.ref(direct.Object) == direct.Object {
			// An unresolved check must leave no pending fact for a later yes.
			s.pending = nil
			f = opts.Check(text, direct)
			if f.Op != "locate" {
				return say("clarify", "I couldn't verify that location. Could you say where the item is now?")
			}
		}
	} else if r.Op == "chat" && opts.Fallback != nil {
		f = opts.Fallback()
	}
	if f.Op != "" {
		switch f.Op {
		case "where":
			return s.Query(b, meaning.Frame{Op: "where", Subject: f.Subject})
		case "locate":
			e := s.edge(f)
			if !e.valid() || !position(e.Verb) || e.Verb == "with" {
				return ask()
			}
			var ok bool
			if e.Subject, ok = b.resolve(e.Subject); !ok {
				return ask()
			}
			if e.Object, ok = b.resolve(e.Object); !ok {
				return ask()
			}
			return s.Suggest(b, e, now)
		}
	}
	if r.Op == "chat" && spokenLocation.MatchString(input) {
		return say("clarify", "I didn't save a location. Could you name one item and where it is?")
	}
	return r
}
