package recall

import "regexp"

// SpokenSession supports naming an object, then giving its location as
// a short answer. A mention only sets conversational focus. It never
// establishes a location or identifies an object in the physical world.
type SpokenSession struct {
	Session
	awaitingPlace bool
}

var introduction = regexp.MustCompile(`^(?:(this|that) is|(these|those) are) (?:the|my|our) ([a-z]+(?:[ -][a-z]+){0,2})[.!]?$`)
var shortPlace = regexp.MustCompile(`^(?:in|inside|on|at|under|behind|beside|near|above|below|by|next to|in front of) (?:the|my|our|a|an) [a-z]+(?:[ -][a-z]+){0,3}[.!]?$`)
var qualified = regexp.MustCompile(`\b(?:no|not|never|maybe|probably|might|if|or|and|but|that|which|with|on|at|in|under|near|by|is|are|was|were|here|there|now|yesterday|tomorrow)\b`)

func (s *SpokenSession) Turn(b *Bank, text string, now int64) Result {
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
	if waiting && shortPlace.MatchString(input) {
		// Re-enter the ordinary parser, reference resolution and Fari write
		// policy. The short answer has no special authority to save a fact.
		text = name(s.Focus) + " " + copula(s.Focus) + " " + input
	}
	return s.Session.Turn(b, text, now)
}
