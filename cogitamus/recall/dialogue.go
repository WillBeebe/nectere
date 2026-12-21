package recall

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph"
	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall/internal/policy"
)

// Session is short-term context for one conversation with one mind. Never
// persist it, transfer it with a lesson, or reuse it across speakers.
type Session struct {
	Focus, Person, Place string
	pending              *Edge
	last                 []Fact
	undo, version        uint64
	undoCount            int
}
type Result struct {
	Op       string  `json:"op"`
	Answer   string  `json:"answer"`
	Evidence []Fact  `json:"evidence,omitempty"`
	Score    float64 `json:"score,omitempty"`
}

func say(op, message string, fs ...Fact) Result { return Result{Op: op, Answer: message, Evidence: fs} }
func ask() Result                               { return say("clarify", "Could you say which person, object or place you mean?") }
func (s Session) ref(x string) string {
	switch key(x) {
	case "i", "me", "myself":
		return "you"
	case "it", "them", "they", "that", "this", "those", "one":
		return s.Focus
	case "he", "she", "him", "her", "his":
		return s.Person
	case "there":
		return s.Place
	}
	return x
}

func (s *Session) edge(f meaning.Frame) Edge {
	a, o := s.ref(f.Subject), s.ref(f.Object)
	switch f.Op {
	case "locate":
		v := f.Extra
		switch v {
		case "to", "into", "within", "inside of":
			v = "in"
		case "onto":
			v = "on"
		case "underneath":
			v = "under"
		}
		return Edge{Subject: a, Verb: v, Object: o}
	case "has":
		return Edge{Subject: o, Verb: "with", Object: a}
	case "give":
		return Edge{Subject: o, Verb: "with", Object: s.ref(f.Extra)}
	case "plan":
		return Edge{Subject: o, Verb: "plan", Object: s.ref(f.Extra), Detail: a, When: f.Time}
	case "relation":
		return Edge{Subject: a, Verb: "relation", Object: o, Detail: f.Extra}
	}
	return Edge{}
}
func (s *Session) focus(f Fact) {
	s.Focus = f.Subject
	switch f.Verb {
	case "relation":
		s.Person = f.Subject
	case "with", "plan":
		s.Person = f.Object
	default:
		if position(f.Verb) {
			s.Place = f.Object
		}
	}
}
func (s *Session) propose(b *Bank, e Edge, uncertain, confirm bool, now int64) Result {
	if !e.valid() {
		return ask()
	}
	how, err := b.check(e, "", "", uncertain, false)
	if err != nil {
		return say("decline", "I didn't save that because "+err.Error()+".")
	}
	if how == policy.ActionDecline {
		return ask()
	}
	if how == policy.ActionClarify && !confirm {
		s.pending = &e
		s.version = b.Next
		return say("confirm", "Should I remember this? "+e.String()+".")
	}
	if old, ok := b.world().edges[e.address()]; ok && old.Edge == e && old.From == "" {
		s.focus(old)
		s.last = []Fact{old}
		return say("known", "I already have that. "+e.String()+".", old)
	}
	f := b.add(e, "", "", now)
	s.undo = f.ID
	s.undoCount = 1
	s.focus(f)
	s.last = []Fact{f}
	return say("save", f.String()+".", f)
}

// Suggest requires explicit confirmation for a broader decoder's proposal.
func (s *Session) Suggest(b *Bank, e Edge, now int64) Result {
	return s.propose(b, e, true, false, now)
}
func (b Bank) resolve(x string) (string, bool) {
	candidates := map[string]string{}
	for _, f := range b.Current() {
		for _, v := range []string{f.Subject, f.Object} {
			if key(v) == key(x) {
				return v, true
			}
			if strings.HasSuffix(key(v), " "+key(x)) {
				candidates[key(v)] = v
			}
		}
	}
	switch graph.Resolve(true, len(candidates)) {
	case graph.Ask:
		return "", false
	case graph.Follow:
		for _, v := range candidates {
			return v, true
		}
	}
	return x, true
}
func facts(fs []Fact, source bool) string {
	var parts []string
	for _, f := range fs[:min(6, len(fs))] {
		line := f.String()
		if source {
			who := "You told me"
			if f.From != "" {
				who = capFirst(f.From) + " taught me"
			}
			line = who + " that " + sentenceCase(line, f.Subject)
		}
		parts = append(parts, line+".")
	}
	if len(fs) > 6 {
		parts = append(parts, fmt.Sprintf("I have %d more.", len(fs)-6))
	}
	return strings.Join(parts, " ")
}
func sentenceCase(t, subject string) string {
	for _, v := range []string{"You ", "The ", "Your "} {
		if strings.HasPrefix(t, v) {
			return strings.ToLower(v) + strings.TrimPrefix(t, v)
		}
	}
	return t
}
func (s *Session) answer(b *Bank, op string, fs []Fact) Result {
	if len(fs) == 0 {
		s.last = nil
		return say("unknown", "I don't know that yet.")
	}
	s.last = fs
	return say(op, facts(fs, false), fs...)
}
func (b Bank) relative(role string) (string, bool) {
	var matches []string
	for _, v := range b.Current() {
		if v.Verb == "relation" && key(v.Object) == "you" && key(v.Detail) == key(role) {
			matches = append(matches, v.Subject)
		}
	}
	if len(matches) == 0 {
		return role, true
	}
	if len(matches) == 1 {
		return matches[0], true
	}
	return "", false
}
func (s *Session) Query(b *Bank, f meaning.Frame) Result {
	x := s.ref(f.Subject)
	if x == "" {
		return ask()
	}
	x, ok := b.resolve(x)
	if !ok {
		return ask()
	}
	s.Focus = x
	var fs []Fact
	switch f.Op {
	case "where", "who":
		if f.Extra != "" {
			for _, v := range b.Current() {
				if v.Verb == "relation" && key(v.Object) == key(x) && key(v.Detail) == key(f.Extra) {
					fs = append(fs, v)
				}
			}
			if len(fs) > 0 {
				s.Person = fs[0].Subject
			}
		} else {
			path, err := b.world().path(x)
			if err != nil {
				return ask()
			}
			if f.Op == "where" {
				fs = path
			} else {
				for i, step := range path {
					if step.Verb == "with" {
						fs = path[:i+1]
						break
					}
				}
			}
			if f.Op == "who" {
				for _, v := range b.Current() {
					if key(v.Subject) == key(x) && v.Verb == "relation" {
						fs = append(fs, v)
					}
				}
			}
			if len(fs) > 0 {
				s.focus(fs[0])
			}
		}
	case "history":
		for i := len(b.Log) - 1; i >= 0 && len(fs) < 6; i-- {
			v := b.Log[i]
			if key(v.Subject) == key(x) && position(v.Verb) {
				fs = append(fs, v)
			}
		}
		if len(fs) > 0 {
			s.last = fs
			lines := []string{"Latest record. " + fs[0].String() + "."}
			for _, v := range fs[1:] {
				lines = append(lines, fmt.Sprintf("Earlier, %s %s %s.", name(v.Subject), map[bool]string{false: "was", true: "were"}[copula(v.Subject) == "are"], v.Verb+" "+name(v.Object)))
			}
			return say("history", strings.Join(lines, " "), fs...)
		}
	case "what":
		for _, v := range b.Current() {
			match := key(v.Object) == key(x) || key(v.Subject) == key(x) || v.Verb == "plan" && key(v.Detail) == key(x)
			switch f.Extra {
			case "contents":
				match = (v.Verb == "in" || v.Verb == "inside") && key(v.Object) == key(x)
			case "held":
				match = v.Verb == "with" && key(v.Object) == key(x)
			case "general":
				match = match || v.Verb == "attribute" && key(v.Detail) == key(x)
			default:
				if position(f.Extra) {
					match = v.Verb == f.Extra && key(v.Object) == key(x)
				}
			}
			if match {
				fs = append(fs, v)
			}
		}
	}
	return s.answer(b, f.Op, fs)
}

var imagine = regexp.MustCompile(`(?i)^(?:what if|suppose|imagine(?: that)?|if) (.+?)(?:[?.!, ]+)(?:then )?where (?:would|will|are|is|could) (.+?)(?: be| end up)?[?.! ]*$`)
var conditional = regexp.MustCompile(`(?i)^(?:what if|suppose|imagine|if|what would|where would|could|would|should|let's say)\b`)
var bare = regexp.MustCompile(`(?i)^(?:my|the|a|an) `)

func (s *Session) simulate(b *Bank, m []string) Result {
	input := strings.TrimSpace(m[1])
	f := meaning.Parse(input)
	if f.Op == "unknown" {
		for _, pair := range [][2]string{{" move ", " moved "}, {" were ", " are "}, {" was ", " is "}, {" give ", " gave "}} {
			if strings.Contains(input, pair[0]) {
				f = meaning.Parse(strings.Replace(input, pair[0], pair[1], 1))
				break
			}
		}
	}
	e := s.edge(f)
	target, ok := b.resolve(s.ref(bare.ReplaceAllString(m[2], "")))
	if !ok || target == "" || !e.valid() || !position(e.Verb) {
		return say("imagine", "I couldn't model that move. Your memories are unchanged.")
	}
	a, ok := b.resolve(e.Subject)
	if !ok {
		return ask()
	}
	e.Subject = a
	w := b.world().fork(e)
	fs, err := w.path(target)
	if err != nil || len(fs) == 0 {
		return say("imagine", "I can't trace a path in that scenario. I haven't saved anything.")
	}
	return say("imagine", "In that scenario, "+sentenceCase(facts(fs, false), fs[0].Subject)+" Nothing changed in memory.", fs...)
}

var separator = regexp.MustCompile(`(?i)(?:[.;]\s+|\s+and\s+(?:then\s+)?)`)
var negativeNoun = regexp.MustCompile(`(?i)\b(?:no|neither|none|nothing|nobody|nowhere)\b`)
var correctionLead = regexp.MustCompile(`(?i)^no[, \t]+actually[, \t]+`)

// Compose up to four complete assertions in a scratch session. Commit or
// undo the entire group together. Questions and hedges cannot be writes.
func (s *Session) compose(b *Bank, parts []string, now int64) Result {
	if len(parts) > 4 {
		return say("clarify", "Please tell me a few facts at a time.")
	}
	trial, stage := b.Clone(), *s
	var saved []Fact
	for _, part := range parts {
		part = strings.TrimSpace(strings.TrimRight(part, ","))
		if part == "" {
			return say("chat", "")
		}
		r := stage.Turn(&trial, part, now)
		if r.Op != "save" && r.Op != "known" {
			if len(saved) > 0 {
				return say("clarify", "I couldn't save the whole sequence. Please tell me one fact at a time.")
			}
			return say("chat", "")
		}
		saved = append(saved, r.Evidence...)
	}
	n := len(trial.Log) - len(b.Log)
	if n == 0 {
		return say("known", facts(saved, false), saved...)
	}
	stage.undoCount = n
	stage.last = saved
	*s, *b = stage, trial
	return say("save", facts(saved, false), saved...)
}

// Turn returns op "chat" only when the caller may offer general conversation.
// The language model never receives a mutable bank or a transport capability.
func (s *Session) Turn(b *Bank, text string, now int64) Result {
	return s.turn(b, text, now, false, false)
}

func (s *Session) turn(b *Bank, text string, now int64, continuation, review bool) (out Result) {
	text = strings.TrimSpace(text)
	pending := s.pending
	s.pending = nil
	if m := imagine.FindStringSubmatch(text); m != nil {
		return s.simulate(b, m)
	}
	if conditional.MatchString(text) {
		return say("chat", "")
	}
	switch key(strings.Trim(text, ".?! ")) {
	case "what do you remember", "what do you know about me", "show my memories", "what have you learned":
		return s.answer(b, "recap", b.Current())
	}
	if parts := separator.Split(text, 5); len(parts) > 1 && !strings.Contains(text, "?") {
		if review {
			return say("clarify", "Please give me one fact at a time so I can check it with you.")
		}
		return s.compose(b, parts, now)
	}
	f := meaning.Parse(text)
	// Removing a spoken connective must not turn a fragment into permission
	// to confirm, retract or delete a memory.
	if continuation {
		switch f.Op {
		case "confirm", "deny", "undo", "forget":
			s.pending = pending
			return say("clarify", "Please say that command on its own.")
		}
	}
	defer func() {
		if f.Op != "unknown" {
			out.Score = f.Confidence
		}
	}()
	switch f.Op {
	case "deny", "confirm":
		if pending == nil {
			return say("chat", "")
		}
		if f.Op == "deny" {
			return say("cancel", "Okay, I left that out.")
		}
		if b.Next != s.version {
			return say("clarify", "Memory changed. Please tell me the fact again.")
		}
		return s.propose(b, *pending, false, true, now)
	case "why":
		if f.Subject != "" {
			r := s.Query(b, meaning.Frame{Op: "where", Subject: f.Subject})
			if r.Op != "where" {
				return r
			}
		}
		if len(s.last) == 0 {
			return say("unknown", "I don't have a memory to point to for that.")
		}
		return say("why", facts(s.last, true), s.last...)
	case "where", "who", "what", "history":
		if f.Op == "what" {
			t := strings.ReplaceAll(key(text), "what's", "what is")
			f.Extra = "general"
			if strings.HasPrefix(t, "what does ") || strings.HasPrefix(t, "what do ") && strings.Contains(t, " have") || strings.Contains(t, " holding") {
				f.Extra = "held"
			}
			fields := strings.Fields(t)
			if len(fields) > 2 && position(fields[2]) {
				f.Extra = fields[2]
				if fields[2] == "in" || fields[2] == "inside" {
					f.Extra = "contents"
				}
			}
		}
		return s.Query(b, f)
	case "locate", "has", "give", "plan", "relation":
		// The classifier can copy "no keys" as a literal item. Reject
		// negative assertions before proposing any changes to memory.
		if negativeNoun.MatchString(strings.TrimPrefix(text, correctionLead.FindString(text))) {
			return say("clarify", "I didn't save that. Could you tell me the corrected fact?")
		}
		e := s.edge(f)
		if position(e.Verb) || e.Verb == "plan" {
			var ok bool
			if e.Subject, ok = b.resolve(e.Subject); !ok {
				return ask()
			}
			if e.Object, ok = b.resolve(e.Object); !ok {
				return ask()
			}
		}
		if e.Verb == "with" || e.Verb == "plan" {
			name, ok := b.relative(e.Object)
			if !ok {
				return ask()
			}
			e.Object = name
		}
		if e.Verb == "with" || e.Verb == "relation" || e.Verb == "plan" {
			if key(e.Object) != "you" {
				e.Object = capFirst(e.Object)
			}
		}
		if e.Verb == "relation" {
			e.Subject = capFirst(e.Subject)
		}
		return s.propose(b, e, review || f.Uncertain || f.Time != "" && f.Op != "plan", false, now)
	case "forget":
		return say("forget", "Use the remove button beside a memory to forget it and its earlier versions.")
	case "undo":
		if len(b.Log) > 0 && b.Log[len(b.Log)-1].ID == s.undo && s.undo != 0 {
			b.Log = b.Log[:len(b.Log)-s.undoCount]
			b.Next++
			*s = Session{}
			return say("undo", "I undid the last change here.")
		}
		return say("undo", "There's no recent change of yours to undo here.")
	}
	s.last = nil
	return say("chat", "")
}

// Relevant selects only current local records for a read-only dialogue turn.
func (b Bank) Relevant(text string) []Fact {
	var includes []Fact
	tokens := " " + strings.Map(func(r rune) rune {
		if strings.ContainsRune("?!.,'’;", r) {
			return ' '
		}
		return r
	}, key(text)) + " "
	for _, v := range b.Current() {
		for _, word := range []string{v.Subject, v.Object, v.Detail} {
			if len(word) > 2 && key(word) != "you" && strings.Contains(tokens, " "+key(word)+" ") {
				includes = append(includes, v)
				break
			}
		}
	}
	return slices.Clip(includes[:min(6, len(includes))])
}
