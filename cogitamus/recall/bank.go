// Package recall runs a bounded set of personal-memory operations on a
// private graph. Callers own persistence, session boundaries and transport.
package recall

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall/internal/policy"
)

// Edge is the entire content delivered in a lesson. Older revisions and
// conversation history are never part of the lesson.
type Edge struct {
	Subject string `json:"subject"`
	Verb    string `json:"verb"`
	Object  string `json:"object"`
	Detail  string `json:"detail,omitempty"`
	When    string `json:"when,omitempty"`
}
type Fact struct {
	Edge
	ID    uint64 `json:"id"`
	From  string `json:"from,omitempty"`
	Proof string `json:"proof,omitempty"`
	At    int64  `json:"at"`
}
type Bank struct {
	Next uint64 `json:"next"`
	Log  []Fact `json:"log,omitempty"`
}

func (b Bank) Clone() Bank { b.Log = slices.Clone(b.Log); return b }

// CanonicalName normalizes a lookup name once, with no allocation for
// printable lower-case ASCII names that already have canonical spacing.
func CanonicalName(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < ' ' || c > 126 || c >= 'A' && c <= 'Z' || c == ' ' && (i == 0 || i+1 == len(s) || s[i-1] == ' ') {
			return strings.Join(strings.Fields(strings.ToLower(strings.ReplaceAll(s, "’", "'"))), " ")
		}
	}
	return s
}
func key(s string) string { return CanonicalName(s) }
func position(v string) bool {
	switch v {
	case "in", "on", "near", "under", "over", "above", "below", "by", "beside", "next to", "behind", "at", "with", "inside", "outside", "between", "in front of", "against":
		return true
	}
	return false
}
func (e Edge) slot() string {
	if position(e.Verb) {
		return "location"
	}
	switch e.Verb {
	case "relation":
		return "relation/" + key(e.Object) + "/" + key(e.Detail)
	case "attribute":
		return "attribute/" + key(e.Detail)
	}
	return e.Verb
}

type addr = graph.Address[string, string]

func (e Edge) address() addr { return addr{Source: key(e.Subject), Relation: e.slot()} }
func (e Edge) valid() bool {
	if key(e.Subject) == "" || key(e.Object) == "" {
		return false
	}
	for _, s := range []string{e.Subject, e.Object, e.Detail, e.When} {
		if len(s) > 128 || !utf8.ValidString(s) || strings.IndexFunc(s, unicode.IsControl) >= 0 {
			return false
		}
	}
	if position(e.Verb) {
		return key(e.Subject) != key(e.Object)
	}
	switch e.Verb {
	case "plan":
		return true
	case "relation":
		return key(e.Subject) != key(e.Object) && key(e.Detail) != ""
	case "attribute":
		return key(e.Detail) != ""
	}
	return false
}
func (b Bank) Current() []Fact {
	out := []Fact{}
	seen := map[addr]bool{}
	for i := len(b.Log) - 1; i >= 0; i-- {
		f := b.Log[i]
		if !seen[f.address()] {
			out = append(out, f)
			seen[f.address()] = true
		}
	}
	return out
}
func (b Bank) Find(id uint64) (Fact, bool) {
	for _, f := range b.Current() {
		if f.ID == id {
			return f, true
		}
	}
	return Fact{}, false
}
func (b *Bank) Forget(id uint64) bool {
	f, ok := b.Find(id)
	if !ok {
		return false
	}
	b.Log = slices.DeleteFunc(b.Log, func(old Fact) bool { return old.address() == f.address() })
	return true
}

type world struct {
	edges map[addr]Fact
	index *graph.Snapshot[string, string]
}

func (b Bank) world() world {
	w := world{edges: map[addr]Fact{}}
	edges := map[addr]string{}
	for _, f := range b.Current() {
		a := f.address()
		w.edges[a] = f
		edges[a] = key(f.Object)
	}
	w.index, _ = graph.NewSnapshot(edges, 0)
	return w
}

// fork uses an independent snapshot, so a simulated move can change an
// intermediate destination without altering either the source or the log.
func (w world) fork(e Edge) world {
	a, v := e.address(), key(e.Object)
	next := world{edges: make(map[addr]Fact, len(w.edges)+1), index: w.index.Revise(map[addr]*string{a: &v})}
	for k, f := range w.edges {
		next.edges[k] = f
	}
	next.edges[a] = Fact{Edge: e}
	return next
}
func (w world) path(s string) ([]Fact, error) {
	var out []Fact
	seen := map[string]bool{}
	for at := key(s); ; {
		if seen[at] {
			return nil, errors.New("that would make a loop")
		}
		seen[at] = true
		dest, ok, err := w.index.Lookup(at, []string{"location"})
		if err != nil {
			return nil, err
		}
		if !ok {
			return out, nil
		}
		if len(out) >= 64 {
			return nil, errors.New("that chain is too long")
		}
		f := w.edges[addr{Source: at, Relation: "location"}]
		out = append(out, f)
		if !f.Traceable() {
			return out, nil
		}
		at = dest
	}
}
func (b Bank) check(e Edge, from, proof string, uncertain, hypothetical bool) (policy.Action, error) {
	w := b.world()
	prior, found := w.edges[e.address()]
	conflict := found && prior.From != from
	if e.valid() && position(e.Verb) {
		if _, err := w.fork(e).path(e.Subject); err != nil {
			return policy.ActionDecline, err
		}
	}
	return policy.Apply(e.valid(), hypothetical, from != "", proof != "", uncertain, conflict)
}
func (b *Bank) add(e Edge, from, proof string, now int64) Fact {
	b.Next++
	f := Fact{Edge: e, ID: b.Next, From: from, Proof: proof, At: now}
	b.Log = append(b.Log, f)
	return f
}

// Learn is called only after delivery and signature verification. A peer may
// update its own earlier lesson, but cannot overwrite the recipient's facts.
func (b *Bank) Learn(edge Edge, from, proof string, now int64) (Fact, error) {
	action, err := b.check(edge, from, proof, false, false)
	if err != nil {
		return Fact{}, err
	}
	if from == "" || action != policy.ActionCommit {
		return Fact{}, errors.New("could not teach this fact without replacing a local memory")
	}
	for _, old := range b.Current() {
		if old.Edge == edge && old.From == from {
			return old, nil
		}
	}
	return b.add(edge, from, proof, now), nil
}
func capFirst(s string) string {
	r, n := utf8.DecodeRuneInString(s)
	if n == 0 {
		return s
	}
	return string(unicode.ToUpper(r)) + s[n:]
}
func name(s string) string {
	if s == "" {
		return ""
	}
	if key(s) == "you" || key(s) == "me" || key(s) == "i" {
		return "you"
	}
	r, _ := utf8.DecodeRuneInString(s)
	if unicode.IsUpper(r) || strings.Contains(s, "'s ") || strings.HasPrefix(key(s), "your ") {
		return s
	}
	return "the " + s
}
func possess(s string) string {
	if name(s) == "you" {
		return "your"
	}
	return name(s) + "'s"
}
func copula(s string) string {
	s = key(s)
	if s == "you" || strings.HasSuffix(s, "s") && !strings.HasSuffix(s, "ss") && !strings.HasSuffix(s, "us") {
		return "are"
	}
	return "is"
}
func (e Edge) String() string {
	switch e.Verb {
	case "relation":
		return fmt.Sprintf("%s is %s %s", capFirst(name(e.Subject)), possess(e.Object), e.Detail)
	case "attribute":
		return fmt.Sprintf("%s %s is %s", capFirst(possess(e.Subject)), e.Detail, e.Object)
	case "plan":
		date := ""
		if e.When != "" {
			date = " " + e.When
		}
		return fmt.Sprintf("%s planned to give %s to %s%s", capFirst(name(e.Detail)), name(e.Subject), name(e.Object), date)
	}
	o := name(e.Object)
	if e.Verb == "with" && o != "you" {
		o = e.Object
	}
	return strings.Join([]string{capFirst(name(e.Subject)), copula(e.Subject), e.Verb, o}, " ")
}
