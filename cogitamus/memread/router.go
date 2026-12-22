// Package memread routes Cogito requests through a fixed Nectere graph
// built from one explicitly granted Memoria scope.
package memread

import (
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph"
)

var (
	errGrant  = errors.New("memread: invalid catalog or scope mismatch")
	errQuery  = errors.New("memread: invalid question, limit or room selection")
	errReply  = errors.New("memread: invalid or out-of-selection evidence")
	scopePart = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,62}$")
	roomName  = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,62}$")
	noteID    = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$")
)

// Grant comes from the trusted reader, before the first question.
type Grant struct {
	Scope   string `json:"scope"`
	Version uint64 `json:"version"`
	Rooms   []Room `json:"rooms"`
}

type Room struct {
	Name string   `json:"name"`
	IDs  []string `json:"ids"`
}

// Query selects either an explicit set of rooms or the flat control.
// The host decides whether to use the control.
type Query struct {
	Question string   `json:"question"`
	Rooms    []string `json:"rooms,omitempty"`
	Flat     bool     `json:"flat,omitempty"`
	Limit    int      `json:"limit"`
}

type Request struct {
	Question string   `json:"question"`
	IDs      []string `json:"ids"`
	Limit    int      `json:"limit"`
}

type Hit struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

type Result struct {
	Hits       []Hit `json:"hits"`
	Candidates int   `json:"candidates"`
}

type Router struct {
	scope  string
	counts map[string]int
	names  []string
	index  *graph.Snapshot[string, string]
}

// ValidScope follows the Memoria engine's exact, slash-separated names.
func ValidScope(scope string) bool {
	if len(scope) > 255 {
		return false
	}
	for part := range strings.SplitSeq(scope, "/") {
		if !scopePart.MatchString(part) {
			return false
		}
	}
	return true
}

// New pins the partition. Scope → room → position is the only route to an ID.
// A name can occur just once and each ID must have exactly one owner.
func New(scope string, grant Grant) (*Router, error) {
	if !ValidScope(scope) || scope != grant.Scope || grant.Version == 0 || len(grant.Rooms) == 0 || len(grant.Rooms) > 4096 {
		return nil, errGrant
	}
	r := &Router{scope: scope, counts: map[string]int{}}
	edges := map[graph.Address[string, string]]string{}
	seen := map[string]bool{}
	for _, room := range grant.Rooms {
		if !roomName.MatchString(room.Name) || r.counts[room.Name] != 0 || len(room.IDs) == 0 || len(room.IDs) > 65536-len(seen) {
			return nil, errGrant
		}
		r.names = append(r.names, room.Name)
		r.counts[room.Name] = len(room.IDs)
		node := "room:" + room.Name
		edges[graph.Address[string, string]{Source: scope, Relation: room.Name}] = node
		for i, id := range room.IDs {
			if !noteID.MatchString(id) || seen[id] {
				return nil, errGrant
			}
			seen[id] = true
			edges[graph.Address[string, string]{Source: node, Relation: strconv.Itoa(i)}] = id
		}
	}
	slices.Sort(r.names)
	index, err := graph.NewSnapshot(edges, 0)
	if err != nil {
		return nil, err
	}
	r.index = index
	return r, nil
}

// Rooms returns only the available names, without note IDs or text.
func (r *Router) Rooms() []string { return slices.Clone(r.names) }

func validText(s string, max int) bool {
	return len(s) <= max && utf8.ValidString(s) && strings.TrimSpace(s) != ""
}

// Recall sends sorted, graph-resolved IDs to Memoria for ranking. An empty
// selection never widens to the entire grant. Validate every hit before
// returning any evidence, preserving rank order.
func (r *Router) Recall(q Query, search func(Request) ([]Hit, error)) (Result, error) {
	if search == nil || !validText(q.Question, 16<<10) || q.Limit < 1 || q.Limit > 16 {
		return Result{}, errQuery
	}
	names := q.Rooms
	if q.Flat {
		if names != nil {
			return Result{}, errQuery
		}
		names = r.names
	}
	if len(names) == 0 || len(names) > len(r.names) {
		return Result{}, errQuery
	}
	seen := map[string]bool{}
	allowed := map[string]bool{}
	var ids []string
	for _, name := range names {
		if seen[name] || r.counts[name] == 0 {
			return Result{}, errQuery
		}
		seen[name] = true
		for i := range r.counts[name] {
			id, ok, err := r.index.Lookup(r.scope, []string{name, strconv.Itoa(i)})
			if err != nil || !ok || allowed[id] {
				return Result{}, errGrant
			}
			allowed[id] = true
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	hits, err := search(Request{Question: q.Question, IDs: ids, Limit: q.Limit})
	if err != nil {
		return Result{}, err
	}
	if !validHits(hits, allowed, q.Limit) {
		return Result{}, errReply
	}
	return Result{Hits: hits, Candidates: len(ids)}, nil
}

func validHits(hits []Hit, allowed map[string]bool, limit int) bool {
	if hits == nil || len(hits) > limit {
		return false
	}
	for _, hit := range hits {
		if !allowed[hit.ID] || !validText(hit.Text, 64<<10) {
			return false
		}
		delete(allowed, hit.ID)
	}
	return true
}
