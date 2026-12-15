// Command nectere-decisions verifies a closed Nexum decision DAG offline.
// The input contains statements only. The caller supplies independent pins.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"

	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

const usage = "usage: nectere-decisions -pins FILE [-store FILE] < nodes.json"

type pins struct {
	Ledger  string            `json:"ledger"`
	Authors []nex.Public      `json:"authors"`
	Heads   map[string]string `json:"heads,omitempty"`
	Root    string            `json:"root,omitempty"`
}

// Signatures, scope and content digests and public keys stay out of the report.
type report struct {
	Ledger        string            `json:"ledger"`
	Root          string            `json:"root"`
	Heads         map[string]string `json:"heads"`
	Nodes         int               `json:"nodes"`
	Authors       int               `json:"authors"`
	PinnedAuthors int               `json:"pinned_authors"`
	Scopes        int               `json:"scopes"`
	Edges         int               `json:"edges"`
	CrossScope    int               `json:"cross_scope_edges"`
	Depth         int               `json:"depth"`
	Added         int               `json:"added"`
}

func summarize(nodes []decision.Node) report {
	// Graph.Nodes guarantees a stable topological order, even across scopes.
	depths := make(map[string]int, len(nodes))
	scopeOf := make(map[string]string, len(nodes))
	scopes := make(map[string]bool)
	r := report{Nodes: len(nodes)}
	for _, n := range nodes {
		row := n.Record
		scopes[row.Scope] = true
		depth := 1
		edge := func(id string) {
			r.Edges++
			if scopeOf[id] != row.Scope {
				r.CrossScope++
			}
			depth = max(depth, depths[id]+1)
		}
		if row.Previous != "" {
			edge(row.Previous)
		}
		for _, parent := range row.Parents {
			edge(parent)
		}
		id := n.ID()
		depths[id], scopeOf[id] = depth, row.Scope
		r.Depth = max(r.Depth, depth)
	}
	r.Scopes = len(scopes)
	return r
}

func verify(p pins, store string, incoming []decision.Node) (report, error) {
	g, err := decision.New(p.Ledger, p.Authors)
	if err != nil {
		return report{}, err
	}
	before := 0
	if store != "" {
		// Hold the lock across the entire read, verify, merge and rename.
		closeLock, err := lock(store)
		if err != nil {
			return report{}, err
		}
		defer closeLock()
		var prior []decision.Node
		if err := readFile(store, maxBatchBytes, &prior); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return report{}, errors.New("unreadable replica")
			}
		} else {
			if err := g.Merge(prior); err != nil {
				return report{}, err
			}
			before = len(g.Nodes())
		}
	}
	if err := g.Merge(incoming); err != nil {
		return report{}, err
	}
	heads, root := g.Heads(), g.Root()
	if p.Heads != nil && !maps.Equal(p.Heads, heads) || p.Root != "" && p.Root != root {
		return report{}, errors.New("pinned frontier mismatch")
	}
	nodes := g.Nodes()
	if len(nodes) == 0 {
		return report{}, errors.New("empty graph")
	}
	r := summarize(nodes)
	r.Ledger, r.Root, r.Heads = p.Ledger, root, heads
	r.Authors, r.PinnedAuthors, r.Added = len(heads), len(p.Authors), len(nodes)-before
	if store != "" && r.Added > 0 {
		if err := save(store, nodes); err != nil {
			return report{}, errors.New("cannot persist replica")
		}
	}
	return r, nil
}

func run(args []string, in io.Reader, out io.Writer) error {
	f := flag.NewFlagSet("nectere-decisions", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	file := f.String("pins", "", "trusted ledger, allowed authors and optional expected heads or root")
	store := f.String("store", "", "merge into a local replica")
	if err := f.Parse(args); err != nil || *file == "" || f.NArg() != 0 {
		return errors.New(usage)
	}
	var p pins
	if err := readFile(*file, 4<<20, &p); err != nil {
		return errors.New("invalid pins file")
	}
	var incoming []decision.Node
	if err := decode(in, maxBatchBytes, &incoming); err != nil {
		return errors.New("invalid decision batch")
	}
	r, err := verify(p, *store, incoming)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(r)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "nectere-decisions:", err)
		os.Exit(1)
	}
}
