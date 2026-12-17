// Package modelguide evaluates versioned Fari assignment guides. Compilation is
// offline; routing does no network, disk, process or language-model work.
package modelguide

import (
	_ "embed"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/modelguide/policy"
)

//go:embed bundle.json
var builtins []byte

type Work = policy.Work

type Advice = policy.Advice

type Catalog struct {
	bundle policy.Bundle
	names  map[string]string
}

func Builtin() []byte { return append([]byte(nil), builtins...) }

func Load(data []byte) (*Catalog, error) {
	var b policy.Bundle
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, err
	}
	index, err := b.Index()
	if err != nil {
		return nil, err
	}
	return &Catalog{b, index}, nil
}

// WithOverlay installs an operator-owned collection at startup. An exact
// checkpoint can specialize an alias of a shared guide. Unchanged aliases
// survive a source update. An overlay cannot redirect another primary ID.
func (c *Catalog) WithOverlay(data []byte) (*Catalog, error) {
	p, err := Load(data)
	if err != nil {
		return nil, err
	}
	for id, base := range c.bundle.Guides {
		entry, exists := p.bundle.Guides[id]
		if !exists {
			entry = base
			entry.Aliases = nil
		}
		for _, alias := range base.Aliases {
			if p.names[policy.Normalize(alias)] == "" && !slices.Contains(entry.Aliases, alias) {
				entry.Aliases = append(entry.Aliases, alias)
			}
		}
		p.bundle.Guides[id] = entry
	}
	p.names, err = p.bundle.Index()
	return p, err
}

func (c *Catalog) Match(names ...string) string { return policy.Match(c.names, names...) }

func (c *Catalog) Evaluate(name string, w Work) Advice {
	id := c.Match(name)
	g := c.bundle.Guides[id]
	a := Advice{Model: id, Digest: g.Digest, Work: w}
	if !w.Valid() {
		a.Reason = "Unknown assignment role or tier"
		return a
	}
	r := g.Rule(w)
	a.Allowed = r.Brief != "" && r.Deny == ""
	a.Brief, a.Reason, a.Score = r.Brief, r.Deny, r.Score
	return a
}

func DefaultPath() string {
	if path := os.Getenv("NECTERE_MODEL_GUIDES"); path != "" {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".config", "nectere", "model-guides", "bundle.json")
}

func open() (*Catalog, error) {
	base, err := Load(builtins)
	if err != nil {
		return nil, err
	}
	if _, ok := base.bundle.Guides["default"]; !ok {
		return nil, errors.New("missing default model guide")
	}
	path := DefaultPath()
	if path == "" || path == "builtin" {
		return base, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && os.Getenv("NECTERE_MODEL_GUIDES") == "" {
		return base, nil
	}
	if err != nil {
		return nil, err
	}
	return base.WithOverlay(data)
}

var active, loadErr = open()

func Err() error { return loadErr }
func Match(names ...string) string {
	if loadErr != nil {
		return "default"
	}
	return active.Match(names...)
}
func Evaluate(name string, w Work) Advice {
	if loadErr != nil {
		return Advice{Work: w, Reason: "Invalid model guide collection: " + loadErr.Error()}
	}
	return active.Evaluate(name, w)
}

// Classify consumes only structured role/scope and task hints. Text can
// specialize the work but cannot turn writable work into a read-only review.
func Classify(role, tier string, readOnly bool, hints ...string) Work {
	w := Work{Tier: strings.ToLower(strings.TrimSpace(tier)), ReadOnly: readOnly, Role: "implement"}
	if !w.Valid() {
		w.Tier = ""
	}
	switch role {
	case "review", "verifier":
		w.Role = "review"
		w.ReadOnly = true
		return w
	case "plan", "planner":
		w.Role = "plan"
		w.ReadOnly = true
		return w
	case "design", "research":
		w.Role = role
		return w
	}
	if readOnly {
		w.Role = "research"
	}
	for _, h := range hints {
		for _, word := range strings.FieldsFunc(strings.ToLower(h), func(r rune) bool { return r < 'a' || r > 'z' }) {
			switch word {
			case "design", "architecture", "architect", "architectural":
				w.Role = "design"
				return w
			case "review", "reviewer", "audit", "auditor", "verify", "critique":
				if readOnly {
					w.Role = "review"
					return w
				}
			case "plan", "planning", "planner", "roadmap":
				if readOnly {
					w.Role = "plan"
					return w
				}
			}
		}
	}
	return w
}
