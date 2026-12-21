// Package modelguide evaluates versioned Fari assignment guides. Compilation is
// offline; routing does no network, disk, process or language-model work.
package modelguide

import (
	_ "embed"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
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

// BuiltinCatalog returns the validated embedded public guide catalog.
func BuiltinCatalog() (*Catalog, error) {
	base, err := Load(builtins)
	if err != nil {
		return nil, err
	}
	if _, ok := base.bundle.Guides["default"]; !ok {
		return nil, errors.New("missing default model guide")
	}
	return base, nil
}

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
			entry.Rules = maps.Clone(base.Rules)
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

var checkpointFallbackPtr atomic.Pointer[func(names ...string) string]

// SetCheckpointFallback registers an optional fallback resolver (for example
// swarm's checkpoint inference) consulted by Match when direct alias and
// effort-suffix matching would otherwise fall back to "default".
func SetCheckpointFallback(fn func(names ...string) string) {
	if fn == nil {
		checkpointFallbackPtr.Store(nil)
		return
	}
	checkpointFallbackPtr.Store(&fn)
}

// Match resolves the first matching model guide ID or alias, falling back to
// the optional checkpoint resolver and finally to "default".
func (c *Catalog) Match(names ...string) string {
	if c == nil {
		return "default"
	}
	if id := policy.Match(c.names, names...); id != "default" {
		return id
	}
	if p := checkpointFallbackPtr.Load(); p != nil && *p != nil {
		if cp := strings.TrimSpace((*p)(names...)); cp != "" && cp != "other" {
			if id := policy.Match(c.names, cp); id != "default" {
				return id
			}
		}
	}
	return "default"
}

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

var activePtr atomic.Pointer[Catalog]
var loadErr error

func init() {
	c, err := open()
	if err != nil {
		loadErr = err
		return
	}
	activePtr.Store(c)
}

func Active() *Catalog { return activePtr.Load() }

// SetActive atomically swaps the process-wide active model guide catalog.
func SetActive(c *Catalog) {
	if c != nil {
		activePtr.Store(c)
	}
}

// Reload re-reads path (or DefaultPath when empty) on top of the builtins and
// atomically swaps Active().
func Reload(path string) (*Catalog, error) {
	base, err := BuiltinCatalog()
	if err != nil {
		return nil, err
	}
	explicit := path != "" || os.Getenv("NECTERE_MODEL_GUIDES") != ""
	if path == "" {
		path = DefaultPath()
	}
	if path == "" || path == "builtin" {
		activePtr.Store(base)
		return base, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && !explicit {
		activePtr.Store(base)
		return base, nil
	}
	if err != nil {
		return nil, err
	}
	merged, err := base.WithOverlay(data)
	if err != nil {
		return nil, err
	}
	activePtr.Store(merged)
	return merged, nil
}

func Err() error { return loadErr }
func Match(names ...string) string {
	c := activePtr.Load()
	if loadErr != nil || c == nil {
		return "default"
	}
	return c.Match(names...)
}
func Evaluate(name string, w Work) Advice {
	c := activePtr.Load()
	if loadErr != nil || c == nil {
		msg := "Model guide catalog unavailable"
		if loadErr != nil {
			msg = "Invalid model guide collection: " + loadErr.Error()
		}
		return Advice{Work: w, Reason: msg}
	}
	return c.Evaluate(name, w)
}

// Classify consumes only structured role/scope and task hints. Text can
// specialize the work but cannot turn writable work into a read-only review.
// When readOnly is true, hint precedence is deterministic: review > plan > design.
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
	var sawReview, sawPlan, sawDesign bool
	for _, h := range hints {
		for _, word := range strings.FieldsFunc(strings.ToLower(h), func(r rune) bool { return r < 'a' || r > 'z' }) {
			switch word {
			case "review", "reviewer", "audit", "auditor", "verify", "critique":
				if readOnly {
					sawReview = true
				}
			case "plan", "planning", "planner", "roadmap":
				if readOnly {
					sawPlan = true
				}
			case "design", "architecture", "architect", "architectural":
				sawDesign = true
			}
		}
	}
	switch {
	case readOnly && sawReview:
		w.Role = "review"
	case readOnly && sawPlan:
		w.Role = "plan"
	case sawDesign:
		w.Role = "design"
	}
	return w
}
