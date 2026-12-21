// Package modeltaper evaluates versioned Fari 2 model tapering profiles.
// Public defaults are embedded from a pre-evaluated bundle so routing performs
// zero network, disk, compiler, or language-model work. Operators and the
// in-process policy optimizer can atomically overlay validated updates with
// hash-chained rollback snapshots.
package modeltaper

import (
	_ "embed"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

//go:embed bundle.json
var builtins []byte

type (
	State     = policy.State
	Advice    = policy.Advice
	Params    = policy.Params
	Rule      = policy.Rule
	PairRule  = policy.PairRule
	KVStatus  = policy.KVStatus
	ModelMode = policy.ModelMode
)

const (
	ModelModeActive = policy.ModelModeActive
	ModelModeShadow = policy.ModelModeShadow
	ModelModeOff    = policy.ModelModeOff
)

// Catalog is an immutable, concurrency-safe collection of compiled taper profiles.
type Catalog struct {
	bundle policy.Bundle
	names  map[string]string
}

// Builtin returns a defensive copy of the embedded public bundle JSON.
func Builtin() []byte { return append([]byte(nil), builtins...) }

// BuiltinCatalog parses and returns the embedded public catalog.
func BuiltinCatalog() (*Catalog, error) {
	c, err := Load(builtins)
	if err != nil {
		return nil, err
	}
	if _, ok := c.bundle.Tapers["default"]; !ok {
		return nil, errors.New("missing default model taper")
	}
	return c, nil
}

// Load validates and indexes a portable fari/model-tapers/v1 bundle.
func Load(data []byte) (*Catalog, error) {
	var b policy.Bundle
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, err
	}
	return FromBundle(b)
}

// FromBundle validates and indexes an in-memory Bundle (cloning maps/slices so
// callers cannot mutate a live Catalog).
func FromBundle(b policy.Bundle) (*Catalog, error) {
	cloned := CloneBundle(b)
	index, err := cloned.Index()
	if err != nil {
		return nil, err
	}
	return &Catalog{bundle: cloned, names: index}, nil
}

// CloneBundle returns a deep copy of b.
func CloneBundle(b policy.Bundle) policy.Bundle {
	out := policy.Bundle{Schema: b.Schema, Tapers: make(map[string]policy.Taper, len(b.Tapers))}
	for id, t := range b.Tapers {
		cp := t
		cp.Aliases = slices.Clone(t.Aliases)
		cp.Rules = maps.Clone(t.Rules)
		if t.Pairs != nil {
			cp.Pairs = maps.Clone(t.Pairs)
		}
		out.Tapers[id] = cp
	}
	return out
}

// Bundle returns a deep copy of c's underlying bundle.
func (c *Catalog) Bundle() policy.Bundle {
	if c == nil {
		return policy.Bundle{Schema: policy.Schema, Tapers: map[string]policy.Taper{}}
	}
	return CloneBundle(c.bundle)
}

// WithOverlay layers an operator-owned or optimizer-generated bundle onto c.
// Unchanged aliases survive a source update. An overlay cannot redirect another
// primary ID to a different profile.
func (c *Catalog) WithOverlay(data []byte) (*Catalog, error) {
	p, err := Load(data)
	if err != nil {
		return nil, err
	}
	return c.WithOverlayBundle(p.bundle)
}

// WithOverlayBundle layers a validated Bundle onto c.
func (c *Catalog) WithOverlayBundle(overlay policy.Bundle) (*Catalog, error) {
	p, err := FromBundle(overlay)
	if err != nil {
		return nil, err
	}
	for id, base := range c.bundle.Tapers {
		entry, exists := p.bundle.Tapers[id]
		if !exists {
			entry = base
			entry.Aliases = nil
			entry.Rules = maps.Clone(base.Rules)
			entry.Pairs = maps.Clone(base.Pairs)
		}
		for _, alias := range base.Aliases {
			if p.names[policy.Normalize(alias)] == "" && !slices.Contains(entry.Aliases, alias) {
				entry.Aliases = append(entry.Aliases, alias)
			}
		}
		sort.Strings(entry.Aliases)
		p.bundle.Tapers[id] = entry
	}
	p.names, err = p.bundle.Index()
	return p, err
}

// IDs returns all profile IDs in sorted order.
func (c *Catalog) IDs() []string {
	ids := make([]string, 0, len(c.bundle.Tapers))
	for id := range c.bundle.Tapers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Get returns a defensive copy of the named taper profile.
func (c *Catalog) Get(id string) (policy.Taper, bool) {
	t, ok := c.bundle.Tapers[id]
	if !ok {
		return policy.Taper{}, false
	}
	t.Aliases = slices.Clone(t.Aliases)
	t.Rules = maps.Clone(t.Rules)
	if t.Pairs != nil {
		t.Pairs = maps.Clone(t.Pairs)
	}
	return t, true
}

// Source returns the exact Fari 2 source and aliases for id.
func (c *Catalog) Source(id string) (string, []string) {
	t := c.bundle.Tapers[id]
	return t.Source, slices.Clone(t.Aliases)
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

// Match resolves the first matching model ID or alias, falling back to the
// optional checkpoint resolver and finally to "default".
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

// Evaluate computes the taper Advice for (name, s).
func (c *Catalog) Evaluate(name string, s State) Advice {
	id := c.Match(name)
	t := c.bundle.Tapers[id]
	a := Advice{Model: id, Digest: t.Digest, State: s}
	if !s.Valid() {
		a.Reason = "Unknown taper state"
		return a
	}
	r := t.Rule(s)
	a.Allowed = r.Action != "" && r.Deny == ""
	a.Action = r.Action
	if a.Allowed {
		a.Reason = r.Reason
	} else {
		a.Reason = r.Deny
	}
	return a
}

// ParamsFor returns the scalar parameters for the matched model profile.
func (c *Catalog) ParamsFor(names ...string) Params {
	id := c.Match(names...)
	if t, ok := c.bundle.Tapers[id]; ok {
		return t.Params
	}
	return policy.DefaultParams()
}

// ReplacementFor returns the Fari-declared substitute checkpoint ID for the
// matched model profile (or "" if none is declared).
func (c *Catalog) ReplacementFor(names ...string) string {
	if c == nil {
		return ""
	}
	id := c.Match(names...)
	if id == "default" {
		return ""
	}
	if t, ok := c.bundle.Tapers[id]; ok {
		return t.Params.Replacement
	}
	return ""
}

// PairKV looks up the learned warm KV-cache survival status for from -> to,
// checking the source profile's pair table first, then "default", then returning
// KVUnknown with ok=false. It checks exact normalized pairs first, then
// canonicalizes from/to aliases via Match while preserving sub-profile pair keys
// (such as "opus-high->opus-medium").
func (c *Catalog) PairKV(from, to string) (KVStatus, string, bool) {
	if c == nil {
		return policy.KVUnknown, "", false
	}
	rawKey := policy.NormalizePair(from, to)
	if rawKey == "" {
		return policy.KVUnknown, "", false
	}
	id := c.Match(from)
	toID := c.Match(to)
	keys := make([]string, 0, 4)
	addKey := func(k string) {
		if k != "" && !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	addKey(rawKey)
	if toID != "default" {
		addKey(policy.NormalizePair(from, toID))
	}
	if id != "default" {
		addKey(policy.NormalizePair(id, to))
	}
	if id != "default" && toID != "default" {
		addKey(policy.NormalizePair(id, toID))
	}
	lookup := func(t policy.Taper) (KVStatus, string, bool) {
		for _, k := range keys {
			if pr, found := t.Pairs[k]; found && pr.Status != policy.KVUnknown {
				return pr.Status, pr.Reason, true
			}
		}
		return policy.KVUnknown, "", false
	}
	if t, ok := c.bundle.Tapers[id]; ok {
		if st, reason, found := lookup(t); found {
			return st, reason, true
		}
	}
	if id != "default" {
		if def, ok := c.bundle.Tapers["default"]; ok {
			if st, reason, found := lookup(def); found {
				return st, reason, true
			}
		}
	}
	return policy.KVUnknown, "", false
}

// DefaultPath returns the active operator overlay path.
func DefaultPath() string {
	if path := os.Getenv("NECTERE_MODEL_TAPERS"); path != "" {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".config", "nectere", "model-tapers", "bundle.json")
}

func openFromPath(path string, explicit bool) (*Catalog, error) {
	base, err := BuiltinCatalog()
	if err != nil {
		return nil, err
	}
	if path == "" || path == "builtin" {
		return base, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && !explicit {
		return base, nil
	}
	if err != nil {
		return nil, err
	}
	return base.WithOverlay(data)
}

var (
	activePtr atomic.Pointer[Catalog]
	loadErr   error
)

func init() {
	c, err := openFromPath(DefaultPath(), os.Getenv("NECTERE_MODEL_TAPERS") != "")
	if err != nil {
		loadErr = err
		return
	}
	activePtr.Store(c)
}

// Err returns any startup load error encountered when loading DefaultPath().
func Err() error { return loadErr }

// Active returns the currently active immutable catalog.
func Active() *Catalog { return activePtr.Load() }

// SetActive atomically replaces the process-wide active catalog.
func SetActive(c *Catalog) {
	if c != nil {
		activePtr.Store(c)
	}
}

// Reload re-reads the overlay from path (or DefaultPath when empty) on top of
// the embedded builtin catalog and atomically swaps Active().
func Reload(path string) (*Catalog, error) {
	explicit := path != "" || os.Getenv("NECTERE_MODEL_TAPERS") != ""
	if path == "" {
		path = DefaultPath()
	}
	c, err := openFromPath(path, explicit)
	if err != nil {
		return nil, err
	}
	activePtr.Store(c)
	return c, nil
}

// Match evaluates Match on the active catalog.
func Match(names ...string) string {
	c := activePtr.Load()
	if c == nil || loadErr != nil {
		return "default"
	}
	return c.Match(names...)
}

// Evaluate evaluates (name, s) on the active catalog.
func Evaluate(name string, s State) Advice {
	c := activePtr.Load()
	if c == nil || loadErr != nil {
		msg := "Model taper catalog unavailable"
		if loadErr != nil {
			msg = "Invalid model taper collection: " + loadErr.Error()
		}
		return Advice{State: s, Reason: msg}
	}
	return c.Evaluate(name, s)
}

// ParamsFor returns parameters from the active catalog.
func ParamsFor(names ...string) Params {
	c := activePtr.Load()
	if c == nil || loadErr != nil {
		return policy.DefaultParams()
	}
	return c.ParamsFor(names...)
}

// ReplacementFor returns the Fari-declared substitute checkpoint ID from the active catalog.
func ReplacementFor(names ...string) string {
	c := activePtr.Load()
	if c == nil || loadErr != nil {
		return ""
	}
	return c.ReplacementFor(names...)
}

// PairKV resolves pair KV-cache survival from the active catalog.
func PairKV(from, to string) (KVStatus, string, bool) {
	c := activePtr.Load()
	if c == nil || loadErr != nil {
		return policy.KVUnknown, "", false
	}
	return c.PairKV(from, to)
}
