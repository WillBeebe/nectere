// Package policy defines the portable, finite input and output of a Fari guide.
// The same table is consumed by the scheduler, replay tool and catalog services.
package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const Schema = "fari/model-guides/v1"

var Roles = []string{"implement", "design", "plan", "research", "review"}
var Tiers = []string{"", "trivial", "standard", "complex", "critical"}

type Work struct {
	Role     string `json:"role"`
	Tier     string `json:"tier"`
	ReadOnly bool   `json:"read_only"`
}

func (w Work) Valid() bool { return slices.Contains(Roles, w.Role) && slices.Contains(Tiers, w.Tier) }

func Cases() []Work {
	var out []Work
	for _, role := range Roles {
		for _, ro := range []bool{false, true} {
			for _, tier := range Tiers {
				out = append(out, Work{role, tier, ro})
			}
		}
	}
	return out
}

func (w Work) Key() string {
	access := "write"
	if w.ReadOnly {
		access = "read"
	}
	return w.Role + "/" + access + "/" + w.Tier
}

type Rule struct {
	Score int    `json:"score"`
	Brief string `json:"brief,omitempty"`
	Deny  string `json:"deny,omitempty"`
}

func (r Rule) Valid() bool {
	return r.Score >= 0 && r.Score <= 100 && (r.Brief != "" && r.Deny == "" || r.Brief == "" && r.Deny != "" && r.Score == 0) &&
		len(r.Brief)+len(r.Deny) <= 1024 && !strings.ContainsAny(r.Brief+r.Deny, "\x00\r\n")
}

type Guide struct {
	Aliases []string        `json:"aliases"`
	Digest  string          `json:"sha256"`
	Source  string          `json:"source"`
	Rules   map[string]Rule `json:"rules"`
}

type Bundle struct {
	Schema string           `json:"schema"`
	Guides map[string]Guide `json:"guides"`
}

func Digest(src string) string {
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:])
}

var validID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,95}$`)

func ValidID(s string) bool { return validID.MatchString(s) }

// Compile a lookup index only after validating every finite input. No prompts,
// task names or provider payloads are included in a bundle.
func (b Bundle) Index() (map[string]string, error) {
	if b.Schema != Schema || len(b.Guides) == 0 {
		return nil, fmt.Errorf("expected a nonempty %s collection", Schema)
	}
	index := make(map[string]string)
	for id, g := range b.Guides {
		if !ValidID(id) || g.Source == "" || g.Digest != Digest(g.Source) {
			return nil, fmt.Errorf("invalid guide name or source digest %q", id)
		}
		for _, name := range append(slices.Clone(g.Aliases), id) {
			key := Normalize(name)
			if key == "" {
				return nil, fmt.Errorf("empty alias for %s", id)
			}
			if prev, ok := index[key]; ok && prev != id {
				return nil, fmt.Errorf("%s and %s share alias %q", prev, id, name)
			}
			index[key] = id
		}
		valid := make(map[string]bool)
		for _, w := range Cases() {
			k := w.Key()
			prefix := strings.TrimSuffix(k, w.Tier)
			valid[k], valid[prefix+"*"] = true, true
			if !g.Rule(w).Valid() {
				return nil, fmt.Errorf("%s has invalid or missing rule for %s", id, k)
			}
		}
		for k, r := range g.Rules {
			if !valid[k] || !r.Valid() {
				return nil, fmt.Errorf("%s: invalid rule %q", id, k)
			}
		}
	}
	return index, nil
}

func (g Guide) Rule(w Work) Rule {
	k := w.Key()
	if r, ok := g.Rules[k]; ok {
		return r
	}
	return g.Rules[strings.TrimSuffix(k, w.Tier)+"*"]
}

var aliasReplacer = strings.NewReplacer("_", "-", " ", "-")

func Normalize(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	return strings.Trim(aliasReplacer.Replace(s), "-")
}

type Advice struct {
	Model   string `json:"model"`
	Digest  string `json:"sha256"`
	Work    Work   `json:"work"`
	Allowed bool   `json:"allowed"`
	Score   int    `json:"score"`
	Brief   string `json:"brief,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

func (a Advice) Prompt() string {
	if !a.Allowed || a.Brief == "" {
		return ""
	}
	return fmt.Sprintf("\n\nModel guide (%s, %s, %.12s)\n%s", a.Model, a.Work.Role, a.Digest, a.Brief)
}

// Match checks the resolved enum before its display label and request alias.
// Only strip known wrappers. A stray substring in an unrelated name cannot
// turn it into a specialist.
func Match(index map[string]string, names ...string) string {
	for _, raw := range names {
		if id := matchName(index, raw); id != "" {
			return id
		}
		if base := withoutEffort(raw); base != "" {
			if id := matchName(index, base); id != "" {
				return id
			}
		}
	}
	return "default"
}

func matchName(index map[string]string, raw string) string {
	name := Normalize(raw)
	if id := index[name]; id != "" {
		return id
	}
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[i+1:]
	}
	return index[strings.TrimPrefix(name, "model-")]
}

// Codex advertises effort names dynamically. Follow codexmodel.SplitEffort's
// explicit ID and label delimiters without depending on a host package here.
// A hyphen may be part of an ordinary model ID, so only strip known suffixes.
func withoutEffort(raw string) string {
	raw = strings.TrimSpace(raw)
	i, end := strings.LastIndexAny(raw, ":@"), len(raw)
	if strings.HasSuffix(raw, ")") {
		i, end = strings.LastIndexByte(raw, '('), end-1
	}
	if i > 0 {
		effort := strings.TrimSpace(raw[i+1 : end])
		if effort != "" && !strings.ContainsAny(effort, " \t\r\n:@()/") {
			return raw[:i]
		}
		return ""
	}
	name := Normalize(raw)
	if i := strings.LastIndexByte(name, '-'); i > 0 {
		switch name[i+1:] {
		case "low", "medium", "high", "xhigh", "max", "minimal", "highest", "thinking":
			return name[:i]
		}
	}
	return ""
}
