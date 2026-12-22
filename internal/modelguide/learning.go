package modelguide

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
)

// Replay is a comparison on past inputs. A changed score or brief is not an
// estimate of what the candidate would have achieved on those assignments.
type Replay struct {
	Approvals      int    `json:"approvals,omitempty"`
	Dissents       int    `json:"dissents,omitempty"`
	Guide          string `json:"guide"`
	Revision       string `json:"revision"`
	Work           Work   `json:"work"`
	Accepted       int    `json:"accepted"`
	Rejected       int    `json:"rejected"`
	Excluded       int    `json:"excluded"`
	OriginalScore  int    `json:"original_score"`
	Candidate      Advice `json:"candidate"`
	BriefChanged   bool   `json:"brief_changed"`
	SuggestedScore *int   `json:"suggested_score,omitempty"`
}

const MinimumSamples = 12

func (c *Catalog) IDs() []string {
	ids := make([]string, 0, len(c.bundle.Guides))
	for id := range c.bundle.Guides {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (c *Catalog) Source(id string) (string, []string) {
	g := c.bundle.Guides[id]
	return g.Source, slices.Clone(g.Aliases)
}

func (c *Catalog) Replay(root, pin string) ([]Replay, error) {
	type key struct {
		guide, digest, brief string
		score                int
		work                 Work
	}
	rows := map[key]*Replay{}
	var ordered []*Replay
	err := WalkEvidence(root, pin, func(o Observation) error {
		k := key{o.Guide, o.Revision, o.BriefDigest, o.Score, o.Work}
		r := rows[k]
		if r == nil {
			a := c.Evaluate(o.Guide, o.Work)
			r = &Replay{Guide: o.Guide, Revision: o.Revision, Work: o.Work, OriginalScore: o.Score, Candidate: a, BriefChanged: o.BriefDigest != policy.Digest(a.Brief)}
			rows[k] = r
			ordered = append(ordered, r)
		}
		switch {
		case o.Outcome == "approve":
			r.Approvals++
		case o.Outcome == "dissent":
			r.Dissents++
		case o.Mixed || !o.Completed:
			r.Excluded++
		case o.Outcome == "accept":
			r.Accepted++
		case o.Outcome == "reject":
			r.Rejected++
		default:
			r.Excluded++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	result := make([]Replay, 0, len(rows))
	for _, r := range ordered {
		a := r.Candidate
		n := r.Accepted + r.Rejected
		// Avoid tuning the shared unknown-model fallback. Never turn a denial
		// into a preference, extrapolate across revisions or learn from errors.
		if n >= MinimumSamples && a.Model != "default" && a.Model == r.Guide && a.Digest == r.Revision && a.Allowed && a.Score == r.OriginalScore && !r.BriefChanged {
			s := a.Score
			switch {
			case r.Accepted*10 >= 9*n:
				s = min(100, s+5)
			case r.Accepted*2 <= n:
				s = max(0, s-5)
			}
			if s != a.Score {
				r.SuggestedScore = &s
			}
		}
		result = append(result, *r)
	}
	return result, nil
}

// CompactRules returns a new map collapsing identical rules across all finite
// tiers for a (role, read_only) pair into the wildcard key "<role>/<access>/*".
func CompactRules(exact map[string]policy.Rule) map[string]policy.Rule {
	out := maps.Clone(exact)
	if out == nil {
		return map[string]policy.Rule{}
	}
	for _, w := range policy.Cases() {
		if w.Tier != "" {
			continue
		}
		prefix := w.Key()
		first, ok := out[prefix]
		if !ok {
			continue
		}
		if slices.ContainsFunc(policy.Tiers, func(t string) bool {
			r, exists := out[prefix+t]
			return !exists || r != first
		}) {
			continue
		}
		for _, t := range policy.Tiers {
			delete(out, prefix+t)
		}
		out[prefix+"*"] = first
	}
	return out
}

// RenderFari emits canonical, deterministic Fari 2 source for an assignment
// guide without relying on fragile string replacement. Every finite case in
// policy.Cases() must resolve to a valid rule.
func RenderFari(headerComment string, rules map[string]policy.Rule) (string, error) {
	if len(rules) == 0 {
		return "", fmt.Errorf("cannot render empty model guide rules")
	}
	g := policy.Guide{Rules: rules}
	for _, w := range policy.Cases() {
		if !g.Rule(w).Valid() {
			return "", fmt.Errorf("missing or invalid rule for %s", w.Key())
		}
	}

	keys := make([]string, 0, len(rules))
	for k := range rules {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		wi := strings.HasSuffix(keys[i], "/*")
		wj := strings.HasSuffix(keys[j], "/*")
		if wi != wj {
			return !wi
		}
		return keys[i] < keys[j]
	})

	var sb strings.Builder
	sb.WriteString("fari 2\n")
	if c := strings.TrimSpace(headerComment); c != "" {
		for _, line := range strings.Split(c, "\n") {
			line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "#"))
			if line != "" {
				sb.WriteString("# ")
				sb.WriteString(strings.ReplaceAll(line, "\x00", ""))
				sb.WriteByte('\n')
			}
		}
	}
	sb.WriteString("\ndecision assignment\n")
	sb.WriteString("    input role \"\"\n")
	sb.WriteString("    input tier \"\"\n")
	sb.WriteString("    input read_only false\n\n")
	sb.WriteString("    match role | tier | read_only\n")

	for _, k := range keys {
		r := rules[k]
		if !r.Valid() {
			return "", fmt.Errorf("invalid rule for %q", k)
		}
		parts := strings.Split(k, "/")
		if len(parts) != 3 {
			return "", fmt.Errorf("invalid rule key %q", k)
		}
		role, access, tier := parts[0], parts[1], parts[2]
		if !slices.Contains(policy.Roles, role) {
			return "", fmt.Errorf("invalid role in rule key %q", k)
		}
		var roLit string
		switch access {
		case "write":
			roLit = "false"
		case "read":
			roLit = "true"
		default:
			return "", fmt.Errorf("invalid access in rule key %q", k)
		}
		var tierLit string
		if tier == "*" {
			tierLit = "_"
		} else if slices.Contains(policy.Tiers, tier) {
			tierLit = strconv.Quote(tier)
		} else {
			return "", fmt.Errorf("invalid tier in rule key %q", k)
		}
		if r.Deny != "" {
			fmt.Fprintf(&sb, "        %s | %s | %s -> deny because %s\n",
				strconv.Quote(role), tierLit, roLit, strconv.Quote(r.Deny))
		} else {
			fmt.Fprintf(&sb, "        %s | %s | %s -> grant \"%d\" because %s\n",
				strconv.Quote(role), tierLit, roLit, r.Score, strconv.Quote(r.Brief))
		}
	}
	sb.WriteString("        _ | _ | _ -> deny because \"Unknown assignment role or tier.\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n")
	return sb.String(), nil
}

func extractHeaderComment(src string) string {
	var lines []string
	for i, raw := range strings.Split(src, "\n") {
		if i == 0 && strings.TrimSpace(raw) == "fari 2" {
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "#") {
			lines = append(lines, strings.TrimSpace(strings.TrimPrefix(trimmed, "#")))
			continue
		}
		if trimmed == "" {
			break
		}
		break
	}
	return strings.Join(lines, "\n")
}

// Proposal applies validated score updates over the full finite input space
// and renders canonical Fari 2 source via CompactRules and RenderFari.
// The caller must compile, replay and opt into a change.
func (c *Catalog) Proposal(id string, rows []Replay) (string, error) {
	g, ok := c.bundle.Guides[id]
	if !ok || id == "default" {
		return "", fmt.Errorf("unknown or shared guide %q", id)
	}
	exact := make(map[string]policy.Rule, len(policy.Cases()))
	for _, w := range policy.Cases() {
		exact[w.Key()] = g.Rule(w)
	}
	matched := false
	for _, r := range rows {
		if r.Guide != id || r.Revision != g.Digest || r.SuggestedScore == nil {
			continue
		}
		a := c.Evaluate(id, r.Work)
		if !r.Work.Valid() || !a.Allowed || *r.SuggestedScore < 0 || *r.SuggestedScore > 100 {
			return "", fmt.Errorf("invalid proposed rule for %s", id)
		}
		cur := exact[r.Work.Key()]
		cur.Score = *r.SuggestedScore
		exact[r.Work.Key()] = cur
		matched = true
	}
	if !matched {
		return "", nil
	}
	return RenderFari(extractHeaderComment(g.Source), CompactRules(exact))
}
