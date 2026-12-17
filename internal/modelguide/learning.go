package modelguide

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/internal/modelguide/policy"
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

func Active() *Catalog { return active }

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

// Proposal updates an explicit case in place or specializes a wildcard.
// The caller must compile, replay and opt into a change.
func (c *Catalog) Proposal(id string, rows []Replay) (string, error) {
	g, ok := c.bundle.Guides[id]
	if !ok || id == "default" {
		return "", fmt.Errorf("unknown or shared guide %q", id)
	}
	const match = "    match role | tier | read_only\n"
	var lines []string
	var additions []string
	for _, r := range rows {
		if r.Guide != id || r.Revision != g.Digest || r.SuggestedScore == nil {
			continue
		}
		a := c.Evaluate(id, r.Work)
		if !a.Allowed || *r.SuggestedScore < 0 || *r.SuggestedScore > 100 {
			return "", fmt.Errorf("invalid proposed rule for %s", id)
		}
		if lines == nil {
			if strings.Count(g.Source, match) != 1 {
				return "", fmt.Errorf("%s requires manual editing", id)
			}
			lines = strings.Split(g.Source, "\n")
		}
		key := fmt.Sprintf("%q | %q | %t", r.Work.Role, r.Work.Tier, r.Work.ReadOnly)
		old := fmt.Sprintf("grant \"%d\" because %s", a.Score, strconv.Quote(a.Brief))
		next := fmt.Sprintf("grant \"%d\" because %s", *r.SuggestedScore, strconv.Quote(a.Brief))
		found := false
		for i, line := range lines {
			lhs, rhs, ok := strings.Cut(line, "->")
			if !ok || strings.Join(strings.Fields(lhs), " ") != key {
				continue
			}
			if found || strings.TrimSpace(rhs) != old {
				return "", fmt.Errorf("%s case %s requires manual editing", id, key)
			}
			lines[i] = strings.Replace(line, old, next, 1)
			found = true
		}
		if !found {
			additions = append(additions, "        "+key+" -> "+next)
		}
	}
	if lines == nil {
		return "", nil
	}
	src := strings.Join(lines, "\n")
	if len(additions) > 0 {
		sort.Strings(additions)
		src = strings.Replace(src, match, match+strings.Join(additions, "\n")+"\n", 1)
	}
	return src, nil
}
