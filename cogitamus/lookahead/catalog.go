package lookahead

import "github.com/WillBeebe/nectere/v2/cogitamus/meaning"

// Catalog holds only the alternatives permitted for a single request.
// Each key is a canonical item kind. The caller must establish explicitly
// that any matching instance is acceptable. Never infer this from a noun.
type Catalog map[string]Problem

// Locate checks a parsed request before exposing any candidates to the
// planner. Do not use this mode for unique personal belongings.
func (c Catalog) Locate(f meaning.Frame, anyAllowed bool, budget int, rank Rank) Result {
	if !anyAllowed || f.Uncertain || f.Op != "where" || f.Extra != "" || f.Object != "" || f.Time != "" || norm(f.Subject) == "" {
		return Result{}
	}
	return c[norm(f.Subject)].FindAny(budget, rank)
}
