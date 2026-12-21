package swarm

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// BuildQuotaReport groups the owning host's catalog once, including candidates
// before spawn. Placement hints and remote admission scores are not readings.
func BuildQuotaReport(s *SwarmSnapshot, host string, catalog []lsclient.ModelInfo, tokens uint64, at time.Time) QuotaReport {
	q := QuotaReport{SwarmID: s.SwarmID, Harness: quotaHost(host), ObservedAt: at.UTC(), Pools: []QuotaPool{}, Budget: s.Budget, CatalogUnavailable: len(catalog) == 0}
	if tokens > 0 {
		q.ObservedTokens = &tokens
	}
	buckets := ResolveVirtualBuckets(catalog)
	type key struct {
		id       string
		inferred bool
	}
	pools := make(map[key]int)
	index := make(map[string]int)
	for _, m := range catalog {
		id := strings.TrimSpace(m.ModelEnum)
		if id == "" {
			continue
		}
		k := key{strings.TrimSpace(m.BucketID), false}
		if k.id == "" {
			k.inferred = true
			k.id = buckets[id].BucketID
			if k.id == "" {
				k.id = "model:" + id
			}
		}
		reset := parseModelResetTime(m.ResetTime)
		i, exists := pools[k]
		known := m.QuotaKnown && m.QuotaPct >= 0 && m.QuotaPct <= 100
		if !exists {
			i = len(q.Pools)
			pools[k] = i
			pool := QuotaPool{BucketID: k.id, Inferred: k.inferred, ResetAt: reset, Unit: m.QuotaUnit, Window: m.QuotaWindow}
			if known {
				pct := m.QuotaPct
				pool.RemainingPct = &pct
			}
			q.Pools = append(q.Pools, pool)
		} else {
			// One inconsistent alias is enough to make the pool reading ambiguous.
			p := &q.Pools[i]
			if !known || (p.RemainingPct != nil && *p.RemainingPct != m.QuotaPct) || p.Window != m.QuotaWindow || p.Unit != m.QuotaUnit {
				p.RemainingPct = nil
			}
			if !reset.Equal(p.ResetAt) {
				p.ResetAt = time.Time{}
				p.RemainingPct = nil
			}
		}
		if prev, exists := index[id]; exists {
			if prev == i {
				continue
			}
			index[id] = -1
		} else {
			index[id] = i
		}
		p := &q.Pools[i]
		p.Models = append(p.Models, QuotaModel{ID: id, Label: m.Label, Disabled: m.Disabled})
	}
	for _, name := range slices.Sorted(maps.Keys(s.Members)) {
		m := s.Members[name]
		if m == nil || m.Transport == TransportExec || (m.Role == RoleCoordinator && m.ModelEnum == "") {
			continue
		}
		i, ok := index[m.ModelEnum]
		if !ok || i < 0 || m.Transport == TransportComlink || m.ComlinkPeer != "" || strings.HasPrefix(m.ConversationID, "comlink:") || (host != "" && m.HostKind != "" && quotaHost(host) != quotaHost(m.HostKind)) {
			q.Unresolved = append(q.Unresolved, name)
			continue
		}
		pool := &q.Pools[i]
		pool.Members = append(pool.Members, name)
		for j := range pool.Models {
			if pool.Models[j].ID == m.ModelEnum {
				pool.Models[j].Members = append(pool.Models[j].Members, name)
				break
			}
		}
	}
	for i := range q.Pools {
		slices.SortFunc(q.Pools[i].Models, func(a, b QuotaModel) int { return strings.Compare(a.ID, b.ID) })
	}
	slices.SortFunc(q.Pools, func(a, b QuotaPool) int { return strings.Compare(a.BucketID, b.BucketID) })
	return q
}

// Summary is deliberately brief enough for a status response. The structured
// report retains the full model list for clients choosing the next worker.
func (q QuotaReport) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Shared quota on %s at %s", nonEmpty(q.Harness, "unknown harness"), q.ObservedAt.Format(time.RFC3339))
	if q.CatalogUnavailable {
		b.WriteString("\n- Catalog unavailable")
	}
	for _, p := range q.Pools {
		name := p.BucketID
		// Prefer names the operator actually assigned, even if the catalog
		// begins with a different alias from the same pool.
		var labels []string
		for _, model := range p.Models {
			if len(model.Members) > 0 {
				labels = append(labels, nonEmpty(model.Label, model.ID))
			}
		}
		if len(labels) == 0 && len(p.Models) > 0 {
			labels = append(labels, nonEmpty(p.Models[0].Label, p.Models[0].ID))
		}
		if len(labels) > 0 {
			name = strings.Join(labels, ", ")
		}
		if n := len(p.Models) - len(labels); n > 0 {
			name += fmt.Sprintf(" + %d more", n)
		}
		fmt.Fprintf(&b, "\n- %s", name)
		if p.Inferred {
			b.WriteString(" (inferred)")
		}
		if p.RemainingPct == nil {
			b.WriteString(" — remaining unknown")
		} else {
			fmt.Fprintf(&b, " — %.2f%% remaining", *p.RemainingPct)
		}
		if !p.ResetAt.IsZero() {
			fmt.Fprintf(&b, ", resets %s", p.ResetAt.Format(time.RFC3339))
		}
		if p.DrawdownPP != nil {
			fmt.Fprintf(&b, ", down %.2f percentage points", *p.DrawdownPP)
		} else if p.Comparison != "" {
			fmt.Fprintf(&b, ", %s", p.Comparison)
		}
		if len(p.Members) > 0 {
			fmt.Fprintf(&b, " — @%s", strings.Join(p.Members, ", @"))
		}
	}
	if len(q.Unresolved) > 0 {
		fmt.Fprintf(&b, "\n- Quota unavailable for @%s", strings.Join(q.Unresolved, ", @"))
	}
	if u := q.LocalUsage; u != nil {
		fmt.Fprintf(&b, "\nObserved local conversations — %d input, %d output, %d model calls", u.Total.InputTokens, u.Total.OutputTokens, u.Total.ModelCalls)
		if u.Partial {
			b.WriteString(" (partial)")
		}
	} else if q.ObservedTokens != nil {
		fmt.Fprintf(&b, "\nObserved conversation tokens (tree, best effort) %d", *q.ObservedTokens)
	}
	if q.Budget != nil && q.Budget.MaxTokens > 0 {
		fmt.Fprintf(&b, "\nTree token budget %d / %d used", q.Budget.UsedTokens, q.Budget.MaxTokens)
	}
	b.WriteString("\nOther workloads can change these percentages.")
	return b.String()
}

func quotaHost(host string) string {
	if host == "" {
		return ""
	}
	h := harness.NormalizeHost(host)
	if h == harness.HostAntigravity {
		return "antigravity"
	}
	return h
}

// IncludeUsage retains measured counters separately from provider allowance.
// An unavailable or empty provider response cannot establish zero usage.
func (q *QuotaReport) IncludeUsage(u UsageReport) {
	if u.Conversations > 0 && u.Total != (lsclient.TokenUsage{}) {
		q.LocalUsage = &u
	}
}
