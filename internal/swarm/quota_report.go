package swarm

import "time"

// QuotaReport is a point-in-time view of the owning harness. Percentage
// changes describe shared allowance and cannot establish per-swarm cost.
type QuotaReport struct {
	SwarmID            string       `json:"swarm_id"`
	Harness            string       `json:"harness"`
	ObservedAt         time.Time    `json:"observed_at"`
	Since              *time.Time   `json:"since,omitempty"`
	Pools              []QuotaPool  `json:"pools"`
	Unresolved         []string     `json:"unresolved_members,omitempty"`
	LocalUsage         *UsageReport `json:"local_usage,omitempty"`
	ObservedTokens     *uint64      `json:"observed_tree_tokens,omitempty"`
	Budget             *TreeBudget  `json:"tree_budget,omitempty"`
	CatalogUnavailable bool         `json:"catalog_unavailable,omitempty"`
}

type QuotaPool struct {
	BucketID     string       `json:"bucket_id"`
	Inferred     bool         `json:"inferred"`
	Models       []QuotaModel `json:"models"`
	Members      []string     `json:"members,omitempty"`
	RemainingPct *float64     `json:"remaining_pct"`
	ResetAt      time.Time    `json:"reset_at,omitzero"`
	Window       string       `json:"window,omitempty"`
	Unit         string       `json:"unit,omitempty"`
	DrawdownPP   *float64     `json:"drawdown_pp,omitempty"`
	Comparison   string       `json:"comparison,omitempty"`
}

type QuotaModel struct {
	Members  []string `json:"members,omitempty"`
	ID       string   `json:"id"`
	Label    string   `json:"label"`
	Disabled bool     `json:"disabled,omitempty"`
}
