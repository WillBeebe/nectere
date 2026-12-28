package provenance

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/vestigium"
)

// ClaimCorrectionState captures the deterministic read-only evaluation of one
// Vestigium claim at an explicit timestamp.
type ClaimCorrectionState struct {
	ClaimID        string                  `json:"claim_id"`
	Revision       uint64                  `json:"revision"`
	EvidenceSHA256 string                  `json:"evidence_sha256"`
	Depth          int                     `json:"depth"`
	Stale          bool                    `json:"stale"`
	Expired        bool                    `json:"expired"`
	Revoked        bool                    `json:"revoked,omitempty"`
	Dependencies   []string                `json:"dependencies,omitempty"`
	StaleReasons   []vestigium.StaleReason `json:"stale_reasons,omitempty"`
}

// GraphCorrectionSnapshot summarizes a persisted Vestigium graph at an explicit
// evaluation instant for selective-recheck isolation and clean-rebuild checks.
type GraphCorrectionSnapshot struct {
	GraphHeadSHA256   string                 `json:"graph_head_sha256"`
	EvaluatedAtUTC    time.Time              `json:"evaluated_at_utc"`
	Claims            []ClaimCorrectionState `json:"claims"`
	StaleClaimIDs     []string               `json:"stale_claim_ids,omitempty"`
	RevalidationOrder []string               `json:"revalidation_order,omitempty"`
}

// CaptureCorrectionSnapshot loads path read-only and builds a deterministic
// GraphCorrectionSnapshot at explicit non-zero timestamp now.
func CaptureCorrectionSnapshot(path string, now time.Time) (GraphCorrectionSnapshot, error) {
	if strings.TrimSpace(path) == "" {
		return GraphCorrectionSnapshot{}, errors.New("provenance: graph path is required")
	}
	if now.IsZero() {
		return GraphCorrectionSnapshot{}, errors.New("provenance: non-zero evaluation timestamp is required")
	}
	g, err := vestigium.Load(path)
	if err != nil {
		return GraphCorrectionSnapshot{}, fmt.Errorf("provenance: load graph for correction snapshot: %w", err)
	}
	return SnapshotGraphForCorrection(g, now)
}

// SnapshotGraphForCorrection computes a deterministic, read-only snapshot of g
// at explicit evaluation instant now without mutating g.
func SnapshotGraphForCorrection(g *vestigium.Graph, now time.Time) (GraphCorrectionSnapshot, error) {
	if g == nil {
		return GraphCorrectionSnapshot{}, errors.New("provenance: graph is nil")
	}
	if now.IsZero() {
		return GraphCorrectionSnapshot{}, errors.New("provenance: non-zero evaluation timestamp is required")
	}
	nowUTC := now.UTC()
	raw, err := vestigium.MarshalJSONGraph(g)
	if err != nil {
		return GraphCorrectionSnapshot{}, fmt.Errorf("provenance: marshal graph head: %w", err)
	}
	head := vestigium.DigestBytes(raw)

	summary, err := g.SummaryAt(nowUTC)
	if err != nil {
		return GraphCorrectionSnapshot{}, fmt.Errorf("provenance: evaluate graph summary: %w", err)
	}
	queue, err := g.RevalidationQueue(nowUTC)
	if err != nil {
		return GraphCorrectionSnapshot{}, fmt.Errorf("provenance: compute revalidation queue: %w", err)
	}

	claims := make([]ClaimCorrectionState, 0, len(summary))
	var staleIDs []string
	for _, st := range summary {
		deps := slices.Clone(st.Claim.Dependencies)
		slices.Sort(deps)
		reasons := slices.Clone(st.StaleReasons)
		slices.SortFunc(reasons, compareStaleReasons)
		claims = append(claims, ClaimCorrectionState{
			ClaimID:        st.Claim.ID,
			Revision:       st.Claim.Revision,
			EvidenceSHA256: st.Claim.EvidenceSHA256,
			Depth:          st.Depth,
			Stale:          st.Stale,
			Expired:        st.Expired,
			Revoked:        st.Revoked,
			Dependencies:   deps,
			StaleReasons:   reasons,
		})
		if st.Stale || st.Expired || st.Revoked {
			staleIDs = append(staleIDs, st.Claim.ID)
		}
	}
	slices.SortFunc(claims, func(a, b ClaimCorrectionState) int {
		return strings.Compare(a.ClaimID, b.ClaimID)
	})
	slices.Sort(staleIDs)

	revalOrder := make([]string, 0, len(queue))
	seen := make(map[string]bool, len(queue))
	for _, item := range queue {
		if seen[item.ClaimID] {
			return GraphCorrectionSnapshot{}, fmt.Errorf("provenance: duplicate claim %q in revalidation queue", item.ClaimID)
		}
		seen[item.ClaimID] = true
		revalOrder = append(revalOrder, item.ClaimID)
	}

	return GraphCorrectionSnapshot{
		GraphHeadSHA256:   head,
		EvaluatedAtUTC:    nowUTC,
		Claims:            claims,
		StaleClaimIDs:     staleIDs,
		RevalidationOrder: revalOrder,
	}, nil
}

// CheckBranchIsolation verifies that every claim in unaffectedIDs remained
// completely unchanged between before and after (same revision, evidence digest,
// staleness, and absent from after.RevalidationOrder).
func CheckBranchIsolation(before, after GraphCorrectionSnapshot, unaffectedIDs []string) error {
	beforeMap := indexClaims(before.Claims)
	afterMap := indexClaims(after.Claims)
	revalSet := make(map[string]bool, len(after.RevalidationOrder))
	for _, id := range after.RevalidationOrder {
		revalSet[id] = true
	}
	for _, id := range unaffectedIDs {
		b, okB := beforeMap[id]
		a, okA := afterMap[id]
		if !okB || !okA {
			return fmt.Errorf("provenance: unaffected claim %q missing (before=%v after=%v)", id, okB, okA)
		}
		if b.Revision != a.Revision {
			return fmt.Errorf("provenance: unaffected claim %q revision drifted (%d -> %d)", id, b.Revision, a.Revision)
		}
		if b.EvidenceSHA256 != a.EvidenceSHA256 {
			return fmt.Errorf("provenance: unaffected claim %q evidence digest drifted (%s -> %s)", id, b.EvidenceSHA256, a.EvidenceSHA256)
		}
		if b.Stale != a.Stale || b.Expired != a.Expired || b.Revoked != a.Revoked {
			return fmt.Errorf("provenance: unaffected claim %q status drifted (stale=%v->%v expired=%v->%v revoked=%v->%v)",
				id, b.Stale, a.Stale, b.Expired, a.Expired, b.Revoked, a.Revoked)
		}
		if revalSet[id] {
			return fmt.Errorf("provenance: unaffected claim %q was scheduled in revalidation queue", id)
		}
	}
	return nil
}

// CompareCorrectionSnapshots checks semantic equality between an incrementally
// corrected graph snapshot and a clean rebuild at the same evidence head,
// returning the first concrete mismatch if any field diverges.
func CompareCorrectionSnapshots(incremental, cleanRebuild GraphCorrectionSnapshot) error {
	if len(incremental.Claims) != len(cleanRebuild.Claims) {
		return fmt.Errorf("claim count mismatch: incremental=%d clean=%d", len(incremental.Claims), len(cleanRebuild.Claims))
	}
	if !slices.Equal(incremental.StaleClaimIDs, cleanRebuild.StaleClaimIDs) {
		return fmt.Errorf("stale_claim_ids mismatch: incremental=%v clean=%v", incremental.StaleClaimIDs, cleanRebuild.StaleClaimIDs)
	}
	if !slices.Equal(incremental.RevalidationOrder, cleanRebuild.RevalidationOrder) {
		return fmt.Errorf("revalidation_order mismatch: incremental=%v clean=%v", incremental.RevalidationOrder, cleanRebuild.RevalidationOrder)
	}
	for i := range incremental.Claims {
		inc := incremental.Claims[i]
		cln := cleanRebuild.Claims[i]
		if inc.ClaimID != cln.ClaimID {
			return fmt.Errorf("claims[%d].claim_id mismatch: incremental=%q clean=%q", i, inc.ClaimID, cln.ClaimID)
		}
		if inc.EvidenceSHA256 != cln.EvidenceSHA256 {
			return fmt.Errorf("claim %q evidence_sha256 mismatch: incremental=%s clean=%s", inc.ClaimID, inc.EvidenceSHA256, cln.EvidenceSHA256)
		}
		if inc.Depth != cln.Depth {
			return fmt.Errorf("claim %q depth mismatch: incremental=%d clean=%d", inc.ClaimID, inc.Depth, cln.Depth)
		}
		if inc.Stale != cln.Stale || inc.Expired != cln.Expired || inc.Revoked != cln.Revoked {
			return fmt.Errorf("claim %q status mismatch: incremental=(stale=%v,exp=%v,rev=%v) clean=(stale=%v,exp=%v,rev=%v)",
				inc.ClaimID, inc.Stale, inc.Expired, inc.Revoked, cln.Stale, cln.Expired, cln.Revoked)
		}
		if !slices.Equal(inc.Dependencies, cln.Dependencies) {
			return fmt.Errorf("claim %q dependencies mismatch: incremental=%v clean=%v", inc.ClaimID, inc.Dependencies, cln.Dependencies)
		}
		if !slices.Equal(inc.StaleReasons, cln.StaleReasons) {
			return fmt.Errorf("claim %q stale_reasons mismatch: incremental=%+v clean=%+v", inc.ClaimID, inc.StaleReasons, cln.StaleReasons)
		}
	}
	return nil
}

func indexClaims(claims []ClaimCorrectionState) map[string]ClaimCorrectionState {
	m := make(map[string]ClaimCorrectionState, len(claims))
	for _, c := range claims {
		m[c.ClaimID] = c
	}
	return m
}

func compareStaleReasons(a, b vestigium.StaleReason) int {
	if a.Kind != b.Kind {
		return strings.Compare(string(a.Kind), string(b.Kind))
	}
	if a.SourceID != b.SourceID {
		return strings.Compare(a.SourceID, b.SourceID)
	}
	if a.ViaID != b.ViaID {
		return strings.Compare(a.ViaID, b.ViaID)
	}
	return strings.Compare(a.Detail, b.Detail)
}
