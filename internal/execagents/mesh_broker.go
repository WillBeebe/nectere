package execagents

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	defaultMeshMinFreeSlots        = 1
	defaultMeshMaxStalenessSeconds = 90
	defaultMeshMinBucketQuotaPct   = 2
	meshComlinkProtoV2             = 2
)

// MeshPeerSnapshot is the zero-import wire mirror of a Comlink peer circuit's
// verification state and HostCapacity telemetry used for <1ms deterministic scoring.
type MeshPeerSnapshot struct {
	PeerNum              string         `json:"peer_num"`
	State                string         `json:"state,omitempty"` // online | offline | connecting
	Online               *bool          `json:"online,omitempty"`
	ProtoVersion         int            `json:"proto_version"`
	HelloVerified        bool           `json:"hello_verified"`
	Inbound              bool           `json:"inbound,omitempty"`
	AllowedParent        bool           `json:"allowed_parent,omitempty"`
	WorkspaceOnly        bool           `json:"workspace_only,omitempty"`
	ActiveStreams        int            `json:"active_streams,omitempty"`
	FreeSlots            int            `json:"free_slots"`
	RoleHint             string         `json:"role_hint,omitempty"` // general | worker | verifier_farm | edge
	SupportsGitRefRemote bool           `json:"supports_git_ref_remote,omitempty"`
	FamilyQuotaPct       map[string]int `json:"family_quota_pct,omitempty"`
	BucketQuotaPct       map[string]int `json:"bucket_quota_pct,omitempty"`
	WakeP95Ms            int64          `json:"wake_p95_ms,omitempty"`
	RTTMs                int64          `json:"rtt_ms,omitempty"`
	UpdatedAtUTC         string         `json:"updated_at_utc,omitempty"`
}

// MeshBrokerInput is the turn payload for comlink-mesh-broker.
type MeshBrokerInput struct {
	SwarmID             string             `json:"swarm_id,omitempty"`
	NowUTC              string             `json:"now_utc,omitempty"` // optional RFC3339 override for deterministic replay
	SelfPeer            string             `json:"self_peer,omitempty"`
	TargetFamily        string             `json:"target_family,omitempty"`
	TargetBucket        string             `json:"target_bucket,omitempty"`
	PreferredRole       string             `json:"preferred_role,omitempty"` // general | worker | verifier_farm | edge
	RequireGitRef       bool               `json:"require_git_ref,omitempty"`
	MinFreeSlots        int                `json:"min_free_slots,omitempty"`        // defaults to 1
	MaxStalenessSeconds int                `json:"max_staleness_seconds,omitempty"` // defaults to 90
	ExcludePeers        []string           `json:"exclude_peers,omitempty"`
	Peers               []MeshPeerSnapshot `json:"peers,omitempty"`
	FetchFromSidecar    bool               `json:"fetch_from_sidecar,omitempty"` // calls CallMCP("nex_federation_peers")
	EmitDigest          bool               `json:"emit_digest,omitempty"`        // posts compact digest via CallMCP("nex_blackboard_put")
}

// ScoredMeshPeer captures one eligible peer's deterministic placement score.
type ScoredMeshPeer struct {
	PeerNum   string `json:"peer_num"`
	Score     int64  `json:"score"`
	FreeSlots int    `json:"free_slots"`
	RoleHint  string `json:"role_hint,omitempty"`
}

// RejectedMeshPeer explains why a candidate peer was filtered out fail-closed.
type RejectedMeshPeer struct {
	PeerNum string `json:"peer_num"`
	Reason  string `json:"reason"`
}

// MeshPlacementDecision is the deterministic <1ms peer placement output.
type MeshPlacementDecision struct {
	SelectedPeer     string             `json:"selected_peer,omitempty"`
	SelectedScore    int64              `json:"selected_score,omitempty"`
	Transport        string             `json:"transport"` // comlink | local
	FallbackLocal    bool               `json:"fallback_local"`
	Reason           string             `json:"reason"`
	EvaluatedCount   int                `json:"evaluated_count"`
	EligibleCount    int                `json:"eligible_count"`
	RankedPeers      []ScoredMeshPeer   `json:"ranked_peers,omitempty"`
	RejectedPeers    []RejectedMeshPeer `json:"rejected_peers,omitempty"`
	FetchedFromMCP   bool               `json:"fetched_from_mcp,omitempty"`
	DigestPosted     bool               `json:"digest_posted,omitempty"`
}

// MeshBrokerEngine implements Wave-2 Style #3 Agent "comlink-mesh-broker":
// a deterministic <1ms Comlink peer placement scorer with stale (>90s), low-bucket
// (<=2%), and unverified/v1 filtering, deterministic peerNum tie-break, and
// fail-closed local fallback at 0 LLM tokens.
type MeshBrokerEngine struct {
	now func() time.Time
}

// NewMeshBrokerEngine creates a deterministic zero-token Comlink mesh broker engine.
func NewMeshBrokerEngine() *MeshBrokerEngine {
	return &MeshBrokerEngine{
		now: func() time.Time { return time.Now().UTC() },
	}
}

func (e *MeshBrokerEngine) Name() string { return "comlink-mesh-broker" }

func (e *MeshBrokerEngine) Capabilities() []string {
	return []string{
		"peer_placement_scoring",
		"staleness_filter",
		"quota_headroom_guard",
		"deterministic_tiebreak",
		"fail_closed_local_fallback",
	}
}

func (e *MeshBrokerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var in MeshBrokerInput
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid mesh-broker payload"}, fmt.Errorf("mesh-broker: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)

	now := e.now().UTC()
	if ts := strings.TrimSpace(in.NowUTC); ts != "" {
		parsed, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("mesh-broker: invalid now_utc: %w", err)
		}
		now = parsed.UTC()
	}

	mcpCalls := 0
	fetchedFromMCP := false
	if in.FetchFromSidecar && client != nil {
		args := map[string]any{}
		if swarmID != "" {
			args["swarm_id"] = swarmID
		}
		res, err := client.CallMCP(ctx, "nex_federation_peers", args)
		mcpCalls++
		if err == nil {
			if peers, ok := parseFederationPeersResult(res); ok {
				in.Peers = append(in.Peers, peers...)
				fetchedFromMCP = true
			}
		}
	}

	dec := ScoreComlinkPeers(in, now)
	dec.FetchedFromMCP = fetchedFromMCP

	if in.EmitDigest && client != nil && swarmID != "" {
		title := fmt.Sprintf("Comlink placement -> %s (%d/%d eligible)", dec.Transport, dec.EligibleCount, dec.EvaluatedCount)
		if dec.SelectedPeer != "" {
			title = fmt.Sprintf("Comlink placement -> %s (score=%d, %d/%d eligible)", dec.SelectedPeer, dec.SelectedScore, dec.EligibleCount, dec.EvaluatedCount)
		}
		_, err := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
			"swarm_id":       swarmID,
			"kind":           "finding",
			"domain":         "mesh_broker",
			"title":          title,
			"body":           formatMeshDigest(dec),
			"notify_channel": "contracts",
		})
		if err == nil {
			mcpCalls++
			dec.DigestPosted = true
		}
	}

	action := "select_peer"
	summary := fmt.Sprintf("comlink-mesh-broker selected %s (score=%d, %d/%d eligible)",
		dec.SelectedPeer, dec.SelectedScore, dec.EligibleCount, dec.EvaluatedCount)
	if dec.FallbackLocal {
		action = "fallback_local"
		summary = fmt.Sprintf("comlink-mesh-broker fail-closed fallback_local (0/%d eligible): %s",
			dec.EvaluatedCount, dec.Reason)
	}
	return TurnResponse{
		Action:   action,
		Summary:  summary,
		Data:     dec,
		MCPCalls: mcpCalls,
	}, nil
}

// ScoreComlinkPeers deterministically filters and scores candidate Comlink v2 peers
// with exact parity to comlinkbridge.FederationBridge.SelectBestRemotePeer:
//   - rejects offline, proto_version != 2, !hello_verified, stale (>90s), bucket <=2%,
//     family <=0%, free_slots < minFree, missing git_ref when required, excluded, or self peers
//   - scores free slots, bucket/family quota headroom, role hint (+300 / edge -200),
//     git_ref (+50), wake p95 penalty (cap 250), and RTT penalty (cap 200)
//   - deterministic tie-break: lexicographically smaller peer_num wins
//   - fail-closed local fallback when 0 peers are eligible
func ScoreComlinkPeers(in MeshBrokerInput, now time.Time) MeshPlacementDecision {
	minFree := in.MinFreeSlots
	if minFree <= 0 {
		minFree = defaultMeshMinFreeSlots
	}
	maxStaleSec := in.MaxStalenessSeconds
	if maxStaleSec <= 0 {
		maxStaleSec = defaultMeshMaxStalenessSeconds
	}
	maxStale := time.Duration(maxStaleSec) * time.Second
	if now.IsZero() {
		now = time.Now().UTC()
	}

	selfPeer := strings.TrimSpace(in.SelfPeer)
	targetFamily := strings.ToLower(strings.TrimSpace(in.TargetFamily))
	targetBucket := strings.TrimSpace(in.TargetBucket)
	prefRole := strings.ToLower(strings.TrimSpace(in.PreferredRole))

	excluded := make(map[string]bool, len(in.ExcludePeers))
	for _, p := range in.ExcludePeers {
		if clean := strings.TrimSpace(p); clean != "" {
			excluded[clean] = true
		}
	}

	var ranked []ScoredMeshPeer
	var rejected []RejectedMeshPeer

	for _, p := range in.Peers {
		peerNum := strings.TrimSpace(p.PeerNum)
		if peerNum == "" {
			rejected = append(rejected, RejectedMeshPeer{PeerNum: "", Reason: "empty_peer_num"})
			continue
		}
		if reason := filterMeshPeer(p, peerNum, selfPeer, excluded, minFree, maxStale, now, targetFamily, targetBucket, in.RequireGitRef); reason != "" {
			rejected = append(rejected, RejectedMeshPeer{PeerNum: peerNum, Reason: reason})
			continue
		}

		slots := p.FreeSlots
		if slots > 64 {
			slots = 64
		}
		score := int64(slots) * 6
		if targetBucket != "" && p.BucketQuotaPct != nil {
			if pct, ok := lookupMeshQuotaPct(p.BucketQuotaPct, targetBucket); ok {
				score += int64(pct) * 3
			}
		}
		if targetFamily != "" && p.FamilyQuotaPct != nil {
			if pct, ok := lookupMeshQuotaPct(p.FamilyQuotaPct, targetFamily); ok {
				score += int64(pct) * 2
			}
		}
		role := strings.ToLower(strings.TrimSpace(p.RoleHint))
		if prefRole != "" && role == prefRole {
			score += 300
		} else if role == "edge" && prefRole != "edge" {
			score -= 200
		}
		if p.SupportsGitRefRemote {
			score += 50
		}
		if p.WakeP95Ms > 0 {
			pen := p.WakeP95Ms / 50
			if pen > 250 {
				pen = 250
			}
			score -= pen
		}
		if p.RTTMs > 0 {
			pen := p.RTTMs / 2
			if pen > 200 {
				pen = 200
			}
			score -= pen
		}

		ranked = append(ranked, ScoredMeshPeer{
			PeerNum:   peerNum,
			Score:     score,
			FreeSlots: p.FreeSlots,
			RoleHint:  role,
		})
	}

	// Deterministic sort: highest score first, then lexicographically smallest peer_num.
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].Score != ranked[j].Score {
			return ranked[i].Score > ranked[j].Score
		}
		return ranked[i].PeerNum < ranked[j].PeerNum
	})
	sort.Slice(rejected, func(i, j int) bool {
		if rejected[i].PeerNum != rejected[j].PeerNum {
			return rejected[i].PeerNum < rejected[j].PeerNum
		}
		return rejected[i].Reason < rejected[j].Reason
	})

	if len(ranked) == 0 {
		reason := "no_candidate_peers"
		if len(in.Peers) > 0 {
			reason = "all_peers_filtered_fail_closed"
		}
		return MeshPlacementDecision{
			Transport:      "local",
			FallbackLocal:  true,
			Reason:         reason,
			EvaluatedCount: len(in.Peers),
			EligibleCount:  0,
			RejectedPeers:  rejected,
		}
	}

	best := ranked[0]
	return MeshPlacementDecision{
		SelectedPeer:   best.PeerNum,
		SelectedScore:  best.Score,
		Transport:      "comlink",
		FallbackLocal:  false,
		Reason:         "selected_highest_scored_verified_v2_peer",
		EvaluatedCount: len(in.Peers),
		EligibleCount:  len(ranked),
		RankedPeers:    ranked,
		RejectedPeers:  rejected,
	}
}

func filterMeshPeer(
	p MeshPeerSnapshot,
	peerNum, selfPeer string,
	excluded map[string]bool,
	minFree int,
	maxStale time.Duration,
	now time.Time,
	targetFamily, targetBucket string,
	requireGitRef bool,
) string {
	if p.Online != nil && !*p.Online {
		return "offline"
	}
	if st := strings.ToLower(strings.TrimSpace(p.State)); st != "" && st != "online" {
		return "state_" + st
	}
	if p.ProtoVersion != meshComlinkProtoV2 {
		return fmt.Sprintf("unsupported_proto_v%d", p.ProtoVersion)
	}
	if !p.HelloVerified {
		return "unverified_hello"
	}
	if selfPeer != "" && peerNum == selfPeer {
		return "self_peer"
	}
	if excluded[peerNum] {
		return "excluded"
	}
	if p.Inbound && !p.AllowedParent {
		return "inbound_unallowed_parent"
	}
	if !p.Inbound && p.WorkspaceOnly && !p.AllowedParent && p.ActiveStreams == 0 {
		return "workspace_only_peer"
	}
	if p.FreeSlots < minFree {
		return fmt.Sprintf("insufficient_free_slots_%d_lt_%d", p.FreeSlots, minFree)
	}
	if requireGitRef && !p.SupportsGitRefRemote {
		return "git_ref_unsupported"
	}
	if ts := strings.TrimSpace(p.UpdatedAtUTC); ts != "" {
		upd, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return "invalid_updated_at_utc"
		}
		if now.Sub(upd) > maxStale {
			return fmt.Sprintf("stale_heartbeat_%ds_gt_%ds", int64(now.Sub(upd).Seconds()), int64(maxStale.Seconds()))
		}
	}
	if targetFamily != "" && p.FamilyQuotaPct != nil {
		if pct, ok := lookupMeshQuotaPct(p.FamilyQuotaPct, targetFamily); ok && pct <= 0 {
			return fmt.Sprintf("family_quota_exhausted_%d", pct)
		}
	}
	if targetBucket != "" && p.BucketQuotaPct != nil {
		if pct, ok := lookupMeshQuotaPct(p.BucketQuotaPct, targetBucket); ok && pct <= defaultMeshMinBucketQuotaPct {
			return fmt.Sprintf("bucket_quota_floor_%d_le_%d", pct, defaultMeshMinBucketQuotaPct)
		}
	}
	return ""
}

func lookupMeshQuotaPct(m map[string]int, key string) (int, bool) {
	if len(m) == 0 || key == "" {
		return 0, false
	}
	if v, ok := m[key]; ok {
		return v, true
	}
	lower := strings.ToLower(key)
	for k, v := range m {
		if strings.ToLower(strings.TrimSpace(k)) == lower {
			return v, true
		}
	}
	return 0, false
}

func parseFederationPeersResult(res *MCPCallResult) ([]MeshPeerSnapshot, bool) {
	if res == nil {
		return nil, false
	}
	tryDecode := func(raw []byte) ([]MeshPeerSnapshot, bool) {
		var direct []MeshPeerSnapshot
		if err := json.Unmarshal(raw, &direct); err == nil && len(direct) > 0 {
			return direct, true
		}
		var wrapped struct {
			Peers []MeshPeerSnapshot `json:"peers"`
		}
		if err := json.Unmarshal(raw, &wrapped); err == nil && len(wrapped.Peers) > 0 {
			return wrapped.Peers, true
		}
		return nil, false
	}
	if res.StructuredContent != nil {
		if raw, err := json.Marshal(res.StructuredContent); err == nil {
			if peers, ok := tryDecode(raw); ok {
				return peers, true
			}
		}
	}
	if txt := res.FirstText(); strings.HasPrefix(txt, "{") || strings.HasPrefix(txt, "[") {
		if peers, ok := tryDecode([]byte(txt)); ok {
			return peers, true
		}
	}
	return nil, false
}

func formatMeshDigest(dec MeshPlacementDecision) string {
	var b strings.Builder
	fmt.Fprintf(&b, "transport=%s fallback_local=%v selected=%q score=%d eligible=%d/%d reason=%s",
		dec.Transport, dec.FallbackLocal, dec.SelectedPeer, dec.SelectedScore, dec.EligibleCount, dec.EvaluatedCount, dec.Reason)
	for _, r := range dec.RejectedPeers {
		fmt.Fprintf(&b, "\n- rejected %s: %s", firstNonEmpty(r.PeerNum, "<empty>"), r.Reason)
	}
	return truncateString(b.String(), maxAssessmentOutBytes)
}
