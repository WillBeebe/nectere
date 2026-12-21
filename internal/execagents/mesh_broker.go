package execagents

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	defaultMeshMinFreeSlots        = 1
	defaultMeshMaxStalenessSeconds = 90
	defaultMeshMinBucketQuotaPct   = 2
	meshComlinkProtoV2             = 2
	defaultMeshMinAvailRAMBytes    = uint64(4 << 30)
	defaultMeshMinDiskFreeBytes    = uint64(4 << 30)
	defaultMeshMaxSwapLowRAMBytes  = uint64(2 << 30)
	defaultMeshLowRAMSwapCeiling   = uint64(6 << 30)
	meshStickyBonus                = int64(150)
	meshSwitchMargin               = int64(150)

	PlacementPolicyLocalOnly    = "local_only"
	PlacementPolicyAutoResource = "auto_resource"
	PlacementPolicyPreferMesh   = "prefer_mesh"
	PlacementPolicyMeshOnly     = "mesh_only"

	TaskKindLLMWorker   = "llm_worker"
	TaskKindVerifier    = "verifier"
	TaskKindBuildTest   = "build_test"
	TaskKindGateWitness = "gate_witness"
)

var placementPolicyAliases = map[string]string{
	PlacementPolicyLocalOnly: PlacementPolicyLocalOnly, "local": PlacementPolicyLocalOnly,
	PlacementPolicyPreferMesh: PlacementPolicyPreferMesh,
	PlacementPolicyMeshOnly:   PlacementPolicyMeshOnly, "mesh": PlacementPolicyMeshOnly,
}

// NormalizeMeshPlacementPolicy canonicalizes placement policy names, defaulting to auto_resource.
func NormalizeMeshPlacementPolicy(raw string) string {
	if p, ok := placementPolicyAliases[strings.ToLower(strings.TrimSpace(raw))]; ok {
		return p
	}
	return PlacementPolicyAutoResource
}

// IsMeshPeerDegraded reports whether a host exhibits load, PSI stall, swap pressure, or local pressure.
func IsMeshPeerDegraded(p MeshPeerSnapshot, localUnderPressure bool) bool {
	return localUnderPressure ||
		(p.CPUCores > 0 && p.Load1mMilli > int64(p.CPUCores)*1500) ||
		p.CPUPressureSomeAvg10Milli > 25000 ||
		p.SwapUsedBytes > defaultMeshMaxSwapLowRAMBytes
}

// MeshPeerSnapshot is the zero-import wire mirror of a Comlink peer circuit and HostCapacity telemetry.
type MeshPeerSnapshot struct {
	PeerNum                   string         `json:"peer_num"`
	PeerPubID                 string         `json:"peer_pub_id,omitempty"`
	State                     string         `json:"state,omitempty"`
	Online                    *bool          `json:"online,omitempty"`
	ProtoVersion              int            `json:"proto_version"`
	HelloVerified             bool           `json:"hello_verified"`
	Inbound                   bool           `json:"inbound,omitempty"`
	AllowedParent             bool           `json:"allowed_parent,omitempty"`
	AllowedWorker             *bool          `json:"allowed_worker,omitempty"`
	AcceptsSelfKnown          bool           `json:"accepts_self_known,omitempty"`
	WorkspaceOnly             bool           `json:"workspace_only,omitempty"`
	ActiveStreams             int            `json:"active_streams,omitempty"`
	MaxLocalWorkers           int            `json:"max_local_workers,omitempty"`
	ActiveWorkers             int            `json:"active_workers,omitempty"`
	FreeSlots                 int            `json:"free_slots"`
	RoleHint                  string         `json:"role_hint,omitempty"`
	SupportsGitRefRemote      bool           `json:"supports_git_ref_remote,omitempty"`
	FamilyQuotaPct            map[string]int `json:"family_quota_pct,omitempty"`
	BucketQuotaPct            map[string]int `json:"bucket_quota_pct,omitempty"`
	WakeP95Ms                 int64          `json:"wake_p95_ms,omitempty"`
	RTTMs                     int64          `json:"rtt_ms,omitempty"`
	UpdatedAtUTC              string         `json:"updated_at_utc,omitempty"`
	HostLabel                 string         `json:"host_label,omitempty"`
	AcceptsSelf               bool           `json:"accepts_self,omitempty"`
	DualLaneReady             bool           `json:"dual_lane_ready,omitempty"`
	CPUCores                  int            `json:"cpu_cores,omitempty"`
	Load1mMilli               int64          `json:"load_1m_milli,omitempty"`
	CPUIdlePct                int            `json:"cpu_idle_pct,omitempty"`
	CPUPressureSomeAvg10Milli int64          `json:"cpu_psi_avg10_milli,omitempty"`
	MemTotalBytes             uint64         `json:"mem_total_bytes,omitempty"`
	MemAvailBytes             uint64         `json:"mem_avail_bytes,omitempty"`
	SwapUsedBytes             uint64         `json:"swap_used_bytes,omitempty"`
	DiskFreeBytes             uint64         `json:"disk_free_bytes,omitempty"`
	InboundActive             int            `json:"inbound_active,omitempty"`
	InboundMax                int            `json:"inbound_max,omitempty"`
	WarmRepoFingerprints      []string       `json:"warm_repo_fps,omitempty"`
	GoCacheWarm               bool           `json:"gocache_warm,omitempty"`
	AvailableTools            []string       `json:"available_tools,omitempty"`
}

// MeshBrokerInput is the turn payload for comlink-mesh-broker.
type MeshBrokerInput struct {
	SwarmID             string             `json:"swarm_id,omitempty"`
	NowUTC              string             `json:"now_utc,omitempty"`
	SelfPeer            string             `json:"self_peer,omitempty"`
	Local               *MeshPeerSnapshot  `json:"local,omitempty"`
	TaskKind            string             `json:"task_kind,omitempty"`
	HeavyCompute        bool               `json:"heavy_compute,omitempty"`
	PlacementPolicy     string             `json:"placement_policy,omitempty"`
	TargetFamily        string             `json:"target_family,omitempty"`
	TargetBucket        string             `json:"target_bucket,omitempty"`
	PreferredRole       string             `json:"preferred_role,omitempty"`
	RepoFP              string             `json:"repo_fp,omitempty"`
	StickyPeer          string             `json:"sticky_peer,omitempty"`
	RequireGitRef       bool               `json:"require_git_ref,omitempty"`
	MinFreeSlots        int                `json:"min_free_slots,omitempty"`
	MinAvailRAMBytes    uint64             `json:"min_avail_ram_bytes,omitempty"`
	MaxStalenessSeconds int                `json:"max_staleness_seconds,omitempty"`
	LocalUnderPressure  bool               `json:"local_under_pressure,omitempty"`
	AllowedWorkers      []string           `json:"allowed_workers,omitempty"`
	RequireAcceptsSelf  bool               `json:"require_accepts_self,omitempty"`
	ExcludePeers        []string           `json:"exclude_peers,omitempty"`
	Peers               []MeshPeerSnapshot `json:"peers,omitempty"`
	FetchFromSidecar    bool               `json:"fetch_from_sidecar,omitempty"`
	EmitDigest          bool               `json:"emit_digest,omitempty"`
}

// ScoredMeshPeer captures one eligible candidate's deterministic placement score.
type ScoredMeshPeer struct {
	PeerNum   string `json:"peer_num"`
	IsLocal   bool   `json:"is_local,omitempty"`
	Score     int64  `json:"score"`
	Degraded  bool   `json:"degraded,omitempty"`
	FreeSlots int    `json:"free_slots"`
	RoleHint  string `json:"role_hint,omitempty"`
}

// RejectedMeshPeer explains why a candidate peer was filtered out fail-closed.
type RejectedMeshPeer struct {
	PeerNum string `json:"peer_num"`
	IsLocal bool   `json:"is_local,omitempty"`
	Reason  string `json:"reason"`
}

// MeshPlacementDecision is the deterministic <1ms peer placement output.
type MeshPlacementDecision struct {
	SelectedPeer    string             `json:"selected_peer,omitempty"`
	SelectedIsLocal bool               `json:"selected_is_local,omitempty"`
	SelectedScore   int64              `json:"selected_score,omitempty"`
	Transport       string             `json:"transport"`
	FallbackLocal   bool               `json:"fallback_local"`
	Switched        bool               `json:"switched,omitempty"`
	RetainedSticky  bool               `json:"retained_sticky,omitempty"`
	FailClosedError string             `json:"fail_closed_error,omitempty"`
	Reason          string             `json:"reason"`
	EvaluatedCount  int                `json:"evaluated_count"`
	EligibleCount   int                `json:"eligible_count"`
	RankedPeers     []ScoredMeshPeer   `json:"ranked_peers,omitempty"`
	RejectedPeers   []RejectedMeshPeer `json:"rejected_peers,omitempty"`
	FetchedFromMCP  bool               `json:"fetched_from_mcp,omitempty"`
	DigestPosted    bool               `json:"digest_posted,omitempty"`
}

// MeshBrokerEngine implements Wave-2 Style #3 Agent "comlink-mesh-broker".
type MeshBrokerEngine struct {
	now func() time.Time
}

// NewMeshBrokerEngine creates a deterministic zero-token Comlink mesh broker engine.
func NewMeshBrokerEngine() *MeshBrokerEngine {
	return &MeshBrokerEngine{now: func() time.Time { return time.Now().UTC() }}
}

func (e *MeshBrokerEngine) Name() string { return "comlink-mesh-broker" }
func (e *MeshBrokerEngine) Capabilities() []string {
	return []string{"peer_placement_scoring", "staleness_filter", "quota_headroom_guard", "deterministic_tiebreak", "fail_closed_local_fallback"}
}

func (e *MeshBrokerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, "mesh-broker", e.now, func(p *MeshBrokerInput) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	swarmID, mcpCalls, fetched := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID), 0, false
	if in.FetchFromSidecar && client != nil {
		args := map[string]any{}
		setIfNonEmpty(args, "swarm_id", swarmID)
		res, callErr := client.CallMCP(ctx, "nex_federation_peers", args)
		mcpCalls++
		if callErr == nil {
			if peers, ok := parseFederationPeersResult(res); ok {
				in.Peers, fetched = append(in.Peers, peers...), true
			}
		}
	}
	dec := ScoreComlinkPeers(in, now)
	dec.FetchedFromMCP = fetched
	if in.EmitDigest {
		title := fmt.Sprintf("Comlink placement -> %s (%d/%d eligible)", dec.Transport, dec.EligibleCount, dec.EvaluatedCount)
		if dec.SelectedPeer != "" {
			title = fmt.Sprintf("Comlink placement -> %s (score=%d, %d/%d eligible)", dec.SelectedPeer, dec.SelectedScore, dec.EligibleCount, dec.EvaluatedCount)
		}
		dec.DigestPosted = tryPostAdvisory(ctx, client, swarmID, "finding", "mesh_broker", title, formatMeshDigest(dec), "contracts", &mcpCalls)
	}
	action, detail := "select_peer", fmt.Sprintf("selected %s (score=%d, %d/%d eligible)", dec.SelectedPeer, dec.SelectedScore, dec.EligibleCount, dec.EvaluatedCount)
	switch {
	case dec.FailClosedError != "":
		action, detail = "fail_closed", fmt.Sprintf("fail-closed (0/%d eligible): %s", dec.EvaluatedCount, dec.FailClosedError)
	case dec.SelectedIsLocal:
		action, detail = "fallback_local", fmt.Sprintf("selected local %s (score=%d, %d/%d eligible)", dec.SelectedPeer, dec.SelectedScore, dec.EligibleCount, dec.EvaluatedCount)
	case dec.FallbackLocal:
		action, detail = "fallback_local", fmt.Sprintf("fail-closed fallback_local (0/%d eligible): %s", dec.EvaluatedCount, dec.Reason)
	}
	return TurnResponse{Action: action, Summary: "comlink-mesh-broker " + detail, Data: dec, MCPCalls: mcpCalls}, nil
}

type meshFilters struct {
	now                              time.Time
	policy, taskKind, self, fam, bkt string
	prefRole, fp, stky               string
	modeB                            bool
	minFree                          int
	minRAM                           uint64
	maxStale                         time.Duration
	excluded, allowed                map[string]bool
	pins                             map[string]string
}

func trimLower(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

func newMeshFilters(in MeshBrokerInput, now time.Time) meshFilters {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	minRAM := in.MinAvailRAMBytes
	if minRAM == 0 {
		minRAM = defaultMeshMinAvailRAMBytes
	}
	taskKind := firstNonEmpty(trimLower(in.TaskKind), TaskKindLLMWorker)
	f := meshFilters{
		now: now, policy: NormalizeMeshPlacementPolicy(in.PlacementPolicy), taskKind: taskKind,
		modeB:   taskKind == TaskKindBuildTest || taskKind == TaskKindGateWitness,
		minFree: posOr(in.MinFreeSlots, defaultMeshMinFreeSlots), minRAM: minRAM,
		maxStale: time.Duration(posOr(in.MaxStalenessSeconds, defaultMeshMaxStalenessSeconds)) * time.Second,
		excluded: make(map[string]bool, len(in.ExcludePeers)), pins: map[string]string{},
		self: strings.TrimSpace(in.SelfPeer), fam: trimLower(in.TargetFamily),
		bkt: strings.TrimSpace(in.TargetBucket), prefRole: trimLower(in.PreferredRole),
		fp: strings.TrimSpace(in.RepoFP), stky: strings.TrimSpace(in.StickyPeer),
	}
	for _, p := range in.ExcludePeers {
		if clean := strings.TrimSpace(p); clean != "" {
			f.excluded[clean] = true
		}
	}
	if len(in.AllowedWorkers) > 0 {
		f.allowed = make(map[string]bool, len(in.AllowedWorkers))
		for _, w := range in.AllowedWorkers {
			peerID, pin, hasPin := strings.Cut(strings.TrimSpace(w), "=")
			if peerID = strings.TrimSpace(peerID); peerID != "" {
				f.allowed[peerID] = true
				if pin = strings.TrimSpace(pin); hasPin && pin != "" {
					f.pins[peerID] = pin
				}
			}
		}
	}
	return f
}

// ScoreComlinkPeers deterministically filters and scores Comlink v2 peers and optional Local host.
func ScoreComlinkPeers(in MeshBrokerInput, now time.Time) MeshPlacementDecision {
	f := newMeshFilters(in, now)
	var ranked []ScoredMeshPeer
	var rejected []RejectedMeshPeer
	eval := func(p MeshPeerSnapshot, peerID string, isLocal bool) {
		if scored, reason := evaluateMeshCandidate(p, peerID, isLocal, in, f); reason != "" {
			rejected = append(rejected, RejectedMeshPeer{PeerNum: peerID, IsLocal: isLocal, Reason: reason})
		} else {
			ranked = append(ranked, scored)
		}
	}
	evalCount := len(in.Peers)
	if in.Local != nil {
		evalCount++
		eval(*in.Local, firstNonEmpty(strings.TrimSpace(in.Local.PeerNum), f.self, "local"), true)
	}
	for _, p := range in.Peers {
		eval(p, strings.TrimSpace(p.PeerNum), false)
	}
	slices.SortFunc(ranked, func(a, b ScoredMeshPeer) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		if a.IsLocal != b.IsLocal {
			if a.IsLocal {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.PeerNum, b.PeerNum)
	})
	slices.SortFunc(rejected, func(a, b RejectedMeshPeer) int {
		return cmp.Or(cmp.Compare(a.PeerNum, b.PeerNum), cmp.Compare(a.Reason, b.Reason))
	})
	if len(ranked) == 0 {
		if f.policy == PlacementPolicyMeshOnly {
			return MeshPlacementDecision{
				Transport: "none", FailClosedError: "mesh_only placement failed: no eligible Comlink v2 peer available",
				Reason: "mesh_only_no_eligible_peer", EvaluatedCount: evalCount, RejectedPeers: rejected,
			}
		}
		reason := "no_candidate_peers"
		if evalCount > 0 {
			reason = "all_peers_filtered_fail_closed"
		}
		return MeshPlacementDecision{Transport: "local", FallbackLocal: true, Reason: reason, EvaluatedCount: evalCount, RejectedPeers: rejected}
	}
	winner, switched, retained := selectStickyMeshWinner(ranked, f.stky, f.policy)
	dec := MeshPlacementDecision{
		SelectedPeer: winner.PeerNum, SelectedScore: winner.Score, Transport: "comlink",
		Switched: switched, RetainedSticky: retained, Reason: "selected_highest_scored_verified_v2_peer",
		EvaluatedCount: evalCount, EligibleCount: len(ranked), RankedPeers: ranked, RejectedPeers: rejected,
	}
	if winner.IsLocal {
		dec.SelectedIsLocal, dec.Transport, dec.FallbackLocal, dec.Reason = true, "local", true, "selected_local_host"
	}
	return dec
}

func evaluateMeshCandidate(p MeshPeerSnapshot, peerID string, isLocal bool, in MeshBrokerInput, f meshFilters) (ScoredMeshPeer, string) {
	if peerID == "" {
		return ScoredMeshPeer{}, "empty_peer_num"
	}
	var rej string
	switch {
	case isLocal && f.policy == PlacementPolicyMeshOnly:
		rej = "mesh_only_excludes_local"
	case isLocal && (p.MaxLocalWorkers > 0 || p.CPUCores > 0) && p.FreeSlots < f.minFree:
		rej = fmt.Sprintf("insufficient_free_slots_%d_lt_%d", p.FreeSlots, f.minFree)
	case !isLocal && f.policy == PlacementPolicyLocalOnly:
		rej = "local_only_policy"
	case !isLocal:
		rej = filterRemoteMeshPeer(p, peerID, in, f)
	}
	hasMem := p.MemTotalBytes > 0 || p.MemAvailBytes > 0
	if rej == "" && f.modeB {
		hasTool := len(p.AvailableTools) > 0 && (slices.Contains(p.AvailableTools, "cmd_exec") || (f.taskKind == TaskKindGateWitness && slices.Contains(p.AvailableTools, "gate_witness")))
		switch {
		case (!isLocal || len(p.AvailableTools) > 0) && !hasTool:
			rej = "missing_mode_b_tool"
		case p.InboundMax > 0 && p.InboundActive >= p.InboundMax:
			rej = "inbound_exec_sem_full"
		}
	}
	if rej == "" {
		switch {
		case hasMem && p.MemAvailBytes < f.minRAM:
			rej = "low_avail_ram"
		case p.DiskFreeBytes > 0 && p.DiskFreeBytes < defaultMeshMinDiskFreeBytes:
			rej = "low_disk_space"
		case p.SwapUsedBytes > defaultMeshMaxSwapLowRAMBytes && hasMem && p.MemAvailBytes < defaultMeshLowRAMSwapCeiling:
			rej = "high_swap_low_ram"
		}
	}
	famPct, famKnown := extractMeshQuotaPct(p.FamilyQuotaPct, f.fam)
	bucketPct, bucketKnown := extractMeshQuotaPct(p.BucketQuotaPct, f.bkt)
	if rej == "" && !f.modeB {
		switch {
		case famKnown && famPct <= 0:
			rej = fmt.Sprintf("family_quota_exhausted_%d", famPct)
		case bucketKnown && bucketPct <= defaultMeshMinBucketQuotaPct:
			rej = fmt.Sprintf("bucket_quota_floor_%d_le_%d", bucketPct, defaultMeshMinBucketQuotaPct)
		}
	}
	if rej != "" {
		return ScoredMeshPeer{}, rej
	}

	coreCap, ramCap, slotCap := 8, 16, 16
	if in.HeavyCompute {
		coreCap, ramCap, slotCap = 64, 64, 32
	}
	degraded := IsMeshPeerDegraded(p, isLocal && in.LocalUnderPressure)
	role := trimLower(p.RoleHint)
	score := int64(min(p.FreeSlots, slotCap))*4 + int64(min(p.CPUCores, coreCap))*4 +
		int64(min(max(p.CPUIdlePct, 0), 100))*3 + int64(min(int(p.MemAvailBytes>>30), ramCap))*4 -
		min(int64(p.SwapUsedBytes>>30)*80, 400) - min(max(p.CPUPressureSomeAvg10Milli/250, int64(0)), int64(200)) +
		addIf(isLocal && !degraded, 300) + addIf(isLocal && degraded, -250) + addIf(isLocal && f.policy == PlacementPolicyPreferMesh, -500) +
		addIf(f.prefRole != "" && role == f.prefRole, 120) +
		addIf((f.prefRole == "" || role != f.prefRole) && in.HeavyCompute && role == "worker", 80) +
		addIf(role == "edge" && f.prefRole != "edge" && !(in.HeavyCompute && role == "worker"), -200) +
		addIf(p.SupportsGitRefRemote, 75) +
		addIf(f.fp != "" && slices.Contains(p.WarmRepoFingerprints, f.fp), 150) +
		addIf(p.GoCacheWarm, 50) + addIf(p.DualLaneReady, 40) +
		addIf(f.stky != "" && peerID == f.stky && !(isLocal && (degraded || f.policy == PlacementPolicyPreferMesh)), meshStickyBonus) -
		min(max(p.RTTMs, 0)/2, 200)
	if !f.modeB {
		score += int64(bucketPct)*3 + int64(famPct)*2 - min(max(p.WakeP95Ms, 0)/50, 250)
	}
	return ScoredMeshPeer{PeerNum: peerID, IsLocal: isLocal, Score: score, Degraded: degraded, FreeSlots: p.FreeSlots, RoleHint: role}, ""
}

func selectStickyMeshWinner(ranked []ScoredMeshPeer, stickyPeer, policy string) (winner ScoredMeshPeer, switched, retained bool) {
	winner = ranked[0]
	if stickyPeer == "" || winner.PeerNum == stickyPeer {
		return winner, false, stickyPeer != "" && winner.PeerNum == stickyPeer
	}
	if i := slices.IndexFunc(ranked, func(c ScoredMeshPeer) bool { return c.PeerNum == stickyPeer }); i >= 0 {
		c := ranked[i]
		if !(c.IsLocal && (c.Degraded || policy == PlacementPolicyPreferMesh)) && (winner.Score-(c.Score-meshStickyBonus)) < meshSwitchMargin {
			return c, false, true
		}
		return winner, true, false
	}
	return winner, false, false
}

func filterRemoteMeshPeer(p MeshPeerSnapshot, peerNum string, in MeshBrokerInput, f meshFilters) string {
	state := trimLower(p.State)
	switch {
	case !derefOr(p.Online, true):
		return "offline"
	case state != "" && state != "online":
		return "state_" + state
	case p.ProtoVersion != meshComlinkProtoV2:
		return fmt.Sprintf("unsupported_proto_v%d", p.ProtoVersion)
	case !p.HelloVerified:
		return "unverified_hello"
	case f.self != "" && peerNum == f.self:
		return "self_peer"
	case f.excluded[peerNum]:
		return "excluded"
	}

	pin := f.pins[peerNum]
	pinValid := pin == "" || strings.EqualFold(strings.TrimSpace(p.PeerPubID), pin)
	listHasWorkers, hasExplicit, explicit := len(f.allowed) > 0, p.AllowedWorker != nil, derefOr(p.AllowedWorker, false)
	workerAllowed := explicit
	if listHasWorkers {
		workerAllowed = f.allowed[peerNum] && pinValid && (!hasExplicit || explicit)
	}
	switch {
	case p.Inbound && !p.AllowedParent && !workerAllowed:
		if listHasWorkers && f.allowed[peerNum] && !pinValid {
			return "not_allowlisted"
		}
		return "inbound_unallowlisted"
	case !p.Inbound && p.WorkspaceOnly && !p.AllowedParent && !workerAllowed && p.ActiveStreams == 0:
		return "workspace_only_peer"
	case (!p.Inbound && !p.WorkspaceOnly && ((listHasWorkers && !workerAllowed && !p.AllowedParent && p.ActiveStreams == 0) || (hasExplicit && !explicit && !p.AllowedParent))) || (pin != "" && f.allowed[peerNum] && !pinValid && !p.AllowedParent):
		return "not_allowlisted"
	case (p.AcceptsSelfKnown || in.RequireAcceptsSelf) && !p.AcceptsSelf:
		return "peer_rejects_self"
	case p.FreeSlots < f.minFree:
		return fmt.Sprintf("insufficient_free_slots_%d_lt_%d", p.FreeSlots, f.minFree)
	case in.RequireGitRef && !p.SupportsGitRefRemote:
		return "git_ref_unsupported"
	}
	if ts := strings.TrimSpace(p.UpdatedAtUTC); ts != "" {
		upd, ok := parseRFC3339UTC(ts)
		if !ok {
			return "invalid_updated_at_utc"
		}
		if age := f.now.Sub(upd); age > f.maxStale {
			return fmt.Sprintf("stale_heartbeat_%ds_gt_%ds", int64(age.Seconds()), int64(f.maxStale.Seconds()))
		}
	}
	return ""
}

func addIf(cond bool, delta int64) int64 {
	if cond {
		return delta
	}
	return 0
}

func extractMeshQuotaPct(m map[string]int, explicitKey string) (int, bool) {
	if len(m) == 0 {
		return 0, false
	}
	if key := strings.TrimSpace(explicitKey); key != "" {
		if v, ok := m[key]; ok {
			return v, true
		}
		for k, v := range m {
			if strings.EqualFold(strings.TrimSpace(k), key) {
				return v, true
			}
		}
		return 0, false
	}
	best := 0
	for _, v := range m {
		best = max(best, v)
	}
	return best, true
}

func parseFederationPeersResult(res *MCPCallResult) ([]MeshPeerSnapshot, bool) {
	if res == nil {
		return nil, false
	}
	tryDecode := func(raw []byte) ([]MeshPeerSnapshot, bool) {
		var direct []MeshPeerSnapshot
		if json.Unmarshal(raw, &direct) == nil && len(direct) > 0 {
			return direct, true
		}
		var wrapped struct {
			Peers []MeshPeerSnapshot `json:"peers"`
		}
		return wrapped.Peers, json.Unmarshal(raw, &wrapped) == nil && len(wrapped.Peers) > 0
	}
	if res.StructuredContent != nil {
		if raw, err := json.Marshal(res.StructuredContent); err == nil {
			if peers, ok := tryDecode(raw); ok {
				return peers, true
			}
		}
	}
	if txt := res.FirstText(); strings.HasPrefix(txt, "{") || strings.HasPrefix(txt, "[") {
		return tryDecode([]byte(txt))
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
