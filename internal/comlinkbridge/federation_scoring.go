package comlinkbridge

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func buildLocalCapacitySnapshot(capFn func() HostCapacity, hostLabel string, dualLane bool) HostCapacity {
	var capInfo HostCapacity
	if capFn != nil {
		capInfo = cloneHostCapacity(capFn())
	} else {
		capInfo = HostCapacity{
			MaxLocalWorkers: 64,
			FreeSlots:       64,
			CPUCores:        maxInt(runtime.NumCPU(), 1),
			RoleHint:        strings.TrimSpace(os.Getenv(EnvHostRoleHint)),
			AvailableTools:  collectAvailableTools(formatGoMinorToolTag(runtime.Version()), ""),
		}
	}
	if strings.TrimSpace(capInfo.HostLabel) == "" {
		capInfo.HostLabel = strings.TrimSpace(hostLabel)
	}
	if strings.TrimSpace(capInfo.HostLabel) == "" {
		capInfo.HostLabel = DefaultHostLabel()
	}
	if !capInfo.DualLaneReady && dualLane {
		capInfo.DualLaneReady = true
	}
	if capInfo.CPUCores <= 0 {
		capInfo.CPUCores = maxInt(runtime.NumCPU(), 1)
	}
	if envRemote := strings.TrimSpace(os.Getenv(EnvComlinkGitRemote)); !capInfo.SupportsGitRefRemote && envRemote != "" && IsGitRefRemoteHealthy(envRemote) {
		capInfo.SupportsGitRefRemote = true
	}
	if capInfo.NexumVersion == "" {
		capInfo.NexumVersion = NexumProtocolVersion
	}
	if capInfo.AgreementProtocol == "" {
		capInfo.AgreementProtocol = ComlinkAgreementV3
	}
	if len(capInfo.Capabilities) == 0 {
		capInfo.Capabilities = DefaultFederationCapabilities()
	}
	if capInfo.UpdatedAt.IsZero() {
		capInfo.UpdatedAt = time.Now().UTC()
	}
	if len(capInfo.Labels) == 0 && len(capInfo.Taints) == 0 {
		capInfo.Labels, capInfo.Taints = localNodeSelfConfig()
	}
	// Generic LocalCapacityFn snapshots never carry compute quotes; per-peer
	// quotes are attached exclusively after circuit verification via SetCompute.
	capInfo.ComputeQuote = nil
	return capInfo
}

func lookupQuotaPct(m map[string]int, key string) (int, bool) {
	if len(m) == 0 || key == "" {
		return 0, false
	}
	if pct, ok := m[key]; ok {
		return pct, true
	}
	lower := strings.ToLower(key)
	if pct, ok := m[lower]; ok {
		return pct, true
	}
	for k, pct := range m {
		if strings.EqualFold(k, key) {
			return pct, true
		}
	}
	return 0, false
}

type stickyAffinityKey struct {
	SwarmID       string
	RepoFP        string
	HeavyCompute  bool
	PreferredRole string
}

type stickyHostRecord struct {
	PeerID     string
	SwitchedAt time.Time
	LastUsedAt time.Time
}

type virtualSlotReservation struct {
	CreatedAt time.Time
	ExpiresAt time.Time
}

func emaInt64(prevVal, newVal int64) int64 {
	num := 3*newVal + 7*prevVal
	if num >= 0 {
		return (num + 5) / 10
	}
	return (num - 5) / 10
}

func emaInt(prevVal, newVal int) int {
	return int(emaInt64(int64(prevVal), int64(newVal)))
}

// applyCapacityEMA smooths volatile OS telemetry (Load1mMilli, CPUIdlePct,
// CPUPressureSomeAvg10Milli, RTTMs) with alpha=0.3 while preserving instantaneous
// safety gates (FreeSlots, InboundActive/Max, quota pct, memory/disk/swap).
func applyCapacityEMA(incoming *HostCapacity, prev HostCapacity) {
	if incoming == nil {
		return
	}
	if prev.Load1mMilli > 0 || incoming.Load1mMilli > 0 {
		incoming.Load1mMilli = emaInt64(prev.Load1mMilli, incoming.Load1mMilli)
	}
	if prev.CPUIdlePct > 0 || incoming.CPUIdlePct > 0 {
		incoming.CPUIdlePct = clampIntRange(emaInt(prev.CPUIdlePct, incoming.CPUIdlePct), 0, 100)
	}
	if prev.CPUPressureSomeAvg10Milli > 0 || incoming.CPUPressureSomeAvg10Milli > 0 {
		incoming.CPUPressureSomeAvg10Milli = emaInt64(prev.CPUPressureSomeAvg10Milli, incoming.CPUPressureSomeAvg10Milli)
	}
	if prev.RTTMs > 0 && incoming.RTTMs > 0 {
		incoming.RTTMs = emaInt64(prev.RTTMs, incoming.RTTMs)
	}
}

const (
	PlacementPolicyLocalOnly    = "local_only"
	PlacementPolicyAutoResource = "auto_resource"
	PlacementPolicyPreferMesh   = "prefer_mesh"
	PlacementPolicyMeshOnly     = "mesh_only"

	TaskKindLLMWorker   = "llm_worker"
	TaskKindVerifier    = "verifier"
	TaskKindBuildTest   = "build_test"
	TaskKindGateWitness = "gate_witness"

	DefaultMinAvailRAMBytes   uint64 = 4 << 30 // 4 GiB
	DefaultMinDiskFreeBytes   uint64 = 4 << 30 // 4 GiB
	DefaultMaxSwapLowRAMBytes uint64 = 2 << 30 // 2 GiB
	DefaultLowRAMSwapCeiling  uint64 = 6 << 30 // 6 GiB

	ScoreHostStickyBonus           int64 = 150
	ScoreHostSwitchMargin          int64 = 150
	ScoreHostSpreadSlotPenalty     int64 = 60
	ScoreHostAvoidPeerPenalty      int64 = 200
	ScoreHostHeavyAvoidPeerPenalty int64 = 250
	ScoreHostVerifierFarmBonus     int64 = 350
	ScoreHostStandingDeltaMin      int64 = -150
	ScoreHostStandingDeltaMax      int64 = 150
	DefaultMaxInboundQueueFactor         = 2
	ScoreHostSwitchCooldown              = 45 * time.Second
	ScoreHostStickyTTL                   = 30 * time.Minute
	VirtualSlotReservationTTL            = 30 * time.Second
	VirtualSlotMinHold                   = 15 * time.Second
)

// NormalizePlacementPolicy canonicalizes placement policy names, defaulting to auto_resource.
func NormalizePlacementPolicy(raw string) string {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if !bridgeAPrintableASCII(norm) {
		return PlacementPolicyAutoResource
	}
	out, err := DecideBridgeAPlacementPolicy(DecideBridgeAPlacementPolicyInput{Raw: norm})
	if err != nil {
		return PlacementPolicyAutoResource
	}
	return out
}

// TaskProfile describes workload resource, quota, and locality demands for ScoreHost.
type TaskProfile struct {
	SwarmID              string
	TaskKind             string // "llm_worker" (default) | "verifier" | "build_test" | "gate_witness"
	HeavyCompute         bool
	PlacementPolicy      string // "local_only" | "auto_resource" (default) | "prefer_mesh" | "mesh_only"
	PreferredRole        string // "general" | "worker" | "verifier_farm" | "edge"
	PreferredHostKind    string
	RequiredHostKind     string
	RequiredCapabilities []string
	ModelFamily          string
	ModelBucket          string
	RepoFP               string
	StickyPeer           string // prior winning PeerID ("local" or 128-char peer number)
	RequireGitRef        bool
	MinFreeSlots         int
	MinAvailRAMBytes     uint64
	MaxStaleness         time.Duration
	MaxQueueFactor       int // optional inbound queue multiplier bound for SpreadBatch/TaskKindVerifier (default 2x)
	LocalUnderPressure   bool
	SpreadBatch          bool           // when true (batch/pool/verifier spawns), bypass 45s sticky hold & apply per-slot load spreading
	ReserveSlotKey       string         // optional virtual slot reservation key recorded atomically on selection
	AvoidPeerCounts      map[string]int // optional soft per-peer anti-affinity counts ("local" or peer number)
	// PeerStandingDeltas carries advisory Fides standing deltas keyed by peer ID
	// (clamped to [-150..+150]; soft ranking only — never blocks mesh_only or hard selectors).
	PeerStandingDeltas map[string]int64
	// Optional Fabrica / exchange compute quote & credit gates (fail-closed when active).
	RequireComputeQuote     bool
	ComputeProfile          string
	ComputeCreditsRemaining int64
	PeerCredits             map[string]int64
	// NodeSelector hard-filters hosts by merged node labels (Kubernetes selector syntax).
	NodeSelector string
	// PreferredNodeSelector adds ScoreNodePreferredSelectorBonus to matching hosts.
	PreferredNodeSelector string
	// Tolerations lets the task land on hosts with matching taints ("k=v:NoSchedule,k,*").
	Tolerations string
	Now         time.Time
}

// HostCandidate represents the local host (IsLocal=true) or a candidate remote peer.
type HostCandidate struct {
	PeerID              string
	IsLocal             bool
	Capacity            HostCapacity
	Online              bool
	ProtoVersion        int
	HelloVerified       bool
	Allowed             bool
	AcceptsSelfKnown    bool
	SupportsAgreementV3 bool
	AuthQuarantined     bool
}

// ScoredHostCandidate is one eligible candidate evaluated by ScoreHost.
type ScoredHostCandidate struct {
	PeerID   string
	IsLocal  bool
	Score    int64
	Degraded bool
	Capacity HostCapacity
}

// RejectedHostCandidate explains why ScoreHost excluded a host fail-closed.
type RejectedHostCandidate struct {
	PeerID  string
	IsLocal bool
	Reason  string
}

// ScoreHostResult captures ranked eligible hosts, rejected peers, and anti-thrash state.
type ScoreHostResult struct {
	Winner          *ScoredHostCandidate
	Ranked          []ScoredHostCandidate
	Rejected        []RejectedHostCandidate
	Switched        bool
	RetainedSticky  bool
	FailClosedError string
}

// IsHostDegraded reports whether a host shows load, PSI stall, swap pressure, or local pressure.
func IsHostDegraded(capInfo HostCapacity, localUnderPressure bool) bool {
	if localUnderPressure {
		return true
	}
	if capInfo.CPUCores > 0 && capInfo.Load1mMilli > int64(capInfo.CPUCores)*1500 {
		return true
	}
	if capInfo.CPUPressureSomeAvg10Milli > 25000 {
		return true
	}
	if capInfo.SwapUsedBytes > DefaultMaxSwapLowRAMBytes {
		return true
	}
	return false
}

// ScoreHost evaluates local and remote peer candidates deterministically using
// demand-saturated CPU/RAM/slot scoring, resource floors, quota health, and sticky hysteresis.
func ScoreHost(local HostCandidate, peers []HostCandidate, profile TaskProfile) ScoreHostResult {
	local.IsLocal = true
	if strings.TrimSpace(local.PeerID) == "" {
		local.PeerID = "local"
	}
	return scoreHostCandidates(local, true, peers, profile)
}

type scoreHostConfig struct {
	policy           string
	taskKind         string
	isZeroTokenModeB bool
	minFree          int
	maxStale         time.Duration
	minRAM           uint64
	maxQueueFactor   int
	now              time.Time
	prefRole         string
	coreCap          int
	ramCapGiB        int
	slotCap          int
	maxSpreadCores   int
	placement        nodePlacement
}

func prepareScoreHostConfig(profile *TaskProfile) scoreHostConfig {
	policy := NormalizePlacementPolicy(profile.PlacementPolicy)
	taskKind := strings.ToLower(strings.TrimSpace(profile.TaskKind))
	if taskKind == "" {
		taskKind = TaskKindLLMWorker
	}
	minFree := profile.MinFreeSlots
	if minFree <= 0 {
		minFree = 1
	}
	maxStale := profile.MaxStaleness
	if maxStale <= 0 {
		maxStale = 90 * time.Second
	}
	minRAM := profile.MinAvailRAMBytes
	if minRAM == 0 {
		minRAM = DefaultMinAvailRAMBytes
	}
	maxQueueFactor := profile.MaxQueueFactor
	if maxQueueFactor <= 0 {
		maxQueueFactor = DefaultMaxInboundQueueFactor
	}
	now := profile.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	coreCap, ramCapGiB, slotCap := 8, 16, 16
	if profile.HeavyCompute {
		coreCap, ramCapGiB, slotCap = 64, 64, 32
	}
	return scoreHostConfig{
		policy:           policy,
		taskKind:         taskKind,
		isZeroTokenModeB: taskKind == TaskKindBuildTest || taskKind == TaskKindGateWitness,
		minFree:          minFree,
		maxStale:         maxStale,
		minRAM:           minRAM,
		maxQueueFactor:   maxQueueFactor,
		now:              now,
		prefRole:         strings.ToLower(strings.TrimSpace(profile.PreferredRole)),
		coreCap:          coreCap,
		ramCapGiB:        ramCapGiB,
		slotCap:          slotCap,
		placement:        parseNodePlacement(profile.NodeSelector, profile.PreferredNodeSelector, profile.Tolerations),
	}
}

func sliceContainsFold(haystack []string, needle string) bool {
	n := strings.TrimSpace(needle)
	if n == "" {
		return false
	}
	for _, item := range haystack {
		if strings.EqualFold(strings.TrimSpace(item), n) {
			return true
		}
	}
	return false
}

func hasAllCapabilitiesFold(caps, required []string) bool {
	for _, req := range required {
		r := strings.TrimSpace(req)
		if r == "" {
			continue
		}
		if !sliceContainsFold(caps, r) {
			return false
		}
	}
	return true
}

// scoreSingleCandidate evaluates one host candidate with zero heap allocations.
// Returns rejectReason != "" when ineligible.
func scoreSingleCandidate(h *HostCandidate, cfg *scoreHostConfig, profile *TaskProfile) (score int64, degraded bool, rejectReason string) {
	capInfo := &h.Capacity
	peerID := strings.TrimSpace(h.PeerID)
	if h.IsLocal && peerID == "" {
		peerID = "local"
	}

	if h.IsLocal {
		if cfg.policy == PlacementPolicyMeshOnly {
			return 0, false, "mesh_only_excludes_local"
		}
		if (capInfo.MaxLocalWorkers > 0 || capInfo.CPUCores > 0) && capInfo.FreeSlots < cfg.minFree {
			return 0, false, "insufficient_free_slots"
		}
	} else {
		if cfg.policy == PlacementPolicyLocalOnly {
			return 0, false, "local_only_policy"
		}
		if !h.Online {
			return 0, false, "offline"
		}
		if h.ProtoVersion != ComlinkProtoV2 && h.ProtoVersion != ComlinkProtoV3 {
			return 0, false, "proto_v2_required"
		}
		if !h.HelloVerified {
			return 0, false, "hello_unverified"
		}
		if !h.Allowed {
			return 0, false, "not_allowlisted"
		}
		if h.AcceptsSelfKnown && !capInfo.AcceptsSelf {
			return 0, false, "peer_rejects_self"
		}
		if !capInfo.UpdatedAt.IsZero() && cfg.now.Sub(capInfo.UpdatedAt) > cfg.maxStale {
			return 0, false, "stale_capacity"
		}
		if h.AuthQuarantined {
			return 0, false, "auth_breaker_quarantined"
		}
		if ok, reason := isPeerAuthHealthy(capInfo, cfg.now); !ok {
			return 0, false, reason
		}
		if !cfg.isZeroTokenModeB && (profile.SpreadBatch || cfg.taskKind == TaskKindVerifier) &&
			capInfo.InboundMax > 0 && capInfo.InboundActive >= capInfo.InboundMax*cfg.maxQueueFactor {
			return 0, false, "inbound_queue_full"
		}
		if capInfo.FreeSlots < cfg.minFree {
			return 0, false, "insufficient_free_slots"
		}
		if profile.RequireGitRef && !capInfo.SupportsGitRefRemote {
			return 0, false, "missing_git_ref_remote"
		}
	}

	if reqHK := strings.TrimSpace(profile.RequiredHostKind); reqHK != "" && !sliceContainsFold(capInfo.HostKinds, reqHK) {
		return 0, false, "host_kind_mismatch"
	}
	if len(profile.RequiredCapabilities) > 0 && !hasAllCapabilitiesFold(capInfo.Capabilities, profile.RequiredCapabilities) {
		return 0, false, "missing_required_capability"
	}
	if !h.IsLocal {
		if rej := checkComputeQuoteEligibility(peerID, capInfo, profile, cfg.now); rej != "" {
			return 0, false, rej
		}
	}
	nodeDelta, nodeReject := evaluateNodePlacement(h, &cfg.placement, cfg.now)
	if nodeReject != "" {
		return 0, false, nodeReject
	}

	legacyPreModeARemote := !h.IsLocal && len(capInfo.AvailableTools) == 0 && capInfo.CPUCores == 0 && !h.AcceptsSelfKnown
	if cfg.isZeroTokenModeB {
		if (!h.IsLocal && !(legacyPreModeARemote && cfg.taskKind == TaskKindBuildTest)) || len(capInfo.AvailableTools) > 0 {
			if !hasModeBTool(capInfo.AvailableTools, cfg.taskKind) {
				return 0, false, "missing_mode_b_tool"
			}
		}
		if capInfo.InboundMax > 0 && capInfo.InboundActive >= capInfo.InboundMax {
			return 0, false, "inbound_exec_sem_full"
		}
	}

	hasMemReported := capInfo.MemTotalBytes > 0 || capInfo.MemAvailBytes > 0
	if hasMemReported && capInfo.MemAvailBytes < cfg.minRAM {
		return 0, false, "low_avail_ram"
	}
	if capInfo.DiskFreeBytes > 0 && capInfo.DiskFreeBytes < DefaultMinDiskFreeBytes {
		return 0, false, "low_disk_space"
	}
	if capInfo.SwapUsedBytes > DefaultMaxSwapLowRAMBytes && hasMemReported && capInfo.MemAvailBytes < DefaultLowRAMSwapCeiling {
		return 0, false, "high_swap_low_ram"
	}

	famPct, famKnown := extractHostQuotaPct(capInfo.FamilyQuotaPct, profile.ModelFamily)
	bucketPct, bucketKnown := extractHostQuotaPct(capInfo.BucketQuotaPct, profile.ModelBucket)
	if !cfg.isZeroTokenModeB {
		if famKnown && famPct <= 0 {
			return 0, false, "family_quota_exhausted"
		}
		if bucketKnown && bucketPct <= 2 {
			return 0, false, "bucket_quota_low"
		}
	}

	memAvailGiB := int(capInfo.MemAvailBytes >> 30)
	swapUsedGiB := int64(capInfo.SwapUsedBytes >> 30)
	degraded = IsHostDegraded(*capInfo, h.IsLocal && profile.LocalUnderPressure)

	score = int64(minInt(capInfo.FreeSlots, cfg.slotCap))*4 +
		int64(minInt(capInfo.CPUCores, cfg.coreCap))*4 +
		int64(clampIntRange(capInfo.CPUIdlePct, 0, 100))*3 +
		int64(minInt(memAvailGiB, cfg.ramCapGiB))*4

	swapPen := swapUsedGiB * 80
	if swapPen > 400 {
		swapPen = 400
	}
	psiPen := capInfo.CPUPressureSomeAvg10Milli / 250
	if psiPen < 0 {
		psiPen = 0
	}
	if psiPen > 200 {
		psiPen = 200
	}
	score -= swapPen
	score -= psiPen

	if h.IsLocal {
		if degraded {
			score -= 250
		} else {
			score += 300
		}
		if cfg.policy == PlacementPolicyPreferMesh {
			score -= 500
		}
	}

	role := strings.ToLower(strings.TrimSpace(capInfo.RoleHint))
	switch {
	case cfg.taskKind == TaskKindVerifier && cfg.prefRole == "verifier_farm" && cfg.policy != PlacementPolicyLocalOnly && role == "verifier_farm":
		score += ScoreHostVerifierFarmBonus
	case cfg.prefRole != "" && role == cfg.prefRole:
		score += 120
	case profile.HeavyCompute && role == "worker":
		score += 80
	case role == "edge" && cfg.prefRole != "edge":
		score -= 200
	}

	if capInfo.SupportsGitRefRemote {
		score += 75
	}
	if prefHK := strings.TrimSpace(profile.PreferredHostKind); prefHK != "" && sliceContainsFold(capInfo.HostKinds, prefHK) {
		score += 140
	}
	if profile.RepoFP != "" && slices.Contains(capInfo.WarmRepoFingerprints, profile.RepoFP) {
		score += 150
	}
	if capInfo.GoCacheWarm {
		score += 50
	}
	if capInfo.DualLaneReady {
		score += 40
	}
	if profile.StickyPeer != "" && peerID == profile.StickyPeer && !(h.IsLocal && (degraded || cfg.policy == PlacementPolicyPreferMesh)) {
		score += ScoreHostStickyBonus
	}

	if !cfg.isZeroTokenModeB {
		score += int64(bucketPct)*3 + int64(famPct)*2
		if capInfo.WakeP95Ms > 0 {
			pen := capInfo.WakeP95Ms / 50
			if pen > 250 {
				pen = 250
			}
			score -= pen
		}
	}
	if capInfo.RTTMs > 0 {
		pen := capInfo.RTTMs / 2
		if pen > 200 {
			pen = 200
		}
		score -= pen
	}
	if profile.SpreadBatch {
		usedSlots := capInfo.ActiveWorkers
		if capInfo.MaxLocalWorkers > 0 && capInfo.MaxLocalWorkers-capInfo.FreeSlots > usedSlots {
			usedSlots = capInfo.MaxLocalWorkers - capInfo.FreeSlots
		}
		if usedSlots > 0 {
			// Keep the per-slot penalty uncapped for SpreadBatch so oversubscribed
			// waves (usedSlots > MaxLocalWorkers) keep spreading across hosts, scaled
			// inversely by CPUCores relative to the largest eligible candidate so
			// smaller hosts do not absorb the same queue depth as 64-core peers.
			pen := int64(usedSlots) * ScoreHostSpreadSlotPenalty
			if cfg.maxSpreadCores > 0 && capInfo.CPUCores > 0 && capInfo.CPUCores < cfg.maxSpreadCores {
				pen = (pen * int64(cfg.maxSpreadCores)) / int64(capInfo.CPUCores)
			}
			score -= pen
		}
	}
	if len(profile.AvoidPeerCounts) > 0 {
		avoidKey := peerID
		if h.IsLocal && avoidKey != "local" {
			if _, ok := profile.AvoidPeerCounts[avoidKey]; !ok {
				avoidKey = "local"
			}
		}
		if count := profile.AvoidPeerCounts[avoidKey]; count > 0 {
			if profile.HeavyCompute {
				cores := max(capInfo.CPUCores, 1)
				score -= (int64(count) * ScoreHostHeavyAvoidPeerPenalty * 64) / int64(cores)
			} else {
				score -= int64(count) * ScoreHostAvoidPeerPenalty
			}
		}
	}
	if len(profile.PeerStandingDeltas) > 0 {
		standingKey := peerID
		if h.IsLocal && standingKey != "local" {
			if _, ok := profile.PeerStandingDeltas[standingKey]; !ok {
				standingKey = "local"
			}
		}
		if rawDelta, ok := profile.PeerStandingDeltas[standingKey]; ok && rawDelta != 0 {
			score += clampStandingDelta(rawDelta)
		}
	}
	score += nodeDelta
	return score, degraded, ""
}

func clampStandingDelta(delta int64) int64 {
	if delta < ScoreHostStandingDeltaMin {
		return ScoreHostStandingDeltaMin
	}
	if delta > ScoreHostStandingDeltaMax {
		return ScoreHostStandingDeltaMax
	}
	return delta
}

// checkComputeQuoteEligibility enforces fail-closed compute quote presence,
// freshness, profile match, and credit sufficiency when compute quote or
// credit gating is requested via TaskProfile.
func checkComputeQuoteEligibility(peerID string, capInfo *HostCapacity, profile *TaskProfile, now time.Time) string {
	wantProfile := strings.TrimSpace(profile.ComputeProfile)
	peerCredit, hasPeerCredit := profile.PeerCredits[peerID]
	requireQuote := profile.RequireComputeQuote || wantProfile != ""
	checkCredits := requireQuote || profile.ComputeCreditsRemaining != 0 || hasPeerCredit
	if !requireQuote && !checkCredits {
		return ""
	}
	hasFreshQuote := capInfo != nil && capInfo.ComputeQuote != nil && isFreshComputeQuote(*capInfo.ComputeQuote, now)
	if !hasFreshQuote {
		if requireQuote {
			return "missing_compute_quote"
		}
		return ""
	}
	q := capInfo.ComputeQuote
	var requiredCharge int64
	if wantProfile != "" {
		found := false
		for i := range q.Profiles {
			if strings.EqualFold(strings.TrimSpace(q.Profiles[i].Name), wantProfile) {
				requiredCharge = q.Profiles[i].MaxCharge
				found = true
				break
			}
		}
		if !found {
			return "missing_compute_quote"
		}
	} else if len(q.Profiles) > 0 {
		for i := range q.Profiles {
			c := q.Profiles[i].MaxCharge
			if c > 0 && (requiredCharge == 0 || c < requiredCharge) {
				requiredCharge = c
			}
		}
	}
	avail := profile.ComputeCreditsRemaining
	if hasPeerCredit {
		avail = peerCredit
	}
	if avail < 0 || (requiredCharge > 0 && avail < requiredCharge) {
		return "insufficient_compute_credit"
	}
	return ""
}

func scoreHostCandidates(local HostCandidate, includeLocal bool, peers []HostCandidate, profile TaskProfile) ScoreHostResult {
	cfg := prepareScoreHostConfig(&profile)
	if profile.SpreadBatch {
		reqHK := strings.TrimSpace(profile.RequiredHostKind)
		considerCores := func(h *HostCandidate) {
			if !h.Online || h.AuthQuarantined || h.Capacity.CPUCores <= 0 {
				return
			}
			if reqHK != "" && !sliceContainsFold(h.Capacity.HostKinds, reqHK) {
				return
			}
			c := minInt(h.Capacity.CPUCores, 256)
			if c > cfg.maxSpreadCores {
				cfg.maxSpreadCores = c
			}
		}
		if includeLocal {
			considerCores(&local)
		}
		for i := range peers {
			considerCores(&peers[i])
		}
	}

	totalCands := len(peers)
	if includeLocal {
		totalCands++
	}
	ranked := make([]ScoredHostCandidate, 0, totalCands)
	var rejected []RejectedHostCandidate

	evalOne := func(h *HostCandidate) {
		peerID := strings.TrimSpace(h.PeerID)
		if h.IsLocal && peerID == "" {
			peerID = "local"
		}
		sc, deg, rej := scoreSingleCandidate(h, &cfg, &profile)
		if rej != "" {
			rejected = append(rejected, RejectedHostCandidate{
				PeerID:  peerID,
				IsLocal: h.IsLocal,
				Reason:  rej,
			})
			return
		}
		ranked = append(ranked, ScoredHostCandidate{
			PeerID:   peerID,
			IsLocal:  h.IsLocal,
			Score:    sc,
			Degraded: deg,
			Capacity: h.Capacity,
		})
	}
	if includeLocal {
		evalOne(&local)
	}
	for i := range peers {
		evalOne(&peers[i])
	}

	if len(ranked) == 0 && (profile.SpreadBatch || cfg.taskKind == TaskKindVerifier) && profile.MinFreeSlots <= 1 && !cfg.isZeroTokenModeB {
		hasFullRemote := false
		for _, r := range rejected {
			if !r.IsLocal && r.Reason == "insufficient_free_slots" {
				hasFullRemote = true
				break
			}
		}
		if hasFullRemote {
			// Remote InboundDaemonHandler bounds live execution via execSem and starts
			// taskTimeout only after acquisition, so oversubscribed batch/verifier spawns
			// can queue across otherwise-healthy full peers up to InboundMax*maxQueueFactor
			// without relaxing any other safety gate.
			queueCfg := cfg
			queueCfg.minFree = 0
			for i := range peers {
				h := &peers[i]
				if !profile.SpreadBatch && h.Capacity.InboundMax <= 0 {
					continue
				}
				sc, deg, rej := scoreSingleCandidate(h, &queueCfg, &profile)
				if rej != "" {
					continue
				}
				ranked = append(ranked, ScoredHostCandidate{
					PeerID:   strings.TrimSpace(h.PeerID),
					IsLocal:  false,
					Score:    sc,
					Degraded: deg,
					Capacity: h.Capacity,
				})
			}
		}
	}

	slices.SortFunc(ranked, func(a, b ScoredHostCandidate) int {
		if a.Score != b.Score {
			if a.Score > b.Score {
				return -1
			}
			return 1
		}
		if a.IsLocal != b.IsLocal {
			if a.IsLocal {
				return -1
			}
			return 1
		}
		if a.PeerID < b.PeerID {
			return -1
		}
		if a.PeerID > b.PeerID {
			return 1
		}
		return 0
	})

	if len(ranked) == 0 {
		errMsg := "no eligible host candidate available"
		if cfg.policy == PlacementPolicyMeshOnly {
			errMsg = "mesh_only placement failed: no eligible Comlink v2 peer available"
		}
		if summary := summarizeRejectedHosts(rejected); summary != "" {
			errMsg += " (" + summary + ")"
		}
		return ScoreHostResult{
			Rejected:        rejected,
			FailClosedError: errMsg,
		}
	}

	winner := ranked[0]
	var switched, retained bool
	if profile.StickyPeer != "" {
		if winner.PeerID == profile.StickyPeer {
			retained = true
		} else {
			for idx := range ranked {
				if ranked[idx].PeerID != profile.StickyPeer {
					continue
				}
				stickyCand := ranked[idx]
				allowStickyHold := !(stickyCand.IsLocal && (stickyCand.Degraded || cfg.policy == PlacementPolicyPreferMesh))
				stickyRawScore := stickyCand.Score - ScoreHostStickyBonus
				if allowStickyHold && (winner.Score-stickyRawScore) < ScoreHostSwitchMargin {
					winner = stickyCand
					retained = true
				} else {
					switched = true
				}
				break
			}
		}
	}

	winnerCopy := winner
	return ScoreHostResult{
		Winner:         &winnerCopy,
		Ranked:         ranked,
		Rejected:       rejected,
		Switched:       switched,
		RetainedSticky: retained,
	}
}

func hasModeBTool(tools []string, taskKind string) bool {
	if len(tools) == 0 {
		return false
	}
	hasCmdExec := slices.Contains(tools, "cmd_exec")
	if taskKind == TaskKindGateWitness {
		return slices.Contains(tools, "gate_witness") || hasCmdExec
	}
	return hasCmdExec
}

func summarizeRejectedHosts(rejected []RejectedHostCandidate) string {
	if len(rejected) == 0 {
		return ""
	}
	counts := make(map[string]int, len(rejected))
	for _, r := range rejected {
		reason := strings.TrimSpace(r.Reason)
		if reason == "" {
			reason = "unknown"
		}
		counts[reason]++
	}
	reasons := make([]string, 0, len(counts))
	for reason := range counts {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	parts := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		parts = append(parts, fmt.Sprintf("%s=%d", reason, counts[reason]))
	}
	return fmt.Sprintf("rejected %d: %s", len(rejected), strings.Join(parts, ", "))
}

func extractHostQuotaPct(m map[string]int, explicitKey string) (int, bool) {
	if len(m) == 0 {
		return 0, false
	}
	explicitKey = strings.TrimSpace(explicitKey)
	if explicitKey != "" {
		if pct, ok := lookupQuotaPct(m, explicitKey); ok {
			return pct, true
		}
		return 0, false
	}
	best := 0
	for _, v := range m {
		if v > best {
			best = v
		}
	}
	return best, true
}

// PeerSelectionRequest describes target workload constraints for choosing the
// healthiest online, verified v2 remote Comlink host peer.
type PeerSelectionRequest struct {
	TargetFamily         string
	TargetBucket         string
	PreferredRole        string // e.g. "general", "worker", "verifier_farm", "edge"
	PreferredHostKind    string
	RequiredHostKind     string
	RequiredCapabilities []string
	RequireGitRef        bool
	MinFreeSlots         int           // defaults to 1 when <= 0
	MaxStaleness         time.Duration // defaults to 90s when <= 0
	ExcludePeers         map[string]bool
	Now                  time.Time // optional clock override (defaults to time.Now())
	SwarmID              string
	TaskKind             string
	HeavyCompute         bool
	RepoFP               string
	StickyPeer           string
	MinAvailRAMBytes     uint64
	// NodeSelector / PreferredNodeSelector / Tolerations: see TaskProfile.
	NodeSelector          string
	PreferredNodeSelector string
	Tolerations           string
}

func collectRemoteCandidatesFromSnapshot(snap *peerDirectorySnapshot, exclude map[string]bool, now time.Time) []HostCandidate {
	if snap == nil || len(snap.entries) == 0 {
		return nil
	}
	peers := make([]HostCandidate, 0, len(snap.entries))
	for i := range snap.entries {
		ent := &snap.entries[i]
		if !ent.hasCircuit || exclude[ent.peerNumber] {
			continue
		}
		capInfo := effectiveCapacityForEntry(ent, now)
		if capInfo.InboundMax > 0 && capInfo.ActiveWorkers > ent.baseCapacity.ActiveWorkers {
			capInfo.InboundActive += capInfo.ActiveWorkers - ent.baseCapacity.ActiveWorkers
		}
		if capInfo.ComputeQuote != nil {
			if capInfo.UpdatedAt.IsZero() || now.Sub(capInfo.UpdatedAt) > defaultComputeQuoteMaxAge || !isFreshComputeQuote(*capInfo.ComputeQuote, now) {
				capInfo.ComputeQuote = nil
			}
		}
		peers = append(peers, HostCandidate{
			PeerID:              ent.peerNumber,
			IsLocal:             false,
			Capacity:            capInfo,
			Online:              ent.online,
			ProtoVersion:        ent.protoVersion,
			HelloVerified:       ent.helloVerified,
			Allowed:             ent.allowedOutbound,
			AcceptsSelfKnown:    ent.acceptsSelfKnown,
			SupportsAgreementV3: ent.supportsAgreementV3,
		})
	}
	return peers
}

func estimateDurationHistP95Ms(snap telemetry.DurationHistSnapshot) int64 {
	if snap.Count == 0 {
		return 0
	}
	target := (snap.Count*95 + 99) / 100
	if target < 1 {
		target = 1
	}
	ordered := []struct {
		label string
		ms    int64
	}{
		{"<=1ms", 1},
		{"<=5ms", 5},
		{"<=25ms", 25},
		{"<=100ms", 100},
		{"<=500ms", 500},
		{"<=2s", 2000},
		{"<=10s", 10000},
		{"<=60s", 60000},
	}
	var cum uint64
	for _, b := range ordered {
		cum += snap.Buckets[b.label]
		if cum >= target {
			return b.ms
		}
	}
	if snap.MaxNs > 0 {
		return int64(snap.MaxNs / uint64(time.Millisecond))
	}
	return 60000
}
