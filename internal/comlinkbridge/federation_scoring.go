package comlinkbridge

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/fedw5"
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
	out, err := fedw5.TryEmaI64(prevVal, newVal)
	if err != nil {
		num := 3*newVal + 7*prevVal
		if num >= 0 {
			return (num + 5) / 10
		}
		return (num - 5) / 10
	}
	return out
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
	out, err := fedw5.TryApplyCapacityEma(fedw5.CapEmaIn{
		PrevLoad: prev.Load1mMilli, InLoad: incoming.Load1mMilli,
		PrevIdle: int64(prev.CPUIdlePct), InIdle: int64(incoming.CPUIdlePct),
		PrevPsi: prev.CPUPressureSomeAvg10Milli, InPsi: incoming.CPUPressureSomeAvg10Milli,
		PrevRtt: prev.RTTMs, InRtt: incoming.RTTMs,
	})
	if err != nil {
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
		return
	}
	incoming.Load1mMilli, incoming.CPUIdlePct, incoming.CPUPressureSomeAvg10Milli, incoming.RTTMs = out.Load, int(out.Idle), out.Psi, out.Rtt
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
	RequiredRepoFPs      []string
	AllowColdBootstrap   bool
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
	deg, err := fedw5.TryIsHostDegraded(int64(capInfo.CPUCores), capInfo.Load1mMilli, capInfo.CPUPressureSomeAvg10Milli, capInfo.SwapUsedBytes, DefaultMaxSwapLowRAMBytes, localUnderPressure)
	if err != nil {
		return localUnderPressure || (capInfo.CPUCores > 0 && capInfo.Load1mMilli > int64(capInfo.CPUCores)*1500) || capInfo.CPUPressureSomeAvg10Milli > 25000 || capInfo.SwapUsedBytes > DefaultMaxSwapLowRAMBytes
	}
	return deg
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

func fedw5BoundToken(s, fallback string) string {
	if len(s) <= 32 && utf8.ValidString(s) {
		return s
	}
	return fallback
}

func prepareScoreHostConfig(profile *TaskProfile) scoreHostConfig {
	policy := NormalizePlacementPolicy(profile.PlacementPolicy)
	rawKind := strings.ToLower(strings.TrimSpace(profile.TaskKind))
	rawPref := strings.ToLower(strings.TrimSpace(profile.PreferredRole))
	now := profile.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	out, err := fedw5.TryPrepareScoreConfig(
		policy, fedw5BoundToken(rawKind, "__other__"), int64(profile.MinFreeSlots),
		int64(profile.MaxStaleness), profile.MinAvailRAMBytes, DefaultMinAvailRAMBytes,
		int64(profile.MaxQueueFactor), profile.HeavyCompute, fedw5BoundToken(rawPref, "__pref__"),
	)
	if err != nil {
		return prepareScoreHostConfigFallback(profile, policy, rawKind, rawPref, now)
	}
	taskKind := rawKind
	if taskKind == "" {
		taskKind = out.TaskKind
	}
	return scoreHostConfig{
		policy: out.Policy, taskKind: taskKind, isZeroTokenModeB: out.IsModeB,
		minFree: int(out.MinFree), maxStale: time.Duration(out.MaxStaleNs),
		minRAM: out.MinRam, maxQueueFactor: int(out.MaxQueueFactor), now: now,
		prefRole: rawPref, coreCap: int(out.CoreCap), ramCapGiB: int(out.RamCapGib), slotCap: int(out.SlotCap),
		placement: parseNodePlacement(profile.NodeSelector, profile.PreferredNodeSelector, profile.Tolerations),
	}
}

func prepareScoreHostConfigFallback(profile *TaskProfile, policy, taskKind, prefRole string, now time.Time) scoreHostConfig {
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
	coreCap, ramCapGiB, slotCap := 8, 16, 16
	if profile.HeavyCompute {
		coreCap, ramCapGiB, slotCap = 64, 64, 32
	}
	return scoreHostConfig{
		policy: policy, taskKind: taskKind,
		isZeroTokenModeB: taskKind == TaskKindBuildTest || taskKind == TaskKindGateWitness,
		minFree:          minFree, maxStale: maxStale, minRAM: minRAM, maxQueueFactor: maxQueueFactor,
		now: now, prefRole: prefRole, coreCap: coreCap, ramCapGiB: ramCapGiB, slotCap: slotCap,
		placement: parseNodePlacement(profile.NodeSelector, profile.PreferredNodeSelector, profile.Tolerations),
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

var fedw5RejectReasons = [...]string{
	"", "mesh_only_excludes_local", "insufficient_free_slots", "local_only_policy",
	"offline", "proto_v2_required", "hello_unverified", "not_allowlisted",
	"peer_rejects_self", "stale_capacity", "auth_breaker_quarantined", "",
	"inbound_queue_full", "missing_git_ref_remote", "host_kind_mismatch", "missing_required_capability",
	"missing_compute_quote", "insufficient_compute_credit", "", "missing_mode_b_tool",
	"inbound_exec_sem_full", "low_avail_ram", "low_disk_space", "high_swap_low_ram",
	"family_quota_exhausted", "bucket_quota_low", "missing_required_repo",
}

func requiredRepoMatch(warmFPs, requiredFPs []string, softRepoFP string) (hasReq, hasAll, warmMatch bool) {
	soft := strings.TrimSpace(softRepoFP)
	hasAll = true
	for _, raw := range requiredFPs {
		fp := strings.TrimSpace(raw)
		if fp == "" {
			continue
		}
		hasReq = true
		if !slices.Contains(warmFPs, fp) {
			hasAll = false
		}
	}
	if !hasReq {
		return false, true, soft != "" && slices.Contains(warmFPs, soft)
	}
	return true, hasAll, hasAll && (soft == "" || slices.Contains(warmFPs, soft))
}

// scoreSingleCandidate evaluates one host candidate via fedw5.
// Returns rejectReason != "" when ineligible.
func scoreSingleCandidate(h *HostCandidate, cfg *scoreHostConfig, profile *TaskProfile) (score int64, degraded bool, rejectReason string) {
	capInfo := &h.Capacity
	peerID := strings.TrimSpace(h.PeerID)
	if h.IsLocal && peerID == "" {
		peerID = "local"
	}
	var authHealthy bool
	var authReason string
	if !h.IsLocal {
		authHealthy, authReason = isPeerAuthHealthy(capInfo, cfg.now)
	}
	var quoteRej int64
	var quoteReason string
	if !h.IsLocal {
		quoteReason = checkComputeQuoteEligibility(peerID, capInfo, profile, cfg.now)
		switch quoteReason {
		case "missing_compute_quote":
			quoteRej = 1
		case "insufficient_compute_credit":
			quoteRej = 2
		}
	}
	nodeDelta, nodeReject := evaluateNodePlacement(h, &cfg.placement, cfg.now)
	famPct, famKnown := extractHostQuotaPct(capInfo.FamilyQuotaPct, profile.ModelFamily)
	bucketPct, bucketKnown := extractHostQuotaPct(capInfo.BucketQuotaPct, profile.ModelBucket)
	reqHK := strings.TrimSpace(profile.RequiredHostKind)
	prefHK := strings.TrimSpace(profile.PreferredHostKind)
	candRole := strings.ToLower(strings.TrimSpace(capInfo.RoleHint))
	prefRoleF5, candRoleF5 := cfg.prefRole, candRole
	if len(prefRoleF5) > 32 || len(candRoleF5) > 32 || !utf8.ValidString(prefRoleF5) || !utf8.ValidString(candRoleF5) {
		if prefRoleF5 != "" {
			prefRoleF5 = "__pref__"
			if candRole == cfg.prefRole {
				candRoleF5 = "__pref__"
			} else {
				candRoleF5 = fedw5BoundToken(candRole, "__other__")
			}
		} else {
			candRoleF5 = fedw5BoundToken(candRole, "__other__")
		}
	}
	var avoidCount int64
	if len(profile.AvoidPeerCounts) > 0 {
		avoidKey := peerID
		if h.IsLocal && avoidKey != "local" {
			if _, ok := profile.AvoidPeerCounts[avoidKey]; !ok {
				avoidKey = "local"
			}
		}
		avoidCount = int64(profile.AvoidPeerCounts[avoidKey])
	}
	var hasStanding bool
	var standingDelta int64
	if len(profile.PeerStandingDeltas) > 0 {
		standingKey := peerID
		if h.IsLocal && standingKey != "local" {
			if _, ok := profile.PeerStandingDeltas[standingKey]; !ok {
				standingKey = "local"
			}
		}
		standingDelta, hasStanding = profile.PeerStandingDeltas[standingKey]
	}
	var staleAgeNs int64
	if !capInfo.UpdatedAt.IsZero() {
		staleAgeNs = int64(cfg.now.Sub(capInfo.UpdatedAt))
	}
	hasReqRepos, hasAllRepos, warmRepoMatch := requiredRepoMatch(capInfo.WarmRepoFingerprints, profile.RequiredRepoFPs, profile.RepoFP)
	out, err := fedw5.TryScoreSingleCandidate(fedw5.CandEvalIn{
		IsLocal: h.IsLocal, Policy: cfg.policy, TaskKind: fedw5BoundToken(cfg.taskKind, "__other__"), IsModeB: cfg.isZeroTokenModeB,
		Online: h.Online, ProtoVer: int64(h.ProtoVersion), ProtoV2: ComlinkProtoV2, ProtoV3: ComlinkProtoV3,
		HelloVerified: h.HelloVerified, Allowed: h.Allowed, AcceptsSelfKnown: h.AcceptsSelfKnown, AcceptsSelf: capInfo.AcceptsSelf,
		StaleAgeNs: staleAgeNs, HasUpdatedAt: !capInfo.UpdatedAt.IsZero(), MaxStaleNs: int64(cfg.maxStale),
		AuthQuarantined: h.AuthQuarantined, AuthHealthy: authHealthy, SpreadBatch: profile.SpreadBatch,
		InboundMax: int64(capInfo.InboundMax), InboundActive: int64(capInfo.InboundActive), MaxQueueFactor: int64(cfg.maxQueueFactor),
		FreeSlots: int64(capInfo.FreeSlots), MinFree: int64(cfg.minFree), MaxLocalWorkers: int64(capInfo.MaxLocalWorkers),
		CpuCores: int64(capInfo.CPUCores), ReqGitRef: profile.RequireGitRef, SupportsGitRef: capInfo.SupportsGitRefRemote,
		HasReqHk: reqHK != "", HasHkMatch: reqHK != "" && sliceContainsFold(capInfo.HostKinds, reqHK),
		HasReqCaps: len(profile.RequiredCapabilities) > 0, HasAllCaps: len(profile.RequiredCapabilities) > 0 && hasAllCapabilitiesFold(capInfo.Capabilities, profile.RequiredCapabilities),
		HasReqRepos: hasReqRepos, WarmReposComplete: capInfo.WarmReposComplete, HasAllRepos: hasAllRepos,
		SupportsColdBootstrap: profile.AllowColdBootstrap && capInfo.SupportsColdRepoBootstrap,
		ComputeQuoteRej:       quoteRej, NodeRej: nodeReject != "", NodeDelta: nodeDelta,
		HasAvailTools: len(capInfo.AvailableTools) > 0, HasModeBTool: hasModeBTool(capInfo.AvailableTools, cfg.taskKind),
		MemTotal: capInfo.MemTotalBytes, MemAvail: capInfo.MemAvailBytes, MinRam: cfg.minRAM,
		DiskFree: capInfo.DiskFreeBytes, MinDiskFree: DefaultMinDiskFreeBytes, SwapUsed: capInfo.SwapUsedBytes,
		MaxSwapLowRam: DefaultMaxSwapLowRAMBytes, LowRamSwapCeil: DefaultLowRAMSwapCeiling,
		FamKnown: famKnown, FamPct: int64(famPct), BucketKnown: bucketKnown, BucketPct: int64(bucketPct),
		CpuIdlePct: int64(capInfo.CPUIdlePct), Load1mMilli: capInfo.Load1mMilli, PsiMilli: capInfo.CPUPressureSomeAvg10Milli,
		LocalPressure: profile.LocalUnderPressure, PrefRole: prefRoleF5, CandRole: candRoleF5, HeavyCompute: profile.HeavyCompute,
		PrefHkMatch:   prefHK != "" && sliceContainsFold(capInfo.HostKinds, prefHK),
		WarmRepoMatch: warmRepoMatch,
		GoCacheWarm:   capInfo.GoCacheWarm, DualLaneReady: capInfo.DualLaneReady,
		StickyMatch: profile.StickyPeer != "" && peerID == profile.StickyPeer,
		WakeP95Ms:   capInfo.WakeP95Ms, RttMs: capInfo.RTTMs, ActiveWorkers: int64(capInfo.ActiveWorkers),
		MaxSpreadCores: int64(cfg.maxSpreadCores), AvoidCount: avoidCount, HasStanding: hasStanding, StandingDelta: standingDelta,
	}, int64(cfg.slotCap), int64(cfg.coreCap), int64(cfg.ramCapGiB))
	if err != nil {
		return scoreSingleCandidateFallback(h, cfg, profile, peerID, authHealthy, authReason, quoteReason, nodeDelta, nodeReject, famPct, famKnown, bucketPct, bucketKnown, reqHK, prefHK, candRole, avoidCount, hasStanding, standingDelta)
	}
	switch out.RejectCode {
	case 0:
		return out.Score, out.Degraded, ""
	case 11:
		return 0, false, authReason
	case 18:
		return 0, false, nodeReject
	default:
		if out.RejectCode > 0 && int(out.RejectCode) < len(fedw5RejectReasons) {
			return 0, false, fedw5RejectReasons[out.RejectCode]
		}
		return 0, false, "ineligible"
	}
}

func scoreSingleCandidateFallback(
	h *HostCandidate, cfg *scoreHostConfig, profile *TaskProfile,
	peerID string, authHealthy bool, authReason, quoteReason string,
	nodeDelta int64, nodeReject string,
	famPct int, famKnown bool, bucketPct int, bucketKnown bool,
	reqHK, prefHK, role string, avoidCount int64, hasStanding bool, standingDelta int64,
) (score int64, degraded bool, rejectReason string) {
	capInfo := &h.Capacity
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
		if !authHealthy {
			return 0, false, authReason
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
	if reqHK != "" && !sliceContainsFold(capInfo.HostKinds, reqHK) {
		return 0, false, "host_kind_mismatch"
	}
	if len(profile.RequiredCapabilities) > 0 && !hasAllCapabilitiesFold(capInfo.Capabilities, profile.RequiredCapabilities) {
		return 0, false, "missing_required_capability"
	}
	hasReqRepos, hasAllRepos, warmRepoMatch := requiredRepoMatch(capInfo.WarmRepoFingerprints, profile.RequiredRepoFPs, profile.RepoFP)
	if !h.IsLocal && hasReqRepos && capInfo.WarmReposComplete && !hasAllRepos && !(profile.AllowColdBootstrap && capInfo.SupportsColdRepoBootstrap) {
		return 0, false, "missing_required_repo"
	}
	if !h.IsLocal && quoteReason != "" {
		return 0, false, quoteReason
	}
	if nodeReject != "" {
		return 0, false, nodeReject
	}
	legacyPre := !h.IsLocal && len(capInfo.AvailableTools) == 0 && capInfo.CPUCores == 0 && !h.AcceptsSelfKnown
	if cfg.isZeroTokenModeB {
		if (!h.IsLocal && !(legacyPre && cfg.taskKind == TaskKindBuildTest)) || len(capInfo.AvailableTools) > 0 {
			if !hasModeBTool(capInfo.AvailableTools, cfg.taskKind) {
				return 0, false, "missing_mode_b_tool"
			}
		}
		if capInfo.InboundMax > 0 && capInfo.InboundActive >= capInfo.InboundMax {
			return 0, false, "inbound_exec_sem_full"
		}
	}
	hasMem := capInfo.MemTotalBytes > 0 || capInfo.MemAvailBytes > 0
	if hasMem && capInfo.MemAvailBytes < cfg.minRAM {
		return 0, false, "low_avail_ram"
	}
	if capInfo.DiskFreeBytes > 0 && capInfo.DiskFreeBytes < DefaultMinDiskFreeBytes {
		return 0, false, "low_disk_space"
	}
	if capInfo.SwapUsedBytes > DefaultMaxSwapLowRAMBytes && hasMem && capInfo.MemAvailBytes < DefaultLowRAMSwapCeiling {
		return 0, false, "high_swap_low_ram"
	}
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
	score -= min(swapUsedGiB*80, 400)
	score -= clampInt64Range(capInfo.CPUPressureSomeAvg10Milli/250, 0, 200)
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
	if prefHK != "" && sliceContainsFold(capInfo.HostKinds, prefHK) {
		score += 140
	}
	if warmRepoMatch {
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
			score -= min(capInfo.WakeP95Ms/50, 250)
		}
	}
	if capInfo.RTTMs > 0 {
		score -= min(capInfo.RTTMs/2, 200)
	}
	if profile.SpreadBatch {
		usedSlots := capInfo.ActiveWorkers
		if capInfo.MaxLocalWorkers > 0 && capInfo.MaxLocalWorkers-capInfo.FreeSlots > usedSlots {
			usedSlots = capInfo.MaxLocalWorkers - capInfo.FreeSlots
		}
		if usedSlots > 0 {
			pen := int64(usedSlots) * ScoreHostSpreadSlotPenalty
			if cfg.maxSpreadCores > 0 && capInfo.CPUCores > 0 && capInfo.CPUCores < cfg.maxSpreadCores {
				pen = (pen * int64(cfg.maxSpreadCores)) / int64(capInfo.CPUCores)
			}
			score -= pen
		}
	}
	if avoidCount > 0 {
		if profile.HeavyCompute {
			score -= (avoidCount * ScoreHostHeavyAvoidPeerPenalty * 64) / int64(max(capInfo.CPUCores, 1))
		} else {
			score -= avoidCount * ScoreHostAvoidPeerPenalty
		}
	}
	if hasStanding && standingDelta != 0 {
		score += clampStandingDelta(standingDelta)
	}
	return score + nodeDelta, degraded, ""
}

func clampInt64Range(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampStandingDelta(delta int64) int64 {
	out, err := fedw5.TryClampStandingDelta(delta)
	if err != nil {
		return max(ScoreHostStandingDeltaMin, min(ScoreHostStandingDeltaMax, delta))
	}
	return out
}

// checkComputeQuoteEligibility enforces fail-closed compute quote presence,
// freshness, profile match, and credit sufficiency when compute quote or
// credit gating is requested via TaskProfile.
func checkComputeQuoteEligibility(peerID string, capInfo *HostCapacity, profile *TaskProfile, now time.Time) string {
	wantProfile := strings.TrimSpace(profile.ComputeProfile)
	peerCredit, hasPeerCredit := profile.PeerCredits[peerID]
	hasFreshQuote := capInfo != nil && capInfo.ComputeQuote != nil && isFreshComputeQuote(*capInfo.ComputeQuote, now)
	var foundProf bool
	var profCharge, minCharge int64
	if hasFreshQuote {
		q := capInfo.ComputeQuote
		if wantProfile != "" {
			for i := range q.Profiles {
				if strings.EqualFold(strings.TrimSpace(q.Profiles[i].Name), wantProfile) {
					profCharge, foundProf = q.Profiles[i].MaxCharge, true
					break
				}
			}
		} else {
			for i := range q.Profiles {
				if c := q.Profiles[i].MaxCharge; c > 0 && (minCharge == 0 || c < minCharge) {
					minCharge = c
				}
			}
		}
	}
	code, err := fedw5.TryEvalComputeQuoteElig(
		profile.RequireComputeQuote, wantProfile != "", hasPeerCredit,
		profile.ComputeCreditsRemaining, peerCredit, hasFreshQuote, foundProf, minCharge, profCharge,
	)
	if err != nil {
		requireQuote := profile.RequireComputeQuote || wantProfile != ""
		checkCredits := requireQuote || profile.ComputeCreditsRemaining != 0 || hasPeerCredit
		if !requireQuote && !checkCredits {
			return ""
		}
		if !hasFreshQuote {
			if requireQuote {
				return "missing_compute_quote"
			}
			return ""
		}
		if wantProfile != "" && !foundProf {
			return "missing_compute_quote"
		}
		requiredCharge := minCharge
		if wantProfile != "" {
			requiredCharge = profCharge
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
	switch code {
	case 1:
		return "missing_compute_quote"
	case 2:
		return "insufficient_compute_credit"
	default:
		return ""
	}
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
	picked := false
	if len(ranked) <= 256 {
		in := make([]fedw5.CandRankIn, len(ranked))
		for idx := range ranked {
			in[idx] = fedw5.CandRankIn{
				OrigIdx: int64(idx), IsLocal: ranked[idx].IsLocal, Score: ranked[idx].Score,
				Degraded: ranked[idx].Degraded, IsSticky: profile.StickyPeer != "" && ranked[idx].PeerID == profile.StickyPeer,
			}
		}
		if pick, err := fedw5.TrySelectStickyWinner(in, profile.StickyPeer != "", cfg.policy); err == nil && pick.WinnerIdx >= 0 && int(pick.WinnerIdx) < len(ranked) {
			winner, switched, retained = ranked[pick.WinnerIdx], pick.Switched, pick.RetainedSticky
			picked = true
		}
	}
	if !picked && profile.StickyPeer != "" {
		if winner.PeerID == profile.StickyPeer {
			retained = true
		} else {
			for idx := range ranked {
				if ranked[idx].PeerID != profile.StickyPeer {
					continue
				}
				stickyCand := ranked[idx]
				allowStickyHold := !(stickyCand.IsLocal && (stickyCand.Degraded || cfg.policy == PlacementPolicyPreferMesh))
				if allowStickyHold && (winner.Score-(stickyCand.Score-ScoreHostStickyBonus)) < ScoreHostSwitchMargin {
					winner, retained = stickyCand, true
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
	out, err := fedw5.TryHasModeBTool(slices.Contains(tools, "gate_witness"), slices.Contains(tools, "cmd_exec"), fedw5BoundToken(taskKind, "__other__"))
	if err != nil {
		hasCmdExec := slices.Contains(tools, "cmd_exec")
		return (taskKind == TaskKindGateWitness && slices.Contains(tools, "gate_witness")) || hasCmdExec
	}
	return out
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
	RequiredRepoFPs      []string
	AllowColdBootstrap   bool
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
	buckets := []uint64{
		snap.Buckets["<=1ms"], snap.Buckets["<=5ms"], snap.Buckets["<=25ms"], snap.Buckets["<=100ms"],
		snap.Buckets["<=500ms"], snap.Buckets["<=2s"], snap.Buckets["<=10s"], snap.Buckets["<=60s"],
	}
	out, err := fedw5.TryEstimateDurationHistP95Ms(buckets, snap.Count, snap.MaxNs)
	if err != nil {
		if snap.MaxNs > 0 {
			return int64(snap.MaxNs / uint64(time.Millisecond))
		}
		return 60000
	}
	return out
}
