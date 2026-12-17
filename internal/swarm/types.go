package swarm

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/placement"
)

// Compatibility names retain the public swarm API while records live in model.
const (
	SwarmStatusActive                    = model.SwarmStatusActive
	SwarmStatusCompleted                 = model.SwarmStatusCompleted
	SwarmStatusCancelled                 = model.SwarmStatusCancelled
	SwarmStatusPruned                    = model.SwarmStatusPruned
	MemberStateWorking                   = model.MemberStateWorking
	MemberStateWaiting                   = model.MemberStateWaiting
	MemberStateKilled                    = model.MemberStateKilled
	RoleCoordinator                      = model.RoleCoordinator
	RoleWorker                           = model.RoleWorker
	RoleVerifier                         = model.RoleVerifier
	RolePlanner                          = model.RolePlanner
	RoleBroker                           = model.RoleBroker
	RoleHealer                           = model.RoleHealer
	RoleOperator                         = model.RoleOperator
	RoleAccordCompiler                   = model.RoleAccordCompiler
	RoleActuator                         = model.RoleActuator
	PermitAssignWitnesses                = model.PermitAssignWitnesses
	PermitExternalEffects                = model.PermitExternalEffects
	PermitSteer                          = model.PermitSteer
	TaskKindLLMWorker                    = model.TaskKindLLMWorker
	TaskKindVerifier                     = model.TaskKindVerifier
	TaskKindBuildTest                    = model.TaskKindBuildTest
	TaskKindGateWitness                  = model.TaskKindGateWitness
	QuotaClassZeroToken                  = model.QuotaClassZeroToken
	QuotaClassTrivial                    = model.QuotaClassTrivial
	QuotaClassStandard                   = model.QuotaClassStandard
	QuotaClassComplex                    = model.QuotaClassComplex
	QuotaClassCritical                   = model.QuotaClassCritical
	QuotaClassVerifier                   = model.QuotaClassVerifier
	QuotaClassWorker                     = model.QuotaClassWorker
	WakeModeMentions                     = model.WakeModeMentions
	WakeModeEvents                       = model.WakeModeEvents
	WakeModeAny                          = model.WakeModeAny
	WorkspaceInherit                     = model.WorkspaceInherit
	WorkspaceWorktree                    = model.WorkspaceWorktree
	TransportLocal                       = model.TransportLocal
	TransportComlink                     = model.TransportComlink
	TransportExec                        = model.TransportExec
	TransportAuto                        = model.TransportAuto
	EnvMeshPlacementPolicy               = model.EnvMeshPlacementPolicy
	PlacementPolicyLocalOnly             = model.PlacementPolicyLocalOnly
	PlacementPolicyAutoResource          = model.PlacementPolicyAutoResource
	PlacementPolicyPreferMesh            = model.PlacementPolicyPreferMesh
	PlacementPolicyMeshOnly              = model.PlacementPolicyMeshOnly
	TaskStatusWaitingDeps                = model.TaskStatusWaitingDeps
	TaskStatusWaitingGate                = model.TaskStatusWaitingGate
	TaskStatusWaitingPaths               = model.TaskStatusWaitingPaths
	TaskStatusWaitingHold                = model.TaskStatusWaitingHold
	TaskStatusBlocked                    = model.TaskStatusBlocked
	TaskStatusUnclaimed                  = model.TaskStatusUnclaimed
	TaskStatusActive                     = model.TaskStatusActive
	TaskStatusReported                   = model.TaskStatusReported
	TaskStatusReviewed                   = model.TaskStatusReviewed
	TaskStatusAccepted                   = model.TaskStatusAccepted
	TaskStatusRejected                   = model.TaskStatusRejected
	TaskStatusIncomplete                 = model.TaskStatusIncomplete
	TaskStatusSkipped                    = model.TaskStatusSkipped
	TaskStatusCancelled                  = model.TaskStatusCancelled
	TaskStatusSuperseded                 = model.TaskStatusSuperseded
	TaskStatusBypassed                   = model.TaskStatusBypassed
	TaskLifecycleReceiptDomain           = model.TaskLifecycleReceiptDomain
	PathLeaseModeDowngradeToReadOnReport = model.PathLeaseModeDowngradeToReadOnReport
	PathLeaseModeHoldThroughReview       = model.PathLeaseModeHoldThroughReview
	PathLeaseModeReleaseOnReport         = model.PathLeaseModeReleaseOnReport
	ProtocolVersionV2                    = model.ProtocolVersionV2
	ProtocolVersionV3                    = model.ProtocolVersionV3
	ConsensusModeSingle                  = model.ConsensusModeSingle
	ConsensusModeMajority                = model.ConsensusModeMajority
	ConsensusModeBFT                     = model.ConsensusModeBFT
	EnvMaxLocalActive                    = model.EnvMaxLocalActive
	DefaultMaxLocalActive                = model.DefaultMaxLocalActive
	HardMaxLocalActive                   = model.HardMaxLocalActive
	DefaultMaxRecursionDepth             = model.DefaultMaxRecursionDepth
	HardMaxRecursionDepth                = model.HardMaxRecursionDepth
	DefaultMaxChildrenPerNode            = model.DefaultMaxChildrenPerNode
	HardMaxChildrenPerNode               = model.HardMaxChildrenPerNode
	DefaultMaxActiveSwarmsPerTree        = model.DefaultMaxActiveSwarmsPerTree
	HardMaxActiveSwarmsPerTree           = model.HardMaxActiveSwarmsPerTree
	DefaultMaxTreeMembers                = model.DefaultMaxTreeMembers
	HardMaxTreeMembers                   = model.HardMaxTreeMembers
	DefaultMaxConcurrentActive           = model.DefaultMaxConcurrentActive
	HardMaxConcurrentActive              = model.HardMaxConcurrentActive
	MaxBatchSpawnMembers                 = model.MaxBatchSpawnMembers
	DefaultChildBudgetShareBps           = model.DefaultChildBudgetShareBps
	DefaultIdleTTLSeconds                = model.DefaultIdleTTLSeconds
	DefaultChildTTLSeconds               = model.DefaultChildTTLSeconds
	DefaultChildSpawnBurst               = model.DefaultChildSpawnBurst
	DefaultChildSpawnRefillPerSec        = model.DefaultChildSpawnRefillPerSec
	RunawayChildFailThreshold            = model.RunawayChildFailThreshold
	RunawayChildFailWindow               = model.RunawayChildFailWindow
	PruneDispositionTournamentEliminated = model.PruneDispositionTournamentEliminated
	MaxBoardCacheEntries                 = model.MaxBoardCacheEntries
	LazyVerifierAutoScaleQueue           = model.LazyVerifierAutoScaleQueue
	LazyVerifierAutoScaleCooldown        = model.LazyVerifierAutoScaleCooldown
	MaxPoolVerifiersPerFamily            = model.MaxPoolVerifiersPerFamily
	BoardKindChat                        = model.BoardKindChat
	BoardKindCommitment                  = model.BoardKindCommitment
	BoardKindSystem                      = model.BoardKindSystem
	BoardIntentFYI                       = model.BoardIntentFYI
	BoardIntentContract                  = model.BoardIntentContract
	BoardIntentRequestReply              = model.BoardIntentRequestReply
	BoardIntentCritique                  = model.BoardIntentCritique
)

type ActiveConvMeta = model.ActiveConvMeta
type MemberRecord = model.MemberRecord
type PendingTaskDep = model.PendingTaskDep
type TaskGateDepSpec = model.TaskGateDepSpec
type ContextRef = model.ContextRef
type ReviewRecord = model.ReviewRecord
type WitnessReviewRecord = model.WitnessReviewRecord
type TaskRecord = model.TaskRecord
type TaskLifecycleReceipt = model.TaskLifecycleReceipt
type EffectiveTaskStats = model.EffectiveTaskStats
type OrphanTaskHint = model.OrphanTaskHint
type AccordOptionSpec = model.AccordOptionSpec
type AccordBallotRecord = model.AccordBallotRecord
type AccordProposalPolicy = model.AccordProposalPolicy
type AccordVetoRecord = model.AccordVetoRecord
type ReleasedRationale = model.ReleasedRationale
type AccordRecord = model.AccordRecord
type BoardEntry = model.BoardEntry
type AttentionQuestionAnswer = model.AttentionQuestionAnswer
type AttentionEvent = model.AttentionEvent
type SwarmSnapshot = model.SwarmSnapshot
type SwarmRuntimeMetrics = model.SwarmRuntimeMetrics
type AutoPausePolicy = model.AutoPausePolicy
type DynamicModelPolicy = model.DynamicModelPolicy
type ProofVerificationItem = model.ProofVerificationItem
type SwarmProofReport = model.SwarmProofReport
type TaskRef = model.TaskRef
type PendingReclaimSpec = model.PendingReclaimSpec
type SwarmLineage = model.SwarmLineage
type DelegationGrant = model.DelegationGrant
type RecursionPolicy = model.RecursionPolicy
type TreeBudget = model.TreeBudget
type RollupHandoffRef = model.RollupHandoffRef
type RollupAccordRef = model.RollupAccordRef
type ChildRollupRef = model.ChildRollupRef
type ChildSwarmProofRollup = model.ChildSwarmProofRollup
type RemoteChildProofArchive = model.RemoteChildProofArchive
type ConvMembership = model.ConvMembership
type PendingReviewItem = model.PendingReviewItem
type PendingAccordItem = model.PendingAccordItem
type PendingMentionItem = model.PendingMentionItem
type PendingWork = model.PendingWork
type WaitResult = model.WaitResult
type BoardDigest = model.BoardDigest
type SwarmSummary = model.SwarmSummary
type SwarmTreeNode = model.SwarmTreeNode
type SwarmCounts = model.SwarmCounts
type TaskDiscoveryInfo = model.TaskDiscoveryInfo
type SwarmGoalDiscovery = model.SwarmGoalDiscovery
type SwarmStoreStats = model.SwarmStoreStats

const (
	roleValid uint8 = 1 << iota
	roleSpawnable
	roleAttenuated
	roleWorkerLike
	roleDispatchable
)

var roleFlags = map[string]uint8{
	RoleCoordinator:    roleValid,
	RoleVerifier:       roleValid | roleSpawnable,
	RolePlanner:        roleValid | roleSpawnable | roleWorkerLike,
	RoleWorker:         roleValid | roleSpawnable | roleWorkerLike | roleDispatchable,
	RoleBroker:         roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
	RoleHealer:         roleValid | roleSpawnable | roleAttenuated | roleWorkerLike,
	RoleOperator:       roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
	RoleAccordCompiler: roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
	RoleActuator:       roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
}

func hasRoleFlag(role string, flag uint8) bool {
	return (roleFlags[strings.ToLower(strings.TrimSpace(role))] & flag) != 0
}

func IsValidMemberRole(role string) bool        { return hasRoleFlag(role, roleValid) }
func IsSpawnableMemberRole(role string) bool    { return hasRoleFlag(role, roleSpawnable) }
func IsAttenuatedSubRole(role string) bool      { return hasRoleFlag(role, roleAttenuated) }
func IsWorkerLikeRole(role string) bool         { return hasRoleFlag(role, roleWorkerLike) }
func IsDispatchableWorkerRole(role string) bool { return hasRoleFlag(role, roleDispatchable) }

// NormalizeMemberPermissions validates and deduplicates explicit member permission grants.
func NormalizeMemberPermissions(perms []string) ([]string, error) {
	var out []string
	for _, raw := range perms {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p != PermitAssignWitnesses && p != PermitExternalEffects && p != PermitSteer {
			return nil, fmt.Errorf("unknown member permission %q (valid: %s, %s, %s)", raw, PermitAssignWitnesses, PermitExternalEffects, PermitSteer)
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

// MemberCanAssignWitnesses reports whether mem may set or override TaskRecord.RequiredWitnesses.
func MemberCanAssignWitnesses(mem *MemberRecord) bool {
	return mem != nil && (mem.Role == RoleCoordinator || slices.Contains(mem.Permissions, PermitAssignWitnesses))
}

// MemberCanInvokeExternalEffect reports whether mem may invoke nex_external_effect for namespace.
func MemberCanInvokeExternalEffect(mem *MemberRecord, namespace string) bool {
	if mem == nil || mem.State == MemberStateKilled || mem.Role == RoleVerifier {
		return false
	}
	if mem.Role == RoleCoordinator {
		return true
	}
	ns := strings.ToLower(strings.TrimSpace(namespace))
	var hasScoped, matched, wildcard bool
	for _, rawTag := range mem.CapabilityTags {
		tag := strings.ToLower(strings.TrimSpace(rawTag))
		if tag == "external_effect" || tag == "external_effects" || tag == "effect:*" {
			wildcard = true
		} else if scoped, ok := strings.CutPrefix(tag, "effect:"); ok {
			if scoped = strings.TrimSpace(scoped); scoped != "" {
				hasScoped, matched = true, matched || ns == "" || scoped == ns
			}
		}
	}
	if slices.Contains(mem.Permissions, PermitExternalEffects) || mem.Role == RoleActuator {
		return !(hasScoped && !wildcard && ns != "") || matched
	}
	return IsWorkerLikeRole(mem.Role) && (wildcard || (hasScoped && matched))
}

func boolSet(words string) map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(words) {
		m[w] = true
	}
	return m
}

var (
	quotaClassAliases = map[string]string{
		"zero_token": QuotaClassZeroToken, "zero-token": QuotaClassZeroToken, "zerotoken": QuotaClassZeroToken, "executable": QuotaClassZeroToken, "deterministic": QuotaClassZeroToken,
		"trivial": QuotaClassTrivial, "lite": QuotaClassTrivial, "flash_lite": QuotaClassTrivial, "flash-lite": QuotaClassTrivial, "scout": QuotaClassTrivial,
		"standard": QuotaClassStandard, "std": QuotaClassStandard, "broker": QuotaClassStandard, "healer": QuotaClassStandard, "operator": QuotaClassStandard, "actuator": QuotaClassStandard,
		"complex": QuotaClassComplex, "accord_compiler": QuotaClassComplex, "accord-compiler": QuotaClassComplex,
		"critical": QuotaClassCritical, "orchestrator": QuotaClassCritical,
		"verifier": QuotaClassVerifier, "witness": QuotaClassVerifier, "auditor": QuotaClassVerifier,
		"worker": QuotaClassWorker, "default": QuotaClassWorker,
	}
	roleQuotaFallback = map[string]string{
		RoleVerifier: QuotaClassVerifier, RoleBroker: QuotaClassStandard, RoleHealer: QuotaClassStandard,
		RoleOperator: QuotaClassStandard, RoleActuator: QuotaClassStandard, RoleAccordCompiler: QuotaClassComplex,
	}

	heavyTagSet       = boolSet("heavy heavy_compute heavy-compute build_test build-test build compile race test-race test_race benchmark bench fuzz soak integration cross_compile cross-compile dist make bazel blaze cargo")
	heavyNameTokenSet = boolSet("heavy build compile rebuild bench benchmark fuzz race soak integration dist tests testsuite")
	heavyPhrases      = strings.Split("heavy_compute|heavy compute|heavy-compute|build_test|build-test|go test|go build|go vet|-race|test-race|test_race|test ./...|make all|make build|make test|make dist|dist-darwin|blaze test|blaze build|bazel test|bazel build|cargo build|cargo test|cargo check|docker build|npm run build|pytest|ctest|full test|full suite|test suite|integration test|integration_test|e2e test|soak test|soak gate|soak_gate|run tests|run all tests|build binary|build binaries|build and test|build & test|cross-compile|cross compile|compile|rebuild|benchmark|fuzz", "|")
)

func fariBool(b bool) []uint16 {
	if b {
		return []uint16{1}
	}
	return []uint16{0}
}

// fariStr normalizes a string for Fari 2 (trim+lowercase if requested) and guards
// against Fari 2's 2048-byte LiteralBytes limit and non-printable-ASCII bytes.
func fariStr(s string, trimLower bool) string {
	if trimLower {
		s = strings.ToLower(strings.TrimSpace(s))
	}
	if len(s) > 2048 {
		return ""
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return ""
		}
	}
	return s
}

// NormalizeQuotaClass canonicalizes a quota_class token (unknown returns "").
func NormalizeQuotaClass(qc string) string {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "norm_qc"
	in.S1 = fariStr(qc, true)
	out, err := DecideWaveSwarmD(in)
	if err != nil || out == "none" {
		return ""
	}
	return out
}

// EffectiveQuotaClass returns the normalized quota_class or derives it from role.
func EffectiveQuotaClass(quotaClass, role string) string {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "eff_qc"
	in.S1 = fariStr(quotaClass, true)
	in.S2 = fariStr(role, true)
	out, err := DecideWaveSwarmD(in)
	if err != nil {
		return QuotaClassWorker
	}
	return out
}

// UsesVerifierReserve reports whether a member draws from the 40% VerifierReservePct reserve.
func UsesVerifierReserve(quotaClass, role string) bool {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "uses_verifier_reserve"
	in.S1 = fariStr(quotaClass, true)
	in.S2 = fariStr(role, true)
	out, err := DecideWaveSwarmD(in)
	return err == nil && out == "yes"
}

// NormalizePlacementPolicy canonicalizes a mesh placement policy string (default: auto_resource).
func NormalizePlacementPolicy(raw string) string { return placement.NormalizePolicy(raw) }

// NormalizeHostKind canonicalizes a host kind or alias via harness.NormalizeHost,
// returning "" for empty, "auto", or "default" (unconstrained).
func NormalizeHostKind(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	norm := harness.NormalizeHost(trimmed)
	if norm == harness.HostAuto {
		return ""
	}
	return norm
}

// NormalizeProviderFamily canonicalizes a model provider family name ("" / "auto" / "default" returns "").
func NormalizeProviderFamily(raw string) string {
	low := strings.ToLower(strings.TrimSpace(raw))
	switch low {
	case "", "auto", "default":
		return ""
	case "google", "gemini":
		return "google"
	case "anthropic", "claude":
		return "anthropic"
	case "openai", "codex", "gpt":
		return "openai"
	case "composer":
		return "composer"
	default:
		return low
	}
}

// InferHeavyCompute reports whether name, purpose, or tags indicate CPU/RAM/disk-heavy build/test work.
func InferHeavyCompute(name, purpose string, tags []string) bool {
	nameLow := strings.ToLower(strings.TrimSpace(name))
	combined := nameLow + "\n" + strings.ToLower(strings.TrimSpace(purpose))
	return slices.ContainsFunc(tags, func(t string) bool { return heavyTagSet[strings.ToLower(strings.TrimSpace(t))] }) ||
		slices.ContainsFunc(strings.FieldsFunc(nameLow, func(r rune) bool { return strings.ContainsRune("_-. /\t", r) }), func(tok string) bool { return heavyNameTokenSet[tok] }) ||
		slices.ContainsFunc(heavyPhrases, func(p string) bool { return strings.Contains(combined, p) })
}
