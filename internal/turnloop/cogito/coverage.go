package cogito

import (
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// AdapterMode identifies which observation boundary is wired for a runtime.
// Package C distinguishes these explicitly so hook-gated or bearer-bypassed
// runtimes never falsely report full turn coverage.
type AdapterMode string

const (
	// ModeDriver observes logical turns at the Go driver/transport or
	// execruntime layer (internal/harness/* or internal/execruntime).
	ModeDriver AdapterMode = "driver"

	// ModeHookInteractive observes interactive CLI hooks (cmd/nectere-hook).
	// Interactive hooks currently have documented Revision 5 / map_turns gaps:
	// needsPreInvocationHook skip-gating, absent PreModelRequest on all five
	// runtimes, and absent PostToolUseFailure on antigravity/codex/opencode.
	ModeHookInteractive AdapterMode = "hook_interactive"

	// ModeSpawnedWorkerBearerBypass represents spawned CLI workers whose host
	// hook layer is explicitly disabled or bypassed (claude -p with
	// disableAllHooks=true and NECTERE_WORKER_BEARER=1; opencode with
	// NECTERE_WORKER_BEARER=1). Hook-only observation has zero turn coverage in
	// this mode and must rely on ModeDriver.
	ModeSpawnedWorkerBearerBypass AdapterMode = "spawned_worker_bearer_bypass"
)

// SupportedRuntimes returns the six model runtimes plus exec covered by
// Package C in canonical order.
func SupportedRuntimes() []contract.RuntimeKind {
	return []contract.RuntimeKind{
		contract.RuntimeAntigravity,
		contract.RuntimeClaude,
		contract.RuntimeCodex,
		contract.RuntimeCursor,
		contract.RuntimeOpenCode,
		contract.RuntimeVertexMaaS,
		contract.RuntimeExec,
	}
}

// HonestCoverageStatus returns the truthful Revision 5 coverage matrix entry
// for a given (runtime, role, adapterMode) tuple based on Catena's real hook
// and driver boundaries (map_turns §§2 & 5).
//
// Invariant: no fake coverage claims.
//   - Tool invocations alone never establish full turn coverage.
//   - Interactive hooks report CoverageGap=true until PreModelRequest,
//     always-on PreInvocation, and PostToolUseFailure are wired per runtime.
//   - Spawned workers with bearer bypass / disableAllHooks report
//     CoverageGap=true at the hook layer.
//   - Antigravity reports SupportsFailure=false and CoverageGap=true by default
//     because antigravity/driver.go wraps lsclient SendUserCascadeMessage and
//     WaitForConversationFullyIdle without a native mid-turn failure/tool-failure
//     event stream.
func HonestCoverageStatus(rt contract.RuntimeKind, role contract.MemberRole, mode AdapterMode) contract.DriverCoverageStatus {
	st := contract.DriverCoverageStatus{
		Runtime:    rt,
		MemberRole: role,
	}

	switch mode {
	case ModeSpawnedWorkerBearerBypass:
		// CLI hooks are disabled or bearer-bypassed (claude -p disableAllHooks,
		// opencode NECTERE_WORKER_BEARER=1). Hook layer cannot claim coverage.
		st.CoverageGap = true
		st.GapReason = contract.ReasonCoverageGap
		return st

	case ModeHookInteractive:
		// Interactive hook capabilities mirror real cmd/nectere-hook + host
		// manifests.
		// - OpenCode V2 plugin (opencode/plugins/nectere.ts) genuinely wires
		//   all four lifecycle boundaries: per-turn pre-model session.hook("context")
		//   with TurnLoopActive skip-bypass, session.idle (stop), execute.after
		//   error + session.error, and message.aborted (cancel).
		// - Claude & Cursor wire PostToolUseFailure and Stop, but only fire
		//   UserPromptSubmit/beforeSubmitPrompt per user prompt (no PreModelRequest
		//   or native interactive cancel hook).
		// - Antigravity & Codex lack PreModelRequest, PostToolUseFailure, and
		//   interactive cancel hooks.
		// - VertexMaaS is a headless API driver with no interactive CLI hooks.
		switch rt {
		case contract.RuntimeOpenCode:
			if role == contract.RoleCoordinator {
				// Interactive OpenCode coordinator runs opencode/plugins/nectere.ts
				// without NECTERE_WORKER_BEARER=1: session.hook("context") fires
				// pre-model with TurnLoopActive skip-bypass, session.idle fires
				// stop, execute.after error + session.error fire failure, and
				// message.aborted fires cancel.
				st.SupportsPreTurn = true
				st.SupportsPostTurn = true
				st.SupportsFailure = true
				st.SupportsCancel = true
				st.CoverageGap = false
				st.GapReason = ""
			} else {
				// Spawned OpenCode workers/verifiers run with NECTERE_WORKER_BEARER=1
				// (hook bypass) and require ModeDriver for full coverage.
				st.SupportsPreTurn = false
				st.SupportsPostTurn = true
				st.SupportsFailure = false
				st.SupportsCancel = false
				st.CoverageGap = true
				st.GapReason = contract.ReasonCoverageGap
			}
		case contract.RuntimeClaude, contract.RuntimeCursor:
			st.SupportsPreTurn = false // UserPromptSubmit/beforeSubmitPrompt only; no PreModelRequest
			st.SupportsPostTurn = true // Stop hook present
			st.SupportsFailure = true  // PostToolUseFailure present
			st.SupportsCancel = false  // no native interactive cancel hook
			st.CoverageGap = true
			st.GapReason = contract.ReasonCoverageGap
		case contract.RuntimeAntigravity, contract.RuntimeCodex:
			st.SupportsPreTurn = false // skip-gated by needsPreInvocationHook & no PreModelRequest
			st.SupportsPostTurn = true // Stop hook present
			st.SupportsFailure = false // PostToolUseFailure missing
			st.SupportsCancel = false  // no native interactive cancel hook
			st.CoverageGap = true
			st.GapReason = contract.ReasonCoverageGap
		case contract.RuntimeVertexMaaS, contract.RuntimeExec:
			// Headless API / exec workers do not use interactive CLI hooks; must use ModeDriver.
			st.CoverageGap = true
			st.GapReason = contract.ReasonCoverageGap
		default:
			st.CoverageGap = true
			st.GapReason = contract.ReasonCoverageGap
		}
		return st

	case ModeDriver:
		switch rt {
		case contract.RuntimeCodex, contract.RuntimeClaude, contract.RuntimeCursor, contract.RuntimeOpenCode, contract.RuntimeVertexMaaS:
			// Driver seams expose pre-turn dispatch (SendUserCascadeMessage /
			// turn_start / turn/started), post-turn completion (turn/completed /
			// result / EOF), terminal failure (error / rate_limit / tool_result
			// IsError), and cancel (context.Canceled / CancelCascadeInvocation / Close).
			st.SupportsPreTurn = true
			st.SupportsPostTurn = true
			st.SupportsFailure = true
			st.SupportsCancel = true
			st.CoverageGap = false
			st.GapReason = ""
		case contract.RuntimeAntigravity:
			// Honest gap: antigravity/driver.go uses SendUserCascadeMessage +
			// WaitForConversationFullyIdle without native mid-turn/tool failure
			// streaming. CoverageGap remains true until a real failure stream is
			// wired and explicitly registered.
			st.SupportsPreTurn = true
			st.SupportsPostTurn = true
			st.SupportsFailure = false
			st.SupportsCancel = true
			st.CoverageGap = true
			st.GapReason = contract.ReasonCoverageGap
		case contract.RuntimeExec:
			// execruntime.Process.Exchange / deliverExecutableWake cover
			// dispatch (pre_turn), checkpoints, completion (post_turn),
			// failure (failed), and cancel/ErrOutcomeUnknown (interrupted).
			st.SupportsPreTurn = true
			st.SupportsPostTurn = true
			st.SupportsFailure = true
			st.SupportsCancel = true
			st.CoverageGap = false
			st.GapReason = ""
		default:
			st.CoverageGap = true
			st.GapReason = contract.ReasonCoverageGap
		}
		return st

	default:
		st.CoverageGap = true
		st.GapReason = contract.ReasonCoverageGap
		return st
	}
}

// IsFullTurnCovered reports whether status genuinely covers all four required
// turn lifecycle boundaries (pre-turn, post-turn, failure, cancel) with no
// declared coverage gap.
func IsFullTurnCovered(st contract.DriverCoverageStatus) bool {
	return !st.CoverageGap &&
		st.GapReason == "" &&
		st.SupportsPreTurn &&
		st.SupportsPostTurn &&
		st.SupportsFailure &&
		st.SupportsCancel
}

type coverageKey struct {
	runtime contract.RuntimeKind
	role    contract.MemberRole
}

// CoverageRegistry stores the live, honest DriverCoverageStatus matrix exposed
// by Observer.DriverCoverage(). Unregistered runtime/role pairs default to
// CoverageGap=true with ReasonCoverageGap.
type CoverageRegistry struct {
	mu      sync.RWMutex
	entries map[coverageKey]contract.DriverCoverageStatus
}

// NewDefaultCoverageRegistry initializes an honest baseline coverage matrix
// across the five model runtimes (coordinator, worker, verifier) and exec
// (exec role). By default, driver-wired capabilities are reported accurately
// including Antigravity's real mid-turn failure gap.
func NewDefaultCoverageRegistry() *CoverageRegistry {
	reg := &CoverageRegistry{
		entries: make(map[coverageKey]contract.DriverCoverageStatus),
	}
	modelRoles := []contract.MemberRole{
		contract.RoleCoordinator,
		contract.RoleWorker,
		contract.RoleVerifier,
	}
	for _, rt := range []contract.RuntimeKind{
		contract.RuntimeAntigravity,
		contract.RuntimeClaude,
		contract.RuntimeCodex,
		contract.RuntimeCursor,
		contract.RuntimeOpenCode,
		contract.RuntimeVertexMaaS,
	} {
		for _, role := range modelRoles {
			// Interactive coordinators often start on hook seams until Package I
			// attaches a driver observer; default to honest ModeHookInteractive
			// for coordinators and ModeDriver for driver-managed workers/verifiers.
			mode := ModeDriver
			if role == contract.RoleCoordinator {
				mode = ModeHookInteractive
			}
			reg.Set(HonestCoverageStatus(rt, role, mode))
		}
	}
	reg.Set(HonestCoverageStatus(contract.RuntimeExec, contract.RoleExec, ModeDriver))
	return reg
}

// NewEmptyCoverageRegistry starts with zero claimed coverage so Package I or
// tests can register only the exact runtime/role seams that are actually wired.
func NewEmptyCoverageRegistry() *CoverageRegistry {
	return &CoverageRegistry{
		entries: make(map[coverageKey]contract.DriverCoverageStatus),
	}
}

// Set records or updates the coverage status for (st.Runtime, st.MemberRole).
// It enforces honesty: if any of SupportsPreTurn, SupportsPostTurn,
// SupportsFailure, or SupportsCancel is false, CoverageGap is forced true and
// GapReason defaults to ReasonCoverageGap.
func (r *CoverageRegistry) Set(st contract.DriverCoverageStatus) {
	if !st.SupportsPreTurn || !st.SupportsPostTurn || !st.SupportsFailure || !st.SupportsCancel {
		st.CoverageGap = true
		if st.GapReason == "" {
			st.GapReason = contract.ReasonCoverageGap
		}
	}
	if st.CoverageGap && st.GapReason == "" {
		st.GapReason = contract.ReasonCoverageGap
	}
	if !st.CoverageGap {
		st.GapReason = ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[coverageKey{runtime: st.Runtime, role: st.MemberRole}] = st
}

// MarkGap marks (rt, role) as having an active coverage gap without fabricating
// missing capabilities.
func (r *CoverageRegistry) MarkGap(rt contract.RuntimeKind, role contract.MemberRole, reason contract.ReasonCode) {
	if reason == "" || !reason.Valid() {
		reason = contract.ReasonCoverageGap
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := coverageKey{runtime: rt, role: role}
	st, ok := r.entries[key]
	if !ok {
		st = contract.DriverCoverageStatus{Runtime: rt, MemberRole: role}
	}
	st.CoverageGap = true
	st.GapReason = reason
	r.entries[key] = st
}

// Lookup returns the registered coverage status for (rt, role). Unregistered
// pairs honestly report CoverageGap=true with ReasonCoverageGap.
func (r *CoverageRegistry) Lookup(rt contract.RuntimeKind, role contract.MemberRole) contract.DriverCoverageStatus {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if st, ok := r.entries[coverageKey{runtime: rt, role: role}]; ok {
		return st
	}
	return contract.DriverCoverageStatus{
		Runtime:     rt,
		MemberRole:  role,
		CoverageGap: true,
		GapReason:   contract.ReasonCoverageGap,
	}
}

// Snapshot returns a deterministically sorted copy of all registered coverage
// entries.
func (r *CoverageRegistry) Snapshot() []contract.DriverCoverageStatus {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]contract.DriverCoverageStatus, 0, len(r.entries))
	for _, st := range r.entries {
		out = append(out, st)
	}
	slices.SortFunc(out, func(a, b contract.DriverCoverageStatus) int {
		if cmp := strings.Compare(string(a.Runtime), string(b.Runtime)); cmp != 0 {
			return cmp
		}
		return strings.Compare(string(a.MemberRole), string(b.MemberRole))
	})
	return out
}
