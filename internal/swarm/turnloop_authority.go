package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/turnloop/contract"
)

// Canonical CallerMeta keys matching internal/turnloop/brokeradapter/auth.go
// without introducing an import dependency from internal/swarm onto
// internal/turnloop/brokeradapter.
const (
	VerifyMetaAuthKind        = "auth_kind"
	VerifyMetaRootSwarmID     = "root_swarm_id"
	VerifyMetaSwarmID         = "swarm_id"
	VerifyMetaTaskID          = "task_id"
	VerifyMetaLeaseID         = "lease_id"
	VerifyMetaLeaseGeneration = "lease_generation"
	VerifyMetaProtocolID      = "protocol_id"
	VerifyMetaWorkerID        = "worker_id"
	VerifyMetaGrantDigest     = "grant_digest"
	VerifyMetaLocalRunID      = "local_run_id"
	VerifyMetaAuthorizedBy    = "authorized_by"
	VerifyMetaRunExpiresAt    = "run_expires_at"
	VerifyMetaProfileID       = "profile_id"
	VerifyMetaInvocationID    = "invocation_id"
	VerifyMetaAttempt         = "attempt"
	VerifyMetaPriorityBand    = "priority_band"

	// verifyMetaAuthKindDenied is an explicit non-valid auth_kind emitted when
	// an enrolled swarm member lacks active lease/review authority on a manager
	// without an attached TurnLoopController: an unmanaged legacy BuildBroker
	// ignores CallerMeta while a managed BuildBroker always fails closed (even
	// if DefaultBoundedLocalRun is configured).
	verifyMetaAuthKindDenied = "denied"

	defaultVerifyReviewWindow      = 10 * time.Minute
	maxVerifyReviewWindow          = 15 * time.Minute
	defaultVerifyCoordinatorWindow = time.Duration(DefaultIdleTTLSeconds) * time.Second
	maxVerifyCoordinatorWindow     = 15 * time.Minute
)

var forbiddenUserVerifyAuthorityKeys = map[string]struct{}{
	"caller_meta":      {},
	"callermeta":       {},
	"auth_kind":        {},
	"authkind":         {},
	"root_swarm_id":    {},
	"rootswarmid":      {},
	"lease_id":         {},
	"leaseid":          {},
	"lease_generation": {},
	"leasegeneration":  {},
	"protocol_id":      {},
	"protocolid":       {},
	"worker_id":        {},
	"workerid":         {},
	"grant_digest":     {},
	"grantdigest":      {},
	"local_run_id":     {},
	"localrunid":       {},
	"authorized_by":    {},
	"authorizedby":     {},
	"run_expires_at":   {},
	"runexpiresat":     {},
	"profile_id":       {},
	"profileid":        {},
	"invocation_id":    {},
	"invocationid":     {},
	"priority_band":    {},
	"priorityband":     {},
}

// CheckForgedVerifyAuthorityArgs rejects any non-empty caller-supplied
// verification authority metadata keys (such as caller_meta, auth_kind,
// lease_id, local_run_id, run_expires_at, profile_id). Authority is derived
// strictly server-side from authenticated runtime credentials and live state.
func CheckForgedVerifyAuthorityArgs(args map[string]any) error {
	for k, v := range args {
		norm := strings.ToLower(strings.TrimSpace(k))
		if _, forbidden := forbiddenUserVerifyAuthorityKeys[norm]; !forbidden {
			continue
		}
		if isEmptyVerifyArgValue(v) {
			continue
		}
		return fmt.Errorf("%w: caller-supplied verification authority field %q is not permitted", contract.ErrAuthorityDenied, k)
	}
	return nil
}

func isEmptyVerifyArgValue(v any) bool {
	switch tv := v.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(tv) == ""
	case map[string]any:
		return len(tv) == 0
	case map[string]string:
		return len(tv) == 0
	case []any:
		return len(tv) == 0
	case []string:
		return len(tv) == 0
	default:
		return false
	}
}

// DeniedVerifyCallerMeta returns a server-generated fail-closed CallerMeta
// marker that prevents managed BuildBroker fallback to DefaultBoundedLocalRun
// while remaining inert on unmanaged legacy BuildBroker instances.
func DeniedVerifyCallerMeta() map[string]string {
	return map[string]string{
		VerifyMetaAuthKind: verifyMetaAuthKindDenied,
	}
}

// VerifyAuthorityRequest supplies server-authenticated runtime identity for
// deriving trusted BuildBroker CallerMeta. Callers MUST populate CallerConvID
// and ExecClaims strictly from verified transport/hook authentication and
// NEVER from unauthenticated user-supplied fields.
type VerifyAuthorityRequest struct {
	CallerConvID    string
	ExecClaims      *execauth.Claims
	ExplicitSwarmID string
	TaskName        string
	WorkspaceDir    string
	Now             time.Time
}

// VerifyAuthorityResult describes the server-derived BuildBroker CallerMeta
// and verification scope binding.
type VerifyAuthorityResult struct {
	Authorized  bool
	HardDeny    bool
	AuthKind    contract.ExecutionAuthKind
	CallerMeta  map[string]string
	SwarmID     string
	RootSwarmID string
	MemberName  string
	Role        string
	TaskName    string
	ExpiresAt   time.Time
}

// ResolveVerifyAuthority derives trusted BuildBroker CallerMeta strictly from
// authenticated runtime identity and live swarm lease/review state.
//
// Invariant at the state visibility boundary:
//   - Live membership, task lease generation/height, witness assignment,
//     review completion, workspace containment, and temporal ceilings are
//     evaluated atomically under the swarm aggregate's read lock at invocation.
//   - TTLs are never extended past authenticated token expiry, review window
//     anchors, swarm deadlines, or delegation grant expiries.
//   - HardDeny=true signals an explicit authority, staleness, or scope
//     violation that must fail closed immediately before invoking BuildBroker.
//   - Authorized=false with err==nil occurs only when no authenticated swarm
//     member identity exists and no swarm/task selector was supplied, letting
//     legacy unmanaged BuildBroker succeed while managed strict BuildBroker
//     fails closed on empty CallerMeta.
func (m *Manager) ResolveVerifyAuthority(req VerifyAuthorityRequest) (VerifyAuthorityResult, error) {
	now := req.Now.UTC()
	if now.IsZero() {
		now = m.verifyAuthorityNow()
	}

	callerConv := strings.TrimSpace(req.CallerConvID)
	explicitSwarm := strings.TrimSpace(req.ExplicitSwarmID)
	taskName := strings.TrimSpace(req.TaskName)
	wsDir := normalizeVerifyWorkspacePath(req.WorkspaceDir)

	if m == nil {
		if req.ExecClaims != nil || explicitSwarm != "" || taskName != "" {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: swarm manager unavailable", contract.ErrAuthorityDenied)
		}
		return VerifyAuthorityResult{}, nil
	}

	// Path 1: Cryptographically verified NC-2 member-scoped exec token.
	if req.ExecClaims != nil {
		claims := *req.ExecClaims
		if err := claims.Validate(); err != nil {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: invalid exec token claims: %v", contract.ErrAuthorityDenied, err)
		}
		exp := time.Unix(claims.ExpiresAt, 0).UTC()
		if !now.Before(exp) {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: exec token expired at %s", contract.ErrStaleAuthority, exp.Format(time.RFC3339Nano))
		}
		iat := time.Unix(claims.IssuedAt, 0).UTC()
		if now.Before(iat.Add(-execauth.DefaultClockSkew)) {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: exec token not yet valid", contract.ErrAuthorityDenied)
		}
		if explicitSwarm != "" && explicitSwarm != claims.SwarmID {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: exec token bound to swarm %q cannot verify in foreign swarm %q", contract.ErrAuthorityDenied, claims.SwarmID, explicitSwarm)
		}
		mem, err := m.VerifyExecMemberBinding(claims)
		if err != nil {
			if errors.Is(err, execauth.ErrTokenRevoked) || strings.Contains(err.Error(), "is not active") {
				return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: %v", contract.ErrStaleAuthority, err)
			}
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: %v", contract.ErrAuthorityDenied, err)
		}
		if callerConv != "" && callerConv != claims.ConversationID && callerConv != mem.ConversationID {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: caller conversation does not match exec token binding", contract.ErrAuthorityDenied)
		}
		return m.resolveVerifyAuthorityInSwarm(claims.SwarmID, claims.MemberName, claims.ConversationID, taskName, wsDir, exp, now)
	}

	// Path 2: No authenticated member identity (e.g. bare sidecar token).
	if callerConv == "" {
		if explicitSwarm != "" || taskName != "" {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: authenticated member identity is required for swarm/task verification", contract.ErrAuthorityDenied)
		}
		return VerifyAuthorityResult{}, nil
	}

	// Path 3: Server-verified conversation identity with explicit swarm target.
	if explicitSwarm != "" {
		return m.resolveVerifyAuthorityInSwarm(explicitSwarm, "", callerConv, taskName, wsDir, time.Time{}, now)
	}

	// Path 4: Server-verified conversation identity without explicit swarm_id.
	mems := m.MembershipsForConversation(callerConv)
	if len(mems) == 0 {
		if taskName != "" {
			return VerifyAuthorityResult{HardDeny: true}, fmt.Errorf("%w: caller is not enrolled in any swarm for task %q", contract.ErrAuthorityDenied, taskName)
		}
		return VerifyAuthorityResult{}, nil
	}

	var (
		firstSoftRes VerifyAuthorityResult
		firstSoftErr error
		firstHardRes VerifyAuthorityResult
		firstHardErr error
		hadActive    bool
	)
	for i := len(mems) - 1; i >= 0; i-- {
		cm := mems[i]
		res, err := m.resolveVerifyAuthorityInSwarm(cm.SwarmID, cm.MemberName, callerConv, taskName, wsDir, time.Time{}, now)
		if err == nil && res.Authorized {
			return res, nil
		}
		if err != nil {
			if !res.HardDeny {
				hadActive = true
				if firstSoftErr == nil {
					firstSoftRes, firstSoftErr = res, err
				}
			} else if firstHardErr == nil {
				firstHardRes, firstHardErr = res, err
			}
		}
	}
	if hadActive && firstSoftErr != nil && taskName == "" {
		return firstSoftRes, firstSoftErr
	}
	if firstHardErr != nil {
		return firstHardRes, firstHardErr
	}
	return firstSoftRes, firstSoftErr
}

func (m *Manager) verifyAuthorityNow() time.Time {
	if m != nil {
		if ctrl := m.TurnLoop(); ctrl != nil && ctrl.clk != nil {
			return ctrl.clk.NowUTC()
		}
		return m.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

func (m *Manager) verifyReviewWindow() time.Duration {
	w := defaultVerifyReviewWindow
	if m != nil && m.watchdog != nil {
		if wd := m.watchdog.LocalWitnessMaxReviewTimeout(); wd > 0 {
			w = wd
		}
	}
	if w <= 0 {
		w = defaultVerifyReviewWindow
	}
	if w > maxVerifyReviewWindow {
		w = maxVerifyReviewWindow
	}
	return w
}

func (m *Manager) effectiveMemberExecExpiry(swarmID string, mem *MemberRecord) (time.Time, bool) {
	if m == nil || mem == nil {
		return time.Time{}, false
	}
	var persisted, envelope time.Time
	if mem.ExecTokenExpiresAt != nil && !mem.ExecTokenExpiresAt.IsZero() {
		persisted = mem.ExecTokenExpiresAt.UTC()
	}
	if env, ok := m.ExecAuthEnvelope(swarmID, mem.Name); ok && !env.ExpiresAt.IsZero() {
		envelope = env.ExpiresAt.UTC()
	}
	best := earliestTime(persisted, envelope)
	return best, !best.IsZero()
}

func (m *Manager) resolveVerifyAuthorityInSwarm(
	swarmID, memberName, callerConv, taskName, wsDir string,
	credExpiry, now time.Time,
) (VerifyAuthorityResult, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID}, fmt.Errorf("%w: swarm %q unavailable", contract.ErrAuthorityDenied, swarmID)
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()

	if !ls.aggregate.Hydrated() {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID}, fmt.Errorf("%w: swarm %q is not hydrated", contract.ErrAuthorityDenied, swarmID)
	}
	if st := ls.aggregate.Status(); st != SwarmStatusActive {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID}, fmt.Errorf("%w: swarm %q is not active (status=%s)", contract.ErrStaleAuthority, swarmID, st)
	}

	var mem *MemberRecord
	if memberName != "" {
		mem = ls.aggregate.Member(memberName)
	} else {
		for _, cand := range ls.aggregate.Members() {
			if cand != nil && cand.ConversationID == callerConv {
				mem = cand
				break
			}
		}
	}
	if mem == nil {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID}, fmt.Errorf("%w: caller is not an enrolled member of swarm %q", contract.ErrAuthorityDenied, swarmID)
	}
	if mem.State == MemberStateKilled {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID, MemberName: mem.Name, Role: mem.Role},
			fmt.Errorf("%w: member @%s in swarm %q is killed", contract.ErrAuthorityDenied, mem.Name, swarmID)
	}

	// Enforce the strictest (earliest) persisted/in-memory exec credential
	// expiry ceiling across all transports; never extend TTL or fail open.
	if exp, ok := m.effectiveMemberExecExpiry(swarmID, mem); ok {
		credExpiry = earliestTime(credExpiry, exp)
	}
	if !credExpiry.IsZero() && !now.Before(credExpiry) {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID, MemberName: mem.Name, Role: mem.Role},
			fmt.Errorf("%w: exec credential for @%s in swarm %q expired at %s", contract.ErrStaleAuthority, mem.Name, swarmID, credExpiry.Format(time.RFC3339Nano))
	}

	swarmDeadline := effectiveSwarmDeadline(&ls.aggregate)
	if !swarmDeadline.IsZero() && !now.Before(swarmDeadline) {
		return VerifyAuthorityResult{HardDeny: true, SwarmID: swarmID, MemberName: mem.Name, Role: mem.Role},
			fmt.Errorf("%w: swarm %q deadline expired at %s", contract.ErrStaleAuthority, swarmID, swarmDeadline.Format(time.RFC3339Nano))
	}

	rootSwarmID := swarmID
	if lin := ls.aggregate.Lineage(); lin != nil && strings.TrimSpace(lin.RootSwarmID) != "" {
		rootSwarmID = strings.TrimSpace(lin.RootSwarmID)
	}

	switch mem.Role {
	case RoleVerifier:
		return m.resolveVerifierAuthorityLocked(&ls.aggregate, rootSwarmID, mem, taskName, wsDir, credExpiry, swarmDeadline, now)
	case RoleCoordinator:
		return m.resolveCoordinatorAuthorityLocked(&ls.aggregate, rootSwarmID, mem, taskName, wsDir, credExpiry, swarmDeadline, now)
	default:
		return m.resolveWorkerLeaseAuthorityLocked(&ls.aggregate, rootSwarmID, mem, taskName, wsDir)
	}
}

func (m *Manager) resolveWorkerLeaseAuthorityLocked(
	agg *lifecycle.Aggregate,
	rootSwarmID string,
	mem *MemberRecord,
	taskName, wsDir string,
) (VerifyAuthorityResult, error) {
	swarmID := agg.SwarmID()
	base := VerifyAuthorityResult{
		SwarmID:     swarmID,
		RootSwarmID: rootSwarmID,
		MemberName:  mem.Name,
		Role:        mem.Role,
	}

	// Enforce member/swarm workspace containment before authorizing or soft-denying.
	if err := checkWorkspaceScope(agg, mem, nil, wsDir); err != nil {
		base.HardDeny = true
		return base, err
	}

	var matched *TaskRecord
	if taskName != "" {
		t := lookupAggregateTask(agg, taskName)
		if t == nil {
			base.HardDeny = true
			return base, fmt.Errorf("%w: task %q not found in swarm %q", contract.ErrAuthorityDenied, taskName, swarmID)
		}
		if t.Assignee != mem.Name {
			base.HardDeny = true
			return base, fmt.Errorf("%w: task %q in swarm %q is not leased to @%s", contract.ErrAuthorityDenied, t.Name, swarmID, mem.Name)
		}
		if err := validateActiveTaskLease(agg, mem, t); err != nil {
			base.HardDeny = true
			return base, err
		}
		matched = t
	} else {
		var expiredErr error
		for _, t := range orderedAggregateTasks(agg) {
			if t == nil || t.Assignee != mem.Name || t.Status != TaskStatusActive {
				continue
			}
			err := validateActiveTaskLease(agg, mem, t)
			if err == nil {
				matched = t
				break
			}
			if errors.Is(err, contract.ErrStaleAuthority) && expiredErr == nil {
				expiredErr = err
			}
		}
		if matched == nil {
			if expiredErr != nil {
				base.HardDeny = true
				return base, expiredErr
			}
			// Enrolled non-worker roles without an active task lease always hard-deny.
			if mem.Role != RoleWorker {
				base.HardDeny = true
			}
			return base, fmt.Errorf("%w: member @%s has no active task lease in swarm %q", contract.ErrAuthorityDenied, mem.Name, swarmID)
		}
	}

	leaseID := strings.TrimSpace(matched.Lease.RequestID)
	if leaseID == "" {
		leaseID = fmt.Sprintf("lease-%s-g%d", matched.TaskID, matched.Lease.Generation)
	}
	grantDigest := computeVerifyLeaseGrantDigest(
		rootSwarmID,
		swarmID,
		matched.Lease.GoalID,
		matched.TaskID,
		matched.Lease.ProtocolID,
		leaseID,
		matched.Lease.Generation,
		matched.Lease.WorkerID,
		mem.Name,
	)

	meta := map[string]string{
		VerifyMetaAuthKind:        string(contract.AuthTaskLease),
		VerifyMetaRootSwarmID:     rootSwarmID,
		VerifyMetaSwarmID:         swarmID,
		VerifyMetaTaskID:          matched.TaskID,
		VerifyMetaLeaseID:         leaseID,
		VerifyMetaLeaseGeneration: strconv.FormatUint(matched.Lease.Generation, 10),
		VerifyMetaProtocolID:      matched.Lease.ProtocolID,
		VerifyMetaWorkerID:        matched.Lease.WorkerID,
		VerifyMetaGrantDigest:     grantDigest,
	}
	base.Authorized = true
	base.AuthKind = contract.AuthTaskLease
	base.CallerMeta = meta
	base.TaskName = matched.Name
	return base, nil
}

func (m *Manager) resolveVerifierAuthorityLocked(
	agg *lifecycle.Aggregate,
	rootSwarmID string,
	mem *MemberRecord,
	taskName, wsDir string,
	credExpiry, swarmDeadline, now time.Time,
) (VerifyAuthorityResult, error) {
	swarmID := agg.SwarmID()
	reviewWindow := m.verifyReviewWindow()
	base := VerifyAuthorityResult{
		SwarmID:     swarmID,
		RootSwarmID: rootSwarmID,
		MemberName:  mem.Name,
		Role:        mem.Role,
	}

	var matched *TaskRecord
	var expiresAt time.Time

	if taskName != "" {
		t := lookupAggregateTask(agg, taskName)
		if t == nil {
			base.HardDeny = true
			return base, fmt.Errorf("%w: task %q not found in swarm %q", contract.ErrAuthorityDenied, taskName, swarmID)
		}
		if err := validateVerifierTaskEligibility(agg, mem, t); err != nil {
			base.HardDeny = true
			return base, err
		}
		exp, err := computeVerifierReviewExpiry(t, reviewWindow, credExpiry, swarmDeadline, now)
		if err != nil {
			base.HardDeny = true
			return base, err
		}
		matched = t
		expiresAt = exp
	} else {
		var expiredErr error
		var scopeErr error
		for _, t := range orderedAggregateTasks(agg) {
			if t == nil {
				continue
			}
			if err := validateVerifierTaskEligibility(agg, mem, t); err != nil {
				continue
			}
			exp, err := computeVerifierReviewExpiry(t, reviewWindow, credExpiry, swarmDeadline, now)
			if err != nil {
				if expiredErr == nil {
					expiredErr = err
				}
				continue
			}
			if err := checkWorkspaceScope(agg, mem, t, wsDir); err != nil {
				if scopeErr == nil {
					scopeErr = err
				}
				continue
			}
			matched = t
			expiresAt = exp
			break
		}
		if matched == nil {
			if scopeErr != nil {
				base.HardDeny = true
				return base, scopeErr
			}
			if err := checkWorkspaceScope(agg, mem, nil, wsDir); err != nil {
				base.HardDeny = true
				return base, err
			}
			if expiredErr != nil {
				base.HardDeny = true
				return base, expiredErr
			}
			return base, fmt.Errorf("%w: verifier @%s has no pending witness review in swarm %q", contract.ErrAuthorityDenied, mem.Name, swarmID)
		}
	}

	if taskName != "" {
		if err := checkWorkspaceScope(agg, mem, matched, wsDir); err != nil {
			base.HardDeny = true
			return base, err
		}
	}

	localRunID := computeVerifyLocalRunID("review", swarmID, matched.Name, matched.Generation, mem.Name)
	authorizedBy := fmt.Sprintf("swarm-witness:%s:%s:%s:g%d", swarmID, mem.Name, matched.Name, matched.Generation)
	meta := map[string]string{
		VerifyMetaAuthKind:     string(contract.AuthBoundedLocalRun),
		VerifyMetaRootSwarmID:  rootSwarmID,
		VerifyMetaLocalRunID:   localRunID,
		VerifyMetaAuthorizedBy: authorizedBy,
		VerifyMetaRunExpiresAt: expiresAt.UTC().Format(time.RFC3339Nano),
	}
	base.Authorized = true
	base.AuthKind = contract.AuthBoundedLocalRun
	base.CallerMeta = meta
	base.TaskName = matched.Name
	base.ExpiresAt = expiresAt.UTC()
	return base, nil
}

func (m *Manager) resolveCoordinatorAuthorityLocked(
	agg *lifecycle.Aggregate,
	rootSwarmID string,
	mem *MemberRecord,
	taskName, wsDir string,
	credExpiry, swarmDeadline, now time.Time,
) (VerifyAuthorityResult, error) {
	swarmID := agg.SwarmID()
	base := VerifyAuthorityResult{
		SwarmID:     swarmID,
		RootSwarmID: rootSwarmID,
		MemberName:  mem.Name,
		Role:        mem.Role,
	}

	if taskName != "" {
		t := lookupAggregateTask(agg, taskName)
		if t == nil {
			base.HardDeny = true
			return base, fmt.Errorf("%w: task %q not found in swarm %q", contract.ErrAuthorityDenied, taskName, swarmID)
		}
		base.TaskName = t.Name
	}

	if err := checkWorkspaceScope(agg, mem, nil, wsDir); err != nil {
		base.HardDeny = true
		return base, err
	}

	anchor := agg.UpdatedAt().UTC()
	if anchor.IsZero() {
		anchor = agg.CreatedAt().UTC()
	}
	if anchor.IsZero() {
		base.HardDeny = true
		return base, fmt.Errorf("%w: swarm %q lacks timestamp anchor for bounded verification", contract.ErrStaleAuthority, swarmID)
	}
	window := coordinatorVerifyWindow(agg)
	expiresAt := earliestTime(anchor.Add(window), credExpiry, swarmDeadline)
	if expiresAt.IsZero() || !now.Before(expiresAt) {
		base.HardDeny = true
		return base, fmt.Errorf("%w: coordinator verification window for swarm %q expired at %s", contract.ErrStaleAuthority, swarmID, expiresAt.Format(time.RFC3339Nano))
	}

	localRunID := computeVerifyLocalRunID("coordinator", swarmID, base.TaskName, agg.Height(), mem.Name)
	authorizedBy := fmt.Sprintf("swarm-coordinator:%s:%s", swarmID, mem.Name)
	meta := map[string]string{
		VerifyMetaAuthKind:     string(contract.AuthBoundedLocalRun),
		VerifyMetaRootSwarmID:  rootSwarmID,
		VerifyMetaLocalRunID:   localRunID,
		VerifyMetaAuthorizedBy: authorizedBy,
		VerifyMetaRunExpiresAt: expiresAt.UTC().Format(time.RFC3339Nano),
	}
	base.Authorized = true
	base.AuthKind = contract.AuthBoundedLocalRun
	base.CallerMeta = meta
	base.ExpiresAt = expiresAt.UTC()
	return base, nil
}

func validateActiveTaskLease(agg *lifecycle.Aggregate, mem *MemberRecord, t *TaskRecord) error {
	swarmID := agg.SwarmID()
	if t.Status != TaskStatusActive {
		return fmt.Errorf("%w: task %q in swarm %q is not active (status=%s)", contract.ErrStaleAuthority, t.Name, swarmID, t.Status)
	}
	if t.Lease == nil || t.Generation == 0 || strings.TrimSpace(t.TaskID) == "" || strings.TrimSpace(t.ProtocolID) == "" {
		return fmt.Errorf("%w: task %q in swarm %q has no valid task lease", contract.ErrStaleAuthority, t.Name, swarmID)
	}
	if t.Lease.TaskID != t.TaskID || t.Lease.ProtocolID != t.ProtocolID || t.Lease.Generation != t.Generation {
		return fmt.Errorf("%w: task %q lease metadata mismatch in swarm %q", contract.ErrStaleAuthority, t.Name, swarmID)
	}
	if strings.TrimSpace(t.Lease.WorkerID) == "" || (strings.TrimSpace(mem.PublicID) != "" && t.Lease.WorkerID != mem.PublicID) {
		return fmt.Errorf("%w: task %q lease worker identity mismatch for @%s", contract.ErrAuthorityDenied, t.Name, mem.Name)
	}
	if goalID := strings.TrimSpace(agg.NexumGoalID()); goalID != "" && t.Lease.GoalID != goalID {
		return fmt.Errorf("%w: task %q lease goal mismatch in swarm %q", contract.ErrStaleAuthority, t.Name, swarmID)
	}
	if t.Lease.LeaseUntilHeight > 0 && agg.Height() >= t.Lease.LeaseUntilHeight {
		return fmt.Errorf("%w: task %q lease expired at height %d (current=%d)", contract.ErrStaleAuthority, t.Name, t.Lease.LeaseUntilHeight, agg.Height())
	}
	return nil
}

func validateVerifierTaskEligibility(agg *lifecycle.Aggregate, mem *MemberRecord, t *TaskRecord) error {
	swarmID := agg.SwarmID()
	if t.Status != TaskStatusReported && t.Status != TaskStatusReviewed {
		return fmt.Errorf("%w: task %q in swarm %q is not awaiting witness review (status=%s)", contract.ErrAuthorityDenied, t.Name, swarmID, t.Status)
	}
	if t.Assignee == mem.Name {
		return fmt.Errorf("%w: member @%s cannot witness own task %q", contract.ErrAuthorityDenied, mem.Name, t.Name)
	}
	if assignee := agg.Member(t.Assignee); assignee != nil && agg.AreConversationsForkTainted(mem.ConversationID, assignee.ConversationID) {
		return fmt.Errorf("%w: verifier @%s is fork-tainted with assignee @%s on task %q", contract.ErrAuthorityDenied, mem.Name, t.Assignee, t.Name)
	}
	if len(t.RequiredWitnesses) > 0 && !slices.Contains(t.RequiredWitnesses, mem.Name) {
		return fmt.Errorf("%w: verifier @%s is not assigned to witness task %q", contract.ErrAuthorityDenied, mem.Name, t.Name)
	}
	if verifyMemberReviewedTask(t, mem.Name) {
		return fmt.Errorf("%w: verifier @%s already submitted review for task %q generation %d", contract.ErrStaleAuthority, mem.Name, t.Name, t.Generation)
	}
	return nil
}

func verifyMemberReviewedTask(t *TaskRecord, memberName string) bool {
	if t == nil {
		return false
	}
	for _, r := range t.Reviews {
		if r.Witness == memberName {
			return true
		}
	}
	return false
}

func computeVerifierReviewExpiry(t *TaskRecord, reviewWindow time.Duration, credExpiry, swarmDeadline, now time.Time) (time.Time, error) {
	var anchor time.Time
	if t.ReportedAt != nil && !t.ReportedAt.IsZero() {
		anchor = t.ReportedAt.UTC()
	} else if !t.UpdatedAt.IsZero() {
		anchor = t.UpdatedAt.UTC()
	}
	if anchor.IsZero() {
		return time.Time{}, fmt.Errorf("%w: task %q lacks report timestamp for bounded witness verification", contract.ErrStaleAuthority, t.Name)
	}
	expiresAt := earliestTime(anchor.Add(reviewWindow), credExpiry, swarmDeadline)
	if expiresAt.IsZero() || !now.Before(expiresAt) {
		return time.Time{}, fmt.Errorf("%w: witness review authorization for task %q expired at %s", contract.ErrStaleAuthority, t.Name, expiresAt.Format(time.RFC3339Nano))
	}
	return expiresAt.UTC(), nil
}

func coordinatorVerifyWindow(agg *lifecycle.Aggregate) time.Duration {
	sec := 0
	if b := agg.Budget(); b != nil && b.IdleTTLSeconds > 0 {
		sec = b.IdleTTLSeconds
	} else if r := agg.Recursion(); r != nil && r.IdleTTLSeconds > 0 {
		sec = r.IdleTTLSeconds
	}
	var w time.Duration
	if sec > 0 {
		w = time.Duration(sec) * time.Second
	} else {
		w = defaultVerifyCoordinatorWindow
	}
	if w > maxVerifyCoordinatorWindow {
		w = maxVerifyCoordinatorWindow
	}
	return w
}

func effectiveSwarmDeadline(agg *lifecycle.Aggregate) time.Time {
	var best time.Time
	consider := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return
		}
		if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			u := parsed.UTC()
			if best.IsZero() || u.Before(best) {
				best = u
			}
		} else if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
			u := parsed.UTC()
			if best.IsZero() || u.Before(best) {
				best = u
			}
		}
	}
	if b := agg.Budget(); b != nil {
		consider(b.DeadlineAtUTC)
	}
	if lin := agg.Lineage(); lin != nil {
		if lin.DelegationGrant != nil {
			consider(lin.DelegationGrant.ExpiresAtUTC)
		}
		for i := range lin.GrantChain {
			consider(lin.GrantChain[i].ExpiresAtUTC)
		}
	}
	return best
}

func earliestTime(candidates ...time.Time) time.Time {
	var best time.Time
	for _, c := range candidates {
		if c.IsZero() {
			continue
		}
		u := c.UTC()
		if best.IsZero() || u.Before(best) {
			best = u
		}
	}
	return best
}

func lookupAggregateTask(agg *lifecycle.Aggregate, rawName string) *TaskRecord {
	if agg == nil {
		return nil
	}
	if t := agg.Task(strings.TrimSpace(rawName)); t != nil {
		return t
	}
	if clean := sanitizeName(rawName); clean != "" && clean != rawName {
		return agg.Task(clean)
	}
	return nil
}

func orderedAggregateTasks(agg *lifecycle.Aggregate) []*TaskRecord {
	tasks := agg.Tasks()
	if len(tasks) == 0 {
		return nil
	}
	order := agg.TaskOrder()
	seen := make(map[string]struct{}, len(tasks))
	out := make([]*TaskRecord, 0, len(tasks))
	for _, name := range order {
		if t := tasks[name]; t != nil {
			out = append(out, t)
			seen[name] = struct{}{}
		}
	}
	if len(out) < len(tasks) {
		extra := make([]string, 0, len(tasks)-len(out))
		for name := range tasks {
			if _, ok := seen[name]; !ok {
				extra = append(extra, name)
			}
		}
		slices.Sort(extra)
		for _, name := range extra {
			out = append(out, tasks[name])
		}
	}
	return out
}

func checkWorkspaceScope(agg *lifecycle.Aggregate, mem *MemberRecord, reviewTask *TaskRecord, wsDir string) error {
	if wsDir == "" {
		return nil
	}
	roots := permittedVerifyWorkspaceRoots(agg, mem, reviewTask)
	if len(roots) == 0 {
		return nil
	}
	wsClean := canonicalVerifyPath(wsDir)
	for _, root := range roots {
		if verifyPathWithin(root, wsClean) {
			return nil
		}
	}
	return fmt.Errorf("%w: workspace %q is outside member @%s permitted swarm workspace scope", contract.ErrAuthorityDenied, wsDir, mem.Name)
}

func permittedVerifyWorkspaceRoots(agg *lifecycle.Aggregate, mem *MemberRecord, reviewTask *TaskRecord) []string {
	if mem != nil && mem.Worktree != nil && strings.TrimSpace(mem.Worktree.Path) != "" {
		p := normalizeVerifyWorkspacePath(mem.Worktree.Path)
		if p != "" {
			return []string{canonicalVerifyPath(p)}
		}
	}
	var roots []string
	for _, uri := range agg.WorkspaceURIs() {
		if p := normalizeVerifyWorkspacePath(uri); p != "" {
			roots = append(roots, canonicalVerifyPath(p))
		}
	}
	// A read-only verifier without its own worktree may also verify the specific
	// assigned task's worktree directory without broadening access to peer worktrees.
	if mem != nil && mem.Role == RoleVerifier && reviewTask != nil && reviewTask.Assignee != "" {
		if assignee := agg.Member(reviewTask.Assignee); assignee != nil && assignee.Worktree != nil && strings.TrimSpace(assignee.Worktree.Path) != "" {
			if p := normalizeVerifyWorkspacePath(assignee.Worktree.Path); p != "" {
				roots = append(roots, canonicalVerifyPath(p))
			}
		}
	}
	return roots
}

func normalizeVerifyWorkspacePath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return filepath.Clean(u.Path)
		}
		return filepath.Clean(strings.TrimPrefix(s, "file://"))
	}
	return filepath.Clean(s)
}

func canonicalVerifyPath(p string) string {
	clean := filepath.Clean(p)
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	if eval, err := filepath.EvalSymlinks(clean); err == nil {
		return eval
	}
	return clean
}

func verifyPathWithin(root, candidate string) bool {
	if root == "" || candidate == "" {
		return false
	}
	if root == candidate {
		return true
	}
	if strings.HasSuffix(root, string(filepath.Separator)) {
		return strings.HasPrefix(candidate, root)
	}
	return strings.HasPrefix(candidate, root+string(filepath.Separator))
}

func computeVerifyLeaseGrantDigest(rootSwarmID, swarmID, goalID, taskID, protocolID, leaseID string, gen uint64, workerID, memberName string) string {
	h := sha256.New()
	writePart := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writePart("nectere/verify-task-lease-grant/v1")
	writePart(rootSwarmID)
	writePart(swarmID)
	writePart(goalID)
	writePart(taskID)
	writePart(protocolID)
	writePart(leaseID)
	writePart(strconv.FormatUint(gen, 10))
	writePart(workerID)
	writePart(memberName)
	return hex.EncodeToString(h.Sum(nil))
}

func computeVerifyLocalRunID(kind, swarmID, taskName string, gen uint64, memberName string) string {
	h := sha256.New()
	writePart := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writePart("nectere/verify-bounded-local-run/v1")
	writePart(kind)
	writePart(swarmID)
	writePart(taskName)
	writePart(strconv.FormatUint(gen, 10))
	writePart(memberName)
	sum := hex.EncodeToString(h.Sum(nil))
	return fmt.Sprintf("verify-%s-%s", kind, sum[:24])
}
