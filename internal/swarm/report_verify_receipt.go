package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker/speculumattest"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

const (
	// VerifyReceiptSlotName is the server-generated content-addressed artifact slot
	// carrying the Ed25519-signed BuildBroker ExecutionReceipt attached on ReportWork.
	VerifyReceiptSlotName = "verify_receipt"

	// VerifyReceiptMediaType is the MIME type for ReportVerifyReceipt JSON payloads.
	VerifyReceiptMediaType = "application/vnd.nectere.verify-receipt+json"

	// ReportVerifyReceiptSchema is the versioned schema identifier for auto-verify receipts.
	ReportVerifyReceiptSchema = "nectere/report-verify-receipt/v1"

	// AutoVerifyOnReportEnv controls engine-side BuildBroker auto-verification on ReportWork.
	// Enabled by default whenever a BuildBroker is attached; set to "0" to disable,
	// or "vet" to run go vet instead of go test -count=1 -short.
	AutoVerifyOnReportEnv = "NECTERE_AUTO_VERIFY_ON_REPORT"

	// AutoVerifyTimeoutSecEnv optionally bounds auto-verification timeout in seconds [5..300].
	AutoVerifyTimeoutSecEnv = "NECTERE_AUTO_VERIFY_TIMEOUT_SEC"

	defaultAutoVerifyTimeout = 60 * time.Second
	minAutoVerifyTimeout     = 5 * time.Second
	maxAutoVerifyTimeout     = 300 * time.Second
	maxAutoVerifyPackages    = 8
)

var (
	managerBuildBrokersMu sync.RWMutex
	managerBuildBrokers   = make(map[weak.Pointer[Manager]]*buildbroker.Broker)
)

func cleanupManagerBuildBroker(key weak.Pointer[Manager]) {
	managerBuildBrokersMu.Lock()
	delete(managerBuildBrokers, key)
	managerBuildBrokersMu.Unlock()
}

// SetBuildBroker attaches or clears the Phase 0B single-flight BuildBroker used
// for zero-LLM-token auto-verification receipts on ReportWork.
func (m *Manager) SetBuildBroker(b *buildbroker.Broker) {
	if m == nil {
		return
	}
	key := weak.Make(m)
	managerBuildBrokersMu.Lock()
	if b == nil {
		delete(managerBuildBrokers, key)
		managerBuildBrokersMu.Unlock()
		return
	}
	_, existed := managerBuildBrokers[key]
	managerBuildBrokers[key] = b
	managerBuildBrokersMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, cleanupManagerBuildBroker, key)
	}
}

// BuildBroker returns the Phase 0B BuildBroker attached to this Manager, or nil.
func (m *Manager) BuildBroker() *buildbroker.Broker {
	if m == nil {
		return nil
	}
	key := weak.Make(m)
	managerBuildBrokersMu.RLock()
	b := managerBuildBrokers[key]
	managerBuildBrokersMu.RUnlock()
	return b
}

// ReportVerifyReceipt is the content-addressed JSON evidence record attached to
// TaskTerminalBindingV3.Manifest (slot="verify_receipt") so cross-family
// witnesses share one verified zero-LLM-token BuildBroker execution receipt.
type ReportVerifyReceipt struct {
	SchemaVersion      string                                `json:"schema_version"`
	TaskName           string                                `json:"task_name"`
	Generation         uint64                                `json:"generation"`
	Packages           []string                              `json:"packages"`
	Status             string                                `json:"status"` // "pass" | "fail"
	ExitCode           int                                   `json:"exit_code"`
	DurationMs         int64                                 `json:"duration_ms"`
	CacheKey           string                                `json:"cache_key,omitempty"`
	CacheHit           bool                                  `json:"cache_hit"`
	Coalesced          bool                                  `json:"coalesced"`
	BrokerPublicKeyHex string                                `json:"broker_public_key_hex"`
	ReceiptDigest      string                                `json:"receipt_digest"`
	Summary            string                                `json:"summary"`
	Receipt            buildbroker.ExecutionReceipt          `json:"receipt"`
	SpeculumEnvelope   *speculum.ExtendedAttestationEnvelope `json:"speculum_envelope,omitempty"`
	SpeculumDigest     string                                `json:"speculum_digest,omitempty"`
	SpeculumVerdict    string                                `json:"speculum_verdict,omitempty"`
	SpeculumPublicKey  *nex.Public                           `json:"speculum_public_key,omitempty"`
	SpeculumReason     string                                `json:"speculum_reason,omitempty"`
}

// ParseReportVerifyReceipt decodes a stored verify_receipt artifact payload.
func ParseReportVerifyReceipt(raw []byte) (ReportVerifyReceipt, error) {
	var att ReportVerifyReceipt
	if err := json.Unmarshal(raw, &att); err != nil {
		return ReportVerifyReceipt{}, fmt.Errorf("decode verify_receipt: %w", err)
	}
	if att.SchemaVersion != ReportVerifyReceiptSchema {
		return ReportVerifyReceipt{}, fmt.Errorf("unexpected verify_receipt schema %q", att.SchemaVersion)
	}
	return att, nil
}

// VerifyReportReceipt verifies the embedded Ed25519 BuildBroker signature and
// ReceiptDigest offline using BrokerPublicKeyHex.
func VerifyReportReceipt(att ReportVerifyReceipt) error {
	if att.SchemaVersion != ReportVerifyReceiptSchema {
		return fmt.Errorf("unexpected verify_receipt schema %q", att.SchemaVersion)
	}
	pubKey, err := hex.DecodeString(strings.TrimSpace(att.BrokerPublicKeyHex))
	if err != nil {
		return fmt.Errorf("decode broker_public_key_hex: %w", err)
	}
	if err := buildbroker.VerifyExecutionReceipt(att.Receipt, pubKey); err != nil {
		return err
	}
	wantDigest := nex.Hash(att.Receipt)
	if att.ReceiptDigest != "" && att.ReceiptDigest != wantDigest {
		return fmt.Errorf("verify_receipt digest mismatch: got %q want %q", att.ReceiptDigest, wantDigest)
	}
	if att.SpeculumVerdict == speculumattest.VerdictAttested && att.SpeculumEnvelope == nil {
		return errors.New("verify_receipt: speculum_verdict is attested but speculum_envelope is missing")
	}
	if att.SpeculumEnvelope != nil {
		if att.SpeculumPublicKey == nil {
			return errors.New("verify_receipt: speculum_envelope present without speculum_public_key")
		}
		if _, _, err := speculum.VerifyExtendedAttestation(att.SpeculumEnvelope, *att.SpeculumPublicKey); err != nil {
			return fmt.Errorf("verify_receipt: Speculum VerifyExtendedAttestation failed: %w", err)
		}
		if att.SpeculumDigest != "" {
			if rawEnv, mErr := json.Marshal(att.SpeculumEnvelope); mErr == nil {
				sum := sha256.Sum256(rawEnv)
				wantSpecDigest := hex.EncodeToString(sum[:])
				if att.SpeculumDigest != wantSpecDigest {
					return fmt.Errorf("verify_receipt: speculum_digest mismatch: got %q want %q", att.SpeculumDigest, wantSpecDigest)
				}
			}
		}
	}
	return nil
}

func autoVerifyOnReportMode() (enabled bool, vetOnly bool) {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(AutoVerifyOnReportEnv)))
	switch raw {
	case "0", "false", "off":
		return false, false
	case "vet":
		return true, true
	default:
		return true, false
	}
}

func autoVerifyTimeout() time.Duration {
	raw := strings.TrimSpace(os.Getenv(AutoVerifyTimeoutSecEnv))
	if raw == "" {
		return defaultAutoVerifyTimeout
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return defaultAutoVerifyTimeout
	}
	d := time.Duration(sec) * time.Second
	if d < minAutoVerifyTimeout {
		return minAutoVerifyTimeout
	}
	if d > maxAutoVerifyTimeout {
		return maxAutoVerifyTimeout
	}
	return d
}

func resolveWorkspaceRootURI(raw string) string {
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

func resolveTaskWorkspaceAndBaseRefLocked(ls *liveSwarm, mem *MemberRecord) (wsRoot, baseRef string) {
	if mem != nil && mem.Worktree != nil && strings.TrimSpace(mem.Worktree.Path) != "" {
		return resolveWorkspaceRootURI(mem.Worktree.Path),
			firstNonEmptyStr(strings.TrimSpace(mem.Worktree.SnapshotParent), strings.TrimSpace(mem.Worktree.BaseCommit))
	}
	if ls != nil {
		if uris := ls.aggregate.WorkspaceURIs(); len(uris) > 0 {
			return resolveWorkspaceRootURI(uris[0]), ""
		}
	}
	return "", ""
}

func cleanRelativeOwnedPath(raw string) (string, bool) {
	p := strings.TrimSpace(strings.ReplaceAll(raw, `\`, "/"))
	if p == "" || strings.IndexByte(p, 0) >= 0 {
		return "", false
	}
	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}
	p = strings.TrimSuffix(p, "/")
	if p == "" || p == "." {
		return ".", true
	}
	if strings.HasPrefix(p, "/") || strings.HasPrefix(p, "-") || filepath.IsAbs(p) {
		return "", false
	}
	if len(p) >= 2 && p[1] == ':' {
		return "", false
	}
	clean := path.Clean(p)
	if clean == ".." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "/../") || strings.HasSuffix(clean, "/..") {
		return "", false
	}
	return clean, true
}

func dirHasGoFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
			return true
		}
	}
	return false
}

// affectedGoPackages derives a sorted, deduplicated, bounded list of Go package
// patterns (e.g. "./internal/swarm", ".") from a task's owned_paths.
func affectedGoPackages(wsRoot string, ownedPaths []string) []string {
	if len(ownedPaths) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(ownedPaths))
	var pkgs []string
	addPkg := func(dir string) {
		pkg := "."
		if dir != "" && dir != "." {
			pkg = "./" + dir
		}
		if !seen[pkg] {
			seen[pkg] = true
			pkgs = append(pkgs, pkg)
		}
	}
	for _, raw := range ownedPaths {
		trimmed := strings.TrimSpace(strings.ReplaceAll(raw, `\`, "/"))
		isGlob := false
		for _, suffix := range []string{"/**/*", "/**", "/...", "/*"} {
			if strings.HasSuffix(trimmed, suffix) {
				trimmed = strings.TrimSuffix(trimmed, suffix)
				isGlob = true
				break
			}
		}
		if trimmed == "**" || trimmed == "..." || trimmed == "*" {
			trimmed = "."
			isGlob = true
		}
		clean, ok := cleanRelativeOwnedPath(trimmed)
		if !ok {
			continue
		}
		if strings.HasSuffix(clean, ".go") {
			addPkg(path.Dir(clean))
			continue
		}
		if wsRoot == "" {
			continue
		}
		candidateDir := wsRoot
		if clean != "." {
			candidateDir = filepath.Join(wsRoot, filepath.FromSlash(clean))
		}
		if isGlob || dirHasGoFiles(candidateDir) {
			if dirHasGoFiles(candidateDir) {
				addPkg(clean)
			}
		}
	}
	if len(pkgs) == 0 {
		return nil
	}
	slices.Sort(pkgs)
	if len(pkgs) > maxAutoVerifyPackages {
		pkgs = pkgs[:maxAutoVerifyPackages]
	}
	return pkgs
}

func buildAutoVerifyArgv(pkgs []string, vetOnly bool) []string {
	if vetOnly {
		out := make([]string, 0, 2+len(pkgs))
		out = append(out, "go", "vet")
		return append(out, pkgs...)
	}
	out := make([]string, 0, 4+len(pkgs))
	out = append(out, "go", "test", "-count=1", "-short")
	return append(out, pkgs...)
}

// internalTaskLeaseVerifyAuthority holds trusted server-derived task-lease
// verification authority for internal Manager-initiated BuildBroker callers
// (auto-verify on ReportWork and watchdog package-build recovery probes).
type internalTaskLeaseVerifyAuthority struct {
	SwarmID        string
	RootSwarmID    string
	TaskName       string
	Generation     uint64
	Assignee       string
	AssigneeConvID string
	Enrollment     lifecycle.EnrollmentObservation
	GrantDigest    string
	CallerMeta     map[string]string
	Deadline       time.Time
}

func isVerifyAuthorityFailure(err error) bool {
	return errors.Is(err, contract.ErrAuthorityDenied) || errors.Is(err, contract.ErrStaleAuthority)
}

func (m *Manager) verifyExecMemberClaims(swarmID string, mem *MemberRecord, now time.Time) (*execauth.Claims, time.Time, error) {
	if m == nil || mem == nil || mem.Transport != TransportExec {
		return nil, time.Time{}, nil
	}
	k := execEnvelopeMapKey(swarmID, normalizeMemberName(mem.Name))
	m.execAuthMu.RLock()
	iss := m.execAuth
	env, hasEnv := m.execEnvelopes[k]
	m.execAuthMu.RUnlock()
	if iss == nil {
		return nil, time.Time{}, fmt.Errorf("%w: executable member @%s in swarm %q has no active exec auth issuer", contract.ErrStaleAuthority, mem.Name, swarmID)
	}
	if !hasEnv || strings.TrimSpace(env.ExecToken) == "" {
		return nil, time.Time{}, fmt.Errorf("%w: executable member @%s in swarm %q has no active exec credential", contract.ErrStaleAuthority, mem.Name, swarmID)
	}
	claims, err := iss.VerifyForMember(env.ExecToken, swarmID, mem.Name, mem.Role, mem.PublicID)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("%w: executable member @%s credential rejected: %v", contract.ErrStaleAuthority, mem.Name, err)
	}
	if mem.ExecTokenGeneration > 0 && claims.Generation < mem.ExecTokenGeneration {
		return nil, time.Time{}, fmt.Errorf("%w: executable member @%s token generation %d superseded by %d", contract.ErrStaleAuthority, mem.Name, claims.Generation, mem.ExecTokenGeneration)
	}
	exp := time.Unix(claims.ExpiresAt, 0).UTC()
	if !now.Before(exp) {
		return nil, time.Time{}, fmt.Errorf("%w: executable member @%s credential expired at %s", contract.ErrStaleAuthority, mem.Name, exp.Format(time.RFC3339Nano))
	}
	return &claims, exp, nil
}

// resolveInternalTaskLeaseVerifyAuthority derives trusted server-side
// AuthTaskLease CallerMeta for an internal Manager caller operating on an
// active worker task lease. Must be called strictly OUTSIDE ls.mu so lock
// ordering (ls.mu -> execAuthMu -> leaf execauth.Issuer.mu) never recurses.
//
// Invariants enforced:
//   - Preserves independent reviewer and worker boundaries (RoleVerifier and
//     RoleCoordinator are rejected; only AuthTaskLease is accepted).
//   - Requires live active swarm, active task matching exact pinned generation,
//     non-killed/non-detached assignee with non-empty ConversationID, valid
//     TaskLease (not height-expired), unexpired exec/swarm deadlines, and
//     workspace scope containment.
//   - Never synthesizes credentials and never extends TTL.
func (m *Manager) resolveInternalTaskLeaseVerifyAuthority(
	swarmID, taskName string,
	generation uint64,
	expectedAssignee, wsRoot string,
) (internalTaskLeaseVerifyAuthority, error) {
	if m == nil {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: swarm manager unavailable", contract.ErrAuthorityDenied)
	}
	swarmID = strings.TrimSpace(swarmID)
	taskName = strings.TrimSpace(taskName)
	expectedAssignee = strings.TrimSpace(expectedAssignee)
	if swarmID == "" || taskName == "" || generation == 0 {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: swarm_id, task_name, and generation are required for internal verification authority", contract.ErrAuthorityDenied)
	}

	ls, err := m.getLive(swarmID)
	if err != nil {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: swarm %q unavailable", contract.ErrAuthorityDenied, swarmID)
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: swarm %q is not hydrated", contract.ErrAuthorityDenied, swarmID)
	}
	if st := ls.aggregate.Status(); st != SwarmStatusActive {
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: swarm %q is not active (status=%s)", contract.ErrStaleAuthority, swarmID, st)
	}
	t := lookupAggregateTask(&ls.aggregate, taskName)
	if t == nil {
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: task %q not found in swarm %q", contract.ErrAuthorityDenied, taskName, swarmID)
	}
	if t.Status != TaskStatusActive {
		st := t.Status
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: task %q in swarm %q is not active (status=%s)", contract.ErrStaleAuthority, t.Name, swarmID, st)
	}
	if t.Generation != generation {
		curGen := t.Generation
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: task %q generation changed (want=%d got=%d)", contract.ErrStaleAuthority, t.Name, generation, curGen)
	}
	if strings.TrimSpace(t.Assignee) == "" {
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: task %q in swarm %q has no assignee", contract.ErrAuthorityDenied, t.Name, swarmID)
	}
	if expectedAssignee != "" && t.Assignee != expectedAssignee {
		actual := t.Assignee
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: task %q assignee mismatch (want=@%s got=@%s)", contract.ErrAuthorityDenied, t.Name, expectedAssignee, actual)
	}
	mem := ls.aggregate.Member(t.Assignee)
	if mem == nil {
		assignee := t.Assignee
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: assignee @%s for task %q is not enrolled in swarm %q", contract.ErrAuthorityDenied, assignee, t.Name, swarmID)
	}
	if mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
		st := mem.State
		name := mem.Name
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: assignee @%s for task %q is unavailable (state=%s)", contract.ErrAuthorityDenied, name, t.Name, st)
	}
	if mem.Role == RoleVerifier || mem.Role == RoleCoordinator {
		role := mem.Role
		name := mem.Name
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: role %q (@%s) cannot invoke worker-leased internal verification for task %q", contract.ErrAuthorityDenied, role, name, t.Name)
	}
	if strings.TrimSpace(mem.ConversationID) == "" {
		name := mem.Name
		ls.mu.RUnlock()
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: assignee @%s for task %q has no authenticated conversation identity", contract.ErrAuthorityDenied, name, t.Name)
	}
	memCopy := cloneMember(mem)
	enroll := lifecycle.ObserveEnrollment(mem)
	taskCanonical := t.Name
	swarmDeadline := effectiveSwarmDeadline(&ls.aggregate)
	execExp, hasExecExp := m.effectiveMemberExecExpiry(swarmID, mem)
	ls.mu.RUnlock()

	now := m.verifyAuthorityNow()
	var (
		execClaims *execauth.Claims
		claimsExp  time.Time
	)
	if memCopy.Transport == TransportExec {
		execClaims, claimsExp, err = m.verifyExecMemberClaims(swarmID, memCopy, now)
		if err != nil {
			return internalTaskLeaseVerifyAuthority{}, err
		}
	}

	authRes, authErr := m.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    memCopy.ConversationID,
		ExecClaims:      execClaims,
		ExplicitSwarmID: swarmID,
		TaskName:        taskCanonical,
		WorkspaceDir:    wsRoot,
		Now:             now,
	})
	if authErr != nil {
		return internalTaskLeaseVerifyAuthority{}, authErr
	}
	if !authRes.Authorized {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: no active verification authority for @%s on task %q", contract.ErrAuthorityDenied, memCopy.Name, taskCanonical)
	}
	if authRes.AuthKind != contract.AuthTaskLease {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: internal task verification requires %s authority (got %s)", contract.ErrAuthorityDenied, contract.AuthTaskLease, authRes.AuthKind)
	}
	if authRes.MemberName != memCopy.Name {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: resolved member @%s does not match assignee @%s", contract.ErrAuthorityDenied, authRes.MemberName, memCopy.Name)
	}
	wantGenStr := strconv.FormatUint(generation, 10)
	if strings.TrimSpace(authRes.CallerMeta[VerifyMetaLeaseGeneration]) != wantGenStr {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: resolved lease generation %q does not match pinned generation %d", contract.ErrStaleAuthority, authRes.CallerMeta[VerifyMetaLeaseGeneration], generation)
	}
	grantDigest := strings.TrimSpace(authRes.CallerMeta[VerifyMetaGrantDigest])
	if grantDigest == "" {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: resolved task lease authority missing grant digest", contract.ErrAuthorityDenied)
	}

	deadline := earliestTime(claimsExp, swarmDeadline)
	if hasExecExp {
		deadline = earliestTime(deadline, execExp)
	}
	if !deadline.IsZero() && !now.Before(deadline) {
		return internalTaskLeaseVerifyAuthority{}, fmt.Errorf("%w: authority deadline for @%s in swarm %q elapsed at %s", contract.ErrStaleAuthority, memCopy.Name, swarmID, deadline.Format(time.RFC3339Nano))
	}

	return internalTaskLeaseVerifyAuthority{
		SwarmID:        swarmID,
		RootSwarmID:    authRes.RootSwarmID,
		TaskName:       taskCanonical,
		Generation:     generation,
		Assignee:       memCopy.Name,
		AssigneeConvID: memCopy.ConversationID,
		Enrollment:     enroll,
		GrantDigest:    grantDigest,
		CallerMeta:     maps.Clone(authRes.CallerMeta),
		Deadline:       deadline,
	}, nil
}

// verifyInternalTaskLeaseAuthorityLocked atomically re-verifies pinned task-lease
// authority while caller already holds ls.mu (zero ls.mu recursion).
func (m *Manager) verifyInternalTaskLeaseAuthorityLocked(
	ls *liveSwarm,
	task *TaskRecord,
	mem *MemberRecord,
	generation uint64,
	expected internalTaskLeaseVerifyAuthority,
	wsRoot string,
	now time.Time,
) error {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() {
		return fmt.Errorf("%w: swarm state unavailable", contract.ErrStaleAuthority)
	}
	swarmID := ls.aggregate.SwarmID()
	if st := ls.aggregate.Status(); st != SwarmStatusActive {
		return fmt.Errorf("%w: swarm %q is not active (status=%s)", contract.ErrStaleAuthority, swarmID, st)
	}
	if task == nil || task.Status != TaskStatusActive || task.Generation != generation || task.Assignee != expected.Assignee {
		return fmt.Errorf("%w: task lease changed or is no longer active for generation %d", contract.ErrStaleAuthority, generation)
	}
	if mem == nil || mem.Name != expected.Assignee || !expected.Enrollment.Matches(mem) {
		return fmt.Errorf("%w: assignee enrollment changed for @%s", contract.ErrStaleAuthority, expected.Assignee)
	}
	if mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
		return fmt.Errorf("%w: assignee @%s is unavailable (state=%s)", contract.ErrStaleAuthority, mem.Name, mem.State)
	}
	if mem.Role == RoleVerifier || mem.Role == RoleCoordinator {
		return fmt.Errorf("%w: role %q (@%s) cannot hold worker task-lease verification authority", contract.ErrAuthorityDenied, mem.Role, mem.Name)
	}
	if strings.TrimSpace(mem.ConversationID) == "" || mem.ConversationID != expected.AssigneeConvID {
		return fmt.Errorf("%w: assignee conversation identity changed for @%s", contract.ErrStaleAuthority, mem.Name)
	}
	if err := validateActiveTaskLease(&ls.aggregate, mem, task); err != nil {
		return err
	}
	if err := checkWorkspaceScope(&ls.aggregate, mem, nil, normalizeVerifyWorkspacePath(wsRoot)); err != nil {
		return err
	}
	var credExpiry time.Time
	if exp, ok := m.effectiveMemberExecExpiry(swarmID, mem); ok {
		credExpiry = earliestTime(credExpiry, exp)
	}
	if mem.Transport == TransportExec {
		_, claimsExp, err := m.verifyExecMemberClaims(swarmID, mem, now)
		if err != nil {
			return err
		}
		credExpiry = earliestTime(credExpiry, claimsExp)
	}
	if !credExpiry.IsZero() && !now.Before(credExpiry) {
		return fmt.Errorf("%w: exec credential for @%s in swarm %q expired at %s", contract.ErrStaleAuthority, mem.Name, swarmID, credExpiry.Format(time.RFC3339Nano))
	}
	swarmDeadline := effectiveSwarmDeadline(&ls.aggregate)
	if !swarmDeadline.IsZero() && !now.Before(swarmDeadline) {
		return fmt.Errorf("%w: swarm %q deadline expired at %s", contract.ErrStaleAuthority, swarmID, swarmDeadline.Format(time.RFC3339Nano))
	}
	rootSwarmID := swarmID
	if lin := ls.aggregate.Lineage(); lin != nil && strings.TrimSpace(lin.RootSwarmID) != "" {
		rootSwarmID = strings.TrimSpace(lin.RootSwarmID)
	}
	leaseID := strings.TrimSpace(task.Lease.RequestID)
	if leaseID == "" {
		leaseID = fmt.Sprintf("lease-%s-g%d", task.TaskID, task.Lease.Generation)
	}
	curDigest := computeVerifyLeaseGrantDigest(
		rootSwarmID,
		swarmID,
		task.Lease.GoalID,
		task.TaskID,
		task.Lease.ProtocolID,
		leaseID,
		task.Lease.Generation,
		task.Lease.WorkerID,
		mem.Name,
	)
	if expected.GrantDigest == "" || curDigest != expected.GrantDigest {
		return fmt.Errorf("%w: task %q lease grant digest changed during execution", contract.ErrStaleAuthority, task.Name)
	}
	return nil
}

// maybeAutoVerifyOnReport executes one bounded zero-LLM-token BuildBroker run
// for the Go packages owned by the reported task (strictly outside ls.mu),
// using server-derived AuthTaskLease authority from the active reporting worker
// lease. Verifies the Ed25519 signature and re-checks live authority before
// storing the signed ReportVerifyReceipt in arts so stale evidence is never
// persisted or bound into TaskTerminalBindingV3.Manifest.
func (m *Manager) maybeAutoVerifyOnReport(
	arts *ArtifactStore,
	swarmID, taskName string,
	generation uint64,
	outcome nex.WorkOutcome,
	readOnly bool,
	wsRoot string,
	ownedPaths []string,
) (*ReportVerifyReceipt, nex.ArtifactRef, error) {
	if m == nil || arts == nil || outcome != nex.WorkCompleted || readOnly || strings.TrimSpace(wsRoot) == "" {
		return nil, nex.ArtifactRef{}, nil
	}
	enabled, vetOnly := autoVerifyOnReportMode()
	if !enabled {
		return nil, nex.ArtifactRef{}, nil
	}
	pkgs := affectedGoPackages(wsRoot, ownedPaths)
	if len(pkgs) == 0 {
		return nil, nex.ArtifactRef{}, nil
	}
	broker := m.BuildBroker()
	if broker == nil {
		if m.hasActiveTurnLoop() {
			return nil, nex.ArtifactRef{}, fmt.Errorf("auto-verify deferred for %s/%s: %w: managed build broker unavailable", swarmID, taskName, contract.ErrAuthorityDenied)
		}
		return nil, nex.ArtifactRef{}, nil
	}

	auth, authErr := m.resolveInternalTaskLeaseVerifyAuthority(swarmID, taskName, generation, "", wsRoot)
	if authErr != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("auto-verify deferred for %s/%s: %w", swarmID, taskName, authErr)
	}

	timeout := autoVerifyTimeout()
	if !auth.Deadline.IsZero() {
		remaining := auth.Deadline.Sub(m.verifyAuthorityNow())
		if remaining <= 0 {
			return nil, nex.ArtifactRef{}, fmt.Errorf("auto-verify deferred for %s/%s: %w: authority deadline elapsed", swarmID, taskName, contract.ErrStaleAuthority)
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	argv := buildAutoVerifyArgv(pkgs, vetOnly)
	res, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsRoot,
		Argv:         argv,
		Timeout:      timeout,
		CallerMeta:   maps.Clone(auth.CallerMeta),
	})
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("buildbroker auto-verify %s/%s: %w", swarmID, taskName, err)
	}
	pubKey := broker.PublicKey()
	if err := buildbroker.VerifyExecutionReceipt(res.Receipt, pubKey); err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("verify buildbroker receipt %s/%s: %w", swarmID, taskName, err)
	}

	// Visibility-boundary guard: confirm the exact reporting worker lease is
	// still live, unexpired, and unchanged before persisting verify_receipt.
	recheck, reErr := m.resolveInternalTaskLeaseVerifyAuthority(swarmID, taskName, generation, auth.Assignee, wsRoot)
	if reErr != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("auto-verify stale after execution for %s/%s: %w", swarmID, taskName, reErr)
	}
	if recheck.Enrollment != auth.Enrollment || recheck.GrantDigest != auth.GrantDigest {
		return nil, nex.ArtifactRef{}, fmt.Errorf("%w: auto-verify lease authority changed during execution for %s/%s", contract.ErrStaleAuthority, swarmID, taskName)
	}

	status := "pass"
	statusTag := "PASS"
	if res.Receipt.ExitCode != 0 {
		status = "fail"
		statusTag = "FAIL"
	}
	cmdStr := strings.Join(res.Receipt.CommandArgv, " ")
	receiptDigest := nex.Hash(res.Receipt)
	summary := fmt.Sprintf("BuildBroker [%s exit=%d, %dms, cache_hit=%t]: %s (runner=%s, tree=%.12s)",
		statusTag, res.Receipt.ExitCode, res.Receipt.DurationMs, res.CacheHit, cmdStr,
		res.Receipt.RunnerID, res.Receipt.TreeSHA256)

	att := ReportVerifyReceipt{
		SchemaVersion:      ReportVerifyReceiptSchema,
		TaskName:           taskName,
		Generation:         generation,
		Packages:           pkgs,
		Status:             status,
		ExitCode:           res.Receipt.ExitCode,
		DurationMs:         res.Receipt.DurationMs,
		CacheKey:           res.CacheKey,
		CacheHit:           res.CacheHit,
		Coalesced:          res.Coalesced,
		BrokerPublicKeyHex: hex.EncodeToString(pubKey),
		ReceiptDigest:      receiptDigest,
		Summary:            summary,
		Receipt:            res.Receipt.Clone(),
	}
	if res.Attestation != nil {
		att.SpeculumVerdict = res.Attestation.Verdict
		att.SpeculumDigest = res.Attestation.Digest
		att.SpeculumReason = res.Attestation.Reason
		if len(res.Attestation.EnvelopeJSON) > 0 {
			var env speculum.ExtendedAttestationEnvelope
			if uErr := json.Unmarshal(res.Attestation.EnvelopeJSON, &env); uErr == nil {
				att.SpeculumEnvelope = &env
			}
		}
		if len(res.Attestation.PublicKeyJSON) > 0 {
			var spPub nex.Public
			if uErr := json.Unmarshal(res.Attestation.PublicKeyJSON, &spPub); uErr == nil {
				att.SpeculumPublicKey = &spPub
			}
		}
	} else if res.Receipt.InputManifest != nil && (res.Receipt.InputManifest.Mutable || !res.Receipt.InputManifest.Complete) {
		att.SpeculumVerdict = speculumattest.VerdictUnverifiable
		att.SpeculumReason = firstNonEmptyStr(strings.TrimSpace(res.Receipt.InputManifest.IncompleteReason), "mutable or incomplete execution inputs")
	}
	if err := VerifyReportReceipt(att); err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("verify report receipt %s/%s: %w", swarmID, taskName, err)
	}
	raw, err := json.Marshal(att)
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("marshal verify_receipt: %w", err)
	}
	ref, err := arts.Put(raw, VerifyReceiptMediaType)
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("store verify_receipt: %w", err)
	}
	if ref.Digest == "" {
		return nil, nex.ArtifactRef{}, errors.New("stored verify_receipt has empty digest")
	}
	return &att, ref, nil
}

func formatAutoVerifyWakeHint(vr *ReportVerifyReceipt, ref nex.ArtifactRef) string {
	if vr == nil || ref.Digest == "" {
		return ""
	}
	shortDig := ref.Digest
	if len(shortDig) > 12 {
		shortDig = shortDig[:12]
	}
	return fmt.Sprintf(" | Auto-Verify: %s [slot=%q, sha256=%s]", vr.Summary, VerifyReceiptSlotName, shortDig)
}
