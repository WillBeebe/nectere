package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/speculum/capsule"
)

const (
	// SpeculumQuorumSlotName is the decoupled server-generated artifact slot
	// carrying Tier-2 Speculum auto quorum reproduction receipts.
	SpeculumQuorumSlotName = "speculum_quorum"

	// SpeculumQuorumMediaType is the MIME type for SpeculumQuorumReceipt payloads.
	SpeculumQuorumMediaType = "application/vnd.nectere.speculum-quorum+json"

	// SpeculumQuorumReceiptSchema is the versioned schema for Tier-2 quorum receipts.
	SpeculumQuorumReceiptSchema = "nectere/speculum-quorum-receipt/v1"

	defaultSpeculumQuorumTimeout = 90 * time.Second
)

// QualifiedSpeculumHost describes one independent execution host participating
// in Speculum Tier-2 auto quorum reproduction.
type QualifiedSpeculumHost struct {
	BuilderID       string
	Role            string // owner | witness | reproducer
	OperatorID      string
	HostID          string
	IsolationDomain string
	PublicKey       nex.Public
	Provider        capsule.ExecutionProvider
}

// SpeculumQuorumHostResolver returns the currently qualified independent hosts
// available to reproduce a buildable code task.
type SpeculumQuorumHostResolver func(ctx context.Context, swarmID, taskName string, pkgs []string) []QualifiedSpeculumHost

// SpeculumQuorumReceipt is the decoupled server-generated Tier-2 quorum
// reproduction evidence stored in slot "speculum_quorum".
type SpeculumQuorumReceipt struct {
	SchemaVersion  string                 `json:"schema_version"`
	TaskName       string                 `json:"task_name"`
	Generation     uint64                 `json:"generation"`
	Packages       []string               `json:"packages,omitempty"`
	Method         speculum.MethodKind    `json:"method"`
	K              int                    `json:"k"`
	N              int                    `json:"n"`
	QualifiedHosts int                    `json:"qualified_hosts"`
	Verdict        speculum.Verdict       `json:"verdict"`
	AgreedSHA256   string                 `json:"agreed_sha256,omitempty"`
	Summary        string                 `json:"summary"`
	QuorumReport   *speculum.QuorumReport `json:"quorum_report,omitempty"`
	EvaluatedAtUTC string                 `json:"evaluated_at_utc"`
}

var (
	managerSpeculumHostsMu sync.RWMutex
	managerSpeculumHosts   = make(map[weak.Pointer[Manager]]SpeculumQuorumHostResolver)
)

func cleanupManagerSpeculumHosts(key weak.Pointer[Manager]) {
	managerSpeculumHostsMu.Lock()
	delete(managerSpeculumHosts, key)
	managerSpeculumHostsMu.Unlock()
}

// SetSpeculumQuorumHostResolver registers or clears the host resolver used by
// Tier-2 auto quorum reproduction on ReportWork.
func (m *Manager) SetSpeculumQuorumHostResolver(fn SpeculumQuorumHostResolver) {
	if m == nil {
		return
	}
	key := weak.Make(m)
	managerSpeculumHostsMu.Lock()
	if fn == nil {
		delete(managerSpeculumHosts, key)
		managerSpeculumHostsMu.Unlock()
		return
	}
	_, existed := managerSpeculumHosts[key]
	managerSpeculumHosts[key] = fn
	managerSpeculumHostsMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, cleanupManagerSpeculumHosts, key)
	}
}

func (m *Manager) speculumQuorumHostResolver() SpeculumQuorumHostResolver {
	if m == nil {
		return nil
	}
	key := weak.Make(m)
	managerSpeculumHostsMu.RLock()
	fn := managerSpeculumHosts[key]
	managerSpeculumHostsMu.RUnlock()
	return fn
}

func swarmHasReleaseDeliveryTargetLocked(ls *liveSwarm) bool {
	if ls == nil {
		return false
	}
	st := ls.aggregate.Snapshot()
	for _, dt := range st.DeliveryTargets {
		if strings.EqualFold(strings.TrimSpace(dt.Namespace), EffectNamespaceRelease) {
			return true
		}
	}
	return false
}

// shouldAutoRunSpeculumQuorum returns (packages, true) iff task qualifies for
// Tier-2 Speculum auto quorum reproduction:
//   - task.ReproductionSHA256 == "" (no explicit pinned reproduction method)
//   - risk matches: CostTier == "critical" OR swarm has a release DeliveryTarget
//     OR reporting worker transport == TransportComlink
//   - buildable code: !ReadOnly && wsRoot != "" && len(affectedGoPackages) > 0
//
// Prose / read_only tasks return (nil, false) and fall back cleanly to
// cross-family witness quorum.
func shouldAutoRunSpeculumQuorum(task *TaskRecord, workerTransport string, hasReleaseTarget bool, wsRoot string, ownedPaths []string) ([]string, bool) {
	if task == nil || strings.TrimSpace(task.ReproductionSHA256) != "" {
		return nil, false
	}
	if task.ReadOnly || strings.TrimSpace(wsRoot) == "" {
		return nil, false
	}
	riskMatch := strings.EqualFold(strings.TrimSpace(task.CostTier), "critical") ||
		hasReleaseTarget ||
		strings.EqualFold(strings.TrimSpace(workerTransport), TransportComlink)
	if !riskMatch {
		return nil, false
	}
	pkgs := affectedGoPackages(wsRoot, ownedPaths)
	if len(pkgs) == 0 {
		return nil, false
	}
	return pkgs, true
}

// selectQualifiedSpeculumHosts filters candidates to distinct (operator_id, host_id)
// pairs with valid Speculum public keys and non-nil ExecutionProviders.
func selectQualifiedSpeculumHosts(hosts []QualifiedSpeculumHost) []QualifiedSpeculumHost {
	seenOps := make(map[string]struct{}, len(hosts))
	seenHosts := make(map[string]struct{}, len(hosts))
	seenKeys := make(map[string]struct{}, len(hosts))
	out := make([]QualifiedSpeculumHost, 0, len(hosts))
	for _, h := range hosts {
		op := strings.TrimSpace(h.OperatorID)
		hid := strings.TrimSpace(h.HostID)
		if op == "" || hid == "" || h.Provider == nil {
			continue
		}
		if err := speculum.ValidatePublicKey(h.PublicKey); err != nil {
			continue
		}
		keyID := h.PublicKey.ID()
		if _, dup := seenOps[op]; dup {
			continue
		}
		if _, dup := seenHosts[hid]; dup {
			continue
		}
		if _, dup := seenKeys[keyID]; dup {
			continue
		}
		seenOps[op] = struct{}{}
		seenHosts[hid] = struct{}{}
		seenKeys[keyID] = struct{}{}
		if strings.TrimSpace(h.BuilderID) == "" {
			h.BuilderID = hid
		}
		if strings.TrimSpace(h.Role) == "" {
			if len(out) == 0 {
				h.Role = "owner"
			} else {
				h.Role = "reproducer"
			}
		}
		out = append(out, h)
	}
	return out
}

// evaluateSpeculumQuorum runs pre-flight host qualification (>= 2 independent
// hosts required BEFORE executing capsules) and evaluates a K=2 of N Speculum
// quorum across qualified providers. On single-host deployments (< 2 qualified
// hosts), it emits VerdictUnavailable cleanly without staging or executing.
func evaluateSpeculumQuorum(
	ctx context.Context,
	taskName string,
	generation uint64,
	pkgs []string,
	sourceRev string,
	recipeDigest string,
	method speculum.MethodKind,
	hosts []QualifiedSpeculumHost,
	now time.Time,
) SpeculumQuorumReceipt {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if method == "" {
		method = speculum.MethodByte
	}
	qualified := selectQualifiedSpeculumHosts(hosts)
	base := SpeculumQuorumReceipt{
		SchemaVersion:  SpeculumQuorumReceiptSchema,
		TaskName:       taskName,
		Generation:     generation,
		Packages:       slices.Clone(pkgs),
		Method:         method,
		K:              2,
		N:              len(qualified),
		QualifiedHosts: len(qualified),
		EvaluatedAtUTC: now.Format(time.RFC3339Nano),
	}
	if len(qualified) < 2 {
		base.Verdict = speculum.VerdictUnavailable
		base.Summary = fmt.Sprintf("Speculum Tier-2 quorum unavailable (%d/2 qualified independent hosts)", len(qualified))
		return base
	}

	mp := speculum.MethodPolicy{
		Schema: speculum.MethodPolicySchema,
		Method: method,
	}
	execReq, err := capsule.NewExecutionRequest(capsule.ExecutionRequestOptions{
		SourceRevision: sourceRev,
		RecipeDigest:   recipeDigest,
		MethodPolicy:   mp,
		IssuedAtUTC:    now,
		Lifetime:       time.Hour,
	})
	if err != nil {
		base.Verdict = speculum.VerdictUnverifiable
		base.Summary = fmt.Sprintf("Speculum Tier-2 request invalid: %v", err)
		return base
	}

	builders := make([]speculum.BuilderPin, 0, len(qualified))
	submissions := make([]speculum.BuilderSubmission, 0, len(qualified))
	for _, h := range qualified {
		builders = append(builders, speculum.BuilderPin{
			BuilderID:       h.BuilderID,
			Role:            h.Role,
			Key:             h.PublicKey,
			OperatorID:      h.OperatorID,
			HostID:          h.HostID,
			IsolationDomain: h.IsolationDomain,
		})
		execRes, execErr := h.Provider.Execute(ctx, execReq)
		if execErr != nil {
			continue
		}
		if valErr := capsule.ValidateExecutionResult(execReq, execRes, h.PublicKey, now.Add(time.Minute)); valErr != nil {
			continue
		}
		sub := speculum.BuilderSubmission{
			BuilderID:           h.BuilderID,
			Attestation:         execRes.Attestation,
			ExtendedAttestation: execRes.ExtendedAttestation,
			Method:              method,
			OperatorID:          h.OperatorID,
			HostID:              h.HostID,
			IsolationDomain:     h.IsolationDomain,
		}
		submissions = append(submissions, sub)
	}

	qPolicy := speculum.QuorumPolicy{
		Schema:               speculum.QuorumPolicySchema,
		K:                    2,
		N:                    len(builders),
		MinDistinctOperators: 2,
		MinDistinctHosts:     2,
		RequireDistinctKeys:  true,
		Builders:             builders,
	}
	report := speculum.EvaluateQuorum(speculum.QuorumOptions{
		Policy:                 qPolicy,
		MethodPolicy:           mp,
		Submissions:            submissions,
		ExpectedSourceRevision: sourceRev,
		ExpectedRecipeDigest:   recipeDigest,
		Now:                    now,
	})
	base.Verdict = report.Verdict
	base.AgreedSHA256 = report.AgreedArtifactSHA256
	base.QuorumReport = &report
	base.Summary = fmt.Sprintf("Speculum Tier-2 quorum [%s] (%d/%d agreeing, %d ops, %d hosts)",
		report.Verdict, report.AgreeingCount, report.K, report.DistinctOperators, report.DistinctHosts)
	return base
}

// ParseSpeculumQuorumReceipt decodes a stored speculum_quorum artifact payload.
func ParseSpeculumQuorumReceipt(raw []byte) (SpeculumQuorumReceipt, error) {
	var rec SpeculumQuorumReceipt
	if err := json.Unmarshal(raw, &rec); err != nil {
		return SpeculumQuorumReceipt{}, fmt.Errorf("decode speculum_quorum: %w", err)
	}
	if rec.SchemaVersion != SpeculumQuorumReceiptSchema {
		return SpeculumQuorumReceipt{}, fmt.Errorf("unexpected speculum_quorum schema %q", rec.SchemaVersion)
	}
	return rec, nil
}

// maybeAutoSpeculumQuorumOnReport runs Tier-2 auto quorum reproduction when
// risk + buildable-code predicates match and stores the decoupled receipt under
// SpeculumQuorumSlotName ("speculum_quorum").
func (m *Manager) maybeAutoSpeculumQuorumOnReport(
	arts *ArtifactStore,
	swarmID string,
	task *TaskRecord,
	generation uint64,
	outcome nex.WorkOutcome,
	workerTransport string,
	hasReleaseTarget bool,
	wsRoot string,
	baseRef string,
	ownedPaths []string,
) (*SpeculumQuorumReceipt, nex.ArtifactRef, error) {
	if m == nil || arts == nil || outcome != nex.WorkCompleted {
		return nil, nex.ArtifactRef{}, nil
	}
	pkgs, ok := shouldAutoRunSpeculumQuorum(task, workerTransport, hasReleaseTarget, wsRoot, ownedPaths)
	if !ok {
		return nil, nex.ArtifactRef{}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultSpeculumQuorumTimeout)
	defer cancel()

	var hosts []QualifiedSpeculumHost
	if resolver := m.speculumQuorumHostResolver(); resolver != nil {
		hosts = resolver(ctx, swarmID, task.Name, pkgs)
	}

	sourceRev := strings.TrimSpace(baseRef)
	if sourceRev == "" {
		sourceRev = "workspace-head"
	}
	recipeRaw, _ := json.Marshal(struct {
		TaskName string   `json:"task_name"`
		Packages []string `json:"packages"`
	}{
		TaskName: task.Name,
		Packages: pkgs,
	})
	recipeSum := sha256.Sum256(recipeRaw)
	recipeDigest := hex.EncodeToString(recipeSum[:])

	rec := evaluateSpeculumQuorum(
		ctx, task.Name, generation, pkgs, sourceRev, recipeDigest,
		speculum.MethodByte, hosts, time.Now().UTC(),
	)
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("marshal speculum_quorum: %w", err)
	}
	ref, err := arts.Put(raw, SpeculumQuorumMediaType)
	if err != nil {
		return nil, nex.ArtifactRef{}, fmt.Errorf("store speculum_quorum: %w", err)
	}
	return &rec, ref, nil
}

// verifyReleaseQuorumGate enforces the crash-safe Speculum Tier-2 quorum gate
// for EffectNamespaceRelease effects in BOTH live ApplyExternalEffect and
// recovery reconcilePendingEffectsInternal.
func (m *Manager) verifyReleaseQuorumGate(swarmID string, rec ExternalEffectRecord) error {
	if m == nil || rec.Namespace != EffectNamespaceRelease {
		return nil
	}
	sourceTasks := collectReleaseSourceTasks(rec)
	if len(sourceTasks) == 0 {
		return nil
	}

	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return fmt.Errorf("release quorum gate: load swarm %q: %w", swarmID, err)
	}
	ls.mu.RLock()
	wsRoot := ""
	if uris := ls.aggregate.WorkspaceURIs(); len(uris) > 0 {
		wsRoot = resolveWorkspaceRootURI(uris[0])
	}
	arts := ls.artifacts
	type taskCheck struct {
		name               string
		readOnly           bool
		reproductionSHA256 string
		ownedPaths         []string
		quorumRef          nex.ArtifactRef
		hasQuorumRef       bool
	}
	checks := make([]taskCheck, 0, len(sourceTasks))
	for _, tName := range sourceTasks {
		tRec := ls.aggregate.Task(tName)
		if tRec == nil {
			ls.mu.RUnlock()
			return fmt.Errorf("release quorum gate: source task %q not found in swarm %q", tName, swarmID)
		}
		qRef, hasQ := tRec.Artifacts[SpeculumQuorumSlotName]
		checks = append(checks, taskCheck{
			name:               tRec.Name,
			readOnly:           tRec.ReadOnly,
			reproductionSHA256: strings.TrimSpace(tRec.ReproductionSHA256),
			ownedPaths:         slices.Clone(tRec.OwnedPaths),
			quorumRef:          qRef,
			hasQuorumRef:       hasQ,
		})
	}
	ls.mu.RUnlock()

	for _, tc := range checks {
		if tc.readOnly || tc.reproductionSHA256 != "" {
			continue
		}
		if wsRoot == "" || len(affectedGoPackages(wsRoot, tc.ownedPaths)) == 0 {
			continue
		}
		if !tc.hasQuorumRef || tc.quorumRef.Digest == "" {
			return fmt.Errorf("release quorum gate: buildable task %q missing %q receipt", tc.name, SpeculumQuorumSlotName)
		}
		if arts == nil {
			return fmt.Errorf("release quorum gate: artifact store unavailable for task %q", tc.name)
		}
		raw, err := arts.GetVerified(tc.quorumRef)
		if err != nil {
			return fmt.Errorf("release quorum gate: read %q for task %q: %w", SpeculumQuorumSlotName, tc.name, err)
		}
		qRec, err := ParseSpeculumQuorumReceipt(raw)
		if err != nil {
			return fmt.Errorf("release quorum gate: parse %q for task %q: %w", SpeculumQuorumSlotName, tc.name, err)
		}
		if qRec.Verdict != speculum.VerdictReproduced {
			return fmt.Errorf("release quorum gate: task %q quorum verdict is %q (want %q)", tc.name, qRec.Verdict, speculum.VerdictReproduced)
		}
	}
	return nil
}

func collectReleaseSourceTasks(rec ExternalEffectRecord) []string {
	out := make([]string, 0, len(rec.SourceTasks)+1)
	seen := make(map[string]struct{}, len(rec.SourceTasks)+1)
	for _, name := range rec.SourceTasks {
		n := strings.TrimSpace(name)
		if n == "" {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	if tn := strings.TrimSpace(rec.TaskName); tn != "" {
		if _, dup := seen[tn]; !dup {
			out = append(out, tn)
		}
	}
	return out
}
