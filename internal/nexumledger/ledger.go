// Package nexumledger embeds github.com/WillBeebe/nexum/v3/nex for encrypted durable DAG checkpoints.
package nexumledger

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/provenance"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

type actor struct {
	identity nex.Identity
	public   nex.Public
}

func newActor() (actor, error) {
	id, err := nex.NewIdentity()
	if err != nil {
		return actor{}, err
	}
	pub, err := id.Public()
	return actor{identity: id, public: pub}, err
}

// PinnedDep identifies a finalized upstream task artifact for cryptographic TaskDependency pinning.
type PinnedDep struct {
	Input, TaskID, ProtocolID, Head, Slot, Digest string
	Outcome                                       nex.TaskOutcome
}

// ActiveAttempt holds the live Nexum ProtocolV2 claim & lease for a running DAG node.
type ActiveAttempt struct {
	NodeID      string
	Task        nex.TaskSpec
	Lease       nex.TaskLease
	Spec        nex.ProtocolSpec
	Worker      actor
	Claim       nex.ClaimRequest
	ClaimSig    []byte
	ClaimHeight uint64
	// WorkerDeadline is the per-attempt wall cutoff committed in the worker role grant.
	WorkerDeadline time.Time
}

// FinalizedNode records a verified, cryptographically signed node completion.
type FinalizedNode struct {
	NodeID         string          `json:"node_id"`
	TaskID         string          `json:"task_id"`
	ProtocolID     string          `json:"protocol_id"`
	Head           string          `json:"head"`
	Outcome        nex.TaskOutcome `json:"outcome"`
	Slot           string          `json:"slot"`
	Digest         string          `json:"digest"`
	Size           uint64          `json:"size"`
	Result         nex.TaskResult  `json:"result"`
	HandoffJSON    []byte          `json:"handoff_json"`
	WorkerDeadline time.Time       `json:"worker_deadline,omitzero"`
}

// AccordVote captures one reviewer node's extracted vote (and optional veto) for a Nexum AccordGate.
type AccordVote struct {
	VoterNodeID, OptionID, VetoOption, Rationale string
}

// RunLedger manages the encrypted Nexum stores for a single DAG run.
type RunLedger struct {
	mu, planMu       sync.Mutex
	runDir           string
	goalID, planHead string
	height           uint64
	planner, witness actor
	voters           map[string]actor
	goals            *nex.GoalStore
	shardedGoals     *nex.ShardedGoalStore
	ownsShardedGoals bool
	goalStoreMode    string
	attempts         *nex.ProtocolStore
	tasks            *nex.CoordinationStore
	accords          *nex.AccordStore
	finalized        map[string]FinalizedNode
	gates            map[string]nex.GateResolution
}

// LoadOrCreateVaultKey loads or creates a 32-byte AES-256-GCM vault key at keyPath (mode 0600).
func LoadOrCreateVaultKey(keyPath string) ([]byte, error) {
	if key, err := ReadVaultKey(keyPath); err == nil {
		return key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	dir := filepath.Dir(keyPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	// Publish a completely written key without replacing an existing file.
	// O_EXCL on keyPath alone would expose an empty/partial key to concurrent
	// starters; rename would silently overwrite the other starter's key.
	tmp, err := os.CreateTemp(dir, ".vault-key-*")
	if err != nil {
		return nil, fmt.Errorf("stage vault key: %w", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.WriteString(hex.EncodeToString(key) + "\n"); err != nil {
		_ = tmp.Close()
		return nil, fmt.Errorf("write vault key: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return nil, fmt.Errorf("sync vault key: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return nil, fmt.Errorf("close vault key: %w", err)
	}
	if err := os.Link(tmp.Name(), keyPath); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("publish vault key: %w", err)
		}
		// A concurrent creator won. Read its key, failing closed if an existing
		// entry is unreadable or malformed instead of ever replacing it.
		raw, err := os.ReadFile(keyPath)
		if err != nil {
			return nil, fmt.Errorf("read concurrently created vault key: %w", err)
		}
		return decodeVaultKey(raw)
	}
	parent, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("open vault key directory: %w", err)
	}
	defer parent.Close()
	if err := parent.Sync(); err != nil {
		return nil, fmt.Errorf("sync vault key directory: %w", err)
	}
	return key, nil
}

// ReadVaultKey opens an existing key for read-only diagnostics.
func ReadVaultKey(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read vault key: %w", err)
	}
	return decodeVaultKey(raw)
}

func decodeVaultKey(raw []byte) ([]byte, error) {
	if len(raw) == 32 {
		return raw, nil
	}
	if decoded, err := hex.DecodeString(strings.TrimSpace(string(raw))); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	return nil, errors.New("invalid existing vault key: expected 32 raw bytes or 64 hexadecimal digits; refusing to replace it")
}

func OpenRunLedger(baseDir, runID, purpose, constraints, completionPolicy string, key []byte) (*RunLedger, error) {
	return OpenRunLedgerWithOptions(baseDir, runID, purpose, constraints, completionPolicy, key, RunLedgerOptions{})
}

func openRunLedgerCore(baseDir, runID, purpose, constraints, completionPolicy string, key []byte, opts RunLedgerOptions) (*RunLedger, error) {
	mode, err := GoalStoreSharded, error(nil)
	if s := strings.TrimSpace(opts.GoalStoreMode); s != "" {
		mode, err = normalizeGoalStoreMode(s)
	} else if opts.ShardedStore == nil && !opts.UseMemorySharded {
		mode, err = normalizeGoalStoreMode(os.Getenv(EnvGoalStore))
	}
	if err != nil {
		return nil, err
	}
	runDir := filepath.Join(baseDir, runID)
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return nil, err
	}
	planner, pErr := newActor()
	witness, wErr := newActor()
	if err := errors.Join(pErr, wErr); err != nil {
		return nil, err
	}
	goals, gErr := nex.OpenGoalStore(filepath.Join(runDir, "goals"), key)
	attempts, pErr2 := nex.OpenProtocolStore(filepath.Join(runDir, "protocols"), key)
	if err := cmp.Or(gErr, pErr2); err != nil {
		return nil, fmt.Errorf("open nexum core store: %w", err)
	}
	tasks, tErr := nex.OpenCoordinationStore(filepath.Join(runDir, "coordination"), key, goals, attempts)
	accords, aErr := nex.OpenAccordStore(filepath.Join(runDir, "accords"), key)
	if err := cmp.Or(tErr, aErr); err != nil {
		return nil, fmt.Errorf("open nexum coordination/accord store: %w", err)
	}
	goalID, err := goals.Create(nex.GoalSpec{
		Nonce:                sanitizeName(runID),
		Purpose:              truncateText(nonEmpty(purpose, "Execute composable multi-agent DAG "+runID), 240),
		ConstraintsHash:      nex.Hash(nonEmpty(constraints, "Zero-HITL Coordinator supervision with content-addressed TaskHandoffs")),
		CompletionPolicyHash: nex.Hash(nonEmpty(completionPolicy, "Finalize every executed node via ProtocolV2 witness review or explicit incomplete closeout")),
		Planners:             []nex.Public{planner.public},
	})
	if err != nil {
		return nil, fmt.Errorf("create nexum GoalSpec: %w", err)
	}
	var shardedGoals *nex.ShardedGoalStore
	ownsSharded := mode == GoalStoreSharded && opts.ShardedStore == nil
	if mode == GoalStoreSharded {
		if opts.ShardedStore != nil {
			shardedGoals = opts.ShardedStore
		} else if opts.UseMemorySharded {
			shardedGoals, err = nex.OpenMemoryShardedGoalStore(opts.ShardConfig)
		} else {
			shardedGoals, err = nex.OpenLocalShardedGoalStore(filepath.Join(runDir, "sharded_goals"), key, opts.ShardConfig)
		}
		if err != nil {
			return nil, fmt.Errorf("open sharded goal store: %w", err)
		}
	}
	return &RunLedger{
		runDir: runDir, goalID: goalID, planHead: goalID, height: 1,
		planner: planner, witness: witness, voters: make(map[string]actor),
		goals: goals, shardedGoals: shardedGoals, ownsShardedGoals: ownsSharded,
		goalStoreMode: mode, attempts: attempts, tasks: tasks, accords: accords,
		finalized: make(map[string]FinalizedNode), gates: make(map[string]nex.GateResolution),
	}, nil
}

func (l *RunLedger) GoalID() string                  { return l.goalID }
func (l *RunLedger) GoalPlan() (nex.GoalPlan, error) { return l.goals.View(l.goalID) }
func (l *RunLedger) PlanHead() string {
	l.planMu.Lock()
	defer l.planMu.Unlock()
	return l.planHead
}

func (l *RunLedger) appendPlanRevision(reqID string, tasks []nex.TaskSpec, gates []nex.AccordGate) error {
	l.planMu.Lock()
	defer l.planMu.Unlock()
	rev := nex.PlanRevision{GoalID: l.goalID, Head: l.planHead, Planner: l.planner.public.ID(), RequestID: sanitizeName(reqID), Tasks: tasks, Gates: gates}
	newHead, err := l.goals.Apply(rev, nex.Sign(l.planner.identity, nex.PlanSignatureDomain, rev))
	if err == nil {
		l.planHead = newHead
	}
	return err
}

func newProtocolStep(protoID, scope string, who actor, grantID, action, reqID string, h uint64, fill func(nex.ProtocolView, *nex.ProtocolCommand)) nex.ProtocolStep {
	return func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
		cmd := nex.ProtocolCommand{ProtocolID: protoID, Head: view.Head, Actor: who.public.ID(), GrantID: grantID, Scope: scope, Action: action, RequestID: sanitizeName(reqID), Height: h}
		if fill != nil {
			fill(view, &cmd)
		}
		return cmd, nex.Sign(who.identity, "protocol", cmd), true, nil
	}
}

// RegisterAndClaimTask appends a signed PlanRevision, claims a TaskLease, and commits ProtocolV2.
func (l *RunLedger) RegisterAndClaimTask(nodeID, purpose, acceptance string, deps []PinnedDep, gateDeps []nex.TaskGateDependency, attemptNum uint64) (*ActiveAttempt, error) {
	return l.registerAndClaimTask(nodeID, purpose, acceptance, deps, gateDeps, attemptNum, "", 0)
}

// RegisterAndClaimWorkerTask binds the grant digest to both the signed plan and the attempt protocol.
func (l *RunLedger) RegisterAndClaimWorkerTask(nodeID, purpose, acceptance string, deps []PinnedDep, gateDeps []nex.TaskGateDependency, attemptNum uint64, grantDigest string, ttl time.Duration) (*ActiveAttempt, error) {
	if err := validateGrantDigest(grantDigest); err != nil {
		return nil, err
	}
	if ttl <= 0 {
		return nil, errors.New("worker lease duration must be positive")
	}
	return l.registerAndClaimTask(nodeID, purpose, acceptance, deps, gateDeps, attemptNum, grantDigest, ttl)
}

func (l *RunLedger) registerAndClaimTask(nodeID, purpose, acceptance string, deps []PinnedDep, gateDeps []nex.TaskGateDependency, attemptNum uint64, grantDigest string, ttl time.Duration) (*ActiveAttempt, error) {
	purpose = nonEmpty(purpose, "Execute DAG node "+nodeID)
	acceptance = nonEmpty(acceptance, "Satisfy node prompt and coordinator review")
	nexDeps := make([]nex.TaskDependency, len(deps))
	for i, d := range deps {
		nexDeps[i] = nex.TaskDependency{Input: sanitizeName(d.Input), TaskID: d.TaskID, ProtocolID: d.ProtocolID, Head: d.Head, Slot: sanitizeName(d.Slot), Digest: d.Digest, Outcome: d.Outcome}
	}
	taskSpec := nex.TaskSpec{
		GoalID: l.goalID, Nonce: sanitizeName(nodeID), Purpose: truncateText(purpose, 240), Scope: "dag/" + sanitizeName(nodeID), Authority: l.planner.public,
		SpecificationHash: nex.Hash(purpose), AcceptanceHash: nex.Hash(acceptance), FailurePolicyHash: nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected"),
		Outputs: []string{"output"}, FailureOutputs: []string{"partial"}, Dependencies: nexDeps, GateDependencies: gateDeps,
	}
	if grantDigest != "" {
		taskSpec.Scope = workerScope + sanitizeName(nodeID)
		taskSpec.SpecificationHash = grantDigest
	}
	worker, err := newActor()
	if err != nil {
		return nil, err
	}
	if attemptNum == 0 {
		if err := l.appendPlanRevision("add-"+nodeID, []nex.TaskSpec{taskSpec}, nil); err != nil {
			return nil, fmt.Errorf("nexum append task %q: %w", nodeID, err)
		}
		if sg, _ := l.requireSharded(false); sg != nil {
			if _, gErr := sg.GetTask(taskSpec.ID()); errors.Is(gErr, nex.ErrNotFound) {
				if pErr := sg.PutTask(nex.ShardedTaskFromSpec(taskSpec)); pErr != nil {
					return nil, fmt.Errorf("nexum sharded append task %q: %w", nodeID, pErr)
				}
			} else if gErr != nil {
				return nil, fmt.Errorf("nexum sharded lookup task %q: %w", nodeID, gErr)
			}
		}
	}
	l.mu.Lock()
	l.voters[nodeID] = worker
	h := l.height
	l.height++
	l.mu.Unlock()

	gen := attemptNum + 1
	var workerDeadline time.Time
	if grantDigest != "" {
		workerDeadline = time.Now().Add(ttl)
	}
	grant := func(id string, who actor, perms ...nex.ProtocolPermission) nex.RoleGrant {
		limitsHash := nex.Hash(taskSpec.Scope + ":" + id)
		if id == "worker" && !workerDeadline.IsZero() {
			limitsHash = workerLimitsHash(grantDigest, workerDeadline)
		}
		return nex.RoleGrant{ID: id, Actor: who.public.ID(), Label: id, Scope: taskSpec.Scope, Permissions: perms, ExpiresAtHeight: h + 80, LimitsHash: limitsHash, EvidenceObligation: taskSpec.AcceptanceHash}
	}
	pSpec := nex.ProtocolSpec{
		Version: nex.ProtocolVersionV2, TaskID: taskSpec.ID(), Generation: gen, Nonce: sanitizeName(fmt.Sprintf("%s-g%d", nodeID, gen)),
		Purpose: taskSpec.Purpose, IntendedOutcome: taskSpec.Purpose, Scope: taskSpec.Scope,
		SpecificationHash: taskSpec.SpecificationHash, AcceptanceHash: taskSpec.AcceptanceHash, FailurePolicyHash: taskSpec.FailurePolicyHash,
		Initiator: l.planner.public.ID(), Participants: []nex.Public{l.planner.public, worker.public, l.witness.public},
		Roles:        []nex.RoleGrant{grant("owner", l.planner, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn), grant("worker", worker, nex.PermitWork, nex.PermitReturn), grant("witness", l.witness, nex.PermitReview)},
		WorkByHeight: h + 50, ReturnByHeight: h + 80, RequiredWitnesses: []string{l.witness.public.ID()}, DissentPolicy: "block", MaxEvents: 32,
		Return: nex.ReturnRequirements{SuccessArtifacts: []string{"output"}, FailureArtifacts: []string{"partial"}, AllowedDisposition: []string{"continue", "retry"}},
	}
	protoInst, err := nex.NewProtocol(pSpec)
	if err != nil {
		return nil, fmt.Errorf("nexum new protocol %q: %w", nodeID, err)
	}
	claimReq := nex.ClaimRequest{GoalID: l.goalID, TaskID: taskSpec.ID(), WorkerID: worker.public.ID(), RequestID: sanitizeName(fmt.Sprintf("claim-%s-g%d", nodeID, gen)), ProtocolID: protoInst.View().ID, ExpectedGeneration: attemptNum, LeaseUntilHeight: h + 90}
	claimSig := nex.Sign(l.planner.identity, nex.ClaimSignatureDomain, claimReq)
	lease, err := l.tasks.Claim(claimReq, claimSig, pSpec, h)
	if err != nil {
		return nil, fmt.Errorf("nexum claim task %q: %w", nodeID, err)
	}
	if _, err := l.attempts.Transact(lease.ProtocolID, h,
		newProtocolStep(lease.ProtocolID, "", l.planner, "", "admit", "admit-"+l.planner.public.ID()[:8], h, nil),
		newProtocolStep(lease.ProtocolID, "", worker, "", "admit", "admit-"+worker.public.ID()[:8], h, nil),
		newProtocolStep(lease.ProtocolID, "", l.witness, "", "admit", "admit-"+l.witness.public.ID()[:8], h, nil),
		newProtocolStep(lease.ProtocolID, pSpec.Scope, l.planner, "owner", "commit", "commit-"+l.planner.public.ID()[:8], h, nil),
	); err != nil {
		return nil, fmt.Errorf("nexum admit+commit %q: %w", nodeID, err)
	}
	return &ActiveAttempt{NodeID: nodeID, Task: taskSpec, Lease: lease, Spec: pSpec, Worker: worker, Claim: claimReq, ClaimSig: claimSig, ClaimHeight: h, WorkerDeadline: workerDeadline}, nil
}

// CompleteAttempt hashes outputContent into a NamedArtifact, runs review/resolution, and exports TaskHandoff.
func (l *RunLedger) CompleteAttempt(attempt *ActiveAttempt, outcome nex.TaskOutcome, outputContent, witnessAssessment string, upstreamInputs []nex.NamedArtifact) (*FinalizedNode, error) {
	if attempt == nil || attempt.Task.ID() != attempt.Lease.TaskID {
		return nil, nex.ErrTaskStale
	}
	if strings.HasPrefix(attempt.Task.Scope, workerScope) && outcome != nex.TaskRejected {
		return nil, errors.New("worker outcome requires checked worker completion")
	}
	// A failed worker may be rejected after its wall-clock deadline.
	return l.completeAttempt(nil, attempt, attempt.Task.SpecificationHash, outcome, outputContent, witnessAssessment, upstreamInputs)
}

// CompleteWorkerAttempt publishes work only under a current, matching signed lease.
func (l *RunLedger) CompleteWorkerAttempt(ctx context.Context, attempt *ActiveAttempt, grantDigest string, outcome nex.TaskOutcome, outputContent, witnessAssessment string, upstreamInputs []nex.NamedArtifact) (*FinalizedNode, error) {
	if ctx == nil {
		return nil, errors.New("worker completion requires a context")
	}
	if attempt == nil || !strings.HasPrefix(attempt.Task.Scope, workerScope) {
		return nil, nex.ErrTaskStale
	}
	return l.completeAttempt(ctx, attempt, grantDigest, outcome, outputContent, witnessAssessment, upstreamInputs)
}

func (l *RunLedger) completeAttempt(ctx context.Context, attempt *ActiveAttempt, grantDigest string, outcome nex.TaskOutcome, outputContent, witnessAssessment string, upstreamInputs []nex.NamedArtifact) (*FinalizedNode, error) {
	if outcome != nex.TaskIncomplete && outcome != nex.TaskAccepted && outcome != nex.TaskRejected {
		return nil, fmt.Errorf("unsupported outcome %q", outcome)
	}
	returnSlot := "output"
	if outcome == nex.TaskRejected {
		returnSlot = "partial"
	}
	sum := sha256.Sum256([]byte(outputContent))
	digestHex := hex.EncodeToString(sum[:])
	named := nex.NamedArtifact{Name: "output", Ref: nex.ArtifactRef{Digest: digestHex, Size: uint64(len(outputContent)), MediaType: "text/markdown"}}
	result, err := l.finalizeAttempt(ctx, attempt, grantDigest, outcome, named, returnSlot, witnessAssessment, upstreamInputs)
	if err != nil {
		return nil, err
	}

	if sg, _ := l.requireSharded(false); sg != nil {
		st, gErr := sg.GetTask(attempt.Task.ID())
		if gErr != nil && !errors.Is(gErr, nex.ErrNotFound) {
			return nil, fmt.Errorf("nexum sharded get %q: %w", attempt.NodeID, gErr)
		}
		if gErr == nil && st.State != nex.ShardedTaskCompleted {
			if _, cErr := sg.CompleteTask(attempt.Task.ID(), result.Outcome, digestHex); cErr != nil {
				return nil, fmt.Errorf("nexum sharded complete %q: %w", attempt.NodeID, cErr)
			}
		}
	}
	handoff, err := l.tasks.ExportHandoffRaw(attempt.Claim, attempt.ClaimSig)
	if err != nil {
		return nil, fmt.Errorf("nexum export handoff %q: %w", attempt.NodeID, err)
	}
	wireHandoff, err := json.Marshal(handoff)
	if err != nil {
		return nil, err
	}
	fin := FinalizedNode{
		NodeID: attempt.NodeID, TaskID: attempt.Task.ID(), ProtocolID: attempt.Lease.ProtocolID, Head: result.Head,
		Outcome: result.Outcome, Slot: returnSlot, Digest: digestHex, Size: uint64(len(outputContent)), Result: result, HandoffJSON: wireHandoff, WorkerDeadline: attempt.WorkerDeadline.UTC(),
	}
	l.mu.Lock()
	l.finalized[attempt.NodeID] = fin
	l.mu.Unlock()
	provenance.Project(l.runDir, handoff, fin.TaskID, nex.Hash(result), time.Now())
	return &fin, nil
}

// finalizeAttempt holds the logical height stable through publication of a worker
// result. Ordinary DAG protocol transactions retain their concurrent execution.
func (l *RunLedger) finalizeAttempt(ctx context.Context, attempt *ActiveAttempt, grantDigest string, outcome nex.TaskOutcome, named nex.NamedArtifact, returnSlot, witnessAssessment string, upstreamInputs []nex.NamedArtifact) (nex.TaskResult, error) {
	worker := strings.HasPrefix(attempt.Task.Scope, workerScope)
	workH := attempt.ClaimHeight + 1
	if worker {
		l.mu.Lock()
		defer l.mu.Unlock()
		if err := l.checkWorkerAuthorityLocked(attempt, grantDigest); err != nil {
			return nex.TaskResult{}, err
		}
		if ctx != nil {
			if err := checkWorkerDeadline(ctx, attempt.WorkerDeadline); err != nil {
				return nex.TaskResult{}, err
			}
		}
		workH = l.height
	}
	finalizeH := workH
	digestHex := named.Ref.Digest
	resOutcome, disposition := "accept", "continue"
	if outcome == nex.TaskRejected {
		resOutcome, disposition = "reject", "retry"
	}

	step := func(who actor, grantID, action string, h uint64, fill func(nex.ProtocolView, *nex.ProtocolCommand)) nex.ProtocolStep {
		build := newProtocolStep(attempt.Lease.ProtocolID, attempt.Spec.Scope, who, grantID, action, action+"-"+attempt.NodeID, h, fill)
		if ctx == nil {
			return build
		}
		return func(v nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
			if err := checkWorkerDeadline(ctx, attempt.WorkerDeadline); err != nil {
				return nex.ProtocolCommand{}, nil, false, err
			}
			return build(v)
		}
	}
	report := nex.WorkReport{
		Outcome: nex.WorkCompleted, Stage: "complete-" + sanitizeName(attempt.NodeID), ReasonHash: nex.Hash(attempt.Spec.Purpose), Evidence: []string{digestHex},
		Manifest: &nex.EvidenceManifest{Inputs: upstreamInputs, Outputs: []nex.NamedArtifact{named}, MethodHash: nex.Hash("nectere-node")},
	}
	reportStep := step(attempt.Worker, "worker", "report", workH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) { cmd.Report = &report })
	var finalView nex.ProtocolView
	var err error
	if outcome == nex.TaskIncomplete {
		if _, err = l.attempts.Transact(attempt.Lease.ProtocolID, workH, reportStep); err != nil {
			return nex.TaskResult{}, fmt.Errorf("nexum report %q: %w", attempt.NodeID, err)
		}
		finalizeH = attempt.Spec.ReturnByHeight
		finalView, err = l.attempts.Transact(attempt.Lease.ProtocolID, finalizeH,
			step(l.planner, "owner", "incomplete", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Incomplete = &nex.IncompleteReturn{ReasonHash: nex.Hash(nonEmpty(witnessAssessment, "coordinator budget or timeout reached")), Evidence: report.Evidence, Artifacts: []nex.NamedArtifact{named}}
			}),
		)
	} else {
		resolution := &nex.Resolution{ReportHash: nex.Hash(report), Outcome: resOutcome, ReasonHash: nex.Hash(nonEmpty(witnessAssessment, "coordinator resolution"))}
		finalView, err = l.attempts.Transact(attempt.Lease.ProtocolID, finalizeH, reportStep,
			step(l.witness, "witness", "review", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Review = &nex.WitnessReview{ReportHash: nex.Hash(report), AssessmentHash: nex.Hash(nonEmpty(witnessAssessment, "coordinator witness review"))}
			}),
			step(l.planner, "owner", "resolve", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) { cmd.Resolution = resolution }),
			step(attempt.Worker, "worker", "return", finalizeH, func(view nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Return = &nex.ReturnManifest{
					ResolutionHash: nex.Hash(resolution), ReviewsHash: nex.Hash(view.Reviews), Evidence: report.Evidence,
					Artifacts:   []nex.ReturnArtifact{{ID: returnSlot, Commitment: digestHex, ReuseRestrictions: "Verify digest before downstream reuse"}},
					Uncertainty: truncateText(nonEmpty(witnessAssessment, "verified by autonomous coordinator"), 180), SafeAssumptions: []string{"Executed under nectere supervisor"}, Disposition: disposition,
				}
			}),
		)
	}
	if err != nil {
		return nex.TaskResult{}, fmt.Errorf("nexum complete attempt %q: %w", attempt.NodeID, err)
	}
	if ctx != nil {
		if err := checkWorkerDeadline(ctx, attempt.WorkerDeadline); err != nil {
			return nex.TaskResult{}, err
		}
	}
	result, err := l.tasks.Finalize(attempt.Lease, finalView.Head, finalizeH)
	if err != nil {
		return nex.TaskResult{}, fmt.Errorf("nexum finalize %q: %w", attempt.NodeID, err)
	}
	if !worker {
		l.mu.Lock()
		defer l.mu.Unlock()
	}
	l.height = max(l.height, finalizeH+1)
	return result, nil
}

func checkWorkerDeadline(ctx context.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// VerifyUpstreamInput verifies a finalized upstream TaskHandoff offline and builds a NamedArtifact.
func VerifyUpstreamInput(fin FinalizedNode, inputName, rawContent string) (nex.NamedArtifact, error) {
	var handoff nex.TaskHandoff
	if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
		return nex.NamedArtifact{}, fmt.Errorf("unmarshal handoff for %q: %w", fin.NodeID, err)
	}
	return verifyUpstreamArtifact(handoff, fin, inputName, rawContent)
}

func verifyUpstreamArtifact(handoff nex.TaskHandoff, fin FinalizedNode, inputName, rawContent string) (nex.NamedArtifact, error) {
	res, err := nex.VerifyTaskHandoff(handoff, fin.TaskID, nex.Hash(fin.Result))
	if err != nil {
		return nex.NamedArtifact{}, fmt.Errorf("verify handoff for %q: %w", fin.NodeID, err)
	}
	ref := nex.ArtifactRef{Digest: fin.Digest, Size: fin.Size, MediaType: "text/markdown"}
	if err := ref.Verify(strings.NewReader(rawContent)); err != nil {
		return nex.NamedArtifact{}, fmt.Errorf("content digest mismatch for %q: %w", fin.NodeID, err)
	}
	for _, b := range res.Artifacts {
		if b.Slot == fin.Slot && b.Digest == fin.Digest {
			return nex.NamedArtifact{Name: sanitizeName(inputName), Ref: ref}, nil
		}
	}
	return nex.NamedArtifact{}, fmt.Errorf("handoff for %q missing artifact binding %q", fin.NodeID, fin.Slot)
}

// ResolveAccordGate creates a Nexum Accord over reviewer votes, verifies offline, and records GateResolution.
func (l *RunLedger) ResolveAccordGate(gate schema.GateSpec, votes []AccordVote) (*nex.GateResolution, error) {
	generated := make(map[string]actor)
	l.mu.Lock()
	for _, vid := range gate.Voters {
		if _, ok := l.voters[vid]; !ok {
			generated[vid] = actor{}
		}
	}
	l.mu.Unlock()
	for vid := range generated {
		vActor, err := newActor()
		if err != nil {
			return nil, err
		}
		generated[vid] = vActor
	}
	accordScope := "dag/gate/" + sanitizeName(gate.ID)
	participants := []nex.Public{l.planner.public}
	roles := []nex.AccordRoleGrant{{ID: "coordinator", Actor: l.planner.public.ID(), Scope: accordScope, Permissions: []nex.AccordPermission{nex.AccordPermitResolve}, ExpiresAtHeight: 80, LimitsHash: nex.Hash("dag coordinator attester & resolver")}}
	perms := []nex.AccordPermission{nex.AccordPermitVote}
	if gate.AllowVeto {
		perms = append(perms, nex.AccordPermitVeto)
	}
	voterActors, finalizedSnap := make(map[string]actor, len(gate.Voters)), make(map[string]FinalizedNode, len(gate.Voters))
	finalizedBySlot := make(map[string]FinalizedNode, len(gate.Voters))
	var evidenceSlots []nex.EvidenceSlot
	var totalWeight uint64
	l.mu.Lock()
	for _, vid := range gate.Voters {
		vActor, ok := l.voters[vid]
		if !ok {
			vActor = generated[vid]
			l.voters[vid] = vActor
		}
		voterActors[vid] = vActor
		participants = append(participants, vActor.public)
		w := max(uint64(1), gate.Weights[vid])
		totalWeight += w
		roles = append(roles, nex.AccordRoleGrant{ID: "voter-" + sanitizeName(vid), Actor: vActor.public.ID(), Scope: accordScope, DomainRoles: []string{"reviewer"}, Permissions: perms, Weight: w, ExpiresAtHeight: 50, LimitsHash: nex.Hash("voter:" + vid)})
		if fin, hasFin := l.finalized[vid]; hasFin {
			slotID := sanitizeName(vid)
			finalizedSnap[vid], finalizedBySlot[slotID] = fin, fin
			evidenceSlots = append(evidenceSlots, nex.EvidenceSlot{ID: slotID, Kind: nex.EvidenceTaskHandoff, GoalID: l.goalID, TaskID: fin.TaskID, ExpectedAuthority: l.planner.public.ID(), ExpectedResultHash: nex.Hash(fin.Result), MinGeneration: 1})
		}
	}
	l.mu.Unlock()
	if len(evidenceSlots) > 0 {
		roles[0].Permissions = []nex.AccordPermission{nex.AccordPermitAttest, nex.AccordPermitResolve}
	}
	options, allowedOpts := make([]nex.AccordOption, len(gate.Options)), make([]string, len(gate.Options))
	for i, optID := range gate.Options {
		normID := sanitizeName(optID)
		allowedOpts[i] = normID
		options[i] = nex.AccordOption{
			ID: normID, Title: "Branch option: " + optID, Priority: uint32(i + 1),
			Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: mapOptionToDisposition(normID), ActionHash: nex.Hash(gate.ID + ":" + normID), ParametersHash: nex.Hash(fmt.Sprintf(`{"gate":%q,"option":%q}`, gate.ID, normID))},
		}
	}
	quorum := cmp.Or(gate.Quorum, uint64(len(gate.Voters)))
	if quorum > uint64(len(gate.Voters)) {
		quorum = uint64(len(gate.Voters))
	}
	rules := nex.DecisionRules{
		BallotMode: nex.BallotSingleChoice, MinParticipationCount: quorum, MinParticipationWeight: quorum,
		MinApprovalCount: 1, MinApprovalWeight: max(uint64(1), (totalWeight/2)+1), TieBreak: nex.TieBreakLowestPriority,
		RequireIndependentResolver: true, Veto: nex.VetoPolicy{Mode: nex.VetoDisabled},
	}
	if gate.AllowVeto {
		rules.Veto = nex.VetoPolicy{Mode: nex.VetoBlocking, MaxVetoesPerActor: 1, RequireEvidence: len(evidenceSlots) > 0, AllowedDomainRoles: []string{"reviewer"}}
	}
	purpose := truncateText(nonEmpty(gate.Purpose, "Collective gate "+gate.ID), 240)
	accordID, err := l.accords.Create(nex.AccordSpec{
		Version: nex.AccordVersion, Nonce: sanitizeName("accord-" + gate.ID), Purpose: purpose, Scope: accordScope,
		PolicyHash: nex.Hash(gate.ID + ":" + strings.Join(gate.Options, ",")), Participants: participants, Roles: roles, Evidence: evidenceSlots, Options: options,
		VoteByHeight: 50, ResolveByHeight: 80, Rules: rules, MaxEvents: 64,
	})
	if err != nil {
		return nil, fmt.Errorf("create nexum Accord %q: %w", gate.ID, err)
	}
	accordStep := func(who actor, grantID, action, reqID string, h uint64, fill func(*nex.AccordCommand)) nex.AccordStep {
		return func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
			cmd := nex.AccordCommand{RequestID: sanitizeName(reqID), AccordID: accordID, Head: view.Head, Actor: who.public.ID(), GrantID: grantID, Scope: accordScope, Action: action, Height: h}
			fill(&cmd)
			sig, err := nex.SignAccordCommand(who.identity, cmd)
			return cmd, sig, err == nil, err
		}
	}
	var batchSteps []nex.AccordStep
	for _, slot := range evidenceSlots {
		slotID := slot.ID
		var ho nex.TaskHandoff
		if err := json.Unmarshal(finalizedBySlot[slotID].HandoffJSON, &ho); err != nil {
			return nil, err
		}
		batchSteps = append(batchSteps, accordStep(l.planner, "coordinator", "attest", "attest-"+slotID, 1, func(cmd *nex.AccordCommand) { cmd.Attest = &nex.AttestPayload{EvidenceID: slotID, Handoff: &ho} }))
	}
	vetoedByActor := make(map[string]bool)
	for _, v := range votes {
		vActor, ok := voterActors[v.VoterNodeID]
		opt := sanitizeName(v.OptionID)
		if !ok || !slices.Contains(allowedOpts, opt) {
			continue
		}
		grantID, rationale := "voter-"+sanitizeName(v.VoterNodeID), nonEmpty(v.Rationale, "reviewer vote")
		batchSteps = append(batchSteps, accordStep(vActor, grantID, "vote", "vote-"+v.VoterNodeID+"-"+opt, 1, func(cmd *nex.AccordCommand) {
			cmd.Vote = &nex.VotePayload{OptionID: opt, Position: nex.BallotApprove, RationaleHash: nex.Hash(rationale)}
		}))
		vetoOpt := sanitizeName(v.VetoOption)
		if !gate.AllowVeto || v.VetoOption == "" || vetoedByActor[v.VoterNodeID] || vetoOpt == opt || !slices.Contains(allowedOpts, vetoOpt) {
			continue
		}
		var evIDs []string
		if _, ok := finalizedSnap[v.VoterNodeID]; ok {
			evIDs = []string{sanitizeName(v.VoterNodeID)}
		}
		if rules.Veto.RequireEvidence && len(evIDs) == 0 {
			continue
		}
		vetoedByActor[v.VoterNodeID] = true
		vetoReason := nonEmpty(v.Rationale, "reviewer veto")
		batchSteps = append(batchSteps, accordStep(vActor, grantID, "veto", "veto-"+v.VoterNodeID+"-"+vetoOpt, 1, func(cmd *nex.AccordCommand) {
			cmd.Veto = &nex.VetoPayload{OptionID: vetoOpt, ReasonHash: nex.Hash(vetoReason), EvidenceIDs: evIDs}
		}))
	}
	if len(batchSteps) > 0 {
		if _, err := l.accords.Transact(accordID, 1, batchSteps...); err != nil {
			return nil, fmt.Errorf("accord attest+vote batch %q: %w", gate.ID, err)
		}
	}
	accordView, err := l.accords.Transact(accordID, 51, accordStep(l.planner, "coordinator", "resolve", "resolve-"+gate.ID, 51, func(cmd *nex.AccordCommand) {
		cmd.Resolve = &nex.ResolvePayload{ReasonHash: nex.Hash("deterministic accord resolution for " + gate.ID)}
	}))
	if err != nil {
		return nil, fmt.Errorf("accord resolve %q: %w", gate.ID, err)
	}
	bundle, err := l.accords.Export(accordID)
	if err != nil {
		return nil, fmt.Errorf("export accord bundle %q: %w", gate.ID, err)
	}
	if _, err := nex.VerifyAccordBundle(bundle, accordID, accordView.Head); err != nil {
		return nil, fmt.Errorf("verify accord bundle %q: %w", gate.ID, err)
	}
	if err := l.appendPlanRevision("gate-"+gate.ID, nil, []nex.AccordGate{{ID: sanitizeName(gate.ID), GoalID: l.goalID, AccordID: accordID, Purpose: purpose, AllowedOptions: allowedOpts}}); err != nil {
		return nil, fmt.Errorf("append AccordGate %q: %w", gate.ID, err)
	}
	res, err := l.tasks.RecordAccord(l.goalID, sanitizeName(gate.ID), bundle, accordView.Head)
	if err != nil {
		return nil, fmt.Errorf("record accord gate %q: %w", gate.ID, err)
	}
	l.mu.Lock()
	l.gates[gate.ID] = res
	l.mu.Unlock()
	return &res, nil
}

func sanitizeName(s string) string {
	out := strings.Trim(strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '-'
	}, s), "-")
	if len(out) > 60 {
		return out[:60]
	}
	return nonEmpty(out, "item")
}

func truncateText(s string, maxLen int) string {
	if s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " ")); len(s) > maxLen {
		return s[:maxLen]
	}
	return s
}

func mapOptionToDisposition(opt string) string {
	low := strings.ToLower(opt)
	for _, r := range []struct{ term, disp string }{
		{"revis", "remediate"}, {"remediat", "remediate"}, {"fix", "remediate"},
		{"retry", "retry"}, {"hold", "hold"}, {"pause", "hold"},
		{"refus", "refuse"}, {"reject", "refuse"}, {"block", "refuse"}, {"abort", "refuse"},
		{"renegotiat", "renegotiate"},
	} {
		if strings.Contains(low, r.term) {
			return r.disp
		}
	}
	return "continue"
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
