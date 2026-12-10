// Package nexumledger embeds github.com/WillBeebe/nexum/v3/nex to provide
// encrypted durable DAG checkpoints, generation-fenced TaskLeases, content-addressed
// SHA-256 ProtocolV2 TaskHandoffs, outcome-typed DAG scheduling, and optional
// AccordGate collective decision branching.
package nexumledger

import (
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
	Input      string
	TaskID     string
	ProtocolID string
	Head       string
	Slot       string
	Digest     string
	Outcome    nex.TaskOutcome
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
}

// FinalizedNode records a verified, cryptographically signed node completion.
type FinalizedNode struct {
	NodeID      string          `json:"node_id"`
	TaskID      string          `json:"task_id"`
	ProtocolID  string          `json:"protocol_id"`
	Head        string          `json:"head"`
	Outcome     nex.TaskOutcome `json:"outcome"`
	Slot        string          `json:"slot"`
	Digest      string          `json:"digest"`
	Size        uint64          `json:"size"`
	Result      nex.TaskResult  `json:"result"`
	HandoffJSON []byte          `json:"handoff_json"`
}

// AccordVote captures one reviewer node's extracted vote (and optional veto) for a Nexum AccordGate.
type AccordVote struct {
	VoterNodeID string
	OptionID    string
	VetoOption  string
	Rationale   string
}

// RunLedger manages the encrypted Nexum stores for a single DAG run.
type RunLedger struct {
	mu       sync.Mutex
	runDir   string
	goalID   string
	planHead string
	height   uint64

	planner actor
	witness actor
	voters  map[string]actor

	goals            *nex.GoalStore
	shardedGoals     *nex.ShardedGoalStore
	ownsShardedGoals bool
	goalStoreMode    string
	attempts         *nex.ProtocolStore
	tasks            *nex.CoordinationStore
	accords          *nex.AccordStore

	finalized map[string]FinalizedNode
	gates     map[string]nex.GateResolution
}

// LoadOrCreateVaultKey loads or creates a 32-byte AES-256-GCM vault key at keyPath (mode 0600).
func LoadOrCreateVaultKey(keyPath string) ([]byte, error) {
	if raw, err := os.ReadFile(keyPath); err == nil {
		if len(raw) == 32 {
			return raw, nil
		}
		if decoded, err := hex.DecodeString(strings.TrimSpace(string(raw))); err == nil && len(decoded) == 32 {
			return decoded, nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(keyPath), 0o700); err != nil {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(key)+"\n"), 0o600); err != nil {
		return nil, err
	}
	return key, nil
}

// OpenRunLedger initializes encrypted Nexum stores and creates the immutable GoalSpec.
// When NECTERE_GOAL_STORE=sharded is set, it also initializes an encrypted local
// ShardedGoalStore alongside the standard v2 GoalStore for backward compatibility.
func OpenRunLedger(baseDir, runID, purpose, constraints, completionPolicy string, key []byte) (*RunLedger, error) {
	return OpenRunLedgerWithOptions(baseDir, runID, purpose, constraints, completionPolicy, key, RunLedgerOptions{})
}

func openRunLedgerCore(baseDir, runID, purpose, constraints, completionPolicy string, key []byte, opts RunLedgerOptions) (*RunLedger, error) {
	mode, err := resolveLedgerGoalStoreMode(opts)
	if err != nil {
		return nil, err
	}
	runDir := filepath.Join(baseDir, runID)
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return nil, err
	}
	planner, err := newActor()
	if err != nil {
		return nil, err
	}
	witness, err := newActor()
	if err != nil {
		return nil, err
	}
	goals, err := nex.OpenGoalStore(filepath.Join(runDir, "goals"), key)
	if err != nil {
		return nil, fmt.Errorf("open nexum goal store: %w", err)
	}
	attempts, err := nex.OpenProtocolStore(filepath.Join(runDir, "protocols"), key)
	if err != nil {
		return nil, fmt.Errorf("open nexum protocol store: %w", err)
	}
	tasks, err := nex.OpenCoordinationStore(filepath.Join(runDir, "coordination"), key, goals, attempts)
	if err != nil {
		return nil, fmt.Errorf("open nexum coordination store: %w", err)
	}
	accords, err := nex.OpenAccordStore(filepath.Join(runDir, "accords"), key)
	if err != nil {
		return nil, fmt.Errorf("open nexum accord store: %w", err)
	}

	var (
		shardedGoals     *nex.ShardedGoalStore
		ownsShardedGoals bool
	)
	if mode == GoalStoreSharded {
		switch {
		case opts.ShardedStore != nil:
			shardedGoals = opts.ShardedStore
		case opts.UseMemorySharded:
			shardedGoals, err = nex.OpenMemoryShardedGoalStore(opts.ShardConfig)
			if err != nil {
				return nil, fmt.Errorf("open memory sharded goal store: %w", err)
			}
			ownsShardedGoals = true
		default:
			shardedGoals, err = nex.OpenLocalShardedGoalStore(filepath.Join(runDir, "sharded_goals"), key, opts.ShardConfig)
			if err != nil {
				return nil, fmt.Errorf("open local sharded goal store: %w", err)
			}
			ownsShardedGoals = true
		}
	}

	if strings.TrimSpace(purpose) == "" {
		purpose = "Execute composable multi-agent DAG " + runID
	}
	if strings.TrimSpace(constraints) == "" {
		constraints = "Zero-HITL Coordinator supervision with content-addressed TaskHandoffs"
	}
	if strings.TrimSpace(completionPolicy) == "" {
		completionPolicy = "Finalize every executed node via ProtocolV2 witness review or explicit incomplete closeout"
	}

	goalID, err := goals.Create(nex.GoalSpec{
		Nonce:                sanitizeNonce(runID),
		Purpose:              truncateText(purpose, 240),
		ConstraintsHash:      nex.Hash(constraints),
		CompletionPolicyHash: nex.Hash(completionPolicy),
		Planners:             []nex.Public{planner.public},
	})
	if err != nil {
		if ownsShardedGoals && shardedGoals != nil {
			_ = shardedGoals.Close()
		}
		return nil, fmt.Errorf("create nexum GoalSpec: %w", err)
	}
	return &RunLedger{
		runDir:           runDir,
		goalID:           goalID,
		planHead:         goalID,
		height:           1,
		planner:          planner,
		witness:          witness,
		voters:           make(map[string]actor),
		goals:            goals,
		shardedGoals:     shardedGoals,
		ownsShardedGoals: ownsShardedGoals,
		goalStoreMode:    mode,
		attempts:         attempts,
		tasks:            tasks,
		accords:          accords,
		finalized:        make(map[string]FinalizedNode),
		gates:            make(map[string]nex.GateResolution),
	}, nil
}

// GoalID returns the immutable SHA-256 GoalSpec identifier.
func (l *RunLedger) GoalID() string { return l.goalID }

// PlanHead returns the latest signed PlanRevision head hash.
func (l *RunLedger) PlanHead() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.planHead
}

// RegisterAndClaimTask appends a signed PlanRevision pinning exact upstream TaskHandoff
// digests and gate dependencies, claims a generation-fenced TaskLease, and commits ProtocolV2.
func (l *RunLedger) RegisterAndClaimTask(
	nodeID, purpose, acceptance string,
	deps []PinnedDep,
	gateDeps []nex.TaskGateDependency,
	attemptNum uint64,
) (*ActiveAttempt, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if strings.TrimSpace(purpose) == "" {
		purpose = "Execute DAG node " + nodeID
	}
	if strings.TrimSpace(acceptance) == "" {
		acceptance = "Satisfy node prompt and coordinator review"
	}

	nexDeps := make([]nex.TaskDependency, 0, len(deps))
	for _, d := range deps {
		nexDeps = append(nexDeps, nex.TaskDependency{
			Input:      sanitizeName(d.Input),
			TaskID:     d.TaskID,
			ProtocolID: d.ProtocolID,
			Head:       d.Head,
			Slot:       sanitizeName(d.Slot),
			Digest:     d.Digest,
			Outcome:    d.Outcome,
		})
	}

	taskSpec := nex.TaskSpec{
		GoalID:            l.goalID,
		Nonce:             sanitizeNonce(nodeID),
		Purpose:           truncateText(purpose, 240),
		Scope:             "dag/" + sanitizeName(nodeID),
		Authority:         l.planner.public,
		SpecificationHash: nex.Hash(purpose),
		AcceptanceHash:    nex.Hash(acceptance),
		FailurePolicyHash: nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected"),
		Outputs:           []string{"output"},
		FailureOutputs:    []string{"partial"},
		Dependencies:      nexDeps,
		GateDependencies:  gateDeps,
	}

	// Only append the TaskSpec on attempt 0 (first registration); retries reuse the immutable TaskSpec.
	if attemptNum == 0 {
		rev := nex.PlanRevision{
			GoalID:    l.goalID,
			Head:      l.planHead,
			Planner:   l.planner.public.ID(),
			RequestID: sanitizeName(fmt.Sprintf("add-%s", nodeID)),
			Tasks:     []nex.TaskSpec{taskSpec},
		}
		newHead, err := l.goals.Apply(rev, nex.Sign(l.planner.identity, nex.PlanSignatureDomain, rev))
		if err != nil {
			return nil, fmt.Errorf("nexum append task %q: %w", nodeID, err)
		}
		l.planHead = newHead
		if l.shardedGoals != nil {
			if _, gErr := l.shardedGoals.GetTask(taskSpec.ID()); errors.Is(gErr, nex.ErrNotFound) {
				if pErr := l.shardedGoals.PutTask(nex.ShardedTaskFromSpec(taskSpec)); pErr != nil {
					return nil, fmt.Errorf("nexum sharded append task %q: %w", nodeID, pErr)
				}
			} else if gErr != nil {
				return nil, fmt.Errorf("nexum sharded lookup task %q: %w", nodeID, gErr)
			}
		}
	}

	worker, err := newActor()
	if err != nil {
		return nil, err
	}
	l.voters[nodeID] = worker

	h := l.height
	l.height++
	gen := attemptNum + 1
	grant := func(id string, who actor, perms ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{
			ID:                 id,
			Actor:              who.public.ID(),
			Label:              id,
			Scope:              taskSpec.Scope,
			Permissions:        perms,
			ExpiresAtHeight:    h + 80,
			LimitsHash:         nex.Hash(taskSpec.Scope + ":" + id),
			EvidenceObligation: taskSpec.AcceptanceHash,
		}
	}

	pSpec := nex.ProtocolSpec{
		Version:           nex.ProtocolVersionV2,
		TaskID:            taskSpec.ID(),
		Generation:        gen,
		Nonce:             sanitizeNonce(fmt.Sprintf("%s-g%d", nodeID, gen)),
		Purpose:           taskSpec.Purpose,
		IntendedOutcome:   taskSpec.Purpose,
		Scope:             taskSpec.Scope,
		SpecificationHash: taskSpec.SpecificationHash,
		AcceptanceHash:    taskSpec.AcceptanceHash,
		FailurePolicyHash: taskSpec.FailurePolicyHash,
		Initiator:         l.planner.public.ID(),
		Participants:      []nex.Public{l.planner.public, worker.public, l.witness.public},
		Roles: []nex.RoleGrant{
			grant("owner", l.planner, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn),
			grant("worker", worker, nex.PermitWork, nex.PermitReturn),
			grant("witness", l.witness, nex.PermitReview),
		},
		WorkByHeight:      h + 50,
		ReturnByHeight:    h + 80,
		RequiredWitnesses: []string{l.witness.public.ID()},
		DissentPolicy:     "block",
		MaxEvents:         32,
		Return: nex.ReturnRequirements{
			SuccessArtifacts:   []string{"output"},
			FailureArtifacts:   []string{"partial"},
			AllowedDisposition: []string{"continue", "retry"},
		},
	}
	protoInst, err := nex.NewProtocol(pSpec)
	if err != nil {
		return nil, fmt.Errorf("nexum new protocol %q: %w", nodeID, err)
	}
	claimReq := nex.ClaimRequest{
		GoalID:             l.goalID,
		TaskID:             taskSpec.ID(),
		WorkerID:           worker.public.ID(),
		RequestID:          sanitizeName(fmt.Sprintf("claim-%s-g%d", nodeID, gen)),
		ProtocolID:         protoInst.View().ID,
		ExpectedGeneration: attemptNum,
		LeaseUntilHeight:   h + 90,
	}
	claimSig := nex.Sign(l.planner.identity, nex.ClaimSignatureDomain, claimReq)
	lease, err := l.tasks.Claim(claimReq, claimSig, pSpec, h)
	if err != nil {
		return nil, fmt.Errorf("nexum claim task %q: %w", nodeID, err)
	}

	// Admit all participants and commit protocol atomically in ONE ProtocolStore.Transact.
	protoStep := func(who actor, grantID, scope, action string) nex.ProtocolStep {
		return func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
			cmd := nex.ProtocolCommand{
				ProtocolID: lease.ProtocolID,
				Head:       view.Head,
				Actor:      who.public.ID(),
				GrantID:    grantID,
				Scope:      scope,
				Action:     action,
				RequestID:  sanitizeName(action + "-" + who.public.ID()[:8]),
				Height:     h,
			}
			return cmd, nex.Sign(who.identity, "protocol", cmd), true, nil
		}
	}
	if _, err := l.attempts.Transact(
		lease.ProtocolID,
		h,
		protoStep(l.planner, "", "", "admit"),
		protoStep(worker, "", "", "admit"),
		protoStep(l.witness, "", "", "admit"),
		protoStep(l.planner, "owner", pSpec.Scope, "commit"),
	); err != nil {
		return nil, fmt.Errorf("nexum admit+commit %q: %w", nodeID, err)
	}

	return &ActiveAttempt{
		NodeID:      nodeID,
		Task:        taskSpec,
		Lease:       lease,
		Spec:        pSpec,
		Worker:      worker,
		Claim:       claimReq,
		ClaimSig:    claimSig,
		ClaimHeight: h,
	}, nil
}

// CompleteAttempt hashes the node output into a content-addressed NamedArtifact,
// executes witness review & resolution (or incomplete closeout), finalizes the
// TaskResult, exports a portable TaskHandoff, and verifies it offline.
func (l *RunLedger) CompleteAttempt(
	attempt *ActiveAttempt,
	outcome nex.TaskOutcome,
	outputContent string,
	witnessAssessment string,
	upstreamInputs []nex.NamedArtifact,
) (*FinalizedNode, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	reportSlot := "output"
	returnSlot := "output"
	if outcome == nex.TaskRejected {
		returnSlot = "partial"
	}
	digestBytes := sha256.Sum256([]byte(outputContent))
	digestHex := hex.EncodeToString(digestBytes[:])
	named := nex.NamedArtifact{
		Name: reportSlot,
		Ref: nex.ArtifactRef{
			Digest:    digestHex,
			Size:      uint64(len(outputContent)),
			MediaType: "text/markdown",
		},
	}

	workH := attempt.ClaimHeight + 1
	buildStep := func(who actor, grantID, action string, h uint64, fill func(nex.ProtocolView, *nex.ProtocolCommand)) nex.ProtocolStep {
		return func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
			cmd := nex.ProtocolCommand{
				ProtocolID: attempt.Lease.ProtocolID,
				Head:       view.Head,
				Actor:      who.public.ID(),
				GrantID:    grantID,
				Scope:      attempt.Spec.Scope,
				Action:     action,
				RequestID:  sanitizeName(action + "-" + attempt.NodeID),
				Height:     h,
			}
			if fill != nil {
				fill(view, &cmd)
			}
			return cmd, nex.Sign(who.identity, "protocol", cmd), true, nil
		}
	}

	report := nex.WorkReport{
		Outcome:    nex.WorkCompleted,
		Stage:      "complete-" + sanitizeName(attempt.NodeID),
		ReasonHash: nex.Hash(attempt.Spec.Purpose),
		Evidence:   []string{digestHex},
		Manifest: &nex.EvidenceManifest{
			Inputs:     upstreamInputs,
			Outputs:    []nex.NamedArtifact{named},
			MethodHash: nex.Hash("nectere-node"),
		},
	}

	var finalHead string
	var finalizeH uint64
	switch outcome {
	case nex.TaskIncomplete:
		if _, err := l.attempts.Transact(attempt.Lease.ProtocolID, workH,
			buildStep(attempt.Worker, "worker", "report", workH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Report = &report
			}),
		); err != nil {
			return nil, fmt.Errorf("nexum report %q: %w", attempt.NodeID, err)
		}
		finalizeH = attempt.Spec.ReturnByHeight
		incView, err := l.attempts.Transact(attempt.Lease.ProtocolID, finalizeH,
			buildStep(l.planner, "owner", "incomplete", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Incomplete = &nex.IncompleteReturn{
					ReasonHash: nex.Hash(nonEmpty(witnessAssessment, "coordinator budget or timeout reached")),
					Evidence:   report.Evidence,
					Artifacts:  []nex.NamedArtifact{named},
				}
			}),
		)
		if err != nil {
			return nil, fmt.Errorf("nexum incomplete %q: %w", attempt.NodeID, err)
		}
		finalHead = incView.Head
	case nex.TaskAccepted, nex.TaskRejected:
		finalizeH = workH
		resOutcome := "accept"
		disposition := "continue"
		if outcome == nex.TaskRejected {
			resOutcome = "reject"
			disposition = "retry"
		}
		resolution := &nex.Resolution{
			ReportHash: nex.Hash(report),
			Outcome:    resOutcome,
			ReasonHash: nex.Hash(nonEmpty(witnessAssessment, "coordinator resolution")),
		}
		finalView, err := l.attempts.Transact(
			attempt.Lease.ProtocolID,
			finalizeH,
			buildStep(attempt.Worker, "worker", "report", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Report = &report
			}),
			buildStep(l.witness, "witness", "review", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Review = &nex.WitnessReview{
					ReportHash:     nex.Hash(report),
					AssessmentHash: nex.Hash(nonEmpty(witnessAssessment, "coordinator witness review")),
				}
			}),
			buildStep(l.planner, "owner", "resolve", finalizeH, func(_ nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Resolution = resolution
			}),
			buildStep(attempt.Worker, "worker", "return", finalizeH, func(view nex.ProtocolView, cmd *nex.ProtocolCommand) {
				cmd.Return = &nex.ReturnManifest{
					ResolutionHash:  nex.Hash(resolution),
					ReviewsHash:     nex.Hash(view.Reviews),
					Evidence:        report.Evidence,
					Artifacts:       []nex.ReturnArtifact{{ID: returnSlot, Commitment: digestHex, ReuseRestrictions: "Verify digest before downstream reuse"}},
					Uncertainty:     truncateText(nonEmpty(witnessAssessment, "verified by autonomous coordinator"), 180),
					SafeAssumptions: []string{"Executed under nectere supervisor"},
					Disposition:     disposition,
				}
			}),
		)
		if err != nil {
			return nil, fmt.Errorf("nexum complete attempt %q: %w", attempt.NodeID, err)
		}
		finalHead = finalView.Head
	default:
		return nil, fmt.Errorf("unsupported outcome %q", outcome)
	}

	if finalizeH >= l.height {
		l.height = finalizeH + 1
	}

	result, err := l.tasks.Finalize(attempt.Lease, finalHead, finalizeH)
	if err != nil {
		return nil, fmt.Errorf("nexum finalize %q: %w", attempt.NodeID, err)
	}
	if l.shardedGoals != nil {
		if st, gErr := l.shardedGoals.GetTask(attempt.Task.ID()); gErr == nil && st.State != nex.ShardedTaskCompleted {
			if _, cErr := l.shardedGoals.CompleteTask(attempt.Task.ID(), result.Outcome, digestHex); cErr != nil {
				return nil, fmt.Errorf("nexum sharded complete %q: %w", attempt.NodeID, cErr)
			}
		} else if gErr != nil && !errors.Is(gErr, nex.ErrNotFound) {
			return nil, fmt.Errorf("nexum sharded get %q: %w", attempt.NodeID, gErr)
		}
	}
	// ExportHandoffRaw skips redundant re-verification right after local Finalize();
	// downstream consumers still run full offline VerifyTaskHandoff via VerifyUpstreamInput.
	handoff, err := l.tasks.ExportHandoffRaw(attempt.Claim, attempt.ClaimSig)
	if err != nil {
		return nil, fmt.Errorf("nexum export handoff %q: %w", attempt.NodeID, err)
	}
	wireHandoff, err := json.Marshal(handoff)
	if err != nil {
		return nil, err
	}

	fin := FinalizedNode{
		NodeID:      attempt.NodeID,
		TaskID:      attempt.Task.ID(),
		ProtocolID:  attempt.Lease.ProtocolID,
		Head:        result.Head,
		Outcome:     result.Outcome,
		Slot:        returnSlot,
		Digest:      digestHex,
		Size:        uint64(len(outputContent)),
		Result:      result,
		HandoffJSON: wireHandoff,
	}
	l.finalized[attempt.NodeID] = fin
	return &fin, nil
}

// VerifyUpstreamInput verifies a finalized upstream TaskHandoff offline and builds a NamedArtifact
// bound to the exact SHA-256 digest for downstream ProtocolV2 EvidenceManifests.
func VerifyUpstreamInput(fin FinalizedNode, inputName, rawContent string) (nex.NamedArtifact, error) {
	var handoff nex.TaskHandoff
	if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
		return nex.NamedArtifact{}, fmt.Errorf("unmarshal handoff for %q: %w", fin.NodeID, err)
	}
	res, err := nex.VerifyTaskHandoff(handoff, fin.TaskID, nex.Hash(fin.Result))
	if err != nil {
		return nex.NamedArtifact{}, fmt.Errorf("verify handoff for %q: %w", fin.NodeID, err)
	}
	ref := nex.ArtifactRef{
		Digest:    fin.Digest,
		Size:      fin.Size,
		MediaType: "text/markdown",
	}
	if err := ref.Verify(strings.NewReader(rawContent)); err != nil {
		return nex.NamedArtifact{}, fmt.Errorf("content digest mismatch for %q: %w", fin.NodeID, err)
	}
	for _, binding := range res.Artifacts {
		if binding.Slot == fin.Slot && binding.Digest == fin.Digest {
			return nex.NamedArtifact{Name: sanitizeName(inputName), Ref: ref}, nil
		}
	}
	return nex.NamedArtifact{}, fmt.Errorf("handoff for %q missing artifact binding %q", fin.NodeID, fin.Slot)
}

// ResolveAccordGate creates a Nexum Accord over reviewer votes, attests upstream handoffs,
// tallies and verifies the AccordBundle offline, declares the AccordGate on the GoalPlan,
// and persists the GateResolution in CoordinationStore.
func (l *RunLedger) ResolveAccordGate(gate schema.GateSpec, votes []AccordVote) (*nex.GateResolution, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	accordScope := "dag/gate/" + sanitizeName(gate.ID)
	participants := []nex.Public{l.planner.public}
	coordPerms := []nex.AccordPermission{nex.AccordPermitResolve}
	roles := []nex.AccordRoleGrant{
		{
			ID:              "coordinator",
			Actor:           l.planner.public.ID(),
			Scope:           accordScope,
			Permissions:     coordPerms,
			ExpiresAtHeight: 80,
			LimitsHash:      nex.Hash("dag coordinator attester & resolver"),
		},
	}

	voterActors := make(map[string]actor, len(gate.Voters))
	evidenceSlots := make([]nex.EvidenceSlot, 0, len(gate.Voters))
	var totalWeight uint64
	for _, voterID := range gate.Voters {
		vActor, ok := l.voters[voterID]
		if !ok {
			var err error
			vActor, err = newActor()
			if err != nil {
				return nil, err
			}
			l.voters[voterID] = vActor
		}
		voterActors[voterID] = vActor
		participants = append(participants, vActor.public)
		w := uint64(1)
		if gate.Weights != nil && gate.Weights[voterID] > 0 {
			w = gate.Weights[voterID]
		}
		totalWeight += w
		perms := []nex.AccordPermission{nex.AccordPermitVote}
		if gate.AllowVeto {
			perms = append(perms, nex.AccordPermitVeto)
		}
		roles = append(roles, nex.AccordRoleGrant{
			ID:              "voter-" + sanitizeName(voterID),
			Actor:           vActor.public.ID(),
			Scope:           accordScope,
			DomainRoles:     []string{"reviewer"},
			Permissions:     perms,
			Weight:          w,
			ExpiresAtHeight: 50,
			LimitsHash:      nex.Hash("voter:" + voterID),
		})
		if fin, ok := l.finalized[voterID]; ok {
			evidenceSlots = append(evidenceSlots, nex.EvidenceSlot{
				ID:                 sanitizeName(voterID),
				Kind:               nex.EvidenceTaskHandoff,
				GoalID:             l.goalID,
				TaskID:             fin.TaskID,
				ExpectedAuthority:  l.planner.public.ID(),
				ExpectedResultHash: nex.Hash(fin.Result),
				MinGeneration:      1,
			})
		}
	}
	if len(evidenceSlots) > 0 {
		roles[0].Permissions = []nex.AccordPermission{nex.AccordPermitAttest, nex.AccordPermitResolve}
	}

	options := make([]nex.AccordOption, 0, len(gate.Options))
	for i, optID := range gate.Options {
		normID := sanitizeName(optID)
		options = append(options, nex.AccordOption{
			ID:       normID,
			Title:    "Branch option: " + optID,
			Priority: uint32(i + 1),
			Binding: nex.OptionBinding{
				Kind:           nex.BindingDisposition,
				Disposition:    mapOptionToDisposition(normID),
				ActionHash:     nex.Hash(gate.ID + ":" + normID),
				ParametersHash: nex.Hash(fmt.Sprintf(`{"gate":%q,"option":%q}`, gate.ID, normID)),
			},
		})
	}

	quorum := gate.Quorum
	if quorum == 0 {
		quorum = uint64(len(gate.Voters))
	}
	if quorum > uint64(len(gate.Voters)) {
		quorum = uint64(len(gate.Voters))
	}
	minApprovalWeight := (totalWeight / 2) + 1
	if minApprovalWeight == 0 {
		minApprovalWeight = 1
	}

	rules := nex.DecisionRules{
		BallotMode:                 nex.BallotSingleChoice,
		MinParticipationCount:      quorum,
		MinParticipationWeight:     quorum,
		MinApprovalCount:           1,
		MinApprovalWeight:          minApprovalWeight,
		TieBreak:                   nex.TieBreakLowestPriority,
		RequireIndependentResolver: true,
		Veto:                       nex.VetoPolicy{Mode: nex.VetoDisabled},
	}
	if gate.AllowVeto {
		rules.Veto = nex.VetoPolicy{
			Mode:               nex.VetoBlocking,
			MaxVetoesPerActor:  1,
			RequireEvidence:    len(evidenceSlots) > 0,
			AllowedDomainRoles: []string{"reviewer"},
		}
	}

	accordSpec := nex.AccordSpec{
		Version:         nex.AccordVersion,
		Nonce:           sanitizeNonce("accord-" + gate.ID),
		Purpose:         truncateText(nonEmpty(gate.Purpose, "Collective gate "+gate.ID), 240),
		Scope:           accordScope,
		PolicyHash:      nex.Hash(gate.ID + ":" + strings.Join(gate.Options, ",")),
		Participants:    participants,
		Roles:           roles,
		Evidence:        evidenceSlots,
		Options:         options,
		VoteByHeight:    50,
		ResolveByHeight: 80,
		Rules:           rules,
		MaxEvents:       64,
	}
	accordID, err := l.accords.Create(accordSpec)
	if err != nil {
		return nil, fmt.Errorf("create nexum Accord %q: %w", gate.ID, err)
	}

	accordStep := func(who actor, grantID, action, reqID string, h uint64, fill func(*nex.AccordCommand)) nex.AccordStep {
		return func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
			cmd := nex.AccordCommand{
				RequestID: sanitizeName(reqID),
				AccordID:  accordID,
				Head:      view.Head,
				Actor:     who.public.ID(),
				GrantID:   grantID,
				Scope:     accordScope,
				Action:    action,
				Height:    h,
			}
			if fill != nil {
				fill(&cmd)
			}
			sig, err := nex.SignAccordCommand(who.identity, cmd)
			if err != nil {
				return nex.AccordCommand{}, nil, false, err
			}
			return cmd, sig, true, nil
		}
	}

	// Attest all finalized voter TaskHandoffs, cast ballots, and apply valid vetoes
	// atomically in ONE AccordStore.Transact at height=1.
	var batchSteps []nex.AccordStep
	for _, slot := range evidenceSlots {
		slotID := slot.ID
		fin := l.finalized[slotID]
		var handoff nex.TaskHandoff
		if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
			return nil, err
		}
		ho := handoff
		batchSteps = append(batchSteps, accordStep(l.planner, "coordinator", "attest", "attest-"+slotID, 1, func(cmd *nex.AccordCommand) {
			hoCopy := ho
			cmd.Attest = &nex.AttestPayload{EvidenceID: slotID, Handoff: &hoCopy}
		}))
	}

	vetoedByActor := make(map[string]bool)
	for _, v := range votes {
		vActor, ok := voterActors[v.VoterNodeID]
		if !ok {
			continue
		}
		opt := sanitizeName(v.OptionID)
		if !slices.ContainsFunc(options, func(o nex.AccordOption) bool { return o.ID == opt }) {
			continue
		}
		grantID := "voter-" + sanitizeName(v.VoterNodeID)
		rationale := nonEmpty(v.Rationale, "reviewer vote")
		voterNodeID := v.VoterNodeID
		batchSteps = append(batchSteps, accordStep(vActor, grantID, "vote", "vote-"+voterNodeID+"-"+opt, 1, func(cmd *nex.AccordCommand) {
			cmd.Vote = &nex.VotePayload{
				OptionID:      opt,
				Position:      nex.BallotApprove,
				RationaleHash: nex.Hash(rationale),
			}
		}))
		if gate.AllowVeto && v.VetoOption != "" && !vetoedByActor[voterNodeID] {
			vetoOpt := sanitizeName(v.VetoOption)
			if vetoOpt != opt && slices.ContainsFunc(options, func(o nex.AccordOption) bool { return o.ID == vetoOpt }) {
				var evIDs []string
				if _, ok := l.finalized[voterNodeID]; ok {
					evIDs = []string{sanitizeName(voterNodeID)}
				}
				if !rules.Veto.RequireEvidence || len(evIDs) > 0 {
					vetoedByActor[voterNodeID] = true
					vetoReason := nonEmpty(v.Rationale, "reviewer veto")
					batchSteps = append(batchSteps, accordStep(vActor, grantID, "veto", "veto-"+voterNodeID+"-"+vetoOpt, 1, func(cmd *nex.AccordCommand) {
						cmd.Veto = &nex.VetoPayload{
							OptionID:    vetoOpt,
							ReasonHash:  nex.Hash(vetoReason),
							EvidenceIDs: evIDs,
						}
					}))
				}
			}
		}
	}
	if len(batchSteps) > 0 {
		if _, err := l.accords.Transact(accordID, 1, batchSteps...); err != nil {
			return nil, fmt.Errorf("accord attest+vote batch %q: %w", gate.ID, err)
		}
	}

	// Resolve Accord atomically via AccordStore.Transact at height >= VoteByHeight + 1.
	resolveH := accordSpec.VoteByHeight + 1
	accordView, err := l.accords.Transact(accordID, resolveH, accordStep(l.planner, "coordinator", "resolve", "resolve-"+gate.ID, resolveH, func(cmd *nex.AccordCommand) {
		cmd.Resolve = &nex.ResolvePayload{
			ReasonHash: nex.Hash("deterministic accord resolution for " + gate.ID),
		}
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

	// Declare the AccordGate in a signed PlanRevision and record its verified terminal resolution.
	allowedOpts := make([]string, len(options))
	for i, o := range options {
		allowedOpts[i] = o.ID
	}
	rev := nex.PlanRevision{
		GoalID:    l.goalID,
		Head:      l.planHead,
		Planner:   l.planner.public.ID(),
		RequestID: sanitizeName("gate-" + gate.ID),
		Gates: []nex.AccordGate{
			{
				ID:             sanitizeName(gate.ID),
				GoalID:         l.goalID,
				AccordID:       accordID,
				Purpose:        accordSpec.Purpose,
				AllowedOptions: allowedOpts,
			},
		},
	}
	newHead, err := l.goals.Apply(rev, nex.Sign(l.planner.identity, nex.PlanSignatureDomain, rev))
	if err != nil {
		return nil, fmt.Errorf("append AccordGate %q: %w", gate.ID, err)
	}
	l.planHead = newHead

	res, err := l.tasks.RecordAccord(l.goalID, sanitizeName(gate.ID), bundle, accordView.Head)
	if err != nil {
		return nil, fmt.Errorf("record accord gate %q: %w", gate.ID, err)
	}
	l.gates[gate.ID] = res
	return &res, nil
}

// GoalPlan returns the current signed GoalPlan for inspection or ReadyTasksWithGates queries.
func (l *RunLedger) GoalPlan() (nex.GoalPlan, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.goals.View(l.goalID)
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "item"
	}
	if len(out) > 60 {
		return out[:60]
	}
	return out
}

func sanitizeNonce(s string) string {
	return sanitizeName(s)
}

func truncateText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}

func mapOptionToDisposition(opt string) string {
	low := strings.ToLower(opt)
	switch {
	case strings.Contains(low, "revis"), strings.Contains(low, "remediat"), strings.Contains(low, "fix"):
		return "remediate"
	case strings.Contains(low, "retry"):
		return "retry"
	case strings.Contains(low, "hold"), strings.Contains(low, "pause"):
		return "hold"
	case strings.Contains(low, "refus"), strings.Contains(low, "reject"), strings.Contains(low, "block"), strings.Contains(low, "abort"):
		return "refuse"
	case strings.Contains(low, "renegotiat"):
		return "renegotiate"
	default:
		return "continue"
	}
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
