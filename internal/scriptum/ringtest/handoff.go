// Package ringtest supplies a private, in-memory Nexum task for load tests.
// It generates all three identities and simulates approval. Production callers
// must obtain an independently reviewed handoff from their own coordinator.
package ringtest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

// Claim exposes the keys and lease pins needed before opening a test draft.
type Claim struct {
	Integrator, Witness nex.Identity
	TaskID              string
	Generation          uint64

	owner     nex.Identity
	ownerPub  nex.Public
	workerPub nex.Public
	witPub    nex.Public
	db        *sql.DB
	tasks     *nex.CoordinationStore
	attempts  *nex.ProtocolV3Store
	task      nex.TaskSpec
	spec      nex.ProtocolSpecV3
	request   nex.ClaimRequest
	claimV3   nex.TaskClaimV3
	signature []byte
	lease     nex.TaskLease
}

// New plans and claims a two-output task. Close the claim after the test.
func New() (*Claim, error) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // A SQLite memory database belongs to its connection.
	c := &Claim{db: db}
	if err := c.open(); err != nil {
		db.Close()
		return nil, err
	}
	return c, nil
}

func (c *Claim) Close() error { return c.db.Close() }

const scope = "scriptum/ring/load"

func (c *Claim) open() error {
	ctx := context.Background()
	key := make([]byte, 32)
	rand.Read(key)
	goals, err := nex.OpenSQLGoalStore(ctx, c.db, nex.SQLDialectSQLite, "goals", key)
	if err != nil {
		return err
	}
	c.attempts, err = nex.OpenSQLProtocolV3Store(ctx, c.db, nex.SQLDialectSQLite, "attempts", key)
	if err != nil {
		return err
	}
	c.tasks, err = nex.OpenSQLCoordinationStore(ctx, c.db, nex.SQLDialectSQLite, "tasks", key, goals, c.attempts)
	if err != nil {
		return err
	}
	var pubs [3]nex.Public
	for i, actor := range []*nex.Identity{&c.owner, &c.Integrator, &c.Witness} {
		*actor, err = nex.NewIdentity()
		if err != nil {
			return err
		}
		pubs[i], err = actor.Public()
		if err != nil {
			return err
		}
	}
	c.ownerPub, c.workerPub, c.witPub = pubs[0], pubs[1], pubs[2]
	owner, worker, witness := c.ownerPub.ID(), c.workerPub.ID(), c.witPub.ID()
	goal, err := goals.Create(nex.GoalSpec{
		Nonce: "ring", Purpose: "Exercise signed collaboration", Planners: pubs[:1],
		ConstraintsHash: nex.Hash(scope), CompletionPolicyHash: nex.Hash("independent review"),
	})
	if err != nil {
		return err
	}
	task := nex.TaskSpec{
		GoalID: goal, Nonce: "edit", Purpose: "Publish one verified patch", Scope: scope,
		SpecificationHash: nex.Hash("edit"), AcceptanceHash: nex.Hash("replay"), FailurePolicyHash: nex.Hash("withhold"),
		Authority: pubs[0], Outputs: []string{"patch", "scriptum"}, FailureOutputs: []string{"failure"},
	}
	c.task = task
	plan := nex.PlanRevision{GoalID: goal, Head: goal, Planner: owner, RequestID: "plan", Tasks: []nex.TaskSpec{task}}
	if _, err := goals.Apply(plan, nex.Sign(c.owner, nex.PlanSignatureDomain, plan)); err != nil {
		return err
	}
	protocolID := nex.Hash(struct {
		GoalID, TaskID string
		Generation     uint64
	}{goal, task.ID(), 1})
	c.spec = nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protocolID,
		Nonce:        "attempt",
		Purpose:      task.Purpose,
		Participants: pubs[:],
		Stages: []nex.StageSpec{
			{
				ID:               "execute",
				Name:             "Reviewed patch",
				Kind:             nex.StageKindWork,
				Entry:            true,
				Terminal:         true,
				AllowedWorkers:   []string{worker},
				AllowedWitnesses: []string{witness},
				AllowedDeciders:  []string{owner},
				Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 1, RequiredFamilies: 1},
			},
		},
		ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: true, MaxAllowedMajor: 0, MinAverageScore: 0.75},
	}
	specDigest, err := c.spec.Digest()
	if err != nil {
		return err
	}
	c.request = nex.ClaimRequest{GoalID: goal, TaskID: task.ID(), WorkerID: worker, RequestID: "claim", ProtocolID: protocolID, LeaseUntilHeight: 41}
	c.signature = nex.Sign(c.owner, nex.ClaimSignatureDomain, c.request)
	c.claimV3, err = nex.SignTaskClaimV3(c.owner, nex.TaskClaimV3{
		GoalID: goal, TaskID: task.ID(), AuthorityID: owner, WorkerID: worker,
		RequestID: "claim", ProtocolID: protocolID, SpecDigest: specDigest,
		ExpectedGeneration: 0, Generation: 1, LeaseUntilHeight: 41,
	})
	if err != nil {
		return err
	}
	c.lease, err = c.tasks.Claim(c.request, c.signature, c.spec, 1)
	if err != nil {
		return err
	}
	c.TaskID, c.Generation = c.lease.TaskID, c.lease.Generation
	return nil
}

// Accept signs the simulated review, finalizes the lease and exports the
// V3 handoff alongside the independently obtained coordinator result hash.
func (c *Claim) Accept(patch, evidence string) (nex.TaskHandoffV3, string, error) {
	ref := func(body, media string) nex.ArtifactRef {
		return nex.ArtifactRef{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(body))), Size: uint64(len(body)), MediaType: media}
	}
	outputs := []nex.NamedArtifact{{Name: "patch", Ref: ref(patch, "text/plain")}, {Name: "scriptum", Ref: ref(evidence, "application/json")}}
	digests := []string{outputs[0].Ref.Digest, outputs[1].Ref.Digest}
	const height = 2
	specDigest, err := c.spec.Digest()
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	rep, err := nex.SignStageReport(c.Integrator, nex.StageReport{
		ProtocolID:  c.spec.ProtocolID,
		SpecDigest:  specDigest,
		StageID:     "execute",
		WorkerID:    c.workerPub.ID(),
		ModelFamily: "default",
		Digest:      nex.Hash(digests),
		Summary:     "load test submission",
		SubmittedAt: max(int64(1), time.Now().Unix()),
	})
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	challenge, err := nex.ComputeReviewChallengeDigest(c.spec, "execute", rep.Digest)
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	rev, err := nex.SignGradedReview(c.Witness, nex.GradedReview{
		ProtocolID:      c.spec.ProtocolID,
		StageID:         "execute",
		TargetDigest:    rep.Digest,
		ReviewerID:      c.witPub.ID(),
		ModelFamily:     "anthropic",
		Severity:        nex.SeverityAdvisory,
		Approve:         true,
		Score:           0.95,
		Assessment:      "load test approval",
		ChallengeDigest: challenge,
	})
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	transcript := nex.ProtocolV3Transcript{
		ProtocolID: c.spec.ProtocolID,
		Stages: []nex.StageExecution{
			{StageID: "execute", Report: &rep, Reviews: []nex.GradedReview{rev}, Status: nex.QuorumAccepted},
		},
	}
	if _, err := c.attempts.RecordTranscript(c.spec.ProtocolID, transcript, nil, nex.TrustedSoDContextV3{}); err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(c.spec, transcript)
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	terminal, err := nex.SignTaskTerminalBindingV3(c.owner, nex.TaskTerminalBindingV3{
		GoalID:               c.task.GoalID,
		TaskID:               c.task.ID(),
		AuthorityID:          c.ownerPub.ID(),
		WorkerID:             c.workerPub.ID(),
		ProtocolID:           c.spec.ProtocolID,
		SpecDigest:           specDigest,
		TranscriptDigest:     trDigest,
		Generation:           c.Generation,
		FinalizedAtHeight:    height,
		SelectedStageID:      "execute",
		SelectedReportDigest: rep.Digest,
		WorkOutcome:          nex.WorkCompleted,
		ResolutionOutcome:    "accept",
		Outcome:              nex.TaskAccepted,
		ProtocolPhase:        "complete",
		Disposition:          nex.DispositionContinue,
		Manifest:             &nex.EvidenceManifest{MethodHash: nex.Hash(scope), Outputs: outputs},
		Artifacts: []nex.TaskArtifact{
			{Slot: outputs[0].Name, Digest: outputs[0].Ref.Digest},
			{Slot: outputs[1].Name, Digest: outputs[1].Ref.Digest},
		},
		ReasonHash: nex.Hash("approved"),
	})
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	idx, err := c.attempts.Finalize(c.spec.ProtocolID, c.ownerPub, terminal, nil, nex.TrustedSoDContextV3{})
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	result, err := c.tasks.Finalize(c.lease, idx.TerminalHead, height)
	if err != nil {
		return nex.TaskHandoffV3{}, "", err
	}
	h, err := c.tasks.ExportHandoffV3(c.claimV3, result.Head, nex.TrustedSoDContextV3{})
	return h, nex.Hash(result), err
}
