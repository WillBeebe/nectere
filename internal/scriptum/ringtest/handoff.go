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

	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

// Claim exposes the keys and lease pins needed before opening a test draft.
type Claim struct {
	Integrator, Witness nex.Identity
	TaskID              string
	Generation          uint64

	owner     nex.Identity
	db        *sql.DB
	tasks     *nex.CoordinationStore
	attempts  *nex.ProtocolStore
	request   nex.ClaimRequest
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
	c.attempts, err = nex.OpenSQLProtocolStore(ctx, c.db, nex.SQLDialectSQLite, "attempts", key)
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
	owner, worker, witness := pubs[0].ID(), pubs[1].ID(), pubs[2].ID()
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
	plan := nex.PlanRevision{GoalID: goal, Head: goal, Planner: owner, RequestID: "plan", Tasks: []nex.TaskSpec{task}}
	if _, err := goals.Apply(plan, nex.Sign(c.owner, nex.PlanSignatureDomain, plan)); err != nil {
		return err
	}
	role := func(id, actor string, permissions ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{ID: id, Actor: actor, Label: id, Scope: scope, Permissions: permissions,
			ExpiresAtHeight: 40, LimitsHash: nex.Hash(id), EvidenceObligation: nex.Hash(scope)}
	}
	spec := nex.ProtocolSpec{
		Version: nex.ProtocolVersionV2, Nonce: "attempt", TaskID: task.ID(), Generation: 1,
		Purpose: task.Purpose, IntendedOutcome: "Reviewed patch", Scope: scope,
		SpecificationHash: task.SpecificationHash, AcceptanceHash: task.AcceptanceHash, FailurePolicyHash: task.FailurePolicyHash,
		Initiator: owner, Participants: pubs[:], WorkByHeight: 20, ReturnByHeight: 40,
		RequiredWitnesses: []string{witness}, DissentPolicy: "block", MaxEvents: 16,
		Roles: []nex.RoleGrant{
			role("owner", owner, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn),
			role("worker", worker, nex.PermitWork, nex.PermitReturn),
			role("witness", witness, nex.PermitReview),
		},
		Return: nex.ReturnRequirements{SuccessArtifacts: task.Outputs, FailureArtifacts: task.FailureOutputs, AllowedDisposition: []string{"continue"}},
	}
	c.request = nex.ClaimRequest{GoalID: goal, TaskID: task.ID(), WorkerID: worker, RequestID: "claim", ProtocolID: nex.Hash(spec), LeaseUntilHeight: 41}
	c.signature = nex.Sign(c.owner, nex.ClaimSignatureDomain, c.request)
	c.lease, err = c.tasks.Claim(c.request, c.signature, spec, 1)
	if err != nil {
		return err
	}
	c.TaskID, c.Generation = c.lease.TaskID, c.lease.Generation
	return nil
}

// Accept signs the simulated review, finalizes the lease and exports the
// handoff alongside the independently obtained coordinator result hash.
func (c *Claim) Accept(patch, evidence string) (nex.TaskHandoff, string, error) {
	ref := func(body, media string) nex.ArtifactRef {
		return nex.ArtifactRef{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(body))), Size: uint64(len(body)), MediaType: media}
	}
	outputs := []nex.NamedArtifact{{Name: "patch", Ref: ref(patch, "text/plain")}, {Name: "scriptum", Ref: ref(evidence, "application/json")}}
	digests := []string{outputs[0].Ref.Digest, outputs[1].Ref.Digest}
	const height = 2
	step := func(key nex.Identity, role, action string) nex.ProtocolStep {
		return func(v nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
			actor, err := key.Public()
			if err != nil {
				return nex.ProtocolCommand{}, nil, false, err
			}
			cmd := nex.ProtocolCommand{ProtocolID: v.ID, Head: v.Head, Height: height,
				Actor: actor.ID(), Action: action, RequestID: role + "-" + action}
			if action != "admit" {
				cmd.GrantID, cmd.Scope = role, scope
			}
			switch action {
			case "report":
				cmd.Report = &nex.WorkReport{Outcome: nex.WorkCompleted, Stage: "work", ReasonHash: nex.Hash("done"), Evidence: digests,
					Manifest: &nex.EvidenceManifest{MethodHash: nex.Hash(scope), Outputs: outputs}}
			case "review":
				cmd.Review = &nex.WitnessReview{ReportHash: nex.Hash(v.Report), AssessmentHash: nex.Hash("load test approval")}
			case "resolve":
				cmd.Resolution = &nex.Resolution{Outcome: "accept", ReportHash: nex.Hash(v.Report), ReasonHash: nex.Hash("approved")}
			case "return":
				cmd.Return = &nex.ReturnManifest{ResolutionHash: nex.Hash(v.Resolution), ReviewsHash: nex.Hash(v.Reviews),
					Evidence: digests, Disposition: "continue", Uncertainty: "Synthetic task", SafeAssumptions: []string{"Test only"}}
				for _, out := range outputs {
					cmd.Return.Artifacts = append(cmd.Return.Artifacts, nex.ReturnArtifact{ID: out.Name, Commitment: out.Ref.Digest, ReuseRestrictions: "Test only"})
				}
			}
			return cmd, nex.Sign(key, "protocol", cmd), true, nil
		}
	}
	v, err := c.attempts.Transact(c.lease.ProtocolID, height,
		step(c.owner, "owner", "admit"), step(c.Integrator, "worker", "admit"), step(c.Witness, "witness", "admit"),
		step(c.owner, "owner", "commit"), step(c.Integrator, "worker", "report"), step(c.Witness, "witness", "review"),
		step(c.owner, "owner", "resolve"), step(c.Integrator, "worker", "return"))
	if err != nil {
		return nex.TaskHandoff{}, "", err
	}
	result, err := c.tasks.Finalize(c.lease, v.Head, height)
	if err != nil {
		return nex.TaskHandoff{}, "", err
	}
	h, err := c.tasks.ExportHandoff(c.request, c.signature)
	return h, nex.Hash(result), err
}
