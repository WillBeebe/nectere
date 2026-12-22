// Package extcheck exercises the host contracts with disposable local identities.
package extcheck

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

const coordinator = "extension-check-coordinator"

type fixture struct {
	manager *swarm.Manager
	mcp     *mcp.Executor
	initial *swarm.SwarmSnapshot
	dir     string
}

func withFixture(ctx context.Context, desc *swarm.AgentDescriptor, run func(*fixture) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Never execute an environment-configured rollback binary during a check.
	if strings.TrimSpace(os.Getenv("NECTERE_OPERATION_JOURNAL")) == "1" {
		return errors.New("extension checks require an isolated environment without NECTERE_OPERATION_JOURNAL")
	}
	dir, err := os.MkdirTemp("", "nectere-ext-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	work := filepath.Join(dir, "work")
	if err := os.Mkdir(work, 0700); err != nil {
		return err
	}
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		return err
	}
	mgr, err := swarm.NewManager(nil, dir, dir, swarm.NewLocalEncryptedBackend(filepath.Join(dir, "swarms"), key))
	if err != nil {
		return err
	}
	defer mgr.Close()
	if desc != nil {
		reg := swarm.NewAgentRegistryFromDescriptors([]swarm.AgentDescriptor{*desc})
		d, ok := reg.Get(desc.Name)
		if !ok || d.Name != desc.Name || !swarm.IsSpawnableMemberRole(d.DefaultRole) {
			return fmt.Errorf("unresolvable or unspawnable agent %q", desc.Name)
		}
		mgr.SetAgentRegistry(reg)
	}
	initial, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: coordinator, GoalPurpose: "Verify extension contracts",
		WorkspaceURIs: []string{"file://" + work}, PlacementPolicy: "local_only", PermissionPolicy: "strict",
	})
	if err != nil {
		return err
	}
	e := &mcp.Executor{Swarms: mgr, DataDir: dir, Token: rand.Text() + rand.Text(),
		HMACKey: rand.Text() + rand.Text(), ExecAuth: mgr.ExecAuthIssuer()}
	if err := run(&fixture{manager: mgr, mcp: e, initial: initial, dir: work}); err != nil {
		return err
	}
	proofs, err := mgr.VerifySwarmProofs(initial.SwarmID, false)
	if err != nil {
		return err
	}
	if !proofs.AllVerified || !proofs.GoalPlanVerified {
		return errors.New("swarm proof verification failed")
	}
	return ctx.Err()
}

func (f *fixture) spawn(ctx context.Context, name, role, agent string) (*swarm.MemberRecord, error) {
	req := swarm.SpawnMemberRequest{SwarmID: f.initial.SwarmID, CallerConvID: coordinator,
		Name: name, Agent: agent, Brief: "Check extension contracts", StartParked: true}
	if agent == "" {
		req.Role = role
	}
	member, err := f.manager.SpawnMember(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("enroll %s: %w", name, err)
	}
	if member.Role != role || (agent != "" && member.Agent != agent) || member.PublicID == "" {
		return nil, fmt.Errorf("wrong enrollment for %s", name)
	}
	return member, nil
}

// Host checks the same signed task flow for built-ins and declarative profiles.
// No language model is called. The checker supplies the report and review.
func Host(ctx context.Context, desc *swarm.AgentDescriptor) error {
	if desc != nil && desc.CommandSpec != nil {
		return errors.New("an executable agent requires the helper check")
	}
	return withFixture(ctx, desc, func(f *fixture) error {
		workerAgent, witnessAgent, workerRole := "", "", swarm.RoleWorker
		if desc != nil {
			d, _ := f.manager.AgentRegistry().Get(desc.Name)
			switch {
			case d.DefaultRole == swarm.RoleVerifier:
				witnessAgent = d.Name
			case swarm.IsDispatchableWorkerRole(d.DefaultRole):
				workerAgent, workerRole = d.Name, d.DefaultRole
			default:
				if _, err := f.spawn(ctx, "profile", d.DefaultRole, d.Name); err != nil {
					return err
				}
			}
		}
		worker, err := f.spawn(ctx, "worker", workerRole, workerAgent)
		if err != nil {
			return err
		}
		witness, err := f.spawn(ctx, "reviewer", swarm.RoleVerifier, witnessAgent)
		if err != nil {
			return err
		}
		if err := f.checkCallers(ctx, worker); err != nil {
			return err
		}
		if err := f.task(ctx, "sample", worker, witness, false); err != nil {
			return err
		}
		return f.lifecycle()
	})
}

func (f *fixture) stamp(conv, tool string, args map[string]any) map[string]any {
	stamped := maps.Clone(args)
	stamped["swarm_id"] = f.initial.SwarmID
	stamped[mcp.CallerConvField], stamped[mcp.CallerStepField] = conv, 1
	stamped[mcp.CallerSigField] = mcp.SignCaller(f.mcp.HMACKey, conv, 1, tool)
	return stamped
}

func (f *fixture) checkCallers(ctx context.Context, worker *swarm.MemberRecord) error {
	const tool = "nex_task_create"
	args := map[string]any{"name": "unused", "purpose": "Sign a lifecycle receipt", "swarm_id": f.initial.SwarmID}
	forged := f.stamp(worker.ConversationID, tool, args)
	forged[mcp.CallerConvField] = coordinator
	for _, invalid := range []map[string]any{args, forged, f.stamp(coordinator, "nex_task_claim", args)} {
		if !f.mcp.Execute(ctx, tool, invalid).IsError {
			return errors.New("accepted unsigned or misbound hook identity")
		}
	}
	if f.mcp.Execute(ctx, tool, f.stamp(coordinator, tool, args)).IsError {
		return errors.New("valid signed hook call failed")
	}
	_, err := f.manager.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: f.initial.SwarmID,
		CallerConvID: coordinator, Name: "fork", Role: swarm.RoleVerifier, ForkFrom: worker.Name, Brief: "Must be denied"})
	if err == nil || !strings.Contains(err.Error(), "independence") {
		return errors.New("verifier fork did not fail the independence check")
	}
	return nil
}

// task runs both the host and managed executable witness cases. For an
// executable the review must come from the child through authenticated MCP.
func (f *fixture) task(ctx context.Context, name string, worker, witness *swarm.MemberRecord, mismatch bool) error {
	id := f.initial.SwarmID
	content := rand.Text()
	want := sha256.Sum256([]byte(content))
	if mismatch {
		want[0] ^= 1
	}
	_, err := f.manager.CreateTask(swarm.CreateTaskRequest{SwarmID: id, CallerConvID: coordinator,
		Name: name, Purpose: "Check signed report", RequiredAgent: worker.Agent, Witnesses: []string{witness.Name},
		AcceptanceCriteria: fmt.Sprintf(`{"artifact_sha256":"%x"}`, want)})
	if err != nil {
		return err
	}
	report := map[string]any{"task_name": name, "content": content, "summary": "Check digest"}
	submit := func(conv string) mcp.CallResult {
		return f.mcp.Execute(ctx, "nex_work_report", f.stamp(conv, "nex_work_report", report))
	}
	if !submit(worker.ConversationID).IsError {
		return errors.New("accepted an unleased report")
	}
	claim, err := f.manager.ClaimTask(swarm.ClaimTaskRequest{SwarmID: id, CallerConvID: coordinator,
		TaskName: name, Assignee: worker.Name, SuppressWake: true})
	if err != nil {
		return fmt.Errorf("claim: %w", err)
	}
	lease := claim.Lease
	if lease == nil || lease.Generation == 0 || lease.Generation != claim.Generation || lease.WorkerID != worker.PublicID ||
		lease.TaskID != claim.TaskID || lease.ProtocolID != claim.ProtocolID || lease.LeaseUntilHeight <= claim.AttemptHeight {
		return errors.New("lease does not match the assigned attempt")
	}
	if witness.Transport != swarm.TransportExec && !submit(witness.ConversationID).IsError {
		return errors.New("accepted a report from the wrong member")
	}
	if submit(worker.ConversationID).IsError {
		return errors.New("leased worker report failed")
	}
	if witness.Transport != swarm.TransportExec {
		snap, ok := f.manager.GetSwarm(id)
		if !ok || snap.Tasks[name] == nil || snap.Tasks[name].ReportHash == "" {
			return errors.New("missing report hash")
		}
		hash := snap.Tasks[name].ReportHash
		review := func(conv, pin string) mcp.CallResult {
			args := map[string]any{"task_name": name, "assessment": "Checked", "expected_report_hash": pin}
			return f.mcp.Execute(ctx, "nex_witness_review", f.stamp(conv, "nex_witness_review", args))
		}
		if !review(worker.ConversationID, hash).IsError || !review(witness.ConversationID, strings.Repeat("0", 64)).IsError {
			return errors.New("accepted self-review or review of a different report")
		}
		if review(witness.ConversationID, hash).IsError {
			return errors.New("independent signed review failed")
		}
	}
	snap, ok := f.manager.GetSwarm(id)
	if !ok || snap.Tasks[name] == nil || len(snap.Tasks[name].Reviews) != 1 {
		return fmt.Errorf("%s: expected one signed review", name)
	}
	r := snap.Tasks[name].Reviews[0]
	if r.WitnessID != witness.PublicID || r.WitnessID == worker.PublicID || r.ReceiptHash == "" || r.Dissent != mismatch {
		return fmt.Errorf("%s: wrong review identity, receipt, or verdict", name)
	}
	outcome, status := "accept", swarm.TaskStatusAccepted
	if mismatch {
		outcome, status = "reject", swarm.TaskStatusRejected
	}
	done, err := f.manager.ResolveTask(swarm.ResolveTaskRequest{SwarmID: id, CallerConvID: coordinator,
		TaskName: name, Outcome: outcome, Reason: "Verified witness verdict"})
	if err != nil {
		return fmt.Errorf("resolve %s: %w", name, err)
	}
	if done.Status != status {
		return fmt.Errorf("%s: expected %s settlement, got %s", name, status, done.Status)
	}
	return f.handoff(done)
}

func (f *fixture) handoff(done *swarm.TaskRecord) error {
	b, err := f.manager.ExportSwarmProofs(swarm.ExportProofsRequest{SwarmID: f.initial.SwarmID, TaskNames: []string{done.Name}})
	if err != nil {
		return err
	}
	if !b.AllVerified || len(b.TaskHandoffs) != 1 {
		return errors.New("missing verified task handoff")
	}
	// Pin from the coordinator's live result, independently of the exported data.
	h := b.TaskHandoffs[0].Handoff
	pins := nex.TaskHandoffV3Pins{ExpectedTaskID: done.TaskID, ExpectedResultHash: done.ResultHash}
	if _, _, err := nex.VerifyTaskHandoffV3(h, pins); err != nil {
		return fmt.Errorf("verify task handoff: %w", err)
	}
	h.Result.Lease.Generation++
	if _, _, err := nex.VerifyTaskHandoffV3(h, pins); err == nil {
		return errors.New("accepted a handoff for a different generation")
	}
	return nil
}

func (f *fixture) lifecycle() error {
	id := f.initial.SwarmID
	skip, err := f.manager.SkipTask(swarm.SkipTaskRequest{SwarmID: id, CallerConvID: coordinator, TaskName: "unused", Reason: "Unused"})
	if err != nil {
		return err
	}
	if skip.LifecycleReceipt == nil {
		return errors.New("missing lifecycle receipt")
	}
	pins := swarm.CollectTrustedLifecycleAuthorities(f.initial, skip.LifecycleReceipt.AuthorityPub)
	b, err := f.manager.ExportSwarmProofs(swarm.ExportProofsRequest{SwarmID: id, TaskNames: []string{"unused"}})
	if err != nil {
		return err
	}
	if len(b.LifecycleReceipts) != 1 || swarm.VerifyExportedLifecycleReceipts(b, pins) != nil ||
		swarm.VerifyExportedLifecycleReceipts(b, nil) == nil {
		return errors.New("receipt failed offline verification")
	}
	b.LifecycleReceipts[0].Reason += "!"
	if swarm.VerifyExportedLifecycleReceipts(b, pins) == nil {
		return errors.New("accepted a modified lifecycle receipt")
	}
	return nil
}
