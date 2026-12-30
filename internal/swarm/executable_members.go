package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/execruntime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// EnableExecutableRuntime is called after binding the loopback listener and loading
// the registry. Embedded managers can keep using externally managed members.
func (m *Manager) EnableExecutableRuntime(pluginRoot string) error {
	if (m.SidecarURL() == "" || m.SidecarURL() == defaultExecSidecarURL) || m.ExecAuthIssuer() == nil {
		return errors.New("executable members require a sidecar and token issuer")
	}
	pool, err := execruntime.New(pluginRoot)
	if err != nil {
		return err
	}
	if !m.execProcesses.CompareAndSwap(nil, pool) {
		return errors.New("executable runtime already configured")
	}
	if m.closing.Load() {
		pool.Close()
		return errors.New("swarm manager closing")
	}
	m.waker.SetExecutableWake(m.deliverExecutableWake)
	if m.operationJournal != nil {
		m.deliveries.Go(func(ctx context.Context) {
			if err := m.resumeExecutableReviews(ctx); err != nil && ctx.Err() == nil {
				log.Printf("[swarm] resume executable reviews: %v", err)
			}
		})
	}
	return nil
}

// A report can outlive the process that was about to notify its witness. Use
// the committed primary slot and the original report hash when resuming it.
func (m *Manager) resumeExecutableReviews(ctx context.Context) error {
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return err
	}
	var failures []error
	for _, r := range records {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if r.Kind != reportOperationKind || r.Phase != state.OperationConfirmed {
			continue
		}
		ls, err := m.getLiveRaw(r.SwarmID)
		if err != nil {
			return err
		}
		m.refreshChildEligibilitySnapshot(ls)
		ls.mu.RLock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() {
			ls.mu.RUnlock()
			continue
		}
		task := ls.aggregate.Task(r.TaskName)
		var pending []*MemberRecord
		if task != nil && task.Status == TaskStatusReported && task.Generation == r.ExpectedGeneration {
			for _, name := range task.RequiredWitnesses {
				mem := ls.aggregate.Member(name)
				if mem == nil || mem.Transport != TransportExec || mem.State == MemberStateKilled || !m.executableWitness(mem) {
					continue
				}
				reviewed := false
				for _, review := range task.Reviews {
					if review.WitnessID == mem.PublicID && review.ReceiptHash != "" {
						reviewed = true
						break
					}
				}
				if !reviewed {
					if dec := ls.reviewEligibilityLocked(mem, task); !dec.Allowed {
						log.Printf("[swarm] skipping resumed executable review %s/%s for ineligible @%s: %s", r.SwarmID, r.TaskName, mem.Name, dec.Code)
						continue
					}
					pending = append(pending, cloneMember(mem))
				}
			}
		}
		var report *TaskRecord
		if len(pending) > 0 {
			report = cloneTask(task)
		}
		ls.mu.RUnlock()
		if report == nil {
			continue
		}
		var saved savedReport
		if err := json.Unmarshal(r.LastVerifiedReceipt, &saved); err != nil {
			return err
		}
		for _, mem := range pending {
			if err := m.deliverExecutableReview(ctx, r.SwarmID, mem, report, saved.Transition.Slot); err != nil {
				failures = append(failures, fmt.Errorf("review %s/%s by %s: %w", r.SwarmID, r.TaskName, mem.Name, err))
			}
		}
	}
	return errors.Join(failures...)
}
func execEnrollment(sid string, mem *MemberRecord) string {
	return sid + "\x00" + mem.Name + "\x00" + mem.CreatedAt.UTC().Format(time.RFC3339Nano)
}
func (m *Manager) stopExecutable(sid string, mem *MemberRecord) {
	if pool := m.execProcesses.Load(); pool != nil && mem != nil && mem.Transport == TransportExec {
		pool.Stop(execEnrollment(sid, mem))
	}
}
func (m *Manager) executableWitness(mem *MemberRecord) bool {
	if mem == nil || mem.Role != RoleVerifier || mem.Transport != TransportExec {
		return false
	}
	d, ok := m.AgentRegistry().Get(mem.Agent)
	return ok && d.ExtensionHelper && d.ExtensionWitness && d.ExtensionSHA256 != ""
}

var builtinExecutableRoles = map[string]execruntime.BuiltinRole{
	"binding-actuation-executor":  execruntime.RoleActuator,
	"bft-authority-node":          execruntime.RoleBFTAuthority,
	"tree-budget-treasurer":       execruntime.RoleBudgetTreasurer,
	"custody-gate":                execruntime.RoleCustodyGate,
	"comlink-event-sentinel":      execruntime.RoleEventSentinel,
	"liveness-detector":           execruntime.RoleLivenessDetector,
	"comlink-mesh-broker":         execruntime.RoleMeshBroker,
	"crypto-proof-verifier":       execruntime.RoleProofVerifier,
	"threshold-decrypt-custodian": execruntime.RoleThresholdCustodian,
	"brokered-verify-worker":      execruntime.RoleVerifyWorker,
}

func executableLaunchSpec(mem *MemberRecord, desc *AgentDescriptor, dir string) (execruntime.LaunchSpec, error) {
	if mem == nil {
		return execruntime.LaunchSpec{}, errors.New("executable member missing")
	}
	if desc == nil || desc.CommandSpec == nil {
		return execruntime.LaunchSpec{}, fmt.Errorf("no executable command configured for @%s", mem.Name)
	}
	agentKey := normalizeAgentArchetype(mem.Agent)
	if agentKey == "" {
		return execruntime.LaunchSpec{}, fmt.Errorf("no executable agent configured for @%s", mem.Name)
	}
	if desc.Name != "" && normalizeAgentArchetype(desc.Name) != agentKey {
		return execruntime.LaunchSpec{}, fmt.Errorf("executable descriptor %q does not match agent %q", desc.Name, mem.Agent)
	}
	spec := desc.CommandSpec
	if len(spec.Env) != 0 || spec.WorkDir != "" || spec.TimeoutSeconds != 0 {
		return execruntime.LaunchSpec{}, errors.New("unsupported executable command configuration")
	}
	if strings.TrimSpace(spec.Command) != "" && strings.TrimSpace(spec.Binary) != "" {
		return execruntime.LaunchSpec{}, errors.New("unsupported executable command configuration")
	}
	cmd := spec.EffectiveCommand()
	if cmd == "" {
		return execruntime.LaunchSpec{}, fmt.Errorf("no executable command configured for @%s", mem.Name)
	}
	if (spec.Command != "" && spec.Command != cmd) || (spec.Binary != "" && spec.Binary != cmd) {
		return execruntime.LaunchSpec{}, errors.New("unsupported executable command configuration")
	}
	if desc.ExtensionHelper {
		if desc.ExtensionWitness != (mem.Role == RoleVerifier) || desc.ExtensionSHA256 == "" {
			return execruntime.LaunchSpec{}, errors.New("extension role is not approved")
		}
	} else if agentKey == "zero-token-gate-witness" || agentKey == "throughput-pacer-daemon" {
		return execruntime.LaunchSpec{}, errors.New("missing signed extension approval")
	}
	cleanDir := strings.TrimPrefix(dir, "file://")
	if cmd == execruntime.MulticallCommand {
		if desc.ExtensionHelper || spec.Binary != "" {
			return execruntime.LaunchSpec{}, errors.New("unsupported executable command configuration")
		}
		role, ok := builtinExecutableRoles[agentKey]
		if !ok {
			return execruntime.LaunchSpec{}, fmt.Errorf("agent %q has no supported builtin executable role", mem.Agent)
		}
		if len(spec.Args) != 2 || spec.Args[0] != "--role" {
			return execruntime.LaunchSpec{}, errors.New("unsupported executable command arguments")
		}
		if execruntime.BuiltinRole(spec.Args[1]) != role {
			return execruntime.LaunchSpec{}, fmt.Errorf("mismatched executable role %q for %s", spec.Args[1], mem.Agent)
		}
		if spec.Protocol != execruntime.ProtocolNDJSON {
			return execruntime.LaunchSpec{}, fmt.Errorf("unsupported executable protocol %q", spec.Protocol)
		}
		launch := execruntime.LaunchSpec{
			Command:  execruntime.MulticallCommand,
			Role:     role,
			Protocol: execruntime.ProtocolNDJSON,
			Dir:      cleanDir,
		}
		if err := launch.Validate(); err != nil {
			return execruntime.LaunchSpec{}, err
		}
		return launch, nil
	}
	if len(spec.Args) != 0 || spec.Protocol != "" {
		return execruntime.LaunchSpec{}, errors.New("unsupported executable command configuration")
	}
	launch := execruntime.LaunchSpec{
		Command: cmd,
		Dir:     cleanDir,
		Digest:  desc.ExtensionSHA256,
	}
	if err := launch.Validate(); err != nil {
		return execruntime.LaunchSpec{}, err
	}
	return launch, nil
}

func (m *Manager) prepareExecutable(ctx context.Context, sid string, mem *MemberRecord, desc *AgentDescriptor, dir string) (*execruntime.Process, error) {
	pool := m.execProcesses.Load()
	if pool == nil || mem == nil || mem.Transport != TransportExec {
		return nil, nil
	}
	launch, err := executableLaunchSpec(mem, desc, dir)
	if err != nil {
		return nil, err
	}
	launch.ExpectedAgent = mem.Agent
	proc, err := pool.StartSpec(execEnrollment(sid, mem), launch)
	if err != nil {
		return nil, err
	}
	if _, err := proc.Exchange(ctx, execagents.IncomingMessage{Type: "ping"}, "pong"); err != nil {
		proc.Stop()
		return nil, fmt.Errorf("invalid executable handshake for %s", mem.Agent)
	}
	return proc, nil
}

// Reattach the exact enrollment after a sidecar or idle process restart. Only
// start a fresh process here; deciding whether a turn may be sent is separate.
func (m *Manager) executableForMember(ctx context.Context, sid string, mem *MemberRecord) (*execruntime.Process, error) {
	pool := m.execProcesses.Load()
	if pool == nil {
		return nil, errors.New("executable runtime unavailable")
	}
	if mem == nil || mem.Transport != TransportExec {
		return nil, errors.New("executable enrollment changed")
	}
	ls, err := m.getLive(sid)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	dir := ""
	if mem.Worktree != nil {
		dir = mem.Worktree.Path
	} else if len(ls.aggregate.WorkspaceURIs()) > 0 {
		dir = ls.aggregate.WorkspaceURIs()[0]
	}
	current := ls.aggregate.Member(mem.Name)
	active := ls.aggregate.Status() == SwarmStatusActive
	enrollmentMatches := current != nil && current.State != MemberStateKilled &&
		current.Transport == TransportExec && current.Agent == mem.Agent && lifecycle.ObserveEnrollment(mem).Matches(current)
	ls.mu.RUnlock()
	if !active {
		return nil, errors.New("executable swarm is closed")
	}
	if !enrollmentMatches {
		return nil, errors.New("executable enrollment changed")
	}
	key := execEnrollment(sid, mem)
	if proc := pool.Get(key); proc != nil {
		return proc, nil
	}
	desc, found := m.AgentRegistry().Get(mem.Agent)
	if !found {
		return nil, fmt.Errorf("unregistered executable %q", mem.Agent)
	}
	proc, err := m.prepareExecutable(ctx, sid, mem, &desc, dir)
	if errors.Is(err, execruntime.ErrAlreadyRunning) {
		if existing := pool.Get(key); existing != nil {
			return existing, nil
		}
	}
	if err != nil {
		return nil, err
	}
	env, err := m.rotateExecTokenForEnrollment(sid, mem.Name, time.Hour, lifecycle.ObserveEnrollment(mem))
	if err == nil {
		_, err = proc.Exchange(ctx, execagents.IncomingMessage{Type: "init", ExecAuth: &env}, "init_ack")
	}
	if err != nil {
		m.onTurnLoopExecInit(sid, mem, "restart", err)
		proc.Stop()
		return nil, err
	}
	m.onTurnLoopExecInit(sid, mem, "restart", nil)
	return proc, nil
}

// onTurnLoopExecInit feeds RuntimeExec startup (init_ack) and init failure /
// interruption transitions through Package C ExecAdapter with deterministic
// swarm+member-scoped NativeEventIDs.
func (m *Manager) onTurnLoopExecInit(swarmID string, mem *MemberRecord, scope string, initErr error) {
	if m == nil || mem == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()

	evType := "init"
	okFlag := true
	if initErr != nil {
		okFlag = false
		switch {
		case errors.Is(initErr, execruntime.ErrOutcomeUnknown):
			evType = "outcome_unknown"
		case errors.Is(initErr, context.Canceled) || errors.Is(initErr, context.DeadlineExceeded):
			evType = "canceled"
		default:
			evType = "error"
		}
	}
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = "spawn"
	}
	initTurnID := "init-" + scope + "-" + strconv.FormatInt(mem.CreatedAt.UTC().UnixNano(), 10)
	id := cogito.StreamIdentity{
		Runtime:            contract.RuntimeExec,
		Source:             contract.SourceExec,
		Mode:               cogito.ModeDriver,
		SessionIncarnation: ctrl.incID,
		SwarmID:            swarmID,
		RootSwarmID:        ctrl.rootSwarmIDFor(swarmID),
		MemberName:         mem.Name,
		MemberRole:         contract.RoleExec,
	}
	raw := cogito.ExecRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID: ExecNativeEventID(swarmID, mem.Name, initTurnID, evType),
			LogicalTurnID: initTurnID,
			ObservedAtUTC: ctrl.clk.NowUTC(),
			BootElapsed:   ctrl.clk.BootElapsed(),
		},
		Type:          evType,
		OK:            okFlag,
		ZeroLLMTokens: true,
	}
	_, _, _ = ctrl.ObserveDriverEvent(ctx, id, raw)
}

func (m *Manager) checkExecutableReviewEligibility(sid string, mem *MemberRecord, task *TaskRecord) error {
	if mem == nil || task == nil {
		return errors.New("executable review missing member or task")
	}
	ls, err := m.getLive(sid)
	if err != nil {
		return err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return errors.New("executable swarm is closed")
	}
	current := ls.aggregate.Member(mem.Name)
	liveTask := ls.aggregate.Task(task.Name)
	if current == nil || current.State == MemberStateKilled || current.Transport != TransportExec || !lifecycle.ObserveEnrollment(mem).Matches(current) {
		return errors.New("executable enrollment changed")
	}
	if liveTask == nil || (task.Generation > 0 && liveTask.Generation != task.Generation) {
		return errors.New("executable review task changed")
	}
	if err := checkEligibility(ls.reviewEligibilityLocked(current, liveTask), RoleVerifier); err != nil {
		return err
	}
	if mem != current {
		if err := checkEligibility(ls.reviewEligibilityLocked(mem, liveTask), RoleVerifier); err != nil {
			return err
		}
	}
	return nil
}

// Managed gate witnesses check a coordinator-specified digest against the actual
// reported artifact read through authenticated MCP. Other criteria need a human
// or language-model verifier.
func (m *Manager) deliverExecutableReview(ctx context.Context, sid string, mem *MemberRecord, task *TaskRecord, slot string) error {
	if !m.executableWitness(mem) {
		if mem == nil {
			return errors.New("executable member missing")
		}
		return fmt.Errorf("executable %s does not support task review", mem.Agent)
	}
	if err := m.checkExecutableReviewEligibility(sid, mem, task); err != nil {
		return err
	}
	pool := m.execProcesses.Load()
	if pool == nil {
		return nil
	}

	var criteria struct {
		ArtifactSHA256 string `json:"artifact_sha256"`
	}
	dec := json.NewDecoder(strings.NewReader(task.AcceptanceCriteria))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&criteria); err != nil || !json.Valid([]byte(task.AcceptanceCriteria)) {
		return errors.New("gate witness requires acceptance criteria with an artifact_sha256")
	}
	hash, err := hex.DecodeString(criteria.ArtifactSHA256)
	if err != nil || len(hash) != sha256.Size {
		return errors.New("gate witness requires a SHA-256 digest")
	}
	proc, err := m.executableForMember(ctx, sid, mem)
	if err != nil {
		return err
	}
	env, err := m.executableCredential(sid, mem)
	if err != nil {
		return err
	}
	data, err := json.Marshal(execagents.GateWitnessPayload{SwarmID: sid, TaskName: task.Name, ExpectedReportHash: task.ReportHash, Checks: []execagents.GateCheckSpec{{Name: "reported artifact matches acceptance digest", Kind: "artifact_check", Slot: slot, ExpectedSHA256: criteria.ArtifactSHA256}}})
	if err != nil {
		return err
	}
	reviewTurnID := "review-" + task.ReportHash
	m.onTurnLoopExecTurn(sid, mem, "dispatch", reviewTurnID, task.Name, task.Generation, contract.ProgressDelta{}, nil)
	_, err = proc.Exchange(ctx, execagents.IncomingMessage{ID: reviewTurnID, Type: "wake", ExecToken: env.ExecToken, Payload: data, TaskName: task.Name, SwarmID: sid}, "turn_result")
	if err == nil || errors.Is(err, execruntime.ErrOutcomeUnknown) {
		if err == nil {
			err = errors.New("witness acknowledged without a committed review")
		}
		ls, lookupErr := m.getLive(sid)
		if lookupErr != nil {
			finalErr := errors.Join(err, lookupErr)
			m.onTurnLoopExecTurn(sid, mem, "completed", reviewTurnID, task.Name, task.Generation, contract.ProgressDelta{}, finalErr)
			return finalErr
		}
		ls.mu.RLock()
		committed := false
		cur := ls.aggregate.Task(task.Name)
		if cur != nil && cur.ReportHash == task.ReportHash && cur.Generation == task.Generation {
			for _, review := range cur.Reviews {
				if review.Witness == mem.Name && review.WitnessID == mem.PublicID && review.ReceiptHash != "" {
					committed = true
					break
				}
			}
		}
		ls.mu.RUnlock()
		if committed {
			m.onTurnLoopExecTurn(sid, mem, "completed", reviewTurnID, task.Name, task.Generation, contract.ProgressDelta{VerifiedCheckpoints: 1}, nil)
			return nil
		}
	}
	m.onTurnLoopExecTurn(sid, mem, "completed", reviewTurnID, task.Name, task.Generation, contract.ProgressDelta{}, err)
	return err
}

func (m *Manager) executableCredential(sid string, mem *MemberRecord) (activeconv.ExecAuthEnvelope, error) {
	ls, err := m.getLiveShallow(sid)
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, err
	}
	ls.mu.RLock()
	current := ls.aggregate.Member(mem.Name)
	if ls.aggregate.Status() != SwarmStatusActive || current == nil || current.State == MemberStateKilled || !lifecycle.ObserveEnrollment(mem).Matches(current) {
		ls.mu.RUnlock()
		return activeconv.ExecAuthEnvelope{}, errors.New("executable enrollment changed")
	}
	env, ok := m.ExecAuthEnvelope(sid, mem.Name)
	ls.mu.RUnlock()
	if !ok {
		return activeconv.ExecAuthEnvelope{}, errors.New("member credential unavailable")
	}
	if time.Until(env.ExpiresAt) < time.Minute {
		env, err = m.rotateExecTokenForEnrollment(sid, mem.Name, time.Hour, lifecycle.ObserveEnrollment(mem))
		if err != nil {
			return activeconv.ExecAuthEnvelope{}, err
		}
	}
	return env, nil
}

// Board wakes only request observational turns. Proofs, signed reviews and
// actuation each need their own structured, authority-checked inputs.
func (m *Manager) deliverExecutableWake(ctx context.Context, o *swarmruntime.WakeObservation) (bool, error) {
	if o == nil {
		return false, nil
	}
	ls, err := m.getLive(o.SwarmID)
	if err != nil {
		return false, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	current := ls.aggregate.Member(o.MemberName)
	if ls.aggregate.Status() != SwarmStatusActive || current == nil || current.State == MemberStateKilled || current.ConversationID != o.ConversationID || current.LastWokenSeq >= o.Seq {
		ls.mu.RUnlock()
		return false, nil
	}
	var activeTask *TaskRecord
	if current.Role == RoleVerifier {
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) {
				for _, wn := range t.RequiredWitnesses {
					if wn == current.Name {
						if err := checkEligibility(ls.reviewEligibilityLocked(current, t), RoleVerifier); err != nil {
							ls.mu.RUnlock()
							return true, err
						}
						activeTask = t
					}
				}
			}
		}
		if activeTask == nil {
			if err := checkEligibility(ls.reviewEligibilityLocked(current, nil), RoleVerifier); err != nil {
				ls.mu.RUnlock()
				return true, err
			}
		}
	} else {
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && t.Status == TaskStatusActive && t.Assignee == current.Name {
				if err := checkEligibility(ls.eligibilityForTaskLocked(current, t), current.Role); err != nil {
					ls.mu.RUnlock()
					return true, err
				}
				activeTask = t
			}
		}
		if activeTask == nil {
			if err := checkEligibility(ls.eligibilityForTaskLocked(current, nil), current.Role); err != nil {
				ls.mu.RUnlock()
				return true, err
			}
		}
	}
	if staleEnum := strings.TrimSpace(o.ModelEnum); staleEnum != "" && !strings.EqualFold(staleEnum, strings.TrimSpace(current.ModelEnum)) {
		staleMem := memberWithModelOverride(current, staleEnum, "", "", "")
		var sErr error
		if current.Role == RoleVerifier {
			sErr = checkEligibility(ls.reviewEligibilityLocked(staleMem, activeTask), RoleVerifier)
		} else {
			sErr = checkEligibility(ls.eligibilityForTaskLocked(staleMem, activeTask), current.Role)
		}
		if sErr != nil {
			ls.mu.RUnlock()
			return true, sErr
		}
	}
	mem := cloneMember(current)
	o.Enrollment = mem.CreatedAt
	ls.mu.RUnlock()
	switch mem.Agent {
	case "throughput-pacer-daemon", "tree-budget-treasurer", "comlink-mesh-broker", "comlink-event-sentinel":
	default:
		return false, nil
	}
	proc, err := m.executableForMember(ctx, o.SwarmID, mem)
	if err != nil {
		return true, err
	}
	env, err := m.executableCredential(o.SwarmID, mem)
	if err != nil {
		return true, err
	}
	wakeTurnID := fmt.Sprintf("wake-%d", o.Seq)
	m.onTurnLoopExecTurn(o.SwarmID, mem, "dispatch", wakeTurnID, "", 0, contract.ProgressDelta{}, nil)
	_, err = proc.Exchange(ctx, execagents.IncomingMessage{ID: wakeTurnID, Type: "wake", SwarmID: o.SwarmID, BoardSeq: o.Seq, ExecToken: env.ExecToken, Payload: json.RawMessage(`{"fetch_from_sidecar":true}`)}, "turn_result")
	m.onTurnLoopExecTurn(o.SwarmID, mem, "completed", wakeTurnID, "", 0, contract.ProgressDelta{}, err)
	return true, err
}
