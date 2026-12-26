package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execruntime"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

type driverIngestItem struct {
	ev      harness.DriverTurnEvent
	barrier chan struct{}
}

// DriverTurnIngestionOutcome records the per-swarm normalization and evaluation
// result when a driver or interactive hook event fans out across active swarm
// memberships for a conversation.
type DriverTurnIngestionOutcome struct {
	SwarmID    string
	MemberName string
	Normalized cogito.NormalizeResult
	Cycle      turnloopruntime.TurnCycleResult
	Err        error
}

// HookTurnEvent carries a privacy-safe interactive CLI/IDE hook boundary
// (SessionStart, PreInvocation/UserPromptSubmit/beforeSubmitPrompt,
// PostToolUse, PostToolUseFailure, Stop, OpenCode session.error/message.aborted)
// from cmd/nectere-hook -> internal/server -> Manager without raw prompts,
// transcripts, tool outputs, or privileged RPC.
type HookTurnEvent struct {
	Host                 string    `json:"host"`
	ConversationID       string    `json:"conversation_id"`
	SwarmID              string    `json:"swarm_id,omitempty"`
	MemberName           string    `json:"member_name,omitempty"`
	Event                string    `json:"event"`
	EventSeq             string    `json:"event_seq,omitempty"`
	LogicalTurnID        string    `json:"logical_turn_id,omitempty"`
	IsError              bool      `json:"is_error,omitempty"`
	VerifiedCheckpoint   bool      `json:"verified_checkpoint,omitempty"`
	PreInvocationSkipped bool      `json:"pre_invocation_skipped,omitempty"`
	DisableAllHooks      bool      `json:"disable_all_hooks,omitempty"`
	WorkerBearer         bool      `json:"worker_bearer,omitempty"`
	Signal               string    `json:"signal,omitempty"`
	ErrorClass           string    `json:"error_class,omitempty"`
	ObservedAtUTC        time.Time `json:"observed_at_utc,omitempty"`
}

func isOncePerSessionDriverKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "session_start", "session/started", "thread/started", "system", "init":
		return true
	default:
		return false
	}
}

func isOncePerSessionHookEvent(event string) bool {
	switch strings.ToLower(strings.TrimSpace(event)) {
	case "session_start", "sessionstart", "hook_session_start":
		return true
	default:
		return false
	}
}

// DriverNativeEventID builds the canonical swarm+member-scoped deterministic
// native event ID for Go driver turn boundaries so global (Source, EventID)
// deduplication never collides across swarms sharing one ConversationID.
// Returns "" when neither turnID nor callOrItemID is set on a non-startup event
// so distinct untagged turns never falsely collapse.
func DriverNativeEventID(rt contract.RuntimeKind, swarmID, memberName, convID, turnID, kind, callOrItemID string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.TrimSpace(memberName)
	convID = strings.TrimSpace(convID)
	turnID = strings.TrimSpace(turnID)
	kind = strings.ToLower(strings.TrimSpace(kind))
	callOrItemID = strings.TrimSpace(callOrItemID)
	if swarmID == "" || memberName == "" || kind == "" {
		return ""
	}
	if turnID == "" && callOrItemID == "" && !isOncePerSessionDriverKind(kind) {
		return ""
	}
	base := fmt.Sprintf("driver:%s:%s:%s:%s:%s:%s", rt, swarmID, memberName, convID, turnID, kind)
	if callOrItemID != "" {
		return base + ":" + callOrItemID
	}
	return base
}

// HookNativeEventID builds the canonical swarm+member-scoped deterministic
// native event ID for interactive CLI/IDE hooks (SourceHook). Returns "" when
// eventSeq is empty on a non-startup hook so distinct untagged turns never
// falsely collapse.
func HookNativeEventID(rt contract.RuntimeKind, swarmID, memberName, convID, event, eventSeq string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.TrimSpace(memberName)
	convID = strings.TrimSpace(convID)
	event = strings.ToLower(strings.TrimSpace(event))
	eventSeq = strings.TrimSpace(eventSeq)
	if swarmID == "" || memberName == "" || event == "" {
		return ""
	}
	if eventSeq == "" && !isOncePerSessionHookEvent(event) {
		return ""
	}
	return fmt.Sprintf("hook:%s:%s:%s:%s:%s:%s", rt, swarmID, memberName, convID, event, eventSeq)
}

// ExecNativeEventID builds the canonical swarm+member-scoped deterministic
// native event ID for Style #3 executable worker turn boundaries (SourceExec).
func ExecNativeEventID(swarmID, memberName, turnID, evType string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.TrimSpace(memberName)
	turnID = strings.TrimSpace(turnID)
	evType = strings.ToLower(strings.TrimSpace(evType))
	if swarmID == "" || memberName == "" || turnID == "" || evType == "" {
		return ""
	}
	return fmt.Sprintf("exec:%s:%s:%s:%s", swarmID, memberName, turnID, evType)
}

func (c *TurnLoopController) lockStream(key contract.TurnStreamKey) func() {
	c.streamLocksMu.Lock()
	if c.streamLocks == nil {
		c.streamLocks = make(map[contract.TurnStreamKey]*sync.Mutex)
	}
	mu, ok := c.streamLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		c.streamLocks[key] = mu
	}
	c.streamLocksMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

// --- Normalized Logical Turn & Between-Turn Event Ingestion ---

// TriggerBetweenTurnEvent emits one validated, non-turn opportunity cycle
// (capacity_release, new_runnable_work, demand_change, deadline_aging,
// pressure_change, or cancellation) into i_loop with ZERO model turns.
func (c *TurnLoopController) TriggerBetweenTurnEvent(
	ctx context.Context,
	swarmID string,
	phase contract.TurnPhase,
	taskName string,
	taskGen uint64,
	refs []contract.EvidenceRef,
) (turnloopruntime.TurnCycleResult, error) {
	if c == nil || c.closed.Load() || c.svc == nil {
		return turnloopruntime.TurnCycleResult{}, ErrTurnLoopDisabled
	}
	if !phase.IsNonTurnTrigger() {
		return turnloopruntime.TurnCycleResult{}, fmt.Errorf("%w: phase %q is not a between-turn trigger", turnloopruntime.ErrNonTurnTriggerRequired, phase)
	}
	if c.isActuating(swarmID) {
		return turnloopruntime.TurnCycleResult{}, ErrTurnLoopRecursionGuarded
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rootID := c.rootSwarmIDFor(swarmID)
	streamKey := contract.TurnStreamKey{
		Runtime:            c.hostRT,
		SessionIncarnation: c.incID,
		SwarmID:            swarmID,
		MemberName:         "",
	}
	if taskName != "" && taskGen == 0 {
		taskGen = 1
	}

	unlockStream := c.lockStream(streamKey)
	var (
		res turnloopruntime.TurnCycleResult
		err error
	)
	func() {
		defer unlockStream()
		seq, sErr := c.svc.Outbox().NextStreamMonotonicSeq(ctx, streamKey)
		if sErr != nil {
			err = sErr
			return
		}
		ev, eErr := cogito.NewNonTurnTriggerEvent(c.clk, cogito.NonTurnTriggerSpec{
			EventID:            fmt.Sprintf("mgr-nonturn-%s-%s-%d", phase, redactedSwarmTag(swarmID), seq),
			Source:             contract.SourceWakeRouter,
			Runtime:            c.hostRT,
			SessionIncarnation: c.incID,
			SwarmID:            swarmID,
			RootSwarmID:        rootID,
			LogicalTurnID:      fmt.Sprintf("nonturn-%s-%d", phase, seq),
			Phase:              phase,
			MonotonicSeq:       seq,
			TaskName:           taskName,
			TaskGeneration:     taskGen,
			EvidenceRefs:       sanitizeManagerEvidenceRefs(refs),
		})
		if eErr != nil {
			err = eErr
			return
		}
		res, err = c.svc.TriggerNonTurn(ctx, ev)
	}()
	if err == nil {
		c.publishCycleDecision(res)
	}
	return res, err
}

// ObserveLogicalTurn normalizes and evaluates one managed logical turn event
// (startup, pre_turn, post_turn, failed, interrupted) for a member via i_loop.
// If eventID is non-empty, retries with the same (Source, EventID) deduplicate
// deterministically across restarts.
func (c *TurnLoopController) ObserveLogicalTurn(
	ctx context.Context,
	ev contract.TurnEvent,
) (turnloopruntime.TurnCycleResult, error) {
	if c == nil || c.closed.Load() || c.svc == nil {
		return turnloopruntime.TurnCycleResult{}, ErrTurnLoopDisabled
	}
	if c.isActuating(ev.SwarmID) {
		return turnloopruntime.TurnCycleResult{}, ErrTurnLoopRecursionGuarded
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Fill standard defaults if caller passed a minimal logical turn struct.
	if ev.SchemaVersion == "" {
		ev.SchemaVersion = contract.SchemaVersion
	}
	if ev.SessionIncarnation == "" {
		ev.SessionIncarnation = c.incID
	}
	if ev.RootSwarmID == "" {
		ev.RootSwarmID = c.rootSwarmIDFor(ev.SwarmID)
	}
	if ev.Runtime == "" {
		ev.Runtime = c.hostRT
	}
	if ev.ObservedAt.IsZero() {
		ev.ObservedAt = c.clk.NowUTC()
		ev.BootElapsed = c.clk.BootElapsed()
	}
	if ev.TaskName != "" && ev.TaskGeneration == 0 {
		ev.TaskGeneration = 1
	}
	ev.EvidenceRefs = sanitizeManagerEvidenceRefs(ev.EvidenceRefs)

	streamKey := ev.StreamKey()
	unlockStream := c.lockStream(streamKey)
	var (
		res turnloopruntime.TurnCycleResult
		err error
	)
	func() {
		defer unlockStream()
		if ev.MonotonicSeq == 0 {
			if ev.EventID != "" {
				if existing, found, lErr := c.svc.Outbox().LookupTurnObservation(ctx, ev.Source, ev.EventID); lErr == nil && found && existing.Event.MonotonicSeq > 0 {
					ev.MonotonicSeq = existing.Event.MonotonicSeq
				}
			}
			if ev.MonotonicSeq == 0 {
				nextSeq, nErr := c.svc.Outbox().NextStreamMonotonicSeq(ctx, streamKey)
				if nErr != nil {
					err = nErr
					return
				}
				ev.MonotonicSeq = nextSeq
			}
		}
		if ev.EventID == "" {
			ev.EventID = fmt.Sprintf("mgr-turn-%s-%s-%s-%s-%d", ev.Runtime, redactedSwarmTag(ev.SwarmID), sanitizeTurnLoopToken(ev.MemberName, 16), turnLoopNameTag(ev.MemberName), ev.MonotonicSeq)
		}
		if ev.LogicalTurnID == "" {
			ev.LogicalTurnID = fmt.Sprintf("turn-%s-%s-%d", sanitizeTurnLoopToken(ev.MemberName, 16), turnLoopNameTag(ev.MemberName), ev.MonotonicSeq)
		}
		res, err = c.svc.ObserveTurnWithResult(ctx, ev)
	}()
	if err == nil {
		c.publishCycleDecision(res)
	}
	return res, err
}

// ObserveDriverEvent adapts a raw runtime-specific driver event (Antigravity,
// Claude, Codex, Cursor, OpenCode, or Exec) through Package C's privacy-scrubbing
// RuntimeAdapter before feeding it into i_loop. Ignored noise (streamed tokens,
// pings, heartbeats, telemetry, decision echoes) returns Emitted=false without
// advancing MonotonicSeq or triggering evaluation.
//
// Sequencing shares one durable per-TurnStreamKey counter and mutex with
// ObserveLogicalTurn so driver events, interactive hooks, and Manager MCP
// boundaries never collide or fabricate false sequence gaps across concurrent
// calls or controller restarts.
func (c *TurnLoopController) ObserveDriverEvent(
	ctx context.Context,
	id cogito.StreamIdentity,
	raw any,
) (cogito.NormalizeResult, turnloopruntime.TurnCycleResult, error) {
	if c == nil || c.closed.Load() || c.svc == nil {
		return cogito.NormalizeResult{}, turnloopruntime.TurnCycleResult{}, ErrTurnLoopDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if id.SessionIncarnation == "" {
		id.SessionIncarnation = c.incID
	}
	if id.RootSwarmID == "" {
		id.RootSwarmID = c.rootSwarmIDFor(id.SwarmID)
	}
	if id.Runtime == "" {
		id.Runtime = c.hostRT
	}

	// Guard recursion BEFORE Adapt / lockStream so guarded re-entry never
	// contends on the stream lock or advances sequence numbers.
	if c.isActuating(id.SwarmID) {
		return cogito.NormalizeResult{}, turnloopruntime.TurnCycleResult{}, ErrTurnLoopRecursionGuarded
	}
	// Fast-path suppress unambiguous stream noise BEFORE acquiring lockStream
	// or querying SQLite.
	if reason, ignored := cogito.IsIgnoredRawEvent(raw); ignored {
		return cogito.NormalizeResult{
			Emitted:      false,
			Ignored:      true,
			IgnoreReason: reason,
		}, turnloopruntime.TurnCycleResult{}, nil
	}

	// Refresh live TaskName, TaskGeneration, MemberRole, and RootSwarmID so
	// task reassignment or rework generation bumps never freeze stale metadata.
	id = c.enrichStreamIdentity(id)

	streamKey := contract.TurnStreamKey{
		Runtime:            id.Runtime,
		SessionIncarnation: id.SessionIncarnation,
		SwarmID:            id.SwarmID,
		MemberName:         id.MemberName,
	}
	unlockStream := c.lockStream(streamKey)
	var (
		norm cogito.NormalizeResult
		res  turnloopruntime.TurnCycleResult
		err  error
	)
	func() {
		defer unlockStream()
		adapter, aErr := c.adapterForStream(id)
		if aErr != nil {
			err = aErr
			return
		}
		dyn, isDyn := adapter.(cogito.DynamicRuntimeAdapter)
		var preSnap cogito.StreamNormalizerSnapshot
		if isDyn {
			preSnap = dyn.SnapshotState()
			norm, err = dyn.AdaptWithSequence(id, raw, func(sk contract.TurnStreamKey, source contract.EventSource, evID string) (uint64, bool, error) {
				if evID != "" {
					if existing, found, lErr := c.svc.Outbox().LookupTurnObservation(ctx, source, evID); lErr != nil {
						return 0, false, lErr
					} else if found && existing.Event.MonotonicSeq > 0 {
						return existing.Event.MonotonicSeq, true, nil
					}
				}
				nextSeq, nErr := c.svc.Outbox().NextStreamMonotonicSeq(ctx, sk)
				if nErr != nil {
					return 0, false, nErr
				}
				return nextSeq, false, nil
			})
		} else {
			norm, err = adapter.Adapt(raw)
		}
		if err != nil || !norm.Emitted {
			return
		}
		res, err = c.svc.ObserveTurnWithResult(ctx, norm.Event)
		if err != nil && isDyn {
			// If downstream failed BEFORE the turn_observations row became
			// visible in SQLite, roll back in-memory adapter sequence and
			// mid-turn checkpoint state so retries converge cleanly.
			if _, found, lErr := c.svc.Outbox().LookupTurnObservation(ctx, norm.Event.Source, norm.Event.EventID); lErr == nil && !found {
				dyn.RestoreState(preSnap)
			}
		}
	}()
	if err == nil && norm.Emitted {
		c.publishCycleDecision(res)
	}
	return norm, res, err
}

func (c *TurnLoopController) adapterForStream(id cogito.StreamIdentity) (cogito.RuntimeAdapter, error) {
	key := contract.TurnStreamKey{
		Runtime:            id.Runtime,
		SessionIncarnation: id.SessionIncarnation,
		SwarmID:            id.SwarmID,
		MemberName:         id.MemberName,
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.adapters[key]; ok {
		return existing, nil
	}
	adapter, err := cogito.NewRuntimeAdapter(id, c.clk)
	if err != nil {
		return nil, err
	}
	c.adapters[key] = adapter
	return adapter, nil
}

func (c *TurnLoopController) enrichStreamIdentity(id cogito.StreamIdentity) cogito.StreamIdentity {
	if c == nil || c.mgr == nil || id.SwarmID == "" {
		if id.TaskName != "" && id.TaskGeneration == 0 {
			id.TaskGeneration = 1
		}
		return id
	}
	ls, err := c.mgr.getLiveShallow(id.SwarmID)
	if err != nil || ls == nil {
		if id.TaskName != "" && id.TaskGeneration == 0 {
			id.TaskGeneration = 1
		}
		return id
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		if id.TaskName != "" && id.TaskGeneration == 0 {
			id.TaskGeneration = 1
		}
		return id
	}
	if id.MemberName != "" {
		if mem := ls.aggregate.Member(id.MemberName); mem != nil {
			if id.MemberRole == "" {
				id.MemberRole = mapSwarmRoleToContract(mem.Role, mem.Transport)
			}
		}
	}
	if id.TaskName != "" {
		if t := ls.aggregate.Task(id.TaskName); t != nil {
			liveGen := max(uint64(1), t.Generation)
			if id.TaskGeneration == 0 || liveGen > id.TaskGeneration {
				id.TaskGeneration = liveGen
			}
		} else if id.TaskGeneration == 0 {
			id.TaskGeneration = 1
		}
		return id
	}
	if id.MemberName == "" {
		return id
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t != nil && t.Status == TaskStatusActive && t.Assignee == id.MemberName {
			id.TaskName = t.Name
			id.TaskGeneration = max(uint64(1), t.Generation)
			return id
		}
	}
	if id.MemberRole == contract.RoleVerifier {
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t != nil && (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, id.MemberName) {
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == id.MemberName }) {
					id.TaskName = t.Name
					id.TaskGeneration = max(uint64(1), t.Generation)
					return id
				}
			}
		}
	}
	return id
}

// --- Shared Production Driver & Interactive Hook Ingestion (WS-1..WS-5a) ---

func (c *TurnLoopController) startDriverIngestLoop(ctx context.Context) {
	if c == nil || c.ingestCh == nil {
		return
	}
	c.ingestWG.Add(1)
	go func() {
		defer c.ingestWG.Done()
		for {
			select {
			case <-c.ingestStop:
				return
			case item := <-c.ingestCh:
				if item.barrier != nil {
					close(item.barrier)
					continue
				}
				if c.mgr != nil {
					_, _ = c.mgr.ObserveHarnessTurnEventSync(ctx, item.ev)
				}
			}
		}
	}()
}

// ObserveHarnessTurnEvent is the non-blocking harness.TurnEventSink callback
// wired into harness.Config.TurnObserver by daemon bootstrap. Stream chatter
// is filtered before enqueueing; valid boundaries execute FIFO off-lock so
// driver pumps never stall or deadlock against Manager locks.
func (m *Manager) ObserveHarnessTurnEvent(ev harness.DriverTurnEvent) {
	if m == nil || m.closing.Load() {
		return
	}
	if harness.ShouldSuppressDriverTurnEvent(ev) {
		return
	}
	ctrl := m.TurnLoop()
	if ctrl == nil || ctrl.closed.Load() || ctrl.ingestCh == nil {
		return
	}
	select {
	case <-ctrl.ingestStop:
		return
	default:
	}
	select {
	case ctrl.ingestCh <- driverIngestItem{ev: ev}:
	case <-ctrl.ingestStop:
	default:
		ctrl.droppedDriverEvents.Add(1)
	}
}

type turnResolveTarget struct {
	swarmID    string
	memberName string
	depth      int
}

func (m *Manager) resolveTurnTargetsForConversation(convID, fallbackSwarmID, fallbackMemberName string) []turnResolveTarget {
	if m == nil {
		return nil
	}
	convID = strings.TrimSpace(convID)
	fallbackSwarmID = strings.TrimSpace(fallbackSwarmID)
	fallbackMemberName = strings.TrimSpace(fallbackMemberName)

	mems := m.MembershipsForConversation(convID)
	targets := make([]turnResolveTarget, 0, len(mems)+1)
	seen := make(map[string]bool, len(mems)+1)
	for _, cm := range mems {
		if cm.SwarmID == "" || cm.MemberName == "" {
			continue
		}
		if seen[cm.SwarmID] {
			continue
		}
		seen[cm.SwarmID] = true
		targets = append(targets, turnResolveTarget{
			swarmID:    cm.SwarmID,
			memberName: cm.MemberName,
			depth:      cm.Depth,
		})
	}
	if fallbackSwarmID != "" && fallbackMemberName != "" && !seen[fallbackSwarmID] {
		if ls, err := m.getLiveShallow(fallbackSwarmID); err == nil && ls != nil && ls.active.Load() {
			targets = append(targets, turnResolveTarget{
				swarmID:    fallbackSwarmID,
				memberName: fallbackMemberName,
				depth:      ls.depth,
			})
		}
	}
	if len(targets) > 1 {
		sort.Slice(targets, func(i, j int) bool {
			if targets[i].depth != targets[j].depth {
				return targets[i].depth < targets[j].depth
			}
			return targets[i].swarmID < targets[j].swarmID
		})
	}
	return targets
}

func (m *Manager) fanoutTurnTargets(
	ctx context.Context,
	ctrl *TurnLoopController,
	convID, fallbackSwarmID, fallbackMemberName, host string,
	defaultRole contract.MemberRole,
	source contract.EventSource,
	mode cogito.AdapterMode,
	buildRaw func(rt contract.RuntimeKind, tgt turnResolveTarget) (any, error),
) ([]DriverTurnIngestionOutcome, error) {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = m.turnLoopHookContext()
		defer cancel()
	}
	targets := m.resolveTurnTargetsForConversation(convID, fallbackSwarmID, fallbackMemberName)
	if len(targets) == 0 {
		return nil, nil
	}
	outcomes := make([]DriverTurnIngestionOutcome, 0, len(targets))
	var firstErr error
	for _, tgt := range targets {
		rt := ctrl.hostRT
		if strings.TrimSpace(host) != "" {
			rt = mapHostKindToRuntime(host)
		} else {
			rt = m.memberRuntimeKind(tgt.swarmID, tgt.memberName, ctrl.hostRT)
		}
		if rt == contract.RuntimeExec {
			continue
		}
		raw, rErr := buildRaw(rt, tgt)
		if rErr != nil {
			if firstErr == nil {
				firstErr = rErr
			}
			outcomes = append(outcomes, DriverTurnIngestionOutcome{SwarmID: tgt.swarmID, MemberName: tgt.memberName, Err: rErr})
			continue
		}
		id := cogito.StreamIdentity{
			Runtime:            rt,
			Source:             source,
			Mode:               mode,
			SessionIncarnation: ctrl.incID,
			SwarmID:            tgt.swarmID,
			RootSwarmID:        ctrl.rootSwarmIDFor(tgt.swarmID),
			MemberName:         tgt.memberName,
			MemberRole:         m.memberContractRole(tgt.swarmID, tgt.memberName, defaultRole),
		}
		norm, cyc, oErr := ctrl.ObserveDriverEvent(ctx, id, raw)
		if oErr != nil && firstErr == nil {
			firstErr = oErr
		}
		outcomes = append(outcomes, DriverTurnIngestionOutcome{
			SwarmID:    tgt.swarmID,
			MemberName: tgt.memberName,
			Normalized: norm,
			Cycle:      cyc,
			Err:        oErr,
		})
	}
	return outcomes, firstErr
}

// ObserveHarnessTurnEventSync synchronously resolves ev.ConversationID (with
// StartCascade tag fallback during pre-enrollment) across all active swarm
// memberships in ascending (Depth, SwarmID) order and evaluates each through
// ObserveDriverEvent using swarm+member-scoped deterministic NativeEventIDs.
func (m *Manager) ObserveHarnessTurnEventSync(ctx context.Context, ev harness.DriverTurnEvent) ([]DriverTurnIngestionOutcome, error) {
	if m == nil || m.closing.Load() {
		return nil, ErrTurnLoopDisabled
	}
	ctrl := m.TurnLoop()
	if ctrl == nil || ctrl.closed.Load() {
		return nil, ErrTurnLoopDisabled
	}
	if harness.ShouldSuppressDriverTurnEvent(ev) {
		return nil, nil
	}
	return m.fanoutTurnTargets(ctx, ctrl, ev.ConversationID, ev.SwarmID, ev.MemberName, ev.Host, contract.RoleWorker, contract.SourceDriver, cogito.ModeDriver,
		func(rt contract.RuntimeKind, tgt turnResolveTarget) (any, error) {
			meta := cogito.RawMetadata{
				NativeEventID:   DriverNativeEventID(rt, tgt.swarmID, tgt.memberName, ev.ConversationID, ev.TurnID, ev.Kind, ev.CallOrItemID),
				LogicalTurnID:   ev.TurnID,
				ObservedAtUTC:   ev.ObservedAtUTC,
				BootElapsed:     ctrl.clk.BootElapsed(),
				Signal:          ev.Signal,
				RawErrorMessage: ev.ErrorClass,
			}
			return buildRuntimeRawEvent(rt, ev.Kind, meta, ev, false)
		})
}

// ObserveInteractiveHookEvent ingests a privacy-safe interactive CLI/IDE hook
// event (SessionStart, PreInvocation, PostToolUse, PostToolUseFailure, Stop,
// OpenCode session.error / message.aborted) across all active memberships for
// req.ConversationID in ascending (Depth, SwarmID) order. It ALWAYS preserves
// honest ModeHookInteractive / ModeSpawnedWorkerBearerBypass coverage gaps.
func (m *Manager) ObserveInteractiveHookEvent(ctx context.Context, req HookTurnEvent) ([]DriverTurnIngestionOutcome, error) {
	if m == nil || m.closing.Load() {
		return nil, ErrTurnLoopDisabled
	}
	ctrl := m.TurnLoop()
	if ctrl == nil || ctrl.closed.Load() {
		return nil, ErrTurnLoopDisabled
	}
	eventSeq := strings.TrimSpace(req.EventSeq)
	if eventSeq == "" {
		eventSeq = strings.TrimSpace(req.LogicalTurnID)
	}
	mode := cogito.ModeHookInteractive
	if req.DisableAllHooks || req.WorkerBearer {
		mode = cogito.ModeSpawnedWorkerBearerBypass
	}
	flags := harness.DriverTurnEvent{
		IsError:            req.IsError,
		VerifiedCheckpoint: req.VerifiedCheckpoint,
		DisableAllHooks:    req.DisableAllHooks,
		WorkerBearer:       req.WorkerBearer,
	}
	return m.fanoutTurnTargets(ctx, ctrl, req.ConversationID, req.SwarmID, req.MemberName, req.Host, contract.RoleCoordinator, contract.SourceHook, mode,
		func(rt contract.RuntimeKind, tgt turnResolveTarget) (any, error) {
			canonEvent := canonicalHookEventForRuntime(rt, req.Event)
			meta := cogito.RawMetadata{
				NativeEventID:   HookNativeEventID(rt, tgt.swarmID, tgt.memberName, req.ConversationID, canonEvent, eventSeq),
				LogicalTurnID:   req.LogicalTurnID,
				ObservedAtUTC:   req.ObservedAtUTC,
				BootElapsed:     ctrl.clk.BootElapsed(),
				Signal:          req.Signal,
				RawErrorMessage: req.ErrorClass,
			}
			return buildRuntimeRawEvent(rt, canonEvent, meta, flags, req.PreInvocationSkipped)
		})
}

func buildRuntimeRawEvent(rt contract.RuntimeKind, kind string, meta cogito.RawMetadata, ev harness.DriverTurnEvent, preInvocationSkipped bool) (any, error) {
	switch rt {
	case contract.RuntimeAntigravity:
		return cogito.AntigravityRawEvent{RawMetadata: meta, Kind: kind, PreInvocationSkipped: preInvocationSkipped, VerifiedCheckpoint: ev.VerifiedCheckpoint}, nil
	case contract.RuntimeClaude:
		return cogito.ClaudeRawEvent{RawMetadata: meta, Type: kind, Subtype: ev.Subtype, FailedMCPServer: ev.FailedMCPServer, IsDelta: ev.IsDelta, IsError: ev.IsError, UnexpectedEOF: ev.UnexpectedEOF, VerifiedCheckpoint: ev.VerifiedCheckpoint, DisableAllHooks: ev.DisableAllHooks, WorkerBearer: ev.WorkerBearer, PreInvocationSkipped: preInvocationSkipped}, nil
	case contract.RuntimeCodex:
		return cogito.CodexRawEvent{RawMetadata: meta, Method: kind, TurnStatus: ev.TurnStatus, IsError: ev.IsError, UnexpectedEOF: ev.UnexpectedEOF, VerifiedCheckpoint: ev.VerifiedCheckpoint, PreInvocationSkipped: preInvocationSkipped}, nil
	case contract.RuntimeCursor:
		return cogito.CursorRawEvent{RawMetadata: meta, Type: kind, IsDelta: ev.IsDelta, IsError: ev.IsError, UnexpectedEOF: ev.UnexpectedEOF, VerifiedCheckpoint: ev.VerifiedCheckpoint, PreInvocationSkipped: preInvocationSkipped}, nil
	case contract.RuntimeOpenCode:
		return cogito.OpenCodeRawEvent{RawMetadata: meta, Type: kind, IsDelta: ev.IsDelta, IsError: ev.IsError, UnexpectedEOF: ev.UnexpectedEOF, VerifiedCheckpoint: ev.VerifiedCheckpoint, WorkerBearer: ev.WorkerBearer, PreInvocationSkipped: preInvocationSkipped}, nil
	case contract.RuntimeVertexMaaS:
		return cogito.VertexMaaSRawEvent{RawMetadata: meta, Type: kind, IsDelta: ev.IsDelta, IsError: ev.IsError, UnexpectedEOF: ev.UnexpectedEOF, VerifiedCheckpoint: ev.VerifiedCheckpoint}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported runtime %q", cogito.ErrUnsupportedRawEvent, rt)
	}
}

func canonicalHookEventForRuntime(rt contract.RuntimeKind, rawEvent string) string {
	switch strings.ToLower(strings.TrimSpace(rawEvent)) {
	case "session_start", "sessionstart", "hook_session_start":
		return "hook_session_start"
	case "pre_invocation", "preinvocation", "hook_pre_invocation",
		"user_prompt_submit", "userpromptsubmit", "hook_user_prompt_submit",
		"before_submit_prompt", "beforesubmitprompt", "hook_before_submit_prompt":
		switch rt {
		case contract.RuntimeClaude:
			return "hook_user_prompt_submit"
		case contract.RuntimeCursor:
			return "hook_before_submit_prompt"
		default:
			return "hook_pre_invocation"
		}
	case "post_tool_use", "posttooluse", "hook_post_tool_use":
		return "hook_post_tool_use"
	case "post_tool_use_failure", "posttoolusefailure", "hook_post_tool_use_failure":
		return "hook_post_tool_use_failure"
	case "stop", "hook_stop":
		return "hook_stop"
	case "session_error", "session.error", "hook_session_error":
		return "hook_session_error"
	case "message_aborted", "message.aborted", "hook_message_aborted", "hook_aborted", "hook_canceled":
		return "hook_message_aborted"
	default:
		return strings.TrimSpace(rawEvent)
	}
}

// --- Real Manager Lifecycle Hook Handlers (invoked off-lock from Manager paths) ---

func (m *Manager) turnLoopHookContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), defaultTurnLoopHookTimeout)
}

func (m *Manager) activeAutoTurnLoop(swarmID string) *TurnLoopController {
	if m == nil || m.closing.Load() {
		return nil
	}
	ctrl := m.turnLoop.Load()
	if ctrl == nil || ctrl.closed.Load() || ctrl.cfg.DisableAutoHooks {
		return nil
	}
	if swarmID != "" && ctrl.isActuating(swarmID) {
		return nil
	}
	return ctrl
}

// onTurnLoopSwarmInit scores the initial frontier at swarm startup (Revision 5 §5:265).
func (m *Manager) onTurnLoopSwarmInit(snap *SwarmSnapshot) {
	if snap == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(snap.SwarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()
	_, _ = ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       fmt.Sprintf("mgr-init-%s", redactedSwarmTag(snap.SwarmID)),
		Source:        contract.SourceDriver,
		Runtime:       ctrl.hostRT,
		SwarmID:       snap.SwarmID,
		MemberName:    RoleCoordinator,
		MemberRole:    contract.RoleCoordinator,
		LogicalTurnID: "startup-" + redactedSwarmTag(snap.SwarmID),
		Phase:         contract.PhaseStartup,
		EvidenceRefs: []contract.EvidenceRef{
			{Kind: "goal_init", RefID: "g" + shortSHA256Hex(nonEmpty(snap.NexumGoalID, snap.SwarmID))[:12]},
		},
	})
}

// onTurnLoopTasksCreated fires PhaseNewRunnableWork after tasks are declared/anchored.
func (m *Manager) onTurnLoopTasksCreated(swarmID string, created []*TaskRecord) {
	if len(created) == 0 {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()
	var refs []contract.EvidenceRef
	for i := 0; i < len(created) && i < 4; i++ {
		if created[i] != nil {
			refs = append(refs, contract.EvidenceRef{
				Kind:  "task_created",
				RefID: sanitizeTurnLoopToken(created[i].Name, 40),
			})
		}
	}
	_, _ = ctrl.TriggerBetweenTurnEvent(ctx, swarmID, contract.PhaseDemandChange, "", 0, refs)
}

// onTurnLoopWorkReported normalizes a worker's verified work report as a logical
// post-turn completion carrying verified checkpoint progress (never chatter).
func (m *Manager) onTurnLoopWorkReported(swarmID, memberName string, task *TaskRecord, outcome nex.WorkOutcome) {
	if task == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()

	rt := m.memberRuntimeKind(swarmID, memberName, ctrl.hostRT)
	phase := contract.PhasePostTurn
	progress := contract.ProgressDelta{}
	switch outcome {
	case nex.WorkCompleted:
		progress.VerifiedCheckpoints = 1
	case nex.WorkFailedSafely, nex.WorkSpecDefect:
		phase = contract.PhaseFailed
		progress.Retries = 1
	default:
		progress.Retries = 1
	}

	var refs []contract.EvidenceRef
	if task.ReportHash != "" && len(task.ReportHash) == 64 {
		refs = append(refs, contract.EvidenceRef{
			Kind:   "work_report",
			RefID:  sanitizeTurnLoopToken(task.Name, 32),
			Digest: strings.ToLower(task.ReportHash),
		})
	} else {
		refs = append(refs, contract.EvidenceRef{
			Kind:  "work_report",
			RefID: sanitizeTurnLoopToken(task.Name, 32),
		})
	}

	if criticRes, ok := m.evaluateWorkReportCriticAdvisory(ctx, swarmID, task, outcome); ok {
		refs = append(refs, contract.EvidenceRef{
			Kind:  "evidence_critic",
			RefID: fmt.Sprintf("critic-%s-%s-r%d-m%d", sanitizeTurnLoopToken(string(criticRes.Stage), 14), sanitizeTurnLoopToken(string(criticRes.Verdict), 14), criticRes.ReaderCalls, criticRes.MissingCount),
		})
	}

	// Reporting a task releases the worker's active slot if it was draining.
	ctrl.clearDrainingIfIdle(swarmID, memberName)

	_, _ = ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:        fmt.Sprintf("mgr-report-%s-%s-%s-g%d", redactedSwarmTag(swarmID), sanitizeTurnLoopToken(task.Name, 24), turnLoopNameTag(task.Name), max(uint64(1), task.Generation)),
		Source:         contract.SourceDriver,
		Runtime:        rt,
		SwarmID:        swarmID,
		MemberName:     memberName,
		MemberRole:     m.memberContractRole(swarmID, memberName, contract.RoleWorker),
		LogicalTurnID:  fmt.Sprintf("report-%s-%s-g%d", sanitizeTurnLoopToken(task.Name, 24), turnLoopNameTag(task.Name), max(uint64(1), task.Generation)),
		Phase:          phase,
		TaskName:       task.Name,
		TaskGeneration: max(uint64(1), task.Generation),
		Progress:       progress,
		EvidenceRefs:   refs,
	})
}

// onTurnLoopWitnessReviewed normalizes an independent witness review as a
// logical post-turn completion carrying verified acceptance or dissent progress.
// reviewedGen MUST be captured before auto-settle/auto-reclaim bumps task.Generation
// so a gen-N dissent never collides with gen-(N+1)'s EventID.
func (m *Manager) onTurnLoopWitnessReviewed(swarmID, witnessName string, task *TaskRecord, reviewedGen uint64, dissent bool) {
	if task == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()

	progress := contract.ProgressDelta{}
	if task.Status == TaskStatusAccepted {
		progress.AcceptedOutputs = 1
		progress.UnlockedDependencies = 1
	} else if !dissent {
		progress.VerifiedCheckpoints = 1
	} else {
		progress.Retries = 1
	}

	gen := reviewedGen
	if gen == 0 {
		gen = max(uint64(1), task.Generation)
	}
	rt := m.memberRuntimeKind(swarmID, witnessName, ctrl.hostRT)
	_, _ = ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:        fmt.Sprintf("mgr-review-%s-%s-g%d-%s-%s", redactedSwarmTag(swarmID), sanitizeTurnLoopToken(task.Name, 20), gen, sanitizeTurnLoopToken(witnessName, 16), turnLoopNameTag(task.Name, witnessName)),
		Source:         contract.SourceDriver,
		Runtime:        rt,
		SwarmID:        swarmID,
		MemberName:     witnessName,
		MemberRole:     contract.RoleVerifier,
		LogicalTurnID:  fmt.Sprintf("review-%s-%s-g%d", sanitizeTurnLoopToken(task.Name, 24), turnLoopNameTag(task.Name, witnessName), gen),
		Phase:          contract.PhasePostTurn,
		TaskName:       task.Name,
		TaskGeneration: gen,
		Progress:       progress,
		EvidenceRefs: []contract.EvidenceRef{
			{Kind: "witness_review", RefID: sanitizeTurnLoopToken(task.Name, 32)},
		},
	})
}

type turnLoopWitnessReviewOutcome struct {
	task        *TaskRecord
	reviewedGen uint64
	dissent     bool
}

func (m *Manager) onTurnLoopWitnessBatchReviewed(swarmID, witnessName string, reviewed []turnLoopWitnessReviewOutcome) {
	for _, item := range reviewed {
		if item.task == nil {
			continue
		}
		m.onTurnLoopWitnessReviewed(swarmID, witnessName, item.task, item.reviewedGen, item.dissent)
	}
}

// onTurnLoopTaskResolved fires a non-turn capacity release, cancellation, or
// new-runnable-work cycle after ResolveTask / ResolveTasksBatch commits.
func (m *Manager) onTurnLoopTaskResolved(swarmID string, task *TaskRecord, _ string) {
	if task == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()

	phase := contract.PhaseCapacityRelease
	switch task.Status {
	case TaskStatusCancelled:
		phase = contract.PhaseCancellation
	case TaskStatusUnclaimed:
		phase = contract.PhaseDemandChange
	}
	_, _ = ctrl.TriggerBetweenTurnEvent(ctx, swarmID, phase, task.Name, max(uint64(1), task.Generation), []contract.EvidenceRef{
		{Kind: "task_resolved", RefID: sanitizeTurnLoopToken(task.Name, 32)},
	})
}

func (m *Manager) onTurnLoopTasksResolvedBatch(swarmID string, resolved []*TaskRecord) {
	if len(resolved) == 0 {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()
	_, _ = ctrl.TriggerBetweenTurnEvent(ctx, swarmID, contract.PhaseCapacityRelease, "", 0, []contract.EvidenceRef{
		{Kind: "tasks_batch_resolved", RefID: fmt.Sprintf("count-%d", len(resolved))},
	})
}

// onTurnLoopMemberParked normalizes MarkWait as a safe handoff/yield boundary.
// Parking a verifier NEVER triggers a token-spending wake or poll.
// Parking @coordinator via nex_wait opens the startup elastic-expand gate and
// triggers a zero-turn opportunity cycle so waiting tasks can dispatch.
func (m *Manager) onTurnLoopMemberParked(swarmID, memberName string, mem *MemberRecord, hasActiveLease bool) {
	if mem == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	if mem.Role == RoleCoordinator {
		if !mem.WaitingExplicit {
			return
		}
		ctrl.cancelElasticExpandGraceTimer(swarmID)
		ctx, cancel := m.turnLoopHookContext()
		defer cancel()
		_, _ = ctrl.TriggerBetweenTurnEvent(ctx, swarmID, contract.PhaseDemandChange, "", 0, []contract.EvidenceRef{
			{Kind: "coordinator_parked", RefID: sanitizeTurnLoopToken(memberName, 32)},
		})
		return
	}
	ctrl.clearDrainingIfIdle(swarmID, memberName)
	// Avoid unnecessary evaluation churn when an already-parked verifier with no
	// active lease re-confirms wait (no stalled reviewer token polling).
	if mem.Role == RoleVerifier && !hasActiveLease {
		return
	}

	ctx, cancel := m.turnLoopHookContext()
	defer cancel()
	rt := m.memberRuntimeKind(swarmID, memberName, ctrl.hostRT)
	_, _ = ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		Source:        contract.SourceDriver,
		Runtime:       rt,
		SwarmID:       swarmID,
		MemberName:    memberName,
		MemberRole:    mapSwarmRoleToContract(mem.Role, mem.Transport),
		LogicalTurnID: fmt.Sprintf("park-%s-%s-%d", sanitizeTurnLoopToken(memberName, 16), turnLoopNameTag(memberName), mem.LastReadSeq),
		Phase:         contract.PhasePostTurn,
		Cogito: &contract.CogitoObservation{
			ChangedSinceCheckpoint: false,
			Blocker:                contract.BlockerNone,
			SafeHandoffPoint:       !hasActiveLease,
			SafeYieldPoint:         true,
		},
		EvidenceRefs: []contract.EvidenceRef{
			{Kind: "member_parked", RefID: sanitizeTurnLoopToken(memberName, 32)},
		},
	})
}

// onTurnLoopMemberSpawned notifies TurnLoop when a single RoleWorker is seeded
// outside TurnLoop actuation so the initial elastic-expand gate re-evaluates.
func (m *Manager) onTurnLoopMemberSpawned(swarmID string, mem *MemberRecord) {
	if mem == nil || mem.Role != RoleWorker {
		return
	}
	m.onTurnLoopMembersSpawned(swarmID, []*MemberRecord{mem})
}

// onTurnLoopMembersSpawned notifies TurnLoop once when a SpawnMemberBatch or
// SpawnMemberBatchMixed seeds >= 1 RoleWorker outside TurnLoop actuation.
func (m *Manager) onTurnLoopMembersSpawned(swarmID string, members []*MemberRecord) {
	var firstWorker string
	for _, mem := range members {
		if mem != nil && mem.Role == RoleWorker {
			firstWorker = mem.Name
			break
		}
	}
	if firstWorker == "" {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctrl.cancelElasticExpandGraceTimer(swarmID)
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()
	_, _ = ctrl.TriggerBetweenTurnEvent(ctx, swarmID, contract.PhaseDemandChange, "", 0, []contract.EvidenceRef{
		{Kind: "worker_pool_seeded", RefID: sanitizeTurnLoopToken(firstWorker, 32)},
	})
}

// onTurnLoopExecTurn feeds real RuntimeExec pre-turn, post-turn, failure, and
// interrupt transitions from executable_members.go through Package C ExecAdapter.
func (m *Manager) onTurnLoopExecTurn(
	swarmID string,
	mem *MemberRecord,
	kind string,
	turnID, taskName string,
	taskGen uint64,
	progress contract.ProgressDelta,
	runErr error,
) {
	if mem == nil {
		return
	}
	ctrl := m.activeAutoTurnLoop(swarmID)
	if ctrl == nil {
		return
	}
	ctx, cancel := m.turnLoopHookContext()
	defer cancel()

	evType := "wake"
	okFlag := true
	if kind == "completed" {
		evType = "turn_result"
	}
	if runErr != nil {
		okFlag = false
		switch {
		case errors.Is(runErr, execruntime.ErrOutcomeUnknown):
			evType = "outcome_unknown"
		case errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded):
			evType = "canceled"
		default:
			evType = "error"
		}
	}
	id := cogito.StreamIdentity{
		Runtime:            contract.RuntimeExec,
		Source:             contract.SourceExec,
		Mode:               cogito.ModeDriver,
		SessionIncarnation: ctrl.incID,
		SwarmID:            swarmID,
		RootSwarmID:        ctrl.rootSwarmIDFor(swarmID),
		MemberName:         mem.Name,
		MemberRole:         contract.RoleExec,
		TaskName:           taskName,
		TaskGeneration:     taskGen,
	}
	raw := cogito.ExecRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID: ExecNativeEventID(swarmID, mem.Name, turnID, evType),
			LogicalTurnID: turnID,
			ObservedAtUTC: ctrl.clk.NowUTC(),
			BootElapsed:   ctrl.clk.BootElapsed(),
			Progress:      progress,
		},
		Type:          evType,
		OK:            okFlag,
		ZeroLLMTokens: true,
	}
	_, _, _ = ctrl.ObserveDriverEvent(ctx, id, raw)
}

// onTurnLoopWakeObserved handles WakeRouter observations without blocking
// wake delivery or recursing back into actuation.
func (m *Manager) onTurnLoopWakeObserved(o swarmruntime.WakeObservation) {
	if o.SwarmID == "" {
		return
	}
	ctrl := m.activeAutoTurnLoop(o.SwarmID)
	if ctrl == nil {
		return
	}
	if o.Kind == swarmruntime.WakeRateLimited {
		// Coalesce rate-limit bursts per swarm to prevent storm loops.
		ctrl.mu.Lock()
		last := ctrl.lastRateLimit[o.SwarmID]
		now := ctrl.clk.NowUTC()
		if !last.IsZero() && now.Sub(last) < 2*time.Second {
			ctrl.mu.Unlock()
			return
		}
		ctrl.lastRateLimit[o.SwarmID] = now
		ctrl.mu.Unlock()

		m.launchAsync(func() {
			ctx, cancel := m.turnLoopHookContext()
			defer cancel()
			_, _ = ctrl.TriggerBetweenTurnEvent(ctx, o.SwarmID, contract.PhasePressureChange, "", 0, []contract.EvidenceRef{
				{Kind: "rate_limit", RefID: sanitizeTurnLoopToken(nonEmpty(o.ModelEnum, "quota"), 32)},
			})
		})
	}
}

// onTurnLoopRateLimit notifies active swarms of an observed 429 pressure event.
func (m *Manager) onTurnLoopRateLimit(modelEnum, _ string) {
	ctrl := m.activeAutoTurnLoop("")
	if ctrl == nil {
		return
	}
	targets, err := ctrl.ListSwarmsForPool(context.Background(), ctrl.poolID)
	if err != nil || len(targets) == 0 {
		return
	}
	for _, tgt := range targets {
		m.onTurnLoopWakeObserved(swarmruntime.WakeObservation{
			Kind:      swarmruntime.WakeRateLimited,
			SwarmID:   tgt.SwarmID,
			ModelEnum: modelEnum,
		})
	}
}

// onTurnLoopPeriodic runs periodic maintenance (off-lock).
// It polls an attached PoolOwner (zero model turns, zero reviewer token polling)
// and emits PhaseDeadlineAging ONLY when ready waiting tasks have aged past
// ContentionPolicy.WaitAgingInterval.
func (m *Manager) onTurnLoopPeriodic(ctx context.Context) {
	m.sweepExpiredMaxWait(ctx)
	ctrl := m.activeAutoTurnLoop("")
	if ctrl == nil {
		return
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = m.turnLoopHookContext()
		defer cancel()
	}

	if ctrl.cfg.PoolOwner != nil {
		_, _ = ctrl.PollPoolOnce(ctx)
	}

	// Check wait-aging interval across active swarms without minting LLM turns.
	agingInterval := contract.DefaultWaitAgingInterval
	if ctrl.cfg.ContentionPolicy != nil && ctrl.cfg.ContentionPolicy.WaitAgingInterval > 0 {
		agingInterval = ctrl.cfg.ContentionPolicy.WaitAgingInterval
	}
	nowBoot := ctrl.clk.BootElapsed()
	nowUTC := ctrl.clk.NowUTC()
	var agedSwarms []string
	var graceExpiredSwarms []string
	ctrl.mu.Lock()
	if ctrl.closed.Load() {
		ctrl.mu.Unlock()
		return
	}
	for sid, st := range ctrl.swarms {
		if st.expandGracePending && !nowUTC.Before(st.expandGraceDeadline) {
			clearElasticExpandGraceLocked(st)
			graceExpiredSwarms = append(graceExpiredSwarms, sid)
		}
		if len(st.waitSinceBoot) == 0 {
			continue
		}
		if st.lastAgingTrig > 0 && nowBoot-st.lastAgingTrig < agingInterval {
			continue
		}
		for _, since := range st.waitSinceBoot {
			if nowBoot-since >= agingInterval {
				st.lastAgingTrig = nowBoot
				agedSwarms = append(agedSwarms, sid)
				break
			}
		}
	}
	if len(graceExpiredSwarms) > 0 {
		ctrl.graceWG.Add(len(graceExpiredSwarms))
	}
	ctrl.mu.Unlock()

	if len(graceExpiredSwarms) > 0 {
		defer ctrl.graceWG.Add(-len(graceExpiredSwarms))
		for _, sid := range graceExpiredSwarms {
			ctrl.fireElasticExpandGraceWake(sid)
		}
	}
	for _, sid := range agedSwarms {
		if ctrl.isActuating(sid) {
			continue
		}
		_, _ = ctrl.TriggerBetweenTurnEvent(ctx, sid, contract.PhaseDeadlineAging, "", 0, []contract.EvidenceRef{
			{Kind: "wait_aging", RefID: fmt.Sprintf("interval-%ds", int(agingInterval.Seconds()))},
		})
	}
}

// --- Redacted Decision Publication ---

func (c *TurnLoopController) publishCycleDecision(res turnloopruntime.TurnCycleResult) {
	if c == nil || res.Batch.DecisionID == "" || res.Duplicate {
		return
	}
	evStore := c.Evidence()
	if evStore == nil {
		return
	}
	detail, ok := evStore.TurnDetail(res.Batch.DecisionID)
	if !ok {
		return
	}
	// Guarantee public safety before publishing to callbacks or board.
	if err := detail.Card.ValidatePublicSafe(); err != nil {
		return
	}

	if c.cfg.OnDecision != nil {
		c.cfg.OnDecision(res.SwarmID, detail)
	}

	if c.cfg.PublishBoardDecisions {
		c.mu.Lock()
		if c.lastBoardPub[res.SwarmID] == res.Batch.DecisionID {
			c.mu.Unlock()
			return
		}
		c.lastBoardPub[res.SwarmID] = res.Batch.DecisionID
		c.mu.Unlock()

		leave := c.enterActuation(res.SwarmID)
		_ = c.appendRedactedBoardNotice(res.SwarmID, "turnloop_decision", detail.RenderedText, map[string]string{
			"decision_id":    detail.Card.DecisionID,
			"policy_version": detail.Card.PolicyVersion,
			"target_active":  fmt.Sprintf("%d", detail.Card.TargetActive),
			"phase":          string(detail.Card.Phase),
		})
		leave()
	}
}

func (c *TurnLoopController) clearDrainingIfIdle(swarmID, memberName string) {
	if c == nil || memberName == "" {
		return
	}
	c.mu.Lock()
	if st, ok := c.swarms[swarmID]; ok {
		delete(st.drainingMembers, memberName)
	}
	c.mu.Unlock()
}

// --- Honest Runtime Coverage Enumeration ---

func detectManagerHostRuntime(m *Manager) contract.RuntimeKind {
	if m == nil || m.ls == nil {
		return contract.RuntimeAntigravity
	}
	if rp, ok := m.ls.(interface{ HostKind() string }); ok {
		return mapHostKindToRuntime(rp.HostKind())
	}
	if _, ok := m.ls.(harness.Driver); ok {
		return mapHostKindToRuntime(m.localHostKind(nil))
	}
	return mapHostKindToRuntime(m.localHostKind(nil))
}

func mapHostKindToRuntime(hk string) contract.RuntimeKind {
	switch strings.ToLower(strings.TrimSpace(hk)) {
	case "claude", "claude-code", "claude_code":
		return contract.RuntimeClaude
	case "codex":
		return contract.RuntimeCodex
	case "cursor":
		return contract.RuntimeCursor
	case "opencode", "opencode-cli":
		return contract.RuntimeOpenCode
	case "vertex-maas", "vertexmaas", "vertex_maas", "vertex-ai-maas":
		return contract.RuntimeVertexMaaS
	case "exec":
		return contract.RuntimeExec
	default:
		return contract.RuntimeAntigravity
	}
}

func (m *Manager) memberRuntimeKind(swarmID, memberName string, fallback contract.RuntimeKind) contract.RuntimeKind {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return fallback
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		return fallback
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil {
		return fallback
	}
	if mem.Transport == TransportExec {
		return contract.RuntimeExec
	}
	if mem.HostKind != "" {
		return mapHostKindToRuntime(mem.HostKind)
	}
	return fallback
}

func (m *Manager) memberContractRole(swarmID, memberName string, fallback contract.MemberRole) contract.MemberRole {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return fallback
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		return fallback
	}
	if mem := ls.aggregate.Member(memberName); mem != nil {
		return mapSwarmRoleToContract(mem.Role, mem.Transport)
	}
	return fallback
}

// buildManagerCoverageRegistry registers ONLY the honest runtime-by-role
// coverage actually wired on this Manager (never fabricating missing boundaries
// or falsely marking interactive coordinators as ModeDriver).
func buildManagerCoverageRegistry(hostRT contract.RuntimeKind, driverHooksWired bool) *cogito.CoverageRegistry {
	reg := cogito.NewEmptyCoverageRegistry()
	// RuntimeExec is genuinely wired in Manager via executable_members.go.
	reg.Set(cogito.HonestCoverageStatus(contract.RuntimeExec, contract.RoleExec, cogito.ModeDriver))

	if hostRT != contract.RuntimeExec {
		// Interactive coordinators execute inside host TUIs/IDEs rather than
		// driver pumpTurnStream loops, so they stay ModeHookInteractive
		// (CoverageGap=true) unless explicitly upgraded via RegisterRuntimeCoverage.
		reg.Set(cogito.HonestCoverageStatus(hostRT, contract.RoleCoordinator, cogito.ModeHookInteractive))

		spawnedMode := cogito.ModeHookInteractive
		if driverHooksWired {
			spawnedMode = cogito.ModeDriver
		}
		for _, role := range []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier} {
			reg.Set(cogito.HonestCoverageStatus(hostRT, role, spawnedMode))
		}
	}
	return reg
}

// CoverageMatrix returns the truthful canonical 6-runtime coverage summary
// across all six Catena runtimes (RoleWorker for model runtimes, RoleExec for
// exec), explicitly distinguishing wired boundaries from missing boundaries.
func (c *TurnLoopController) CoverageMatrix() []RuntimeCoverageEntry {
	if c == nil {
		return nil
	}
	return buildCoverageMatrixEntries(c.hostRT, c.cfg.DriverHooksWired, c.DriverCoverage())
}

// RoleCoverageMatrix returns the truthful per-(runtime, role) coverage matrix
// across all five model runtimes x {coordinator, worker, verifier} plus
// (exec, exec). Interactive coordinators remain ModeHookInteractive
// (CoverageGap=true) even when spawned worker/verifier driver hooks are wired.
func (c *TurnLoopController) RoleCoverageMatrix() []RuntimeCoverageEntry {
	if c == nil {
		return nil
	}
	return buildRoleCoverageMatrixEntries(c.hostRT, c.cfg.DriverHooksWired, c.DriverCoverage())
}

func inferAdapterModeFromStatus(rt contract.RuntimeKind, role contract.MemberRole, fallback cogito.AdapterMode, st contract.DriverCoverageStatus) cogito.AdapterMode {
	if rt == contract.RuntimeExec {
		if st.SupportsPreTurn && st.SupportsPostTurn && st.SupportsFailure && st.SupportsCancel {
			return cogito.ModeDriver
		}
		return fallback
	}
	if role == contract.RoleCoordinator && fallback == cogito.ModeHookInteractive && rt == contract.RuntimeOpenCode {
		return cogito.ModeHookInteractive
	}
	if st.SupportsPreTurn && st.SupportsPostTurn && st.SupportsCancel {
		return cogito.ModeDriver
	}
	if !st.SupportsPreTurn && !st.SupportsPostTurn && !st.SupportsFailure && !st.SupportsCancel && st.CoverageGap &&
		role != contract.RoleCoordinator && (rt == contract.RuntimeClaude || rt == contract.RuntimeOpenCode) {
		return cogito.ModeSpawnedWorkerBearerBypass
	}
	return cogito.ModeHookInteractive
}

func buildCoverageEntry(rt contract.RuntimeKind, role contract.MemberRole, hostRT contract.RuntimeKind, driverHooksWired bool, liveByKey map[string]contract.DriverCoverageStatus) RuntimeCoverageEntry {
	mode := cogito.ModeHookInteractive
	if rt == contract.RuntimeExec {
		mode = cogito.ModeDriver
	} else if role != contract.RoleCoordinator && rt == hostRT && driverHooksWired {
		mode = cogito.ModeDriver
	}
	st, ok := liveByKey[string(rt)+"|"+string(role)]
	if ok {
		mode = inferAdapterModeFromStatus(rt, role, mode, st)
	} else {
		st = cogito.HonestCoverageStatus(rt, role, mode)
	}
	wired, missing := describeRuntimeRoleBoundaries(rt, role, mode, st)
	return RuntimeCoverageEntry{
		Runtime:           rt,
		Role:              role,
		AdapterMode:       mode,
		Status:            st,
		WiredBoundaries:   wired,
		MissingBoundaries: missing,
	}
}

func buildCoverageMatrixEntries(hostRT contract.RuntimeKind, driverHooksWired bool, liveStatuses []contract.DriverCoverageStatus) []RuntimeCoverageEntry {
	liveByKey := make(map[string]contract.DriverCoverageStatus, len(liveStatuses))
	for _, st := range liveStatuses {
		liveByKey[string(st.Runtime)+"|"+string(st.MemberRole)] = st
	}
	entries := make([]RuntimeCoverageEntry, 0, 6)
	for _, rt := range cogito.SupportedRuntimes() {
		role := contract.RoleWorker
		if rt == contract.RuntimeExec {
			role = contract.RoleExec
		}
		entries = append(entries, buildCoverageEntry(rt, role, hostRT, driverHooksWired, liveByKey))
	}
	return entries
}

func buildRoleCoverageMatrixEntries(hostRT contract.RuntimeKind, driverHooksWired bool, liveStatuses []contract.DriverCoverageStatus) []RuntimeCoverageEntry {
	liveByKey := make(map[string]contract.DriverCoverageStatus, len(liveStatuses))
	for _, st := range liveStatuses {
		liveByKey[string(st.Runtime)+"|"+string(st.MemberRole)] = st
	}
	modelRoles := []contract.MemberRole{contract.RoleCoordinator, contract.RoleWorker, contract.RoleVerifier}
	entries := make([]RuntimeCoverageEntry, 0, 16)
	for _, rt := range cogito.SupportedRuntimes() {
		roles := modelRoles
		if rt == contract.RuntimeExec {
			roles = []contract.MemberRole{contract.RoleExec}
		}
		for _, role := range roles {
			entries = append(entries, buildCoverageEntry(rt, role, hostRT, driverHooksWired, liveByKey))
		}
	}
	return entries
}

func describeRuntimeRoleBoundaries(rt contract.RuntimeKind, role contract.MemberRole, mode cogito.AdapterMode, st contract.DriverCoverageStatus) (wired []string, missing []string) {
	if rt == contract.RuntimeExec {
		return []string{
			"executable_members.deliverExecutableWake (pre_turn, post_turn, failed, interrupted)",
			"executable_members.deliverExecutableReview (pre_turn, post_turn, failed, interrupted)",
			"manager.between_turn_events (new_runnable_work, capacity_release, demand_change, deadline_aging)",
		}, nil
	}

	wired = append(wired,
		"manager.InitSwarm (startup)",
		"manager.CreateTasksBatch (new_runnable_work)",
		"manager.ReportWork (post_turn/failed)",
		"manager.WitnessReview (post_turn)",
		"manager.ResolveTask (capacity_release/cancellation)",
		"manager.MarkWait (safe handoff/yield boundary)",
		"manager.turnloop.PeriodicMaintenance (pool_poll/deadline_aging)",
		"manager.wake_bridge.onWakeObservation (rate_limit pressure_change)",
	)
	if mode == cogito.ModeDriver {
		wired = append(wired, "driver.ObserveDriverEvent (pre_turn, post_turn, cancel)")
		if st.SupportsFailure {
			wired = append(wired, "driver.ObserveDriverEvent (failed)")
		}
	} else if mode == cogito.ModeHookInteractive && rt == contract.RuntimeOpenCode && st.SupportsPreTurn && st.SupportsPostTurn && st.SupportsFailure && st.SupportsCancel {
		wired = append(wired, "opencode.plugin (session.hook context pre_turn, session.idle post_turn, execute.after/session.error failed, message.aborted cancel)")
	}

	if !st.SupportsPreTurn {
		if role == contract.RoleCoordinator && rt == contract.RuntimeVertexMaaS {
			missing = append(missing, "headless Vertex AI MaaS driver has no interactive CLI hook surface")
		} else if role == contract.RoleCoordinator {
			missing = append(missing, "interactive coordinator PreModelRequest (host TUI/IDE runs outside spawned driver pumpTurnStream)")
		} else {
			missing = append(missing, "driver/hook pre_turn (cmd/nectere-hook needsPreInvocationHook skip-gating & missing PreModelRequest; mount internal/harness driver observer in i_bootstrap)")
		}
	}
	if !st.SupportsFailure {
		if rt == contract.RuntimeAntigravity {
			missing = append(missing, "antigravity mid-turn failure stream (lsclient SendUserCascadeMessage is blocking:false without native failure events)")
		} else {
			missing = append(missing, "interactive PostToolUseFailure / driver mid-turn failure hook")
		}
	}
	if !st.SupportsCancel {
		missing = append(missing, "native interactive turn cancellation hook")
	}
	if mode != cogito.ModeDriver && role != contract.RoleCoordinator && (rt == contract.RuntimeClaude || rt == contract.RuntimeOpenCode) {
		missing = append(missing, "spawned worker CLI hooks bypassed (NECTERE_WORKER_BEARER=1 / disableAllHooks=true; requires driver observer in i_bootstrap)")
	}
	return wired, missing
}

func sanitizeManagerEvidenceRefs(refs []contract.EvidenceRef) []contract.EvidenceRef {
	if len(refs) == 0 {
		return nil
	}
	out := make([]contract.EvidenceRef, 0, len(refs))
	for _, r := range refs {
		refID := sanitizeTurnLoopToken(r.RefID, 30)
		lower := strings.ToLower(refID)
		if strings.Contains(lower, "swm-") || strings.Contains(lower, "conv") {
			refID = "ref-" + shortSHA256Hex(r.RefID)[:12]
		}
		clean := contract.EvidenceRef{
			Kind:   sanitizeTurnLoopToken(r.Kind, 30),
			RefID:  refID,
			Digest: strings.ToLower(strings.TrimSpace(r.Digest)),
		}
		if len(clean.Digest) != 64 {
			clean.Digest = ""
		}
		if clean.Validate() == nil {
			out = append(out, clean)
		}
	}
	return out
}

// unused import guard for lsclient if needed across build tags
var _ lsclient.API

// turnLoopNameTag returns a short collision-resistant digest of the full
// (untruncated) names, so event and logical-turn IDs built from truncated
// display tokens stay distinct for names sharing a long prefix.
func turnLoopNameTag(parts ...string) string {
	return shortSHA256Hex(parts...)[:10]
}
