package timing

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

var errDenied = errors.New("no current authorization for this final answer")

// Authorization binds one operator's hold to the current task, answered
// call, producer generation and signed voice position. Copies share the
// same single-use evidence and grant.
type Authorization struct {
	manager       *swarm.Manager
	loop          *swarm.TurnLoopController
	voice         *voicegraph.VoiceSession
	pair          *Pair
	request       swarm.HoldTaskRequest
	grant         *swarm.HoldGrant
	position      *voicegraph.Position
	binding       Binding
	source, iface string
	expires       time.Time
}

// Prepare must run before accepting media. A caller cannot bind the same
// conversation to multiple tasks, another swarm or a later TurnLoop.
func Prepare(m *swarm.Manager, voice *voicegraph.VoiceSession, p *Pair, req swarm.HoldTaskRequest, expires time.Time) (*Authorization, error) {
	if m == nil || p == nil || p.endpoints == nil || voice == nil || voice.SwarmID() != req.SwarmID || req.CallerConvID == "" {
		return nil, errDenied
	}
	loop := m.TurnLoop()
	if loop == nil || loop.Service() == nil {
		return nil, swarm.ErrTurnLoopDisabled
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.authorized || p.check(p.binding) != nil || p.speech != 0 || p.later != nil || p.still || p.frames != [slots]bool{} || p.captions != 0 || Contract().Recording {
		return nil, errDenied
	}
	if expires.After(p.deadline) {
		expires = p.deadline
	}
	pos := voice.Position()
	if err := pos.Check("say", voicegraph.Continuation{}); err != nil {
		return nil, err
	}
	grant, err := m.PrepareHold(req, expires)
	if err != nil {
		return nil, err
	}
	p.authorized = true
	return &Authorization{manager: m, loop: loop, voice: voice, pair: p, request: req, grant: grant, position: pos, binding: p.binding, source: SourceSHA256, iface: InterfaceSHA256, expires: expires}, nil
}

// The outbox key identifies one answered producer generation, independent
// of frame ID, delivery time, task revision or manager incarnation.
func digest(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func eventID(b Binding) string {
	return "f5-" + digest("timing/1", b.Channel, b.CallID, b.ProducerID, fmt.Sprint(b.Epoch))
}

func lookup(ctx context.Context, m *swarm.Manager, b Binding) (contract.TurnEvent, bool, error) {
	svc := m.TurnLoopService()
	if svc == nil {
		return contract.TurnEvent{}, false, swarm.ErrTurnLoopDisabled
	}
	row, ok, err := svc.Outbox().LookupTurnObservation(ctx, contract.SourceDriver, eventID(b))
	return row.Event, ok, err
}

// Apply spends a final affirmative answer once. committed remains true if
// recording the checkpoint fails after the manager has accepted the hold.
func (a *Authorization) Apply(ctx context.Context, e Evidence) (committed bool, err error) {
	if a == nil || a.grant == nil || a.position == nil || a.manager.TurnLoop() != a.loop || a.source != SourceSHA256 || a.iface != InterfaceSHA256 ||
		!time.Now().Before(a.expires) || !e.FinalYes() || e.binding != a.binding {
		return false, errDenied
	}
	p := a.pair
	target, reason := a.request.TaskName, a.request.Reason
	// Serialize consume and commit against restart and close. Even a
	// copied Evidence must belong to the current pair's terminal window.
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rx == nil || p.window != nil || p.binding != a.binding || p.spent != e.spent || p.spent.Load() {
		return false, errDenied
	}
	if _, seen, err := lookup(ctx, a.manager, a.binding); err != nil {
		return false, err
	} else if seen {
		return false, errDenied
	}
	// Avoid signing a stale proposal. CommitHold repeats this check
	// under the mutation lock in case anything changes during delivery.
	if err := a.manager.CheckHold(a.grant); err != nil {
		return false, err
	}
	edit := voicegraph.GraphEdit{Op: "hold", Task: target, Reason: reason}
	var held *swarm.TaskRecord
	var commitErr error
	frame, err := a.voice.Deliver(ctx, a.position, "say", []voicegraph.GraphEdit{edit}, func(f voicegraph.FrameResult) {
		if !f.Commit || f.Pending || f.Kind != "say" || len(f.Edits) != 1 || f.Edit.Op != edit.Op || f.Edit.Task != edit.Task ||
			f.Edit.Reason != edit.Reason || f.FrameID == "" || a.manager.TurnLoop() != a.loop || !e.Consume(p.binding) {
			commitErr = errDenied
			return
		}
		held, commitErr = a.manager.CommitHold(a.grant)
	})
	if err != nil {
		return false, err
	}
	if commitErr != nil {
		return false, commitErr
	}
	if held == nil || held.Name != target || held.Status != swarm.TaskStatusWaitingHold {
		return false, errDenied
	}

	// Once committed, a cancelled observer cannot revoke the edit or
	// cause a second command. Only a content-free checkpoint is emitted.
	id := eventID(a.binding)
	proof := digest(id, a.source, a.iface, fmt.Sprint(e.reply.Receipt), fmt.Sprint(e.reply.Revision),
		frame.FrameID, a.request.SwarmID, held.TaskID, held.Name, fmt.Sprint(held.Generation))
	ev := contract.TurnEvent{
		Source: contract.SourceDriver, EventID: id, LogicalTurnID: id, SwarmID: a.request.SwarmID,
		MemberName: swarm.RoleCoordinator, MemberRole: contract.RoleCoordinator, Phase: contract.PhasePostTurn,
		TaskName: held.Name, TaskGeneration: held.Generation,
		EvidenceRefs: []contract.EvidenceRef{{Kind: "fari5", RefID: proof[:24], Digest: proof}},
		Progress:     contract.ProgressDelta{VerifiedCheckpoints: 1},
	}
	report, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	result, err := a.loop.ObserveLogicalTurn(report, ev)
	if err != nil {
		return true, fmt.Errorf("hold committed, checkpoint failed: %w", err)
	}
	if result.Duplicate {
		return true, errors.New("hold committed, duplicate checkpoint")
	}
	return true, nil
}
