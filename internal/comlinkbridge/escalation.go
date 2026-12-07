package comlinkbridge

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

// SwarmAttentionAPI is the narrow subset of *swarm.Manager needed by EscalationBridge.
type SwarmAttentionAPI interface {
	ResolvePendingAttention(ctx context.Context, swarmID, eventID string, allow bool, answerText string) error
	PostBoard(req swarm.PostBoardRequest) (*swarm.BoardEntry, error)
}

// EscalationBridge rings a pinned owner Comlink handset (e.g. iOS) ONLY on
// genuine blockers where Zero-HITL automation cannot proceed without a human
// decision: strict pending_permission, pending_question, exhausted max_auto_rework,
// or deadlocked Accord. Normal auto_settle + auto_escalate activity stays silent.
//
// All active call state is strictly RAM-only (zero transcript persistence per CHARTER.md).
type EscalationBridge struct {
	client      *Client
	swarms      SwarmAttentionAPI
	ownerSpec   string // configured 128-char number or contact name
	mu          sync.Mutex
	ownerNumber string // exact pinned 128-char base36 number once resolved
	activeCall  string
	answered    bool
	pending     map[string]swarm.EscalationEvent // eventID -> blocker
	unsent      []swarm.EscalationEvent          // queued while dialing/ringing
}

// NewEscalationBridge builds a bidirectional mobile HITL escalation bridge.
func NewEscalationBridge(client *Client, swarms SwarmAttentionAPI, ownerContact string) *EscalationBridge {
	return &EscalationBridge{
		client:    client,
		swarms:    swarms,
		ownerSpec: strings.TrimSpace(ownerContact),
		pending:   make(map[string]swarm.EscalationEvent),
	}
}

// NotifyEscalation implements swarm.EscalationNotifier.
func (b *EscalationBridge) NotifyEscalation(ev swarm.EscalationEvent) {
	if b == nil || b.client == nil || b.ownerSpec == "" {
		return
	}
	switch ev.Kind {
	case "pending_permission", "pending_question", "rework_exhausted", "accord_deadlocked":
	default:
		// Stay completely silent for routine non-blocking events.
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	ownerNum, err := b.resolveOwnerNumber(ctx)
	if err != nil {
		log.Printf("[comlinkbridge/escalation] skip blocker %s: resolve owner %q failed: %v", ev.EventID, b.ownerSpec, err)
		return
	}

	b.mu.Lock()
	b.pending[ev.EventID] = ev
	callID := b.activeCall
	isAnswered := b.answered
	if callID != "" && isAnswered {
		b.mu.Unlock()
		_ = b.sendBlockerPrompt(ctx, callID, ev)
		return
	}
	b.unsent = append(b.unsent, ev)
	needDial := callID == ""
	b.mu.Unlock()

	if !needDial {
		return
	}
	newCall, err := b.client.Dial(ctx, ownerNum)
	if err != nil {
		log.Printf("[comlinkbridge/escalation] dial owner failed for blocker %s: %v", ev.EventID, err)
		return
	}
	b.mu.Lock()
	if b.activeCall == "" {
		b.activeCall = newCall
		b.answered = false
	}
	b.mu.Unlock()
}

func (b *EscalationBridge) resolveOwnerNumber(ctx context.Context) (string, error) {
	b.mu.Lock()
	num := b.ownerNumber
	spec := b.ownerSpec
	b.mu.Unlock()
	if num != "" {
		return num, nil
	}
	resolved, err := b.client.ResolvePeerNumber(ctx, spec)
	if err != nil {
		return "", err
	}
	b.mu.Lock()
	b.ownerNumber = resolved
	b.mu.Unlock()
	return resolved, nil
}

// HandleEvent processes live Comlink events relevant to the owner escalation circuit.
// Returns true if the event belonged to the escalation circuit.
func (b *EscalationBridge) HandleEvent(ctx context.Context, ev Event) bool {
	if b == nil || b.client == nil || b.ownerSpec == "" {
		return false
	}
	switch ev.Type {
	case "ring":
		ownerNum, err := b.resolveOwnerNumber(ctx)
		if err != nil || ev.From != ownerNum {
			return false
		}
		// Owner called us back proactively while blockers exist: answer only if owner matches.
		b.mu.Lock()
		hasPending := len(b.pending) > 0
		b.mu.Unlock()
		if !hasPending {
			return false
		}
		if err := b.client.Answer(ctx, ev.Call); err != nil {
			return true
		}
		b.mu.Lock()
		b.activeCall = ev.Call
		b.answered = true
		var toSend []swarm.EscalationEvent
		for _, item := range b.pending {
			toSend = append(toSend, item)
		}
		b.unsent = nil
		b.mu.Unlock()
		for _, item := range toSend {
			_ = b.sendBlockerPrompt(ctx, ev.Call, item)
		}
		return true

	case "answer":
		b.mu.Lock()
		if ev.Call != b.activeCall || b.activeCall == "" {
			b.mu.Unlock()
			return false
		}
		b.answered = true
		queued := append([]swarm.EscalationEvent(nil), b.unsent...)
		b.unsent = nil
		b.mu.Unlock()
		for _, item := range queued {
			_ = b.sendBlockerPrompt(ctx, ev.Call, item)
		}
		return true

	case "say":
		b.mu.Lock()
		isEscCall := b.activeCall != "" && ev.Call == b.activeCall
		ownerNum := b.ownerNumber
		b.mu.Unlock()
		if !isEscCall {
			return false
		}
		// Strict sender authentication: only accept replies from the exact pinned owner number.
		if ownerNum == "" || ev.From != ownerNum {
			log.Printf("[comlinkbridge/escalation] ignored unauthorized say on escalation call %s from %q", ev.Call, ev.From)
			return true
		}
		b.handleOwnerReply(ctx, ev.Call, ev.Text)
		return true

	case "reject", "hangup", "closed":
		b.mu.Lock()
		isEscCall := b.activeCall != "" && ev.Call == b.activeCall
		if isEscCall {
			b.activeCall = ""
			b.answered = false
			b.unsent = nil
		}
		b.mu.Unlock()
		return isEscCall

	case "disconnected":
		b.ClearCallState()
		return false
	}
	return false
}

// ClearCallState wipes transient RAM-only call state immediately on terminal events.
func (b *EscalationBridge) ClearCallState() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.activeCall = ""
	b.answered = false
	b.unsent = nil
	b.mu.Unlock()
}

func (b *EscalationBridge) sendBlockerPrompt(ctx context.Context, callID string, ev swarm.EscalationEvent) error {
	var msg strings.Builder
	fmt.Fprintf(&msg, "[Nectere Blocker] id=%s swarm=%s kind=%s\n", ev.EventID, ev.SwarmID, ev.Kind)
	if ev.MemberName != "" {
		fmt.Fprintf(&msg, "Member: @%s\n", ev.MemberName)
	}
	if ev.TaskName != "" {
		fmt.Fprintf(&msg, "Task: %s\n", ev.TaskName)
	}
	if ev.GateID != "" {
		fmt.Fprintf(&msg, "Accord: %s\n", ev.GateID)
	}
	fmt.Fprintf(&msg, "Summary: %s\n", ev.Summary)
	if strings.TrimSpace(ev.Detail) != "" {
		detail := ev.Detail
		if len(detail) > 600 {
			detail = detail[:600] + "..."
		}
		fmt.Fprintf(&msg, "Detail: %s\n", detail)
	}
	fmt.Fprintf(&msg, "Commands: approve %s | deny %s [reason] | reply %s <text>", ev.EventID, ev.EventID, ev.EventID)
	return b.client.Say(ctx, callID, msg.String())
}

func (b *EscalationBridge) handleOwnerReply(ctx context.Context, callID, text string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 2 {
		_ = b.client.Say(ctx, callID, "Usage: approve <id> | deny <id> [reason] | reply <id> <text>")
		return
	}
	verb := strings.ToLower(fields[0])
	eventID := fields[1]
	rest := ""
	if idx := strings.Index(trimmed, eventID); idx >= 0 {
		rest = strings.TrimSpace(trimmed[idx+len(eventID):])
	}

	b.mu.Lock()
	ev, exists := b.pending[eventID]
	b.mu.Unlock()
	if !exists {
		_ = b.client.Say(ctx, callID, fmt.Sprintf("No pending blocker with id=%q", eventID))
		return
	}

	var actionErr error
	switch ev.Kind {
	case "pending_permission":
		switch verb {
		case "approve", "allow", "yes":
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "deny", "reject", "no":
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, false, rest)
		default:
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Use approve %s or deny %s [reason] for permission blockers.", eventID, eventID))
			return
		}
	case "pending_question":
		switch verb {
		case "reply", "answer":
			if rest == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Provide reply text: reply %s <answer>", eventID))
				return
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "approve":
			if rest == "" {
				rest = "Proceed with recommended approach"
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "deny":
			if rest == "" {
				rest = "Do not proceed; stop and wait for further instructions"
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, false, rest)
		default:
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Use reply %s <text> for question blockers.", eventID))
			return
		}
	case "rework_exhausted", "accord_deadlocked":
		guidance := rest
		if guidance == "" {
			guidance = verb
		}
		var callerConvID string
		if getter, ok := b.swarms.(interface {
			GetSwarm(swarmID string) (*swarm.SwarmSnapshot, bool)
		}); ok {
			if snap, found := getter.GetSwarm(ev.SwarmID); found && snap != nil {
				callerConvID = snap.CoordinatorConvID
			}
		}
		_, actionErr = b.swarms.PostBoard(swarm.PostBoardRequest{
			SwarmID:      ev.SwarmID,
			CallerConvID: callerConvID,
			Text:         fmt.Sprintf("@coordinator [Owner Comlink decision for %s (%s)]: %s %s", ev.EventID, ev.Kind, verb, guidance),
			Notify:       []string{swarm.RoleCoordinator},
		})
	default:
		return
	}

	if actionErr != nil {
		_ = b.client.Say(ctx, callID, fmt.Sprintf("Failed to apply %s on %s: %v", verb, eventID, actionErr))
		return
	}
	b.mu.Lock()
	delete(b.pending, eventID)
	b.mu.Unlock()
	_ = b.client.Say(ctx, callID, fmt.Sprintf("Resolved blocker %s (%s).", eventID, verb))
}
