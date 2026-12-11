package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

const defaultActionCardTTL = 24 * time.Hour

type SwarmAttentionAPI interface {
	ResolvePendingAttention(ctx context.Context, swarmID, eventID string, allow bool, answerText string) error
	PostBoard(req swarm.PostBoardRequest) (*swarm.BoardEntry, error)
}

type pendingEscalation struct {
	Event     swarm.EscalationEvent
	Card      *ActionCard
	Nonce     string
	ExpiresAt time.Time
}

type EscalationBridge struct {
	client      *Client
	swarms      SwarmAttentionAPI
	ownerSpec   string
	mu          sync.Mutex
	ownerNumber string
	ownerPubKey ed25519.PublicKey
	cardTTL     time.Duration
	activeCall  string
	answered    bool
	pending     map[string]*pendingEscalation
	unsent      []*pendingEscalation
}

func NewEscalationBridge(client *Client, swarms SwarmAttentionAPI, ownerContact string) *EscalationBridge {
	return &EscalationBridge{client: client, swarms: swarms, ownerSpec: strings.TrimSpace(ownerContact), cardTTL: defaultActionCardTTL, pending: make(map[string]*pendingEscalation)}
}

func NewEscalationBridgeWithOwnerKey(client *Client, swarms SwarmAttentionAPI, ownerContact string, ownerPub ed25519.PublicKey) (*EscalationBridge, error) {
	b := NewEscalationBridge(client, swarms, ownerContact)
	if len(ownerPub) > 0 {
		if err := b.SetOwnerPublicKey(ownerPub); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (b *EscalationBridge) SetOwnerPublicKey(pub ed25519.PublicKey) error {
	if b == nil {
		return errors.New("comlinkbridge: escalation bridge unavailable")
	}
	if len(pub) > 0 && len(pub) != ed25519.PublicKeySize {
		return errors.New("comlinkbridge: owner Ed25519 public key must be 32 bytes")
	}
	b.mu.Lock()
	b.ownerPubKey = bytes.Clone(pub)
	b.mu.Unlock()
	return nil
}

func (b *EscalationBridge) OwnerPublicKey() ed25519.PublicKey {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.ownerPubKey)
}

func (b *EscalationBridge) PendingActionCard(eventID string) (ActionCard, bool) {
	if b != nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		if pe := b.pending[eventID]; pe != nil && pe.Card != nil {
			cp := *pe.Card
			cp.Actions = append([]ActionOption(nil), pe.Card.Actions...)
			return cp, true
		}
	}
	return ActionCard{}, false
}

func (b *EscalationBridge) NotifyEscalation(ev swarm.EscalationEvent) {
	if b == nil || b.client == nil || b.ownerSpec == "" || !swarm.IsEscalatableAttentionKind(ev.Kind) {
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
	ttl := b.cardTTL
	if ttl <= 0 {
		ttl = defaultActionCardTTL
	}
	pe := &pendingEscalation{Event: ev, Nonce: generateRandomHex(16), ExpiresAt: time.Now().UTC().Add(ttl)}
	b.pending[ev.EventID] = pe
	callID, isAnswered := b.activeCall, b.answered
	if callID != "" && isAnswered {
		b.mu.Unlock()
		_ = b.sendBlockerPrompt(ctx, callID, pe)
		return
	}
	b.unsent = append(b.unsent, pe)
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
		b.activeCall, b.answered = newCall, false
	}
	b.mu.Unlock()
}

func (b *EscalationBridge) resolveOwnerNumber(ctx context.Context) (string, error) {
	b.mu.Lock()
	num, spec := b.ownerNumber, b.ownerSpec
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

func (b *EscalationBridge) clearCallLocked() { b.activeCall, b.answered, b.unsent = "", false, nil }

func (b *EscalationBridge) flushPrompts(ctx context.Context, callID string, items []*pendingEscalation) {
	for _, item := range items {
		_ = b.sendBlockerPrompt(ctx, callID, item)
	}
}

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
		b.activeCall, b.answered, b.unsent = ev.Call, true, nil
		toSend := make([]*pendingEscalation, 0, len(b.pending))
		for _, item := range b.pending {
			toSend = append(toSend, item)
		}
		b.mu.Unlock()
		b.flushPrompts(ctx, ev.Call, toSend)
		return true

	case "answer":
		b.mu.Lock()
		if ev.Call != b.activeCall || b.activeCall == "" {
			b.mu.Unlock()
			return false
		}
		b.answered = true
		queued := append([]*pendingEscalation(nil), b.unsent...)
		b.unsent = nil
		b.mu.Unlock()
		b.flushPrompts(ctx, ev.Call, queued)
		return true

	case "say":
		b.mu.Lock()
		isEscCall, ownerNum := b.activeCall != "" && ev.Call == b.activeCall, b.ownerNumber
		b.mu.Unlock()
		if !isEscCall {
			return false
		}
		if ownerNum == "" || ev.From != ownerNum {
			log.Printf("[comlinkbridge/escalation] ignored unauthorized say on escalation call %s from %q", ev.Call, ev.From)
			return true
		}
		b.handleOwnerReply(ctx, ev.Call, ownerNum, ev.Text)
		return true

	case "reject", "hangup", "closed":
		b.mu.Lock()
		isEscCall := b.activeCall != "" && ev.Call == b.activeCall
		if isEscCall {
			b.clearCallLocked()
		}
		b.mu.Unlock()
		return isEscCall

	case "disconnected":
		b.ClearCallState()
	}
	return false
}

func (b *EscalationBridge) ClearCallState() {
	if b != nil {
		b.mu.Lock()
		b.clearCallLocked()
		b.mu.Unlock()
	}
}

func (b *EscalationBridge) sendBlockerPrompt(ctx context.Context, callID string, pe *pendingEscalation) error {
	card, err := BuildEscalationActionCard(pe.Event, pe.Nonce, pe.ExpiresAt)
	if err != nil {
		return err
	}
	wire, err := card.MarshalWire()
	if err != nil {
		return err
	}
	b.mu.Lock()
	if cur := b.pending[pe.Event.EventID]; cur != nil && cur.Nonce == pe.Nonce {
		cur.Card = &card
	}
	b.mu.Unlock()
	return b.client.Say(ctx, callID, wire)
}

func (b *EscalationBridge) lookupPending(id string) (swarm.EscalationEvent, string, time.Time, []ActionOption, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	pe := b.pending[id]
	if pe == nil {
		return swarm.EscalationEvent{}, "", time.Time{}, nil, false
	}
	var actions []ActionOption
	if pe.Card != nil {
		actions = append([]ActionOption(nil), pe.Card.Actions...)
	}
	return pe.Event, pe.Nonce, pe.ExpiresAt, actions, true
}

func (b *EscalationBridge) handleOwnerReply(ctx context.Context, callID, ownerNum, text string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return
	}
	sayf := func(f string, a ...any) { _ = b.client.Say(ctx, callID, fmt.Sprintf(f, a...)) }
	pinnedPub := b.OwnerPublicKey()

	if reply, isCardReply, parseErr := ParseActionCardReplyWire(trimmed); isCardReply {
		sigErr := parseErr
		if sigErr == nil {
			if len(pinnedPub) == ed25519.PublicKeySize {
				sigErr = VerifyActionCardReply(reply, pinnedPub)
			} else {
				sigErr = reply.Verify()
			}
		}
		if sigErr != nil {
			log.Printf("[comlinkbridge/escalation] rejected action_card_reply on call %s: %v", callID, sigErr)
			sayf("Rejected action_card_reply: %v", sigErr)
			return
		}
		ev, expectedNonce, expiresAt, actions, ok := b.lookupPending(reply.CardID)
		if !ok {
			sayf("No pending blocker with id=%q", reply.CardID)
			return
		}
		for _, chk := range []struct {
			bad    bool
			reason string
		}{
			{expectedNonce != "" && subtle.ConstantTimeCompare([]byte(reply.Nonce), []byte(expectedNonce)) != 1, "nonce mismatch"},
			{!expiresAt.IsZero() && time.Now().UTC().After(expiresAt), "card expired"},
			{reply.SwarmID != "" && ev.SwarmID != "" && reply.SwarmID != ev.SwarmID, "swarm_id mismatch"},
			{reply.SignerNumber != "" && ownerNum != "" && reply.SignerNumber != ownerNum, "signer_number mismatch"},
			{reply.CallID != "" && callID != "" && reply.CallID != callID, "call_id mismatch"},
		} {
			if chk.bad {
				log.Printf("[comlinkbridge/escalation] rejected action_card_reply %s for %s", chk.reason, reply.CardID)
				sayf("Rejected action_card_reply for %s: %s", reply.CardID, chk.reason)
				return
			}
		}
		verb := strings.ToLower(strings.TrimSpace(reply.ActionID))
		if len(actions) > 0 {
			idx := slices.IndexFunc(actions, func(o ActionOption) bool { return strings.EqualFold(o.ID, verb) })
			if idx < 0 {
				sayf("Rejected action_card_reply for %s: unknown action %q", reply.CardID, reply.ActionID)
				return
			}
			if actions[idx].RequiresText && strings.TrimSpace(reply.Text) == "" {
				sayf("Action %q on %s requires non-empty text.", reply.ActionID, reply.CardID)
				return
			}
		}
		b.applyOwnerDecision(ctx, callID, ev, verb, strings.TrimSpace(reply.Text))
		return
	}

	if len(pinnedPub) == ed25519.PublicKeySize {
		log.Printf("[comlinkbridge/escalation] rejected unsigned plain-text reply on call %s while owner Ed25519 key is pinned", callID)
		sayf("Rejected unsigned reply: signed comlink.action_card_reply/v1 required")
		return
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 2 {
		sayf("Usage: approve <id> | deny <id> [reason] | dismiss <id> | reply <id> <text>")
		return
	}
	verb, eventID, rest := strings.ToLower(fields[0]), fields[1], ""
	if idx := strings.Index(trimmed[len(fields[0]):], eventID); idx >= 0 {
		rest = strings.TrimSpace(trimmed[len(fields[0])+idx+len(eventID):])
	}
	ev, _, _, _, ok := b.lookupPending(eventID)
	if !ok {
		sayf("No pending blocker with id=%q", eventID)
		return
	}
	b.applyOwnerDecision(ctx, callID, ev, verb, rest)
}

func isDenyEscalationVerb(verb string) bool {
	return slices.Contains([]string{"deny", "reject", "no", "abort", "halt", "pause"}, strings.ToLower(strings.TrimSpace(verb)))
}

func nonEmptyStr(s, fallback string) string {
	if s != "" {
		return s
	}
	return fallback
}

func (b *EscalationBridge) applyOwnerDecision(ctx context.Context, callID string, ev swarm.EscalationEvent, verb, rest string) {
	eventID, kind := ev.EventID, strings.ToLower(strings.TrimSpace(ev.Kind))
	allow, answer := false, rest

	switch kind {
	case swarm.EscalationKindPendingPermission, swarm.EscalationKindPendingQuestion:
		isQ := kind == swarm.EscalationKindPendingQuestion
		switch verb {
		case "approve", "allow", "yes":
			allow = true
			if isQ {
				answer = nonEmptyStr(answer, "Proceed with recommended approach")
			}
		case "deny", "reject", "no":
			if isQ {
				answer = nonEmptyStr(answer, "Do not proceed; stop and wait for further instructions")
			}
		case "reply", "answer":
			if rest == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Provide reply text: reply %s <%s>", eventID, nonEmptyStr(map[bool]string{true: "answer"}[isQ], "text")))
				return
			}
			allow = true
		default:
			if isQ {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Use reply %s <text> for question blockers.", eventID))
			} else {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Use approve %s or deny %s [reason] for permission blockers.", eventID, eventID))
			}
			return
		}
	default:
		if !swarm.IsEscalatableAttentionKind(ev.Kind) {
			return
		}
		isDeadlockOrRework := kind == swarm.EscalationKindReworkExhausted || kind == swarm.EscalationKindAccordDeadlocked
		switch verb {
		case "dismiss", "ack", "acknowledge", "clear":
			allow = true
		case "reply", "answer":
			if !isDeadlockOrRework && rest == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Provide reply text: reply %s <guidance>", eventID))
				return
			}
			allow, answer = true, fmt.Sprintf("[Owner Comlink %s] %s", verb, nonEmptyStr(rest, verb))
		default:
			fallback := ev.Kind
			if isDeadlockOrRework {
				fallback = verb
			}
			allow, answer = !isDenyEscalationVerb(verb), fmt.Sprintf("[Owner Comlink %s] %s", verb, nonEmptyStr(rest, fallback))
		}
	}

	if err := b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, allow, answer); err != nil {
		_ = b.client.Say(ctx, callID, fmt.Sprintf("Failed to apply %s on %s: %v", verb, eventID, err))
		return
	}
	b.mu.Lock()
	delete(b.pending, eventID)
	b.mu.Unlock()
	_ = b.client.Say(ctx, callID, fmt.Sprintf("Resolved blocker %s (%s).", eventID, verb))
}
