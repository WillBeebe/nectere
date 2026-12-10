package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

const defaultActionCardTTL = 24 * time.Hour

// SwarmAttentionAPI is the narrow subset of *swarm.Manager needed by EscalationBridge.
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

// EscalationBridge rings a pinned owner Comlink handset (e.g. iOS) on genuine
// human-actionable blockers where Zero-HITL automation cannot proceed without a
// human decision (pending_permission, pending_question, rework_exhausted,
// accord_deadlocked, effect_quarantined, budget_threshold, spec_defect, custom,
// and custom:* kinds). Routine autonomous activity stays completely silent.
//
// Outbound prompts are emitted as structured CL-4 ActionCard JSON payloads
// (<= 3500 B, strictly under the 4096 B mobile ceiling). When an owner Ed25519
// public key is pinned, inbound replies MUST be validly signed
// comlink.action_card_reply/v1 payloads matching the card's nonce (fail-closed).
// When no owner pubkey is pinned, plain-text replies remain accepted as a
// backward-compatible fallback while signed ActionCardReply payloads are still
// strictly verified against their embedded key and nonce.
//
// All active call state is strictly RAM-only (zero transcript persistence per CHARTER.md).
type EscalationBridge struct {
	client      *Client
	swarms      SwarmAttentionAPI
	ownerSpec   string // configured 128-char number or contact name
	mu          sync.Mutex
	ownerNumber string            // exact pinned 128-char base36 number once resolved
	ownerPubKey ed25519.PublicKey // optional pinned 32-byte owner Ed25519 pubkey (enforces fail-closed sig verification)
	cardTTL     time.Duration
	activeCall  string
	answered    bool
	pending     map[string]*pendingEscalation // eventID -> blocker + active ActionCard nonce
	unsent      []*pendingEscalation          // queued while dialing/ringing
}

// NewEscalationBridge builds a bidirectional mobile HITL escalation bridge.
func NewEscalationBridge(client *Client, swarms SwarmAttentionAPI, ownerContact string) *EscalationBridge {
	return &EscalationBridge{
		client:    client,
		swarms:    swarms,
		ownerSpec: strings.TrimSpace(ownerContact),
		cardTTL:   defaultActionCardTTL,
		pending:   make(map[string]*pendingEscalation),
	}
}

// NewEscalationBridgeWithOwnerKey builds an EscalationBridge with a pinned 32-byte
// owner Ed25519 public key enforcing fail-closed ActionCardReply signature verification.
func NewEscalationBridgeWithOwnerKey(client *Client, swarms SwarmAttentionAPI, ownerContact string, ownerPub ed25519.PublicKey) (*EscalationBridge, error) {
	b := NewEscalationBridge(client, swarms, ownerContact)
	if len(ownerPub) > 0 {
		if err := b.SetOwnerPublicKey(ownerPub); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// SetOwnerPublicKey pins the owner's 32-byte Ed25519 public key for fail-closed
// CL-4 ActionCardReply signature verification. Passing nil clears the pin.
func (b *EscalationBridge) SetOwnerPublicKey(pub ed25519.PublicKey) error {
	if b == nil {
		return errors.New("comlinkbridge: escalation bridge unavailable")
	}
	if len(pub) == 0 {
		b.mu.Lock()
		b.ownerPubKey = nil
		b.mu.Unlock()
		return nil
	}
	if len(pub) != ed25519.PublicKeySize {
		return errors.New("comlinkbridge: owner Ed25519 public key must be 32 bytes")
	}
	b.mu.Lock()
	b.ownerPubKey = bytes.Clone(pub)
	b.mu.Unlock()
	return nil
}

// OwnerPublicKey returns a copy of the pinned owner Ed25519 public key, if set.
func (b *EscalationBridge) OwnerPublicKey() ed25519.PublicKey {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.ownerPubKey)
}

// PendingActionCard returns the last emitted ActionCard for eventID, if pending.
func (b *EscalationBridge) PendingActionCard(eventID string) (ActionCard, bool) {
	if b == nil {
		return ActionCard{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	pe := b.pending[eventID]
	if pe == nil || pe.Card == nil {
		return ActionCard{}, false
	}
	cp := *pe.Card
	cp.Actions = append([]ActionOption(nil), pe.Card.Actions...)
	return cp, true
}

// NotifyEscalation implements swarm.EscalationNotifier.
func (b *EscalationBridge) NotifyEscalation(ev swarm.EscalationEvent) {
	if b == nil || b.client == nil || b.ownerSpec == "" {
		return
	}
	if !swarm.IsEscalatableAttentionKind(ev.Kind) {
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
	ttl := b.cardTTL
	if ttl <= 0 {
		ttl = defaultActionCardTTL
	}
	pe := &pendingEscalation{
		Event:     ev,
		Nonce:     generateRandomHex(16),
		ExpiresAt: time.Now().UTC().Add(ttl),
	}
	b.pending[ev.EventID] = pe
	callID := b.activeCall
	isAnswered := b.answered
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
		var toSend []*pendingEscalation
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
		queued := append([]*pendingEscalation(nil), b.unsent...)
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
		b.handleOwnerReply(ctx, ev.Call, ownerNum, ev.Text)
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
		cardCopy := card
		cur.Card = &cardCopy
	}
	b.mu.Unlock()
	return b.client.Say(ctx, callID, wire)
}

func (b *EscalationBridge) handleOwnerReply(ctx context.Context, callID, ownerNum, text string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return
	}

	b.mu.Lock()
	pinnedPub := bytes.Clone(b.ownerPubKey)
	b.mu.Unlock()

	reply, isCardReply, parseErr := ParseActionCardReplyWire(trimmed)
	if isCardReply {
		if parseErr != nil {
			log.Printf("[comlinkbridge/escalation] rejected malformed action_card_reply on call %s: %v", callID, parseErr)
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply: %v", parseErr))
			return
		}
		if len(pinnedPub) == ed25519.PublicKeySize {
			if err := VerifyActionCardReply(reply, pinnedPub); err != nil {
				log.Printf("[comlinkbridge/escalation] rejected action_card_reply signature on call %s: %v", callID, err)
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply: %v", err))
				return
			}
		} else {
			if err := reply.Verify(); err != nil {
				log.Printf("[comlinkbridge/escalation] rejected invalid action_card_reply on call %s: %v", callID, err)
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply: %v", err))
				return
			}
		}

		b.mu.Lock()
		pe := b.pending[reply.CardID]
		var ev swarm.EscalationEvent
		var cardCopy *ActionCard
		var expectedNonce string
		var expiresAt time.Time
		if pe != nil {
			ev = pe.Event
			expectedNonce = pe.Nonce
			expiresAt = pe.ExpiresAt
			if pe.Card != nil {
				cc := *pe.Card
				cc.Actions = append([]ActionOption(nil), pe.Card.Actions...)
				cardCopy = &cc
			}
		}
		b.mu.Unlock()

		if pe == nil {
			_ = b.client.Say(ctx, callID, fmt.Sprintf("No pending blocker with id=%q", reply.CardID))
			return
		}
		if expectedNonce != "" && subtle.ConstantTimeCompare([]byte(reply.Nonce), []byte(expectedNonce)) != 1 {
			log.Printf("[comlinkbridge/escalation] rejected action_card_reply nonce mismatch for %s", reply.CardID)
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply for %s: nonce mismatch", reply.CardID))
			return
		}
		if !expiresAt.IsZero() && time.Now().UTC().After(expiresAt) {
			log.Printf("[comlinkbridge/escalation] rejected expired action_card_reply for %s", reply.CardID)
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply for %s: card expired", reply.CardID))
			return
		}
		if reply.SwarmID != "" && ev.SwarmID != "" && reply.SwarmID != ev.SwarmID {
			log.Printf("[comlinkbridge/escalation] rejected action_card_reply swarm_id mismatch for %s", reply.CardID)
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply for %s: swarm_id mismatch", reply.CardID))
			return
		}
		if reply.SignerNumber != "" && ownerNum != "" && reply.SignerNumber != ownerNum {
			log.Printf("[comlinkbridge/escalation] rejected action_card_reply signer_number mismatch for %s", reply.CardID)
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply for %s: signer_number mismatch", reply.CardID))
			return
		}
		if reply.CallID != "" && callID != "" && reply.CallID != callID {
			log.Printf("[comlinkbridge/escalation] rejected action_card_reply call_id mismatch for %s", reply.CardID)
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply for %s: call_id mismatch", reply.CardID))
			return
		}
		verb := strings.ToLower(strings.TrimSpace(reply.ActionID))
		if cardCopy != nil {
			matched := false
			requiresText := false
			for _, opt := range cardCopy.Actions {
				if strings.EqualFold(opt.ID, verb) {
					matched = true
					requiresText = opt.RequiresText
					break
				}
			}
			if !matched {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Rejected action_card_reply for %s: unknown action %q", reply.CardID, reply.ActionID))
				return
			}
			if requiresText && strings.TrimSpace(reply.Text) == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Action %q on %s requires non-empty text.", reply.ActionID, reply.CardID))
				return
			}
		}
		b.applyOwnerDecision(ctx, callID, ev, verb, strings.TrimSpace(reply.Text))
		return
	}

	// Fail closed when owner Ed25519 pubkey is pinned: unsigned plain-text replies are rejected.
	if len(pinnedPub) == ed25519.PublicKeySize {
		log.Printf("[comlinkbridge/escalation] rejected unsigned plain-text reply on call %s while owner Ed25519 key is pinned", callID)
		_ = b.client.Say(ctx, callID, "Rejected unsigned reply: signed comlink.action_card_reply/v1 required")
		return
	}

	// Plain-text fallback when no owner Ed25519 pubkey is pinned (preserves legacy CLI/tests).
	fields := strings.Fields(trimmed)
	if len(fields) < 2 {
		_ = b.client.Say(ctx, callID, "Usage: approve <id> | deny <id> [reason] | dismiss <id> | reply <id> <text>")
		return
	}
	verb := strings.ToLower(fields[0])
	eventID := fields[1]
	rest := ""
	afterVerb := trimmed[len(fields[0]):]
	if idx := strings.Index(afterVerb, eventID); idx >= 0 {
		rest = strings.TrimSpace(afterVerb[idx+len(eventID):])
	}

	b.mu.Lock()
	pe := b.pending[eventID]
	var ev swarm.EscalationEvent
	if pe != nil {
		ev = pe.Event
	}
	b.mu.Unlock()
	if pe == nil {
		_ = b.client.Say(ctx, callID, fmt.Sprintf("No pending blocker with id=%q", eventID))
		return
	}
	b.applyOwnerDecision(ctx, callID, ev, verb, rest)
}

func isDenyEscalationVerb(verb string) bool {
	switch strings.ToLower(strings.TrimSpace(verb)) {
	case "deny", "reject", "no", "abort", "halt", "pause":
		return true
	default:
		return false
	}
}

func (b *EscalationBridge) applyOwnerDecision(ctx context.Context, callID string, ev swarm.EscalationEvent, verb, rest string) {
	eventID := ev.EventID
	var actionErr error
	switch strings.ToLower(strings.TrimSpace(ev.Kind)) {
	case swarm.EscalationKindPendingPermission:
		switch verb {
		case "approve", "allow", "yes":
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "deny", "reject", "no":
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, false, rest)
		case "reply", "answer":
			if rest == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Provide reply text: reply %s <text>", eventID))
				return
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		default:
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Use approve %s or deny %s [reason] for permission blockers.", eventID, eventID))
			return
		}
	case swarm.EscalationKindPendingQuestion:
		switch verb {
		case "reply", "answer":
			if rest == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Provide reply text: reply %s <answer>", eventID))
				return
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "approve", "allow", "yes":
			if rest == "" {
				rest = "Proceed with recommended approach"
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "deny", "reject", "no":
			if rest == "" {
				rest = "Do not proceed; stop and wait for further instructions"
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, false, rest)
		default:
			_ = b.client.Say(ctx, callID, fmt.Sprintf("Use reply %s <text> for question blockers.", eventID))
			return
		}
	case swarm.EscalationKindReworkExhausted, swarm.EscalationKindAccordDeadlocked:
		switch verb {
		case "dismiss", "ack", "acknowledge", "clear":
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		default:
			guidance := rest
			if guidance == "" {
				guidance = verb
			}
			allow := !isDenyEscalationVerb(verb)
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, allow, fmt.Sprintf("[Owner Comlink %s] %s", verb, guidance))
		}
	default:
		// Generalized CL-4 handler for effect_quarantined, budget_threshold, spec_defect,
		// custom, and any future non-routine escalation kinds.
		if !swarm.IsEscalatableAttentionKind(ev.Kind) {
			return
		}
		switch verb {
		case "dismiss", "ack", "acknowledge", "clear":
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, rest)
		case "reply", "answer":
			if rest == "" {
				_ = b.client.Say(ctx, callID, fmt.Sprintf("Provide reply text: reply %s <guidance>", eventID))
				return
			}
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, true, fmt.Sprintf("[Owner Comlink %s] %s", verb, rest))
		default:
			guidance := rest
			if guidance == "" {
				guidance = ev.Kind
			}
			allow := !isDenyEscalationVerb(verb)
			actionErr = b.swarms.ResolvePendingAttention(ctx, ev.SwarmID, ev.EventID, allow, fmt.Sprintf("[Owner Comlink %s] %s", verb, guidance))
		}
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
