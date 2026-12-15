package comlinkbridge

import (
	"bytes"
	"crypto/ed25519"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
)

const (
	ActionCardVersion           = 1
	ActionCardSchema            = "comlink.action_card/v1"
	ActionCardReplySchema       = "comlink.action_card_reply/v1"
	ActionCardWirePrefix        = "comlink-action-card-v1\n"
	ActionCardReplyWirePrefix   = "comlink-action-card-reply-v1\n"
	ActionCardReplySignDomain   = "comlink/action-card-reply/v1"
	MaxActionCardBytes          = 3500
	MaxActionCardReplyBytes     = 3500
	MaxActionCardOptions        = 8
	ActionCardNexumVersion      = NexumProtocolVersion
	ActionCardAgreementProtocol = ComlinkAgreementV3
)

func ActionCardCapabilities() []string {
	return []string{ActionCardSchema, ComlinkAgreementV3, "nexum/" + NexumProtocolVersion}
}

type ActionOption struct {
	ID           string `json:"id"`
	Label        string `json:"label"`
	Style        string `json:"style,omitempty"`
	RequiresText bool   `json:"requires_text,omitempty"`
}

func (o ActionOption) Validate() error {
	if !validActionRunes(o.ID, 64, false, charToken) {
		return errors.New("action_card: invalid option id")
	}
	if !validActionRunes(o.Label, 80, false, charLine) {
		return errors.New("action_card: invalid option label")
	}
	switch o.Style {
	case "", "default", "primary", "destructive":
		return nil
	default:
		return errors.New("action_card: invalid option style")
	}
}

type ActionCard struct {
	Schema            string         `json:"schema"`
	ID                string         `json:"id"`
	Kind              string         `json:"kind"`
	SwarmID           string         `json:"swarm_id,omitempty"`
	TaskName          string         `json:"task_name,omitempty"`
	GateID            string         `json:"gate_id,omitempty"`
	Title             string         `json:"title"`
	Summary           string         `json:"summary"`
	Actions           []ActionOption `json:"actions"`
	ExpiresAt         time.Time      `json:"expires_at,omitempty"`
	Nonce             string         `json:"nonce"`
	NexumVersion      string         `json:"nexum_version,omitempty"`
	AgreementProtocol string         `json:"agreement_protocol,omitempty"`
	Capabilities      []string       `json:"capabilities,omitempty"`
}

func checkActionGroup(prefix, errMsg string, max int, empty bool, mode actionCharMode, vals ...string) error {
	for _, v := range vals {
		if !validActionRunes(v, max, empty, mode) {
			return errors.New(prefix + ": " + errMsg)
		}
	}
	return nil
}

func firstNonNilErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (c ActionCard) Validate() error { _, err := c.validateAndMarshal(); return err }

func (c ActionCard) validateAndMarshal() ([]byte, error) {
	if c.Schema != ActionCardSchema {
		return nil, errors.New("action_card: unexpected schema")
	}
	if err := firstNonNilErr(
		checkActionGroup("action_card", "invalid id", 128, false, charToken, c.ID),
		checkActionGroup("action_card", "invalid kind", 64, false, charToken, c.Kind),
		checkActionGroup("action_card", "invalid title", 160, false, charLine, c.Title),
		checkActionGroup("action_card", "invalid summary", 2000, true, charText, c.Summary),
		checkActionGroup("action_card", "invalid nonce", 128, false, charToken, c.Nonce),
		checkActionGroup("action_card", "invalid swarm/task/gate identifier", 128, true, charToken, c.SwarmID, c.TaskName, c.GateID),
		checkActionGroup("action_card", "invalid capability metadata", 64, true, charToken, c.NexumVersion, c.AgreementProtocol),
		checkActionGroup("action_card", "invalid capability entry", 64, false, charToken, c.Capabilities...),
	); err != nil {
		return nil, err
	}
	if len(c.Actions) == 0 || len(c.Actions) > MaxActionCardOptions {
		return nil, fmt.Errorf("action_card: expected 1..%d action options", MaxActionCardOptions)
	}
	seen := make(map[string]struct{}, len(c.Actions))
	for _, opt := range c.Actions {
		if err := opt.Validate(); err != nil {
			return nil, err
		}
		if _, dup := seen[opt.ID]; dup {
			return nil, errors.New("action_card: duplicate action option id")
		}
		seen[opt.ID] = struct{}{}
	}
	return c.MarshalJSONBounded()
}

func marshalJSONBounded(v any, maxBytes int, prefix string) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("%s: payload %d bytes exceeds %d byte cap", prefix, len(raw), maxBytes)
	}
	return raw, nil
}

func (c ActionCard) MarshalJSONBounded() ([]byte, error) {
	if c.Schema == "" {
		c.Schema = ActionCardSchema
	}
	if !c.ExpiresAt.IsZero() {
		c.ExpiresAt = c.ExpiresAt.UTC()
	}
	return marshalJSONBounded(c, MaxActionCardBytes, "action_card")
}

func (c ActionCard) MarshalWire() (string, error) {
	if c.Schema == "" {
		c.Schema = ActionCardSchema
	}
	raw, err := c.validateAndMarshal()
	return string(raw), err
}

func unwrapWireCard(text, prefix, schema string, maxBytes int, dst any) (matched bool, err error) {
	var body string
	prefixed := false
	if strings.HasPrefix(text, prefix) {
		body, prefixed = strings.TrimPrefix(text, prefix), true
	} else {
		trimmed := strings.TrimSpace(text)
		if !strings.HasPrefix(trimmed, "{") {
			return false, nil
		}
		// Bound JSON unmarshaling BEFORE parsing untrusted oversized frames (Bug #18).
		if len(trimmed) > maxBytes {
			// Check only a bounded prefix for schema match so oversized action cards still
			// return matched=true + invalid payload size while large non-card frames incur O(1) cost.
			head := trimmed[:min(len(trimmed), maxBytes)]
			if strings.Contains(head, `"schema"`) && strings.Contains(head, schema) {
				return true, fmt.Errorf("%s: invalid payload size %d", strings.TrimPrefix(schema, "comlink."), len(trimmed))
			}
			return false, nil
		}
		var probe struct {
			Schema string `json:"schema"`
		}
		if json.Unmarshal([]byte(trimmed), &probe) != nil || probe.Schema != schema {
			return false, nil
		}
		body = trimmed
	}
	if len(body) == 0 || len(body) > maxBytes {
		return true, fmt.Errorf("%s: invalid payload size %d", strings.TrimPrefix(schema, "comlink."), len(body))
	}
	if err := json.Unmarshal([]byte(body), dst); err != nil {
		return true, err
	}
	if reply, ok := dst.(*ActionCardReply); ok {
		if prefixed && reply.Schema == "" {
			reply.Schema = schema
		}
		if reply.Schema != schema {
			return true, errors.New("action_card_reply: unexpected schema")
		}
	}
	return true, nil
}

func ParseActionCard(raw []byte) (ActionCard, error) {
	if len(raw) == 0 || len(raw) > MaxActionCardBytes {
		return ActionCard{}, fmt.Errorf("action_card: invalid payload size %d", len(raw))
	}
	var card ActionCard
	if err := json.Unmarshal(raw, &card); err != nil {
		return ActionCard{}, err
	}
	return card, card.Validate()
}

func ParseActionCardWire(text string) (ActionCard, bool, error) {
	var card ActionCard
	ok, err := unwrapWireCard(text, ActionCardWirePrefix, ActionCardSchema, MaxActionCardBytes, &card)
	if !ok || err != nil {
		return ActionCard{}, ok, err
	}
	return card, true, card.Validate()
}

type ActionCardReply struct {
	Schema       string    `json:"schema"`
	CardID       string    `json:"card_id"`
	ActionID     string    `json:"action_id"`
	Text         string    `json:"text,omitempty"`
	Nonce        string    `json:"nonce"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	GateID       string    `json:"gate_id,omitempty"`
	CallID       string    `json:"call_id,omitempty"`
	SignerNumber string    `json:"signer_number,omitempty"`
	OwnerPubKey  []byte    `json:"owner_pub_key"`
	SignedAt     time.Time `json:"signed_at"`
	Signature    []byte    `json:"signature"`
}

// actionCardReplySigningPayload MUST match bb-3-441cbd99 exact Go field order & JSON tags.
type actionCardReplySigningPayload struct {
	Schema       string    `json:"schema"`
	CardID       string    `json:"card_id"`
	ActionID     string    `json:"action_id"`
	Text         string    `json:"text,omitempty"`
	Nonce        string    `json:"nonce"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	GateID       string    `json:"gate_id,omitempty"`
	CallID       string    `json:"call_id,omitempty"`
	SignerNumber string    `json:"signer_number,omitempty"`
	OwnerPubKey  []byte    `json:"owner_pub_key"`
	SignedAt     time.Time `json:"signed_at"`
}

func (r ActionCardReply) validateFields() error {
	if r.Schema != ActionCardReplySchema {
		return errors.New("action_card_reply: unexpected schema")
	}
	if err := firstNonNilErr(
		checkActionGroup("action_card_reply", "invalid card_id", 128, false, charToken, r.CardID),
		checkActionGroup("action_card_reply", "invalid action_id", 64, false, charToken, r.ActionID),
		checkActionGroup("action_card_reply", "invalid text", 2000, true, charText, r.Text),
		checkActionGroup("action_card_reply", "invalid nonce", 128, false, charToken, r.Nonce),
		checkActionGroup("action_card_reply", "invalid metadata field", 128, true, charToken, r.SwarmID, r.TaskName, r.GateID, r.CallID, r.SignerNumber),
	); err != nil {
		return err
	}
	if r.SignedAt.IsZero() {
		return errors.New("action_card_reply: signed_at required")
	}
	if len(r.OwnerPubKey) != ed25519.PublicKeySize {
		return errors.New("action_card_reply: invalid owner public key")
	}
	return nil
}

func (r ActionCardReply) signingBytes() []byte {
	raw, _ := json.Marshal(actionCardReplySigningPayload{
		r.Schema, r.CardID, r.ActionID, r.Text, r.Nonce, r.SwarmID, r.TaskName, r.GateID, r.CallID, r.SignerNumber, r.OwnerPubKey, r.SignedAt.UTC(),
	})
	return append(append([]byte(ActionCardReplySignDomain), 0), raw...)
}

func (r ActionCardReply) MarshalJSONBounded() ([]byte, error) {
	if !r.SignedAt.IsZero() {
		r.SignedAt = r.SignedAt.UTC()
	}
	return marshalJSONBounded(r, MaxActionCardReplyBytes, "action_card_reply")
}

func SignActionCardReply(owner circuit.Identity, reply ActionCardReply) (ActionCardReply, error) {
	if _, err := owner.Public(); err != nil {
		return ActionCardReply{}, err
	}
	return SignActionCardReplyWithKey(owner.Signing, reply)
}

func SignActionCardReplyWithKey(priv ed25519.PrivateKey, reply ActionCardReply) (ActionCardReply, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return ActionCardReply{}, errors.New("action_card_reply: invalid signing key")
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return ActionCardReply{}, errors.New("action_card_reply: invalid public key")
	}
	if reply.Schema == "" {
		reply.Schema = ActionCardReplySchema
	}
	if reply.SignedAt.IsZero() {
		reply.SignedAt = time.Now().UTC()
	}
	reply.SignedAt, reply.OwnerPubKey = reply.SignedAt.UTC(), bytes.Clone(pub)
	if err := reply.validateFields(); err != nil {
		return ActionCardReply{}, err
	}
	reply.Signature = ed25519.Sign(priv, reply.signingBytes())
	_, err := reply.MarshalJSONBounded()
	return reply, err
}

func (r ActionCardReply) Verify() error {
	if err := firstNonNilErr(r.validateFields(), func() error {
		if len(r.Signature) != ed25519.SignatureSize {
			return errors.New("action_card_reply: invalid signature length")
		}
		_, err := r.MarshalJSONBounded()
		return err
	}()); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(r.OwnerPubKey), r.signingBytes(), r.Signature) {
		return errors.New("action_card_reply: invalid Ed25519 signature")
	}
	return nil
}

func VerifyActionCardReply(reply ActionCardReply, expectedOwnerPub ed25519.PublicKey) error {
	if len(expectedOwnerPub) != ed25519.PublicKeySize {
		return errors.New("action_card_reply: invalid expected owner public key")
	}
	if err := reply.Verify(); err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(reply.OwnerPubKey, expectedOwnerPub) != 1 {
		return errors.New("action_card_reply: owner public key mismatch")
	}
	return nil
}

func VerifyActionCardReplyWithPublic(reply ActionCardReply, expectedOwner circuit.Public) error {
	if err := expectedOwner.Validate(); err != nil {
		return err
	}
	return VerifyActionCardReply(reply, ed25519.PublicKey(expectedOwner.Signing))
}

func ParseActionCardReplyWire(text string) (ActionCardReply, bool, error) {
	var reply ActionCardReply
	ok, err := unwrapWireCard(text, ActionCardReplyWirePrefix, ActionCardReplySchema, MaxActionCardReplyBytes, &reply)
	return reply, ok, err
}

func ParseEd25519PublicKey(raw string) (ed25519.PublicKey, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, errors.New("comlinkbridge: empty Ed25519 public key")
	}
	if len(s) == ed25519.PublicKeySize*2 {
		if b, err := hex.DecodeString(s); err == nil && len(b) == ed25519.PublicKeySize {
			return ed25519.PublicKey(b), nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil && len(b) == ed25519.PublicKeySize {
			return ed25519.PublicKey(b), nil
		}
	}
	return nil, errors.New("comlinkbridge: invalid Ed25519 public key encoding (expected 32-byte hex or base64)")
}

func defaultActionOptionsForKind(kind string) []ActionOption {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case swarm.EscalationKindPendingPermission:
		return []ActionOption{{ID: "approve", Label: "Approve", Style: "primary"}, {ID: "deny", Label: "Deny", Style: "destructive"}, {ID: "reply", Label: "Reply with note", Style: "default", RequiresText: true}}
	case swarm.EscalationKindPendingQuestion:
		return []ActionOption{{ID: "reply", Label: "Answer", Style: "primary", RequiresText: true}, {ID: "approve", Label: "Approve recommended", Style: "default"}, {ID: "deny", Label: "Deny / Stop", Style: "destructive"}}
	case swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindReworkExhausted:
		return []ActionOption{{ID: "dismiss", Label: "Dismiss", Style: "default"}, {ID: "reply", Label: "Send guidance", Style: "primary", RequiresText: true}, {ID: "deny", Label: "Abort / Halt", Style: "destructive"}}
	}
	labels := [2]string{"Approve", "Deny"}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case swarm.EscalationKindEffectQuarantined:
		labels = [2]string{"Approve & Retry", "Keep Quarantined"}
	case swarm.EscalationKindBudgetThreshold:
		labels = [2]string{"Approve Extension", "Pause / Stop"}
	case swarm.EscalationKindSpecDefect, "spec_defect_reported", "spec_defect_renegotiate":
		labels = [2]string{"Approve Amendment", "Reject / Halt"}
	}
	return []ActionOption{{ID: "approve", Label: labels[0], Style: "primary"}, {ID: "deny", Label: labels[1], Style: "destructive"}, {ID: "reply", Label: "Send guidance", Style: "default", RequiresText: true}, {ID: "dismiss", Label: "Dismiss", Style: "default"}}
}

func commandHintForEvent(kind, eventID string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindReworkExhausted:
		return fmt.Sprintf("Commands: dismiss %s | reply %s <guidance>", eventID, eventID)
	default:
		return fmt.Sprintf("Commands: approve %s | deny %s [reason] | reply %s <text>", eventID, eventID, eventID)
	}
}

func BuildEscalationActionCard(ev swarm.EscalationEvent, nonce string, expiresAt time.Time) (ActionCard, error) {
	id := sanitizeActionRunes(ev.EventID, 128, charToken)
	if id == "" {
		id = "esc-" + generateRandomHex(8)
	}
	kind := sanitizeActionRunes(strings.ToLower(strings.TrimSpace(ev.Kind)), 64, charToken)
	if kind == "" {
		kind = swarm.EscalationKindCustom
	}
	if nonce = sanitizeActionRunes(nonce, 128, charToken); nonce == "" {
		nonce = generateRandomHex(16)
	}
	rawSummary := sanitizeActionRunes(strings.TrimSpace(ev.Summary), 1400, charText)
	if rawSummary == "" {
		rawSummary = fmt.Sprintf("Blocker %s (%s) requires human decision", id, kind)
	}
	firstLine, _, _ := strings.Cut(strings.TrimSpace(rawSummary), "\n")
	title := sanitizeActionRunes(fmt.Sprintf("[Nectere %s] %s", kind, strings.TrimSpace(firstLine)), 160, charLine)
	if title == "" {
		title = fmt.Sprintf("[Nectere %s] %s", kind, id)
	}
	memberLine := ""
	if m := sanitizeActionRunes(strings.TrimSpace(ev.MemberName), 80, charLine); m != "" {
		memberLine = "Member: @" + m
	}
	detailText := sanitizeActionRunes(strings.TrimSpace(ev.Detail), 1200, charText)
	cmdLine := sanitizeActionRunes(commandHintForEvent(kind, id), 240, charLine)

	card := ActionCard{
		Schema: ActionCardSchema, ID: id, Kind: kind,
		SwarmID: sanitizeActionRunes(ev.SwarmID, 128, charToken), TaskName: sanitizeActionRunes(ev.TaskName, 128, charToken),
		GateID: sanitizeActionRunes(ev.GateID, 128, charToken), Title: title, Actions: defaultActionOptionsForKind(kind),
		Nonce: nonce, NexumVersion: ActionCardNexumVersion, AgreementProtocol: ActionCardAgreementProtocol,
	}
	if !expiresAt.IsZero() {
		card.ExpiresAt = expiresAt.UTC()
	}

	if ev.Revision != "" {
		cmdLine = "Use this signed card or open the current dashboard."
	}
	trySummary := func(sum, det string) bool {
		if ev.Revision != "" && kind == swarm.EscalationKindPendingPermission {
			// A note is never consent. Do not offer approval when a small
			// screen had to omit or shorten the actual permission input.
			if det == "" || det != strings.TrimSpace(ev.Detail) {
				card.Actions = []ActionOption{{ID: "deny", Label: "Deny", Style: "destructive"}}
				cmdLine = "Open the dashboard to review the full request before approving."
			} else {
				card.Actions = []ActionOption{{ID: "approve", Label: "Allow once", Style: "primary"}, {ID: "deny", Label: "Deny", Style: "destructive"}}
				cmdLine = "Use this signed card or open the current dashboard."
			}
		}
		parts := make([]string, 0, 4)
		for _, p := range []struct{ label, val string }{{"", sum}, {"", memberLine}, {"Detail: ", det}, {"", cmdLine}} {
			if p.val != "" {
				parts = append(parts, p.label+p.val)
			}
		}
		card.Summary = strings.Join(parts, "\n")
		return card.Validate() == nil
	}
	shrink := func(s string, halfAt, step int, test func(string) bool) bool {
		for runes := []rune(s); len(runes) > 0; {
			if len(runes) > halfAt {
				runes = runes[:len(runes)/2]
			} else if len(runes) > step {
				runes = runes[:len(runes)-step]
			} else {
				runes = nil
			}
			cand := ""
			if len(runes) > 0 {
				cand = string(runes) + "..."
			}
			if test(cand) {
				return true
			}
		}
		return false
	}

	if trySummary(rawSummary, detailText) ||
		shrink(detailText, 400, 64, func(det string) bool { return trySummary(rawSummary, det) }) ||
		shrink(rawSummary, 200, 32, func(sum string) bool { return trySummary(sum, "") }) {
		return card, nil
	}
	card.Summary = sanitizeActionRunes(cmdLine, 200, charLine)
	if err := card.Validate(); err != nil {
		card.Summary = ""
		return card, card.Validate()
	}
	return card, nil
}

type actionCharMode uint8

const (
	charToken actionCharMode = iota
	charLine
	charText
)

func isDisallowedActionRune(r rune, mode actionCharMode) bool {
	if mode == charText && (r == '\n' || r == '\t') {
		return false
	}
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || (mode == charToken && unicode.IsSpace(r))
}

func sanitizeActionRunes(s string, maxRunes int, mode actionCharMode) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if r == utf8.RuneError || (mode == charText && r == '\r') {
			continue
		}
		if mode == charLine && (r == '\n' || r == '\r' || r == '\t') {
			r = ' '
		}
		if isDisallowedActionRune(r, mode) {
			continue
		}
		if n >= maxRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	if mode == charLine {
		return strings.TrimSpace(b.String())
	}
	return b.String()
}

func validActionRunes(s string, maxRunes int, allowEmpty bool, mode actionCharMode) bool {
	if s == "" {
		return allowEmpty
	}
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRunes {
		return false
	}
	for _, r := range s {
		if isDisallowedActionRune(r, mode) {
			return false
		}
	}
	return true
}
