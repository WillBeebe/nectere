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

// CL-4 ActionCard & ActionCardReply wire constants (byte-for-byte mirror of bb-3-441cbd99
// and origin-comlink internal/handset/action_card.go).
const (
	ActionCardVersion         = 1
	ActionCardSchema          = "comlink.action_card/v1"
	ActionCardReplySchema     = "comlink.action_card_reply/v1"
	ActionCardWirePrefix      = "comlink-action-card-v1\n"
	ActionCardReplyWirePrefix = "comlink-action-card-reply-v1\n"
	ActionCardReplySignDomain = "comlink/action-card-reply/v1"
	MaxActionCardBytes        = 3500
	MaxActionCardReplyBytes   = 3500
	MaxActionCardOptions      = 8

	// Nexum v3.0.0 / comlink-agreement-v3 capability identifiers advertised on ActionCards.
	ActionCardNexumVersion      = NexumProtocolVersion
	ActionCardAgreementProtocol = ComlinkAgreementV3
)

// ActionCardCapabilities returns the protocol capabilities advertised for mobile ActionCard exchanges.
func ActionCardCapabilities() []string {
	return []string{
		ActionCardSchema,
		ComlinkAgreementV3,
		"nexum/" + NexumProtocolVersion,
	}
}

// ActionOption describes one structured decision action presented on a mobile ActionCard.
type ActionOption struct {
	ID           string `json:"id"`
	Label        string `json:"label"`
	Style        string `json:"style,omitempty"`
	RequiresText bool   `json:"requires_text,omitempty"`
}

// Validate checks ActionOption bounds and safe characters.
func (o ActionOption) Validate() error {
	if !validActionSafeToken(o.ID, 64, false) {
		return errors.New("action_card: invalid option id")
	}
	if !validActionSafeLine(o.Label, 80, false) {
		return errors.New("action_card: invalid option label")
	}
	switch o.Style {
	case "", "default", "primary", "destructive":
	default:
		return errors.New("action_card: invalid option style")
	}
	return nil
}

// ActionCard is a compact (<= 3500 B JSON) mobile human-decision card delivered
// over an authenticated, encrypted Comlink circuit (strictly under the 4096 B ceiling).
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

// Validate checks field bounds, safe UTF-8 characters, unique action options,
// and the <= 3500-byte marshaled JSON ceiling.
func (c ActionCard) Validate() error {
	if c.Schema != ActionCardSchema {
		return errors.New("action_card: unexpected schema")
	}
	if !validActionSafeToken(c.ID, 128, false) {
		return errors.New("action_card: invalid id")
	}
	if !validActionSafeToken(c.Kind, 64, false) {
		return errors.New("action_card: invalid kind")
	}
	if !validActionSafeToken(c.SwarmID, 128, true) || !validActionSafeToken(c.TaskName, 128, true) || !validActionSafeToken(c.GateID, 128, true) {
		return errors.New("action_card: invalid swarm/task/gate identifier")
	}
	if !validActionSafeLine(c.Title, 160, false) {
		return errors.New("action_card: invalid title")
	}
	if !validActionSafeText(c.Summary, 2000, true) {
		return errors.New("action_card: invalid summary")
	}
	if !validActionSafeToken(c.Nonce, 128, false) {
		return errors.New("action_card: invalid nonce")
	}
	if !validActionSafeToken(c.NexumVersion, 64, true) || !validActionSafeToken(c.AgreementProtocol, 64, true) {
		return errors.New("action_card: invalid capability metadata")
	}
	for _, capTag := range c.Capabilities {
		if !validActionSafeToken(capTag, 64, false) {
			return errors.New("action_card: invalid capability entry")
		}
	}
	if len(c.Actions) == 0 || len(c.Actions) > MaxActionCardOptions {
		return fmt.Errorf("action_card: expected 1..%d action options", MaxActionCardOptions)
	}
	seen := make(map[string]struct{}, len(c.Actions))
	for _, opt := range c.Actions {
		if err := opt.Validate(); err != nil {
			return err
		}
		if _, dup := seen[opt.ID]; dup {
			return errors.New("action_card: duplicate action option id")
		}
		seen[opt.ID] = struct{}{}
	}
	_, err := c.MarshalJSONBounded()
	return err
}

// MarshalJSONBounded normalizes Schema and ExpiresAt UTC and returns compact
// marshaled JSON guaranteed <= MaxActionCardBytes (3500 B).
func (c ActionCard) MarshalJSONBounded() ([]byte, error) {
	if c.Schema == "" {
		c.Schema = ActionCardSchema
	}
	if !c.ExpiresAt.IsZero() {
		c.ExpiresAt = c.ExpiresAt.UTC()
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxActionCardBytes {
		return nil, fmt.Errorf("action_card: payload %d bytes exceeds %d byte cap", len(raw), MaxActionCardBytes)
	}
	return raw, nil
}

// MarshalWire validates and encodes the ActionCard into compact JSON <= 3500 B.
func (c ActionCard) MarshalWire() (string, error) {
	if c.Schema == "" {
		c.Schema = ActionCardSchema
	}
	if err := c.Validate(); err != nil {
		return "", err
	}
	raw, err := c.MarshalJSONBounded()
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// ParseActionCard parses and validates a marshaled ActionCard JSON payload.
func ParseActionCard(raw []byte) (ActionCard, error) {
	if len(raw) == 0 || len(raw) > MaxActionCardBytes {
		return ActionCard{}, fmt.Errorf("action_card: invalid payload size %d", len(raw))
	}
	var card ActionCard
	if err := json.Unmarshal(raw, &card); err != nil {
		return ActionCard{}, err
	}
	if err := card.Validate(); err != nil {
		return ActionCard{}, err
	}
	return card, nil
}

// ParseActionCardWire detects and validates an ActionCard carried in circuit say
// text (supporting either ActionCardWirePrefix + JSON or raw Schema-tagged JSON).
func ParseActionCardWire(text string) (card ActionCard, isCard bool, err error) {
	if strings.HasPrefix(text, ActionCardWirePrefix) {
		body := strings.TrimPrefix(text, ActionCardWirePrefix)
		card, err = ParseActionCard([]byte(body))
		return card, true, err
	}
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "{") {
		return ActionCard{}, false, nil
	}
	var probe struct {
		Schema string `json:"schema"`
	}
	if json.Unmarshal([]byte(trimmed), &probe) != nil || probe.Schema != ActionCardSchema {
		return ActionCard{}, false, nil
	}
	card, err = ParseActionCard([]byte(trimmed))
	return card, true, err
}

// ActionCardReply is the owner-signed mobile response sent via handset Native.Agree().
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
	if !validActionSafeToken(r.CardID, 128, false) {
		return errors.New("action_card_reply: invalid card_id")
	}
	if !validActionSafeToken(r.ActionID, 64, false) {
		return errors.New("action_card_reply: invalid action_id")
	}
	if !validActionSafeText(r.Text, 2000, true) {
		return errors.New("action_card_reply: invalid text")
	}
	if !validActionSafeToken(r.Nonce, 128, false) {
		return errors.New("action_card_reply: invalid nonce")
	}
	if !validActionSafeToken(r.SwarmID, 128, true) || !validActionSafeToken(r.TaskName, 128, true) ||
		!validActionSafeToken(r.GateID, 128, true) || !validActionSafeToken(r.CallID, 128, true) ||
		!validActionSafeToken(r.SignerNumber, 128, true) {
		return errors.New("action_card_reply: invalid metadata field")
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
	payload := actionCardReplySigningPayload{
		Schema:       r.Schema,
		CardID:       r.CardID,
		ActionID:     r.ActionID,
		Text:         r.Text,
		Nonce:        r.Nonce,
		SwarmID:      r.SwarmID,
		TaskName:     r.TaskName,
		GateID:       r.GateID,
		CallID:       r.CallID,
		SignerNumber: r.SignerNumber,
		OwnerPubKey:  r.OwnerPubKey,
		SignedAt:     r.SignedAt.UTC(),
	}
	raw, _ := json.Marshal(payload)
	out := make([]byte, 0, len(ActionCardReplySignDomain)+1+len(raw))
	out = append(out, ActionCardReplySignDomain...)
	out = append(out, 0)
	out = append(out, raw...)
	return out
}

// MarshalJSONBounded serializes ActionCardReply and enforces <= MaxActionCardReplyBytes (3500 B).
func (r ActionCardReply) MarshalJSONBounded() ([]byte, error) {
	if !r.SignedAt.IsZero() {
		r.SignedAt = r.SignedAt.UTC()
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxActionCardReplyBytes {
		return nil, fmt.Errorf("action_card_reply: payload %d bytes exceeds %d byte cap", len(raw), MaxActionCardReplyBytes)
	}
	return raw, nil
}

// SignActionCardReply binds owner's Ed25519 public key and signs the canonical
// domain-separated ActionCardReply payload ("comlink/action-card-reply/v1\x00" + canonical JSON).
func SignActionCardReply(owner circuit.Identity, reply ActionCardReply) (ActionCardReply, error) {
	if _, err := owner.Public(); err != nil {
		return ActionCardReply{}, err
	}
	return SignActionCardReplyWithKey(owner.Signing, reply)
}

// SignActionCardReplyWithKey signs reply using a raw 64-byte Ed25519 private key.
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
	} else {
		reply.SignedAt = reply.SignedAt.UTC()
	}
	reply.OwnerPubKey = bytes.Clone(pub)
	if err := reply.validateFields(); err != nil {
		return ActionCardReply{}, err
	}
	reply.Signature = ed25519.Sign(priv, reply.signingBytes())
	if _, err := reply.MarshalJSONBounded(); err != nil {
		return ActionCardReply{}, err
	}
	return reply, nil
}

// Verify checks all reply fields, size cap, and embedded Ed25519 signature.
func (r ActionCardReply) Verify() error {
	if err := r.validateFields(); err != nil {
		return err
	}
	if len(r.Signature) != ed25519.SignatureSize {
		return errors.New("action_card_reply: invalid signature length")
	}
	if _, err := r.MarshalJSONBounded(); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(r.OwnerPubKey), r.signingBytes(), r.Signature) {
		return errors.New("action_card_reply: invalid Ed25519 signature")
	}
	return nil
}

// VerifyActionCardReply verifies fail-closed that reply is validly Ed25519-signed
// by the exact pinned expectedOwnerPub public key and stays <= MaxActionCardReplyBytes.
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

// VerifyActionCardReplyWithPublic verifies reply against a Comlink circuit.Public identity.
func VerifyActionCardReplyWithPublic(reply ActionCardReply, expectedOwner circuit.Public) error {
	if err := expectedOwner.Validate(); err != nil {
		return err
	}
	return VerifyActionCardReply(reply, ed25519.PublicKey(expectedOwner.Signing))
}

// ParseActionCardReplyWire parses an ActionCardReply from raw JSON or prefixed wire text.
func ParseActionCardReplyWire(text string) (ActionCardReply, bool, error) {
	body := text
	prefixed := false
	if strings.HasPrefix(text, ActionCardReplyWirePrefix) {
		body = strings.TrimPrefix(text, ActionCardReplyWirePrefix)
		prefixed = true
	} else {
		trimmed := strings.TrimSpace(text)
		if !strings.HasPrefix(trimmed, "{") {
			return ActionCardReply{}, false, nil
		}
		var probe struct {
			Schema string `json:"schema"`
		}
		if json.Unmarshal([]byte(trimmed), &probe) != nil || probe.Schema != ActionCardReplySchema {
			return ActionCardReply{}, false, nil
		}
		body = trimmed
	}
	if len(body) == 0 || len(body) > MaxActionCardReplyBytes {
		return ActionCardReply{}, true, fmt.Errorf("action_card_reply: invalid payload size %d", len(body))
	}
	var reply ActionCardReply
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		return ActionCardReply{}, true, err
	}
	if prefixed && reply.Schema == "" {
		reply.Schema = ActionCardReplySchema
	}
	if reply.Schema != ActionCardReplySchema {
		return ActionCardReply{}, true, errors.New("action_card_reply: unexpected schema")
	}
	return reply, true, nil
}

// ParseEd25519PublicKey decodes a 32-byte Ed25519 public key from 64-char hex or base64.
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

// defaultActionOptionsForKind returns structured decision actions for any escalation kind.
func defaultActionOptionsForKind(kind string) []ActionOption {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case swarm.EscalationKindPendingPermission:
		return []ActionOption{
			{ID: "approve", Label: "Approve", Style: "primary"},
			{ID: "deny", Label: "Deny", Style: "destructive"},
			{ID: "reply", Label: "Reply with note", Style: "default", RequiresText: true},
		}
	case swarm.EscalationKindPendingQuestion:
		return []ActionOption{
			{ID: "reply", Label: "Answer", Style: "primary", RequiresText: true},
			{ID: "approve", Label: "Approve recommended", Style: "default"},
			{ID: "deny", Label: "Deny / Stop", Style: "destructive"},
		}
	case swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindReworkExhausted:
		return []ActionOption{
			{ID: "dismiss", Label: "Dismiss", Style: "default"},
			{ID: "reply", Label: "Send guidance", Style: "primary", RequiresText: true},
			{ID: "deny", Label: "Abort / Halt", Style: "destructive"},
		}
	case swarm.EscalationKindEffectQuarantined:
		return []ActionOption{
			{ID: "approve", Label: "Approve & Retry", Style: "primary"},
			{ID: "deny", Label: "Keep Quarantined", Style: "destructive"},
			{ID: "reply", Label: "Send guidance", Style: "default", RequiresText: true},
			{ID: "dismiss", Label: "Dismiss", Style: "default"},
		}
	case swarm.EscalationKindBudgetThreshold:
		return []ActionOption{
			{ID: "approve", Label: "Approve Extension", Style: "primary"},
			{ID: "deny", Label: "Pause / Stop", Style: "destructive"},
			{ID: "reply", Label: "Send guidance", Style: "default", RequiresText: true},
			{ID: "dismiss", Label: "Dismiss", Style: "default"},
		}
	case swarm.EscalationKindSpecDefect, "spec_defect_reported", "spec_defect_renegotiate":
		return []ActionOption{
			{ID: "approve", Label: "Approve Amendment", Style: "primary"},
			{ID: "deny", Label: "Reject / Halt", Style: "destructive"},
			{ID: "reply", Label: "Send guidance", Style: "default", RequiresText: true},
			{ID: "dismiss", Label: "Dismiss", Style: "default"},
		}
	default:
		return []ActionOption{
			{ID: "approve", Label: "Approve", Style: "primary"},
			{ID: "deny", Label: "Deny", Style: "destructive"},
			{ID: "reply", Label: "Send guidance", Style: "default", RequiresText: true},
			{ID: "dismiss", Label: "Dismiss", Style: "default"},
		}
	}
}

func commandHintForEvent(kind, eventID string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindReworkExhausted:
		return fmt.Sprintf("Commands: dismiss %s | reply %s <guidance>", eventID, eventID)
	default:
		return fmt.Sprintf("Commands: approve %s | deny %s [reason] | reply %s <text>", eventID, eventID, eventID)
	}
}

// BuildEscalationActionCard constructs a validated, sanitized ActionCard strictly
// guaranteed to marshal <= MaxActionCardBytes (3500 B, well under the 4096 B iOS say cap).
func BuildEscalationActionCard(ev swarm.EscalationEvent, nonce string, expiresAt time.Time) (ActionCard, error) {
	id := sanitizeActionToken(ev.EventID, 128)
	if id == "" {
		id = "esc-" + generateRandomHex(8)
	}
	kind := sanitizeActionToken(strings.ToLower(strings.TrimSpace(ev.Kind)), 64)
	if kind == "" {
		kind = swarm.EscalationKindCustom
	}
	nonce = sanitizeActionToken(nonce, 128)
	if nonce == "" {
		nonce = generateRandomHex(16)
	}
	swarmID := sanitizeActionToken(ev.SwarmID, 128)
	taskName := sanitizeActionToken(ev.TaskName, 128)
	gateID := sanitizeActionToken(ev.GateID, 128)

	rawSummary := sanitizeActionText(strings.TrimSpace(ev.Summary), 1400)
	if rawSummary == "" {
		rawSummary = fmt.Sprintf("Blocker %s (%s) requires human decision", id, kind)
	}
	title := sanitizeActionLine(fmt.Sprintf("[Nectere %s] %s", kind, firstLineOf(rawSummary)), 160)
	if title == "" {
		title = fmt.Sprintf("[Nectere %s] %s", kind, id)
	}
	memberLine := ""
	if m := sanitizeActionLine(strings.TrimSpace(ev.MemberName), 80); m != "" {
		memberLine = "Member: @" + m
	}
	detailText := sanitizeActionText(strings.TrimSpace(ev.Detail), 1200)
	cmdLine := sanitizeActionLine(commandHintForEvent(kind, id), 240)

	card := ActionCard{
		Schema:            ActionCardSchema,
		ID:                id,
		Kind:              kind,
		SwarmID:           swarmID,
		TaskName:          taskName,
		GateID:            gateID,
		Title:             title,
		Actions:           defaultActionOptionsForKind(kind),
		Nonce:             nonce,
		NexumVersion:      ActionCardNexumVersion,
		AgreementProtocol: ActionCardAgreementProtocol,
	}
	if !expiresAt.IsZero() {
		card.ExpiresAt = expiresAt.UTC()
	}

	composeSummary := func(sum, det string) string {
		var parts []string
		if sum != "" {
			parts = append(parts, sum)
		}
		if memberLine != "" {
			parts = append(parts, memberLine)
		}
		if det != "" {
			parts = append(parts, "Detail: "+det)
		}
		if cmdLine != "" {
			parts = append(parts, cmdLine)
		}
		return strings.Join(parts, "\n")
	}

	card.Summary = composeSummary(rawSummary, detailText)
	if err := card.Validate(); err == nil {
		return card, nil
	}

	// Progressively shrink detail first, then summary, preserving rune boundaries
	// and command hint until marshaled JSON fits strictly <= MaxActionCardBytes (3500 B).
	detailRunes := []rune(detailText)
	for len(detailRunes) > 0 {
		if len(detailRunes) > 400 {
			detailRunes = detailRunes[:len(detailRunes)/2]
		} else if len(detailRunes) > 64 {
			detailRunes = detailRunes[:len(detailRunes)-64]
		} else {
			detailRunes = nil
		}
		det := ""
		if len(detailRunes) > 0 {
			det = string(detailRunes) + "..."
		}
		card.Summary = composeSummary(rawSummary, det)
		if err := card.Validate(); err == nil {
			return card, nil
		}
	}

	sumRunes := []rune(rawSummary)
	for len(sumRunes) > 0 {
		if len(sumRunes) > 200 {
			sumRunes = sumRunes[:len(sumRunes)/2]
		} else if len(sumRunes) > 32 {
			sumRunes = sumRunes[:len(sumRunes)-32]
		} else {
			sumRunes = nil
		}
		sum := ""
		if len(sumRunes) > 0 {
			sum = string(sumRunes) + "..."
		}
		card.Summary = composeSummary(sum, "")
		if err := card.Validate(); err == nil {
			return card, nil
		}
	}

	// Final fallback: keep only bounded command hint or minimal summary.
	card.Summary = truncateRunesExact(cmdLine, 200)
	if err := card.Validate(); err != nil {
		card.Summary = ""
		return card, card.Validate()
	}
	return card, nil
}

func firstLineOf(s string) string {
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		return strings.TrimSpace(s[:idx])
	}
	return strings.TrimSpace(s)
}

func truncateRunesExact(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes])
}

func sanitizeActionToken(s string, maxRunes int) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if r == utf8.RuneError || unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		if n >= maxRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	return b.String()
}

func sanitizeActionLine(s string, maxRunes int) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if r == utf8.RuneError {
			continue
		}
		if r == '\n' || r == '\r' || r == '\t' {
			r = ' '
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		if n >= maxRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	return strings.TrimSpace(b.String())
}

func sanitizeActionText(s string, maxRunes int) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if r == utf8.RuneError {
			continue
		}
		if r == '\r' {
			continue
		}
		if r != '\n' && r != '\t' && (unicode.IsControl(r) || unicode.Is(unicode.Cf, r)) {
			continue
		}
		if n >= maxRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	return b.String()
}

func validActionSafeToken(s string, maxRunes int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRunes {
		return false
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return false
		}
	}
	return true
}

func validActionSafeLine(s string, maxRunes int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRunes {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return false
		}
	}
	return true
}

func validActionSafeText(s string, maxRunes int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRunes {
		return false
	}
	for _, r := range s {
		if r == '\n' || r == '\t' {
			continue
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return false
		}
	}
	return true
}
