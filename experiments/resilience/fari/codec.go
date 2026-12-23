package fari

import (
	"fmt"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Opcode identifies an explicit signed Fari control conversation operation.
type Opcode uint16

const (
	OpBind      Opcode = 1
	OpQuery     Opcode = 2
	OpReply     Opcode = 3
	OpAck       Opcode = 4
	OpRetract   Opcode = 5
	OpFinish    Opcode = 6
	OpFinished  Opcode = 7
	OpHeartbeat Opcode = 8
	OpRollback  Opcode = 9
)

// Valid reports whether op is one of the 9 defined control opcodes.
func (op Opcode) Valid() bool {
	return op >= OpBind && op <= OpRollback
}

// String returns the canonical symbolic name of op.
func (op Opcode) String() string {
	switch op {
	case OpBind:
		return "OpBind"
	case OpQuery:
		return "OpQuery"
	case OpReply:
		return "OpReply"
	case OpAck:
		return "OpAck"
	case OpRetract:
		return "OpRetract"
	case OpFinish:
		return "OpFinish"
	case OpFinished:
		return "OpFinished"
	case OpHeartbeat:
		return "OpHeartbeat"
	case OpRollback:
		return "OpRollback"
	default:
		return fmt.Sprintf("Opcode(%d)", uint16(op))
	}
}

// Fragment framing prefixes placed in token[0] of every Fari stream frame.
const (
	fragFinal uint16 = 1
	fragMore  uint16 = 2
	fragNext  uint16 = 3
)

const (
	maxCodecPayloadBytes = 1 << 20 // 1 MiB logical payload cap
	maxCodecKeyBytes     = 256
)

// ControlMessage is one logical signed control turn carried over uint16 token framing.
type ControlMessage struct {
	Op        Opcode         `json:"op"`
	Binding   ControlBinding `json:"binding"`
	Scope     string         `json:"scope,omitempty"`
	CallID    string         `json:"call_id,omitempty"`
	RefSeq    uint64         `json:"ref_seq,omitempty"`
	AckSeq    uint64         `json:"ack_seq,omitempty"`
	AckDigest string         `json:"ack_digest,omitempty"`
	Payload   []byte         `json:"payload,omitempty"`
	Grant     *ControlGrant  `json:"grant,omitempty"`
}

// Digest returns the deterministic SHA-256 hex commitment of m under Protocol.
func (m ControlMessage) Digest() (string, error) {
	words, err := EncodeMessage(m)
	if err != nil {
		return "", err
	}
	return nex.Hash(struct {
		Protocol string
		Tokens   []uint16
	}{Protocol: Protocol, Tokens: words}), nil
}

// Clone returns an independent deep copy of m.
func (m ControlMessage) Clone() ControlMessage {
	cp := m
	cp.Binding = m.Binding.Clone()
	cp.Payload = slices.Clone(m.Payload)
	cp.Grant = m.Grant.Clone()
	return cp
}

type tokenWriter []uint16

func (w *tokenWriter) u16(v uint16) { *w = append(*w, v) }

func (w *tokenWriter) u32(n uint32) {
	*w = append(*w, uint16(n>>16), uint16(n))
}

func (w *tokenWriter) u64(v uint64) {
	*w = append(*w, uint16(v>>48), uint16(v>>32), uint16(v>>16), uint16(v))
}

func (w *tokenWriter) bytes(b []byte) {
	w.u32(uint32(len(b)))
	for i := 0; i < len(b); i += 2 {
		tok := uint16(b[i]) << 8
		if i+1 < len(b) {
			tok |= uint16(b[i+1])
		}
		*w = append(*w, tok)
	}
}

func (w *tokenWriter) text(s string) {
	w.bytes([]byte(s))
}

func (w *tokenWriter) binding(b ControlBinding) error {
	if !utf8.ValidString(b.Protocol) || !utf8.ValidString(b.Principal) ||
		!utf8.ValidString(b.PeerPrincipal) || !utf8.ValidString(b.SessionID) ||
		!utf8.ValidString(b.Parent.ParentSwarmID) || !utf8.ValidString(b.Parent.ParentTaskName) ||
		!utf8.ValidString(b.Parent.ParentSessionID) {
		return ErrInvalidBinding
	}
	w.text(b.Protocol)
	w.text(b.Principal)
	w.text(b.PeerPrincipal)
	w.text(b.SessionID)
	w.u64(b.Generation)
	w.u64(b.Seq)
	w.text(b.Parent.ParentSwarmID)
	w.text(b.Parent.ParentTaskName)
	w.text(b.Parent.ParentSessionID)
	exp := b.Expiry.UTC()
	w.u64(uint64(exp.Unix()))
	w.u32(uint32(exp.Nanosecond()))
	w.u64(b.Limits.MaxCalls)
	w.u64(b.Limits.MaxFrames)
	w.u64(b.Limits.MaxBytes)
	w.u64(b.Limits.MaxTokens)
	if len(b.Limits.AllowedScopes) > maxScopes {
		return ErrInvalidLimits
	}
	w.u32(uint32(len(b.Limits.AllowedScopes)))
	for _, s := range b.Limits.AllowedScopes {
		if !utf8.ValidString(s) {
			return ErrInvalidLimits
		}
		w.text(s)
	}
	return nil
}

// EncodeMessage encodes m into canonical big-endian uint16 tokens.
func EncodeMessage(m ControlMessage) ([]uint16, error) {
	if !m.Op.Valid() {
		return nil, ErrInvalidOpcode
	}
	if !utf8.ValidString(m.Scope) || !utf8.ValidString(m.CallID) || !utf8.ValidString(m.AckDigest) {
		return nil, ErrInvalidMessage
	}
	if len(m.Payload) > maxCodecPayloadBytes {
		return nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrInvalidMessage, maxCodecPayloadBytes)
	}
	var w tokenWriter
	w.u16(uint16(m.Op))
	if err := w.binding(m.Binding); err != nil {
		return nil, err
	}
	w.text(m.Scope)
	w.text(m.CallID)
	w.u64(m.RefSeq)
	w.u64(m.AckSeq)
	w.text(m.AckDigest)
	w.bytes(m.Payload)
	if m.Grant == nil {
		w.u16(0)
		return w, nil
	}
	w.u16(1)
	if !utf8.ValidString(gProtocol(m.Grant)) {
		return nil, ErrInvalidGrant
	}
	w.text(m.Grant.Protocol)
	if err := w.binding(m.Grant.Binding); err != nil {
		return nil, err
	}
	if len(m.Grant.SubjectKey.Signing) > maxCodecKeyBytes ||
		len(m.Grant.SubjectKey.Encryption) > maxCodecKeyBytes ||
		len(m.Grant.Issuer.Signing) > maxCodecKeyBytes ||
		len(m.Grant.Issuer.Encryption) > maxCodecKeyBytes ||
		len(m.Grant.Signature) > maxCodecKeyBytes {
		return nil, ErrInvalidGrant
	}
	w.bytes(m.Grant.SubjectKey.Signing)
	w.bytes(m.Grant.SubjectKey.Encryption)
	w.bytes(m.Grant.Issuer.Signing)
	w.bytes(m.Grant.Issuer.Encryption)
	w.bytes(m.Grant.Signature)
	return w, nil
}

func gProtocol(g *ControlGrant) string {
	if g == nil {
		return ""
	}
	return g.Protocol
}

// tokenCursor mirrors cogitamus/memread's fail-closed cursor: once malformed,
// remaining tokens cannot restore a valid decode.
type tokenCursor struct {
	left []uint16
	bad  bool
}

func (c *tokenCursor) u16() uint16 {
	if c.bad || len(c.left) == 0 {
		c.bad = true
		return 0
	}
	v := c.left[0]
	c.left = c.left[1:]
	return v
}

func (c *tokenCursor) u32(max int) int {
	hi := uint32(c.u16())
	lo := uint32(c.u16())
	n := hi<<16 | lo
	if c.bad || n > uint32(max) {
		c.bad = true
		return 0
	}
	return int(n)
}

func (c *tokenCursor) u64() uint64 {
	var v uint64
	for range 4 {
		v = v<<16 | uint64(c.u16())
	}
	return v
}

func (c *tokenCursor) bytes(max int) []byte {
	n := c.u32(max)
	if c.bad {
		return nil
	}
	if n == 0 {
		return nil
	}
	wordsNeeded := (n + 1) / 2
	if wordsNeeded > len(c.left) {
		c.bad = true
		return nil
	}
	b := make([]byte, n)
	for i := 0; i < n; i += 2 {
		w := c.u16()
		b[i] = byte(w >> 8)
		if i+1 < n {
			b[i+1] = byte(w)
		} else if byte(w) != 0 {
			c.bad = true
			return nil
		}
	}
	return b
}

func (c *tokenCursor) text(max int) string {
	b := c.bytes(max)
	if c.bad || len(b) == 0 {
		return ""
	}
	if !utf8.Valid(b) {
		c.bad = true
		return ""
	}
	return string(b)
}

func (c *tokenCursor) binding() ControlBinding {
	var b ControlBinding
	b.Protocol = c.text(maxScopeLen)
	b.Principal = c.text(maxIdentLen)
	b.PeerPrincipal = c.text(maxIdentLen)
	b.SessionID = c.text(maxIdentLen)
	b.Generation = c.u64()
	b.Seq = c.u64()
	b.Parent = ParentRef{
		ParentSwarmID:   c.text(maxIdentLen),
		ParentTaskName:  c.text(maxIdentLen),
		ParentSessionID: c.text(maxIdentLen),
	}
	sec := int64(c.u64())
	nsec := c.u32(999_999_999)
	b.Expiry = time.Unix(sec, int64(nsec)).UTC()
	b.Limits.MaxCalls = c.u64()
	b.Limits.MaxFrames = c.u64()
	b.Limits.MaxBytes = c.u64()
	b.Limits.MaxTokens = c.u64()
	scopeCount := c.u32(maxScopes)
	if !c.bad && scopeCount > 0 {
		if scopeCount*2 > len(c.left) {
			c.bad = true
			return b
		}
		b.Limits.AllowedScopes = make([]string, scopeCount)
		for i := range b.Limits.AllowedScopes {
			b.Limits.AllowedScopes[i] = c.text(maxScopeLen)
			if b.Limits.AllowedScopes[i] == "" {
				c.bad = true
				return b
			}
		}
	}
	return b
}

func (c *tokenCursor) done() bool {
	return !c.bad && len(c.left) == 0
}

// DecodeMessage strictly decodes a canonical uint16 token slice into ControlMessage.
func DecodeMessage(words []uint16) (ControlMessage, error) {
	c := tokenCursor{left: words}
	op := Opcode(c.u16())
	if c.bad || !op.Valid() {
		return ControlMessage{}, ErrInvalidOpcode
	}
	msg := ControlMessage{
		Op:        op,
		Binding:   c.binding(),
		Scope:     c.text(maxScopeLen),
		CallID:    c.text(maxIdentLen),
		RefSeq:    c.u64(),
		AckSeq:    c.u64(),
		AckDigest: c.text(maxIdentLen),
		Payload:   c.bytes(maxCodecPayloadBytes),
	}
	hasGrant := c.u16()
	switch hasGrant {
	case 0:
	case 1:
		g := &ControlGrant{
			Protocol: c.text(maxScopeLen),
			Binding:  c.binding(),
		}
		g.SubjectKey.Signing = c.bytes(maxCodecKeyBytes)
		g.SubjectKey.Encryption = c.bytes(maxCodecKeyBytes)
		g.Issuer.Signing = c.bytes(maxCodecKeyBytes)
		g.Issuer.Encryption = c.bytes(maxCodecKeyBytes)
		g.Signature = c.bytes(maxCodecKeyBytes)
		msg.Grant = g
	default:
		return ControlMessage{}, ErrInvalidMessage
	}
	if !c.done() {
		return ControlMessage{}, ErrInvalidMessage
	}
	return msg, nil
}

// canonicalEnvelopeSize returns the exact byte length of the canonical Fari
// signed wire envelope produced by fari/wire/stream for the given frame fields.
func canonicalEnvelopeSize(from string, tokens []uint16, kind, replyTo string, seq int) int {
	// {"from":"<from>","tokens":[...],"kind":"<kind>"[,"reply_to":"<replyTo>"],"salt":"<32>","seq":<seq>,"sig":"<88>"}
	size := len(`{"from":"`) + len(from) + len(`","tokens":[`)
	for i, tok := range tokens {
		if i > 0 {
			size++
		}
		size += decimalDigits(uint64(tok))
	}
	size += len(`],"kind":"`) + len(kind) + 1
	if replyTo != "" {
		size += len(`,"reply_to":"`) + len(replyTo) + 1
	}
	size += len(`,"salt":"`) + 32 + len(`","seq":`)
	if seq < 0 {
		size++
		if seq == math.MinInt {
			size += 19
		} else {
			size += decimalDigits(uint64(-seq))
		}
	} else {
		size += decimalDigits(uint64(seq))
	}
	size += len(`,"sig":"`) + 88 + len(`"}`)
	return size
}

func decimalDigits(v uint64) int {
	if v < 10 {
		return 1
	}
	n := 0
	for v > 0 {
		v /= 10
		n++
	}
	return n
}
