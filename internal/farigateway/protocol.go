// Package farigateway carries one Ada completion and its correlated Nectere
// reply over a fresh, pinned Comlink handset call. A frame is never a command.
package farigateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
)

const (
	maxParts = 4096
	maxLine  = 512 << 10
)

// Request contains only the terminal, verified message. Model is descriptive,
// never a model switch, permission, recipient or delegation.
type Request struct {
	Call, Model, Format string
	Tokens              []uint16
}

// Receiver checks the pinned member before Ada starts inference and checks
// again at delivery. Ready must never send a message or reserve a lease.
type Receiver interface {
	Ready(context.Context) error
	Deliver(context.Context, Request) (string, error)
}

type message struct {
	Type     string `json:"type"`
	Protocol string `json:"protocol,omitempty"`
	Model    string `json:"model,omitempty"`
	Format   string `json:"format,omitempty"`
	Reply    string `json:"reply,omitempty"`
	Text     string `json:"text,omitempty"`
}

func (m message) validOpen() bool {
	return m.Type == "open" && m.Protocol == fari.ProtocolV1 && (m.Format == "text" || m.Format == "tokens") &&
		(m.Reply == "" || m.Reply == "text" || m.Reply == "tokens") &&
		m.Model != "" && len(m.Model) <= 256 && !strings.ContainsAny(m.Model, " \r\n\t\x00") && m.Text == ""
}

func parseMessage(data []byte) (message, error) {
	if !utf8.Valid(data) {
		return message{}, errInvalid
	}
	var (
		m     message
		br    bytes.Reader
		extra any
	)
	br.Reset(data)
	d := json.NewDecoder(&br)
	d.DisallowUnknownFields()
	if d.Decode(&m) != nil || d.Decode(&extra) != io.EOF {
		return message{}, errInvalid
	}
	return m, nil
}

type event struct {
	Type    string        `json:"type"`
	Call    string        `json:"call,omitempty"`
	ID      string        `json:"id,omitempty"`
	Root    string        `json:"root,omitempty"`
	Seq     int           `json:"seq,omitempty"`
	ReplyTo string        `json:"reply_to,omitempty"`
	Text    string        `json:"text,omitempty"`
	Code    string        `json:"code,omitempty"`
	Agent   *agentReceipt `json:"agent,omitempty"`
}

func receipt(call string, f fari.Frame) event {
	return event{Type: f.Kind, Call: call, ID: f.ID, Root: f.Root, Seq: f.Seq}
}

var (
	errInvalid     = errors.New("invalid_request")
	errLimit       = errors.New("limit")
	errTokens      = errors.New("invalid_tokens")
	errUnavailable = errors.New("unavailable")
)

func encodeText(text string) []uint16 {
	tokens := make([]uint16, len(text))
	for i := 0; i < len(text); i++ {
		tokens[i] = 0xfd00 + uint16(text[i])
	}
	return tokens
}

func decodeText(tokens []uint16) (string, error) {
	raw := make([]byte, len(tokens))
	for i, t := range tokens {
		if t>>8 != 0xfd {
			return "", errTokens
		}
		raw[i] = byte(t)
	}
	if !utf8.Valid(raw) {
		return "", errTokens
	}
	return string(raw), nil
}

// Numeric notation is parsed incrementally. Never substitute text tokens for
// malformed glyphs. An unterminated glyph at completion aborts the whole call.
type tokenizer struct {
	numeric                    bool
	inside                     bool
	digits, value, size, parts int
}

func (p *tokenizer) feed(delta string) ([]uint16, error) {
	p.parts++
	if p.parts > maxParts {
		return nil, errLimit
	}
	if !p.numeric {
		p.size += len(delta)
		if p.size > fari.MaxStreamTokensV1 {
			return nil, errLimit
		}
		return encodeText(delta), nil
	}
	var out []uint16
	if est := strings.Count(delta, "<"); est > 0 {
		out = make([]uint16, 0, min(est, fari.MaxStreamTokensV1))
	}
	for i := 0; i < len(delta); i++ {
		ch := delta[i]
		switch {
		case !p.inside && (ch == ' ' || ch == '\n' || ch == '\r' || ch == '\t'):
		case !p.inside && ch == '<':
			p.inside = true
			p.digits, p.value = 0, 0
		case p.inside && ch >= '0' && ch <= '9':
			p.digits++
			p.value = p.value*10 + int(ch-'0')
			if p.value > 65535 || p.digits > 5 {
				return nil, errTokens
			}
		case p.inside && p.digits > 0 && ch == '>':
			p.inside = false
			p.size++
			if p.size > fari.MaxStreamTokensV1 {
				return nil, errLimit
			}
			out = append(out, uint16(p.value))
		default:
			return nil, errTokens
		}
	}
	return out, nil
}

func (p *tokenizer) finish() error {
	if p.inside || p.size == 0 {
		return errTokens
	}
	return nil
}

// ReceiptTokens decodes a complete, nonempty part or reply using the same
// grammar as the live gateway. A single frame ID cannot attest to more than
// one frame of symbols.
func ReceiptTokens(format, text string) ([]uint16, error) {
	if (format != "tokens" && format != "text") || !utf8.ValidString(text) {
		return nil, errTokens
	}
	p := tokenizer{numeric: format == "tokens"}
	tokens, err := p.feed(text)
	if err != nil || p.finish() != nil || len(tokens) > fari.MaxTokensV1 {
		return nil, errTokens
	}
	return tokens, nil
}
