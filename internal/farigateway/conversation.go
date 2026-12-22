//go:build !google3

package farigateway

import (
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
)

// A signed echo of the metadata proves the receiving author is online before
// Ada incurs inference costs. A transport-level answer alone is insufficient.
func (c *call) handshake(ctx context.Context, open message) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.ctx.Done():
			return c.ctx.Err()
		case ev := <-c.events:
			if ev.Call != c.id {
				continue
			}
			if ev.Type != "answer" {
				return errUnavailable
			}
		}
		break
	}
	raw, err := json.Marshal(open)
	if err != nil {
		return err
	}
	f, err := c.send(ctx, "teach", encodeText(string(raw)), "")
	if err != nil {
		return err
	}
	ack, err := c.receive(ctx)
	if err != nil || ack.Kind != "echo" || ack.ReplyTo != f.ID || len(ack.Tokens) != 0 {
		return errUnavailable
	}
	return nil
}

// ServeNectere answers only the configured Ada handset. Nectere gets one
// complete request for the call, even when a provider sends many deltas.
func ServeNectere(ctx context.Context, cfg Config, receive Receiver) error {
	if receive == nil {
		return errInvalid
	}
	run, stop := context.WithCancel(ctx)
	defer stop()
	s, err := connect(run, cfg, true, stop)
	if err != nil {
		return err
	}
	defer s.phone.Close()
	for {
		select {
		case <-run.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errUnavailable
		case ev := <-s.rings:
			if ev.Packet.From != cfg.PeerNumber {
				s.hangup(ev.Call, "reject")
				continue
			}
			c := s.start(run, ev.Call)
			c.answer(receive)
			c.close()
		}
	}
}

func (c *call) answer(receive Receiver) {
	setup, cancel := context.WithTimeout(c.ctx, setupTimeout)
	defer cancel()
	if c.phone.Act(setup, c.id, "answer", "") != nil {
		return
	}
	first, firstAt, err := c.receiveAt(setup)
	if err != nil || first.Kind != "teach" || first.ReplyTo != "" {
		return
	}
	metadata, err := decodeText(first.Tokens)
	if err != nil {
		return
	}
	open, err := parseMessage([]byte(metadata))
	if err != nil || !open.validOpen() {
		return
	}
	var brief string
	if open.Reply != "" {
		switch receive.(type) {
		case Agents, recordingAgents:
		default:
			return
		}
		brief, err = agentBrief(open)
		if err != nil {
			return
		}
	}
	if receive.Ready(setup) != nil {
		return
	}
	var recording *agentRecording
	if agents, ok := receive.(recordingAgents); ok && open.Reply != "" {
		// The peer can hang up while the last successful send is returning.
		// Close the recording after processing that send, even on cancellation.
		ctx, closeRecording := context.WithCancel(context.WithoutCancel(c.ctx))
		defer closeRecording()
		if emit := agents.open(ctx, c.id); emit != nil {
			recording = &agentRecording{call: c.id, start: firstAt, inputText: open.Format == "text", replyText: open.Reply == "text", emit: emit}
			recording.recordAt(firstAt, "", "ada", "gateway", first)
		}
	}
	if _, err := recording.send(setup, c, "echo", nil, first.ID); err != nil {
		return
	}
	cancel()

	// Only part -> end can trigger a delivery. A cancel, hangup or another
	// frame kind discards the assembler along with this single-use call.
	last, err := c.assembled(recording)
	if err != nil {
		return
	}
	if open.Format == "text" {
		if _, err := decodeText(last.Tokens); err != nil {
			return
		}
	}
	if open.Reply != "" {
		c.answerAsAgent(open, last, brief, recording)
		return
	}
	reply, err := receive.Deliver(c.ctx, Request{Call: c.id, Model: open.Model, Format: open.Format, Tokens: last.Tokens})
	if err != nil || strings.TrimSpace(reply) == "" || len(reply) > fari.MaxStreamTokensV1 || !utf8.ValidString(reply) {
		return
	}
	raw := encodeText(reply)
	if len(raw) > fari.MaxTokensV1 {
		tail, err := c.parts(raw, "")
		if err != nil {
			return
		}
		if _, err = c.send(c.ctx, "end", nil, tail.ID); err != nil {
			return
		}
		raw = nil
	}
	// A refer frame binds even a multipart reply to the precise request.
	if _, err = c.send(c.ctx, "refer", raw, last.ID); err != nil {
		return
	}
	// Let Ada consume the signed reply and close first.
	<-c.ctx.Done()
}

func (c *call) assembled(recording *agentRecording) (fari.Frame, error) {
	tail := ""
	partsLen := 0
	for n := 0; n <= maxParts; n++ {
		f, at, err := c.receiveAt(c.ctx)
		if err != nil {
			return fari.Frame{}, err
		}
		if f.ReplyTo != tail {
			return fari.Frame{}, errInvalid
		}
		switch f.Kind {
		case "part":
			tail = f.ID
			partsLen += len(f.Tokens)
			recording.recordAt(at, "", "ada", "gateway", f)
		case "end":
			if tail == "" || len(f.Tokens) == 0 || len(f.Tokens) < partsLen {
				return fari.Frame{}, errInvalid
			}
			// Fari delivers the assembled utterance at end. The earlier
			// parts already played as they arrived.
			end := f
			end.Tokens = f.Tokens[partsLen:]
			recording.recordAt(at, "", "ada", "gateway", end)
			return f, nil
		case "cancel":
			recording.recordAt(at, "", "ada", "gateway", f)
			return fari.Frame{}, errInvalid
		default:
			return fari.Frame{}, errInvalid
		}
	}
	return fari.Frame{}, errLimit
}

func (c *call) parts(tokens []uint16, ref string) (last fari.Frame, err error) {
	for len(tokens) > 0 {
		n := min(len(tokens), fari.MaxTokensV1)
		last, err = c.send(c.ctx, "part", tokens[:n], ref)
		if err != nil {
			return last, err
		}
		tokens, ref = tokens[n:], last.ID
	}
	return last, nil
}

func (c *call) reply(request string) (event, error) {
	f, err := c.receive(c.ctx)
	if err != nil {
		return event{}, err
	}
	var tokens []uint16
	if f.Kind == "part" {
		if f.ReplyTo != "" {
			return event{}, errInvalid
		}
		for n := 1; f.Kind == "part"; n++ {
			if n > fari.MaxStreamTokensV1/fari.MaxTokensV1 {
				return event{}, errLimit
			}
			prev := f.ID
			f, err = c.receive(c.ctx)
			if err != nil || f.ReplyTo != prev {
				return event{}, errInvalid
			}
		}
		if f.Kind != "end" {
			return event{}, errInvalid
		}
		tokens = f.Tokens
		f, err = c.receive(c.ctx)
		if err != nil || len(f.Tokens) > 0 {
			return event{}, errInvalid
		}
	} else {
		tokens = f.Tokens
	}
	if f.Kind != "refer" || f.ReplyTo != request {
		return event{}, errInvalid
	}
	text, err := decodeText(tokens)
	if err != nil || strings.TrimSpace(text) == "" {
		return event{}, errInvalid
	}
	out := receipt(c.id, f)
	out.Type, out.ReplyTo, out.Text = "reply", request, text
	return out, nil
}
