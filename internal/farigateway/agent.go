//go:build !google3

package farigateway

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/fariagent"
	"github.com/WillBeebe/nectere/internal/modelguide"
)

// Agents enables single-turn, read-only Nectere workers. The wrapped receiver
// still handles ordinary calls. Only an explicit reply format opts in.
type Agents struct{ Receiver }

type agentReceipt struct {
	SwarmID   string `json:"swarm_id"`
	Member    string `json:"member"`
	MemberID  string `json:"member_id"`
	RequestID string `json:"request_id"`
	ReplyID   string `json:"reply_id"`
	Root      string `json:"root"`
}

func agentName(format string) string {
	if format == "tokens" {
		return "calculator"
	}
	return "reader"
}

func agentBrief(open message) (string, error) {
	advice := modelguide.Evaluate(open.Model, modelguide.Work{Role: "research", Tier: "standard", ReadOnly: true})
	if !advice.Allowed {
		return "", errUnavailable
	}
	brief := "You are the Nectere " + agentName(open.Reply) + ", a read-only worker. Answer the message from Ada directly. You have no tools or authority to take external actions. " + advice.Brief
	if open.Format == "tokens" {
		brief += " The input is an ordered sequence of unsigned 16-bit Fari glyphs."
	}
	if open.Reply == "tokens" {
		brief += " Output only the answer as one or more decimal Fari glyphs such as <42><0>. Each number must be from 0 through 65535. No explanation, Markdown, or other characters."
	} else {
		brief += " Respond concisely in plain text."
	}
	return brief, nil
}

// Only the verified read by the worker can ask for inference. The requesting
// Ada process owns the provider policy and credentials. The model sees the
// delivered message and the brief, never the original conversation.
func (c *call) answerAsAgent(open message, last fari.Frame, brief string, recording *agentRecording) {
	ctx, cancel := context.WithTimeout(c.ctx, 110*time.Second)
	defer cancel()
	var observe fariagent.Observer
	if recording != nil {
		observe = recording.record
	}
	var clarification fari.Frame
	turn, err := fariagent.TurnObserved(ctx, agentName(open.Reply), last.Tokens, func(ctx context.Context, tokens []uint16) ([]uint16, error) {
		if !slices.Equal(tokens, last.Tokens) {
			return nil, errInvalid
		}
		ask, err := c.send(ctx, "which", encodeText(brief), last.ID)
		if err != nil {
			return nil, err
		}
		recording.record("", "gateway", "ada", ask)
		clarification, err = c.receive(ctx)
		if err != nil || clarification.Kind != "clarify" || clarification.ReplyTo != ask.ID || len(clarification.Tokens) == 0 {
			return nil, errInvalid
		}
		if open.Reply == "text" {
			if text, err := decodeText(clarification.Tokens); err != nil || strings.TrimSpace(text) == "" {
				return nil, errInvalid
			}
		}
		recording.record("", "ada", "gateway", clarification)
		return clarification.Tokens, nil
	}, observe)
	if err != nil {
		return
	}
	meta, err := json.Marshal(agentReceipt{turn.SwarmID, turn.Member, turn.MemberID, turn.RequestID, turn.ReplyID, turn.Root})
	if err != nil {
		return
	}
	proof, err := c.send(ctx, "echo", encodeText(string(meta)), clarification.ID)
	if err != nil {
		return
	}
	recording.record("", "gateway", "ada", proof)
	reply, err := c.send(ctx, "refer", turn.Tokens, last.ID)
	if err != nil {
		return
	}
	recording.record("", "gateway", "ada", reply)
	<-ctx.Done()
}

// A single signed question can spend exactly one authorized inference. The
// answer must cross the worker's signed thread before it becomes a reply.
func (c *call) agentReply(open message, request string, in <-chan message, out *json.Encoder) (event, error) {
	ask, err := c.receive(c.ctx)
	if err != nil || ask.Kind != "which" || ask.ReplyTo != request {
		return event{}, errInvalid
	}
	brief, err := agentBrief(open)
	if err != nil || !slices.Equal(ask.Tokens, encodeText(brief)) {
		return event{}, errInvalid
	}
	query := receipt(c.id, ask)
	query.Type, query.ReplyTo, query.Text = "infer", request, brief
	if err := out.Encode(query); err != nil {
		return event{}, err
	}
	var answer message
	select {
	case answer = <-in:
	case <-c.ctx.Done():
		return event{}, c.ctx.Err()
	}
	if answer != (message{Type: "answer", Text: answer.Text}) || strings.TrimSpace(answer.Text) == "" || !utf8.ValidString(answer.Text) || len(answer.Text) > 32768 {
		return event{}, errInvalid
	}
	p := tokenizer{numeric: open.Reply == "tokens"}
	tokens, err := p.feed(answer.Text)
	if err != nil || p.finish() != nil || len(tokens) > fari.MaxTokensV1 {
		return event{}, errTokens
	}
	clarification, err := c.send(c.ctx, "clarify", tokens, ask.ID)
	if err != nil {
		return event{}, err
	}
	proof, err := c.receive(c.ctx)
	if err != nil || proof.Kind != "echo" || proof.ReplyTo != clarification.ID {
		return event{}, errInvalid
	}
	raw, err := decodeText(proof.Tokens)
	var agent agentReceipt
	if err != nil || json.Unmarshal([]byte(raw), &agent) != nil || agent.Member != agentName(open.Reply) ||
		agent.MemberID == "" || agent.SwarmID == "" || agent.RequestID == "" || agent.ReplyID == "" || agent.Root == "" || agent.RequestID == agent.ReplyID {
		return event{}, errInvalid
	}
	reply, err := c.receive(c.ctx)
	if err != nil || reply.Kind != "refer" || reply.ReplyTo != request || !slices.Equal(reply.Tokens, tokens) {
		return event{}, errInvalid
	}
	result := receipt(c.id, reply)
	result.Type, result.ReplyTo, result.Agent, result.Text = "reply", request, &agent, answer.Text
	if open.Reply == "tokens" {
		var b strings.Builder
		for _, t := range reply.Tokens {
			b.WriteByte('<')
			b.WriteString(strconv.Itoa(int(t)))
			b.WriteByte('>')
		}
		result.Text = b.String()
	}
	return result, nil
}
