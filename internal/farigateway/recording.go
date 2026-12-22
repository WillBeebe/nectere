//go:build !google3

package farigateway

import (
	"context"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

type recordingAgents struct {
	Agents
	open func(context.Context, string) func(farirecord.Frame)
}

// WithAgentRecording asks the local recorder for a sink exactly once per
// authorized agent call. A nil sink skips the entire call. Neither ordinary
// receipts nor requests for an enrolled swarm enter this recording.
func WithAgentRecording(agents Agents, open func(context.Context, string) func(farirecord.Frame)) Receiver {
	if open == nil {
		return agents
	}
	return recordingAgents{agents, open}
}

type agentRecording struct {
	call                 string
	start                time.Time
	inputText, replyText bool
	emit                 func(farirecord.Frame)
}

// The peer may respond before Send returns. Time the outgoing turn at
// submission, but only record it when the signed send succeeds.
func (r *agentRecording) send(ctx context.Context, c *call, kind string, tokens []uint16, ref string) (fari.Frame, error) {
	if r == nil {
		return c.send(ctx, kind, tokens, ref)
	}
	at := time.Now()
	f, err := c.send(ctx, kind, tokens, ref)
	if err == nil {
		r.recordAt(at, "", "gateway", "ada", f)
	}
	return f, err
}

func (r *agentRecording) workerRead(swarmID, from, to string, f fari.Frame) {
	r.recordAt(time.Now(), swarmID, from, to, f)
}

// The worker and handset share the first verified teach's wall-clock
// anchor. Measure intervals with Go's monotonic clock, so clock corrections
// during a call do not change its rhythm. Sequence breaks millisecond ties.
func (r *agentRecording) recordAt(at time.Time, swarmID, from, to string, f fari.Frame) {
	if r == nil {
		return
	}
	text := true
	switch f.Kind {
	case "part", "end", "say":
		text = r.inputText
	case "clarify", "refer":
		text = r.replyText
	}
	var payload string
	if text {
		// A UTF-8 character can straddle two parts. Always preserve the
		// exact symbols even if this chunk alone cannot be rendered.
		payload, _ = decodeText(f.Tokens)
	}
	// The inner worker gives us a detached copy. Handset frames can
	// still be used by inference or completion checks after this callback.
	if swarmID == "" {
		f.Tokens = slices.Clone(f.Tokens)
	}
	r.emit(farirecord.Frame{
		At: r.start.Add(at.Sub(r.start)).UnixMilli(), Call: r.call, AgentSwarm: swarmID,
		Op: "ada_agent", From: from, To: to, Kind: f.Kind, ID: f.ID,
		Root: f.Root, ReplyTo: f.ReplyTo, Tokens: f.Tokens, Payload: payload,
	})
}
