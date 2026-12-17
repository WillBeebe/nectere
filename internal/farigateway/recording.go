//go:build !google3

package farigateway

import (
	"context"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/farirecord"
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
	inputText, replyText bool
	emit                 func(farirecord.Frame)
}

// Record only a verified incoming turn or a successful signed send. The
// worker and handset have independent ledgers, linked here by call ID.
func (r *agentRecording) record(swarmID, from, to string, f fari.Frame) {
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
		At: time.Now().UnixMilli(), Call: r.call, AgentSwarm: swarmID,
		Op: "ada_agent", From: from, To: to, Kind: f.Kind, ID: f.ID,
		Root: f.Root, ReplyTo: f.ReplyTo, Tokens: f.Tokens, Payload: payload,
	})
}
