//go:build !google3

package farigateway

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

func TestAgentRecordingQueuedTimes(t *testing.T) {
	start := time.Now().Add(-time.Minute)
	c := call{ctx: t.Context(), frames: make(chan delivery, 3)}
	// Two deliveries share one millisecond. Reading the buffered frames
	// together must not erase the pause before the third one.
	c.frames <- delivery{fari.Frame{Kind: "part", ID: "a", Tokens: []uint16{0}}, start}
	c.frames <- delivery{fari.Frame{Kind: "part", ID: "b", ReplyTo: "a", Tokens: []uint16{42}}, start}
	c.frames <- delivery{fari.Frame{Kind: "end", ID: "c", ReplyTo: "b", Tokens: []uint16{0, 42}}, start.Add(7 * time.Second)}
	var offsets []int64
	r := &agentRecording{start: start, emit: func(f farirecord.Frame) {
		offsets = append(offsets, f.At-start.UnixMilli())
	}}
	_, err := c.assembled(r)
	check(t, err)
	if !slices.Equal(offsets, []int64{0, 0, 7000}) {
		t.Fatalf("lost original timing across queue: %v", offsets)
	}
}

func TestReceiptTokens(t *testing.T) {
	question := "Why 🐳?"
	for _, tc := range []struct {
		format, text string
		want         []uint16
	}{
		{"text", question, encodeText(question)},
		{"tokens", " <00042><0> <65535>", []uint16{42, 0, 65535}},
		{"tokens", "<5", nil}, {"tokens", "<65536>", nil}, {"text", "", nil},
		{"text", "\xff", nil}, {"other", "foo", nil},
		{"text", strings.Repeat("x", fari.MaxTokensV1+1), nil},
	} {
		got, err := ReceiptTokens(tc.format, tc.text)
		if (err != nil) != (tc.want == nil) || !slices.Equal(got, tc.want) {
			t.Fatalf("receipt %q (%d bytes): %d symbols, %v", tc.format, len(tc.text), len(got), err)
		}
	}
}

// A live sink for a single call. Tests can inspect the first parts before
// Ada sends end, and check that no extra frames follow a failed reply.
func recordingAgent(t *testing.T) (Receiver, func(string) farirecord.Frame) {
	t.Helper()
	frames := make(chan farirecord.Frame, 32)
	receiver := WithAgentRecording(Agents{noFallback(t)}, func(ctx context.Context, call string) func(farirecord.Frame) {
		context.AfterFunc(ctx, func() { close(frames) })
		return func(f farirecord.Frame) {
			if call == "" || f.Call != call || f.Op != "ada_agent" || f.ID == "" || f.Root == "" || f.At <= 0 {
				t.Error("missing agent call binding or receipt")
			}
			frames <- f
		}
	})
	return receiver, func(kind string) farirecord.Frame {
		t.Helper()
		select {
		case f, ok := <-frames:
			if ok != (kind != "") || f.Kind != kind {
				t.Fatalf("expected recorded %q, got %q", kind, f.Kind)
			}
			return f
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out awaiting recorded %q", kind)
			return farirecord.Frame{}
		}
	}
}

func TestAgentRecordingLiveBothLedgers(t *testing.T) {
	receiver, next := recordingAgent(t)
	c := clientAt(t, runPair(t, receiver, nil))
	open := agentOpen("tokens", "text")
	ready := c.expect(t, open, "ready")
	teach, ack := next("teach"), next("echo")
	raw, err := json.Marshal(open)
	check(t, err)
	if teach.Call != ready.Call || teach.From != "ada" || teach.To != "gateway" || teach.Payload != string(raw) ||
		!slices.Equal(teach.Tokens, encodeText(string(raw))) || ack.ReplyTo != teach.ID || len(ack.Tokens) != 0 {
		t.Fatal("recording lost the signed handshake")
	}
	c.expect(t, part("<4"), "buffered")
	a := c.expect(t, part("2><0>"), "part")
	first := next("part")
	if first.ID != a.ID || first.Root != a.Root || first.ReplyTo != "" || !slices.Equal(first.Tokens, []uint16{42, 0}) {
		t.Fatal("first delivery was not available while streaming")
	}
	b := c.expect(t, part("<65535>"), "part")
	last := next("part")
	if last.ID != b.ID || last.Root != b.Root || last.ReplyTo != first.ID || !slices.Equal(last.Tokens, []uint16{65535}) {
		t.Fatal("last streamed part differs from its receipt")
	}
	end := c.expect(t, message{Type: "end"}, "end")
	ask := c.expect(t, message{}, "infer")
	terminal, request, which := next("end"), next("say"), next("which")
	if terminal.ID != end.ID || terminal.Root != end.Root || terminal.ReplyTo != b.ID || len(terminal.Tokens) != 0 ||
		request.From != "gateway" || request.To != "reader" || !slices.Equal(request.Tokens, []uint16{42, 0, 65535}) ||
		which.ID != ask.ID || which.Root != ask.Root || which.ReplyTo != end.ID || which.Payload != ask.Text ||
		!slices.Equal(which.Tokens, encodeText(ask.Text)) {
		t.Fatal("handset terminal, worker read, or request for inference differs")
	}
	const answer = "The value is 42. 🐳"
	reply := c.expect(t, message{Type: "answer", Text: answer}, "reply")
	clarify, worker, proof, sent := next("clarify"), next("refer"), next("echo"), next("refer")
	next("")
	meta := reply.Agent
	if meta == nil || meta.SwarmID == "" || request.AgentSwarm != meta.SwarmID || worker.AgentSwarm != meta.SwarmID ||
		request.ID != meta.RequestID || worker.ID != meta.ReplyID || worker.Root != meta.Root || worker.ReplyTo != request.ID ||
		worker.From != "reader" || worker.To != "gateway" || clarify.ReplyTo != ask.ID || proof.ReplyTo != clarify.ID ||
		sent.ReplyTo != end.ID || sent.ID != reply.ID || sent.Root != reply.Root || sent.Call != ready.Call {
		t.Fatal("recorded thread differs from the returned agent and handset receipts")
	}
	raw, err = json.Marshal(meta)
	check(t, err)
	if proof.Payload != string(raw) || !slices.Equal(proof.Tokens, encodeText(string(raw))) {
		t.Fatal("signed worker receipt was not preserved")
	}
	for _, f := range []farirecord.Frame{clarify, worker, sent} {
		if f.Payload != answer || !slices.Equal(f.Tokens, encodeText(answer)) {
			t.Fatal("reply changed between inference, worker and gateway")
		}
	}
	for _, f := range []farirecord.Frame{teach, first, last, terminal, clarify, ack, which, proof, sent} {
		if f.AgentSwarm != "" || f.Call != ready.Call || !((f.From == "ada" && f.To == "gateway") || (f.From == "gateway" && f.To == "ada")) {
			t.Fatal("handset receipt mislabeled as worker exchange")
		}
	}
}

func TestAgentRecordingRejectedAnswer(t *testing.T) {
	receiver, next := recordingAgent(t)
	c := clientAt(t, runPair(t, receiver, nil))
	agentQuestion(t, c, agentOpen("text", "tokens"), "What is six times seven?")
	c.expect(t, message{Type: "answer", Text: "<65536>"}, "error")
	for _, kind := range []string{"teach", "echo", "part", "end", "say", "which", ""} {
		next(kind)
	}
}

func TestAgentRecordingNoLateOptIn(t *testing.T) {
	var opens atomic.Int32
	receiver := WithAgentRecording(Agents{noFallback(t)}, func(context.Context, string) func(farirecord.Frame) {
		opens.Add(1)
		return nil
	})
	c := clientAt(t, runPair(t, receiver, nil))
	agentQuestion(t, c, agentOpen("text", "tokens"), "What is six times seven?")
	if opens.Load() != 1 {
		t.Fatal("expected recording decision at handshake")
	}
	reply := c.expect(t, message{Type: "answer", Text: "<42>"}, "reply")
	if opens.Load() != 1 || reply.Text != "<42>" {
		t.Fatal("a declined recording was retried or changed the agent answer")
	}
}
