//go:build !google3

package farigateway

import (
	"context"
	"io"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

func agentOpen(input, output string) message {
	open := openMsg(input)
	open.Model, open.Reply = "glm-5.3-flash", output
	return open
}

func noFallback(t *testing.T) testReceiver {
	return func(context.Context, Request) (string, error) {
		t.Error("agent call reached the ordinary receiver")
		return "", errInvalid
	}
}

func agentQuestion(t *testing.T, c *client, open message, input string) (event, event) {
	t.Helper()
	ready := c.expect(t, open, "ready")
	p := c.expect(t, part(input), "part")
	end := c.expect(t, message{Type: "end"}, "end")
	ask := c.expect(t, message{}, "infer")
	if ready.Call == "" || p.Call != ready.Call || end.Call != ready.Call || ask.Call != ready.Call ||
		end.Seq != p.Seq+1 || ask.Seq != end.Seq+1 || ask.ReplyTo != end.ID || ask.Agent != nil {
		t.Fatal("inference request does not cite the completed message")
	}
	if !strings.Contains(ask.Text, agentName(open.Reply)) || strings.Contains(ask.Text, input) {
		t.Fatal("expected a worker brief independent of the message")
	}
	return end, ask
}

func TestAgentRoundTrip(t *testing.T) {
	socket := runPair(t, Agents{noFallback(t)}, nil)
	hexID := regexp.MustCompile("^[a-f0-9]{64}$")
	swarmID := regexp.MustCompile("^swm-[0-9]{8}-[0-9]{6}-[a-f0-9]{8}$")
	seen := make(map[string]bool)
	for _, tc := range []struct {
		open                        message
		input, answer, want, member string
	}{
		{agentOpen("text", "tokens"), "What is six times seven?", " <0042>\n<0> <65535>", "<42><0><65535>", "calculator"},
		{agentOpen("tokens", "text"), "<42><0><65535>", "The first value is 42. 🐳", "The first value is 42. 🐳", "reader"},
	} {
		c := clientAt(t, socket)
		end, ask := agentQuestion(t, c, tc.open, tc.input)
		reply := c.expect(t, message{Type: "answer", Text: tc.answer}, "reply")
		if reply.Call != end.Call || reply.ReplyTo != end.ID || reply.Text != tc.want || reply.Seq != ask.Seq+3 {
			t.Fatal("agent answer did not survive the signed clarification and reply")
		}
		a := reply.Agent
		if a == nil || a.Member != tc.member || !swarmID.MatchString(a.SwarmID) || seen[a.SwarmID] {
			t.Fatalf("unexpected worker receipt: %+v", a)
		}
		seen[a.SwarmID] = true
		for _, id := range []string{a.MemberID, a.RequestID, a.ReplyID, a.Root, end.Call, end.ID, end.Root, ask.ID, ask.Root, reply.ID, reply.Root} {
			if !hexID.MatchString(id) || seen[id] {
				t.Fatalf("malformed or reused identity, root or frame ID: %q", id)
			}
			seen[id] = true
		}
		if err := c.in.Decode(new(event)); err != io.EOF {
			t.Fatal("expected exactly one answer and EOF", err)
		}
	}
}

func TestAgentsOrdinaryCall(t *testing.T) {
	fallback := testReceiver(func(_ context.Context, req Request) (string, error) {
		if req.Format != "text" || len(req.Tokens) != 5 {
			t.Error("ordinary delivery changed")
		}
		return "ordinary response", nil
	})
	receiver := WithAgentRecording(Agents{fallback}, func(context.Context, string) func(farirecord.Frame) {
		t.Error("ordinary receipt opened a private agent recording")
		return nil
	})
	c := clientAt(t, runPair(t, receiver, nil))
	c.expect(t, openMsg("text"), "ready")
	c.expect(t, part("hello"), "part")
	end := c.expect(t, message{Type: "end"}, "end")
	reply := c.expect(t, message{}, "reply")
	if reply.Agent != nil || reply.Text != "ordinary response" || reply.ReplyTo != end.ID || reply.Seq != end.Seq+1 {
		t.Fatal("ordinary request unexpectedly entered agent mode")
	}
}

func TestAgentRequiresExplicitSupport(t *testing.T) {
	c := clientAt(t, runPair(t, noFallback(t), nil))
	c.expect(t, agentOpen("text", "tokens"), "error")

	socket := runPair(t, Agents{noFallback(t)}, nil)
	c = clientAt(t, socket)
	if e := c.expect(t, agentOpen("text", "choose-another-peer"), "error"); e.Code != "invalid_request" {
		t.Fatal(e)
	}
	if err := c.in.Decode(new(event)); err != io.EOF {
		t.Fatal("expected closed connection", err)
	}
	c = clientAt(t, socket)
	c.expect(t, openMsg("text"), "ready")
	p := part("late opt-in")
	p.Reply = "text"
	if e := c.expect(t, p, "error"); e.Code != "invalid_request" {
		t.Fatal(e)
	}
}

func TestAgentRejectsMalformedAnswers(t *testing.T) {
	socket := runPair(t, Agents{noFallback(t)}, nil)
	for _, tc := range []struct {
		format string
		answer message
		code   string
	}{
		{"text", message{Type: "answer", Text: "   "}, "invalid_request"},
		{"text", message{Type: "answer", Text: "ok", Model: "other"}, "invalid_request"},
		{"text", message{Type: "part", Text: "not an answer"}, "invalid_request"},
		{"text", message{Type: "answer", Text: strings.Repeat("x", fari.MaxTokensV1+1)}, "invalid_tokens"},
		{"tokens", message{Type: "answer", Text: "<65536>"}, "invalid_tokens"},
		{"tokens", message{Type: "answer", Text: "<1><2"}, "invalid_tokens"},
		{"tokens", message{Type: "answer", Text: "<42> extra"}, "invalid_tokens"},
		{"tokens", message{Type: "answer", Text: strings.Repeat("<0>", fari.MaxTokensV1+1)}, "invalid_tokens"},
	} {
		c := clientAt(t, socket)
		agentQuestion(t, c, agentOpen("text", tc.format), "What is six times seven?")
		if e := c.expect(t, tc.answer, "error"); e.Code != tc.code || e.Agent != nil {
			t.Fatalf("unexpected answer status: %+v", e)
		}
		if err := c.in.Decode(new(event)); err != io.EOF {
			t.Fatal("expected a terminal error", err)
		}
	}
}

func TestAgentDisconnectReleasesCall(t *testing.T) {
	socket := runPair(t, Agents{noFallback(t)}, nil)
	c := clientAt(t, socket)
	old, _ := agentQuestion(t, c, agentOpen("text", "tokens"), "What is six times seven?")
	check(t, c.Close())

	// The single handset can briefly be busy while the canceled call drains.
	// A subsequent call must not consume any old worker state.
	deadline := time.Now().Add(5 * time.Second)
	for {
		c = clientAt(t, socket)
		writeErr := c.out.Encode(agentOpen("text", "text"))
		var e event
		check(t, c.in.Decode(&e))
		if e.Type == "error" && e.Code == "busy" && time.Now().Before(deadline) {
			c.Close()
			time.Sleep(10 * time.Millisecond)
			continue
		}
		check(t, writeErr)
		if e.Type != "ready" || e.Call == old.Call {
			t.Fatalf("gateway did not recover from a canceled inference: %+v", e)
		}
		break
	}
	c.expect(t, part("Try again"), "part")
	end := c.expect(t, message{Type: "end"}, "end")
	c.expect(t, message{}, "infer")
	reply := c.expect(t, message{Type: "answer", Text: "new message"}, "reply")
	if reply.Call != end.Call || reply.ReplyTo != end.ID || reply.Agent == nil || reply.Agent.Member != "reader" || reply.Text != "new message" {
		t.Fatal("new worker did not reply to the new request")
	}
}
