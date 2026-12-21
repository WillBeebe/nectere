//go:build unix && !google3

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

func adaReceipts(format, reply string) []streamEvent {
	event := func(object string, seq int) streamEvent {
		return streamEvent{
			Object: object, Completion: "chatcmpl-1234567890abcdef12345678", Model: "fixture",
			Call: strings.Repeat("a", 64), Seq: seq, ID: fmt.Sprintf("%064x", seq), Root: fmt.Sprintf("%064x", 100+seq),
		}
	}
	part, end, answer := event("fari.part", 3), event("fari.end", 4), event("fari.reply", 8)
	part.Text = "é?"
	if format == "tokens" {
		part.Text, end.Text = "\t<0> <65535>", "\n"
	}
	answer.ReplyTo, answer.Finish = end.ID, "stop"
	answer.Agent = &streamAgent{
		Swarm: "swm-20261217-230309-8378686d", Member: "reader", MemberID: strings.Repeat("b", 64),
		RequestID: strings.Repeat("c", 64), ReplyID: strings.Repeat("d", 64), Root: strings.Repeat("e", 64),
	}
	answer.Usage = json.RawMessage(`{"prompt_tokens":23}`)
	answer.Inference = &streamInference{Completion: "chatcmpl-abcdef1234567890abcdef12", Model: answer.Model, Format: reply, Usage: answer.Usage}
	answer.Text = "ok"
	if reply == "tokens" {
		answer.Text, answer.Agent.Member = "<001><42>", "calculator"
	}
	return []streamEvent{part, end, answer}
}

func sse(t *testing.T, events []streamEvent) string {
	t.Helper()
	var b strings.Builder
	for _, e := range events {
		raw, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, ": keepalive\r\n\r\ndata: %s\r\n\r\n", raw)
	}
	return b.String()
}

func TestListenLiveCallerReceipts(t *testing.T) {
	_, path := privateAdaPolicy(t)
	if err := listenStream(t.Context(), nil, "text", "text"); !errors.Is(err, errRecorder) {
		t.Fatal("read stdin without a live listener")
	}
	frames := make(chan farirecord.Frame, 3)
	l, err := agentlisten.Listen(path, func(f farirecord.Frame) { frames <- f })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for _, format := range []string{"text", "tokens"} {
		for _, reply := range []string{"text", "tokens"} {
			t.Run(format+"-"+reply, func(t *testing.T) {
				in, w, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				defer in.Close()
				defer w.Close()
				done := make(chan error, 1)
				go func() { done <- listenStream(t.Context(), in, format, reply) }()
				events := adaReceipts(format, reply)
				received := make([]farirecord.Frame, len(events))
				before := time.Now().UnixMilli()
				for i, e := range events {
					data := sse(t, events[i:i+1])
					if i == 2 {
						data += "data: [DONE]\n\n"
					}
					if _, err := w.WriteString(data); err != nil {
						t.Fatal(err)
					}
					// Require delivery before the next receipt or EOF.
					select {
					case f := <-frames:
						if f.Op != "ada_stream" || f.Call != e.Call || f.ID != e.ID || f.Root != e.Root ||
							f.ReplyTo != e.ReplyTo || f.At < before || f.Kind != []string{"part", "end", "refer"}[i] {
							t.Fatal("changed receipt provenance, order or time")
						}
						received[i], before = f, f.At
					case err := <-done:
						t.Fatalf("early stream stop: %v", err)
					case <-time.After(3 * time.Second):
						t.Fatal("no live event")
					}
				}
				w.Close()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				part, end, answer := received[0], received[1], received[2]
				if part.From != "ada" || part.To != "gateway" || end.Payload != "" || len(end.Tokens) != 0 ||
					answer.From != events[2].Agent.Member || answer.To != "ada" || answer.AgentSwarm != events[2].Agent.Swarm {
					t.Fatal("misattributed dialogue")
				}
				if format == "text" && (part.Payload != "é?" || !slices.Equal(part.Tokens, []uint16{0xfdc3, 0xfda9, 0xfd3f})) ||
					format == "tokens" && (part.Payload != "" || !slices.Equal(part.Tokens, []uint16{0, 65535})) ||
					reply == "text" && (answer.Payload != "ok" || !slices.Equal(answer.Tokens, []uint16{0xfd6f, 0xfd6b})) ||
					reply == "tokens" && (answer.Payload != "" || !slices.Equal(answer.Tokens, []uint16{1, 42})) {
					t.Fatal("symbol encoding changed")
				}
			})
		}
	}
}

func TestListenRejectsUnboundOrIncompleteStreams(t *testing.T) {
	for _, args := range [][]string{{"listen"}, {"listen", "-reply", "none"}, {"listen", "-format", "auto", "-reply", "text"}} {
		if run(t.Context(), args) == nil {
			t.Fatal("accepted an implicit or unknown format")
		}
	}
	for name, change := range map[string]func([]streamEvent){
		"first-seq":        func(e []streamEvent) { e[0].Seq++ },
		"gap":              func(e []streamEvent) { e[1].Seq++ },
		"reply-gap":        func(e []streamEvent) { e[2].Seq-- },
		"duplicate":        func(e []streamEvent) { e[1].ID = e[0].ID },
		"root":             func(e []streamEvent) { e[1].Root = "secret" },
		"call":             func(e []streamEvent) { e[1].Call = strings.Repeat("b", 64) },
		"model":            func(e []streamEvent) { e[1].Model = "other" },
		"completion":       func(e []streamEvent) { e[1].Completion = e[2].Inference.Completion },
		"bad-end":          func(e []streamEvent) { e[1].Text = "<1>" },
		"no-end":           func(e []streamEvent) { e[1].Object, e[1].Text = "fari.part", "<1>" },
		"mismatch":         func(e []streamEvent) { e[2].ReplyTo = e[0].ID },
		"ordinary-receipt": func(e []streamEvent) { e[2].Agent, e[2].Inference = nil, nil },
		"swarm":            func(e []streamEvent) { e[2].Agent.Swarm = "secret" },
		"role":             func(e []streamEvent) { e[2].Agent.Member = "reader" },
		"inference":        func(e []streamEvent) { e[2].Inference.Completion = e[2].Completion },
		"reply-type":       func(e []streamEvent) { e[2].Inference.Format = "text" },
		"truncated":        func(e []streamEvent) { e[2].Finish = "length" },
		"empty":            func(e []streamEvent) { e[0].Text = "" },
		"invalid":          func(e []streamEvent) { e[0].Text = "<65536>" },
		"split":            func(e []streamEvent) { e[0].Text = "<1><1" },
		"oversized":        func(e []streamEvent) { e[0].Text = strings.Repeat("<1>", fari.MaxTokensV1+1) },
		"not-glyphs":       func(e []streamEvent) { e[2].Text = "secret" },
	} {
		t.Run(name, func(t *testing.T) {
			events := adaReceipts("tokens", "tokens")
			change(events)
			checkBadSSE(t, sse(t, events)+"data: [DONE]\n\n")
		})
	}
	valid := sse(t, adaReceipts("tokens", "tokens"))
	for _, raw := range []string{
		valid, valid + "data: [DONE]\n", valid + valid + "data: [DONE]\n\n",
		valid + "data: " + `{"object":"fari.error","code":"failed"}` + "\n\ndata: [DONE]\n\n",
		strings.Replace(valid, `"seq":3`, `"seq":3,"Seq":3`, 1) + "data: [DONE]\n\n",
		"data: " + strings.Repeat("secret", 100000) + "\n\n",
	} {
		checkBadSSE(t, raw)
	}
	count := 0
	err := readAdaStream(t.Context(), strings.NewReader(valid+"data: [DONE]\n\n"), "tokens", "tokens", func(f farirecord.Frame) bool {
		count++
		return false
	})
	if !errors.Is(err, errRecorder) || count != 1 {
		t.Fatal("retried an interrupted listener")
	}
}

func checkBadSSE(t *testing.T, raw string) {
	t.Helper()
	err := readAdaStream(t.Context(), strings.NewReader(raw), "tokens", "tokens", func(f farirecord.Frame) bool {
		if f.Kind == "refer" {
			t.Fatal("published an unbound or incomplete answer")
		}
		return true
	})
	if !errors.Is(err, errStream) || strings.Contains(err.Error(), "secret") {
		t.Fatal("invalid stream must fail privately")
	}
}
