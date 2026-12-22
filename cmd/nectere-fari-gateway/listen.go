//go:build unix && !google3

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farigateway"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/fidesjson"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

var (
	completionID = regexp.MustCompile(`^chatcmpl-[0-9a-f]{24}$`)
	swarmID      = regexp.MustCompile(`^swm-[0-9]{8}-[0-9]{6}-[0-9a-f]{8}$`)
	errStream    = errors.New("invalid or incomplete Ada agent stream")
	errRecorder  = errors.New("no active private Ada agent recording")
)

// A public receipt describes what Ada acknowledged. It cannot supply the
// signatures, intermediate frames or original handset timestamps.
type streamEvent struct {
	Object     string           `json:"object"`
	Completion string           `json:"completion_id"`
	Model      string           `json:"model"`
	Call       string           `json:"call"`
	ID         string           `json:"id"`
	Root       string           `json:"root"`
	Seq        int              `json:"seq"`
	Text       string           `json:"text,omitempty"`
	ReplyTo    string           `json:"reply_to,omitempty"`
	Finish     string           `json:"finish_reason,omitempty"`
	Agent      *streamAgent     `json:"agent,omitempty"`
	Inference  *streamInference `json:"agent_inference,omitempty"`
	Usage      json.RawMessage  `json:"usage,omitempty"`
}

type streamAgent struct {
	Swarm     string `json:"swarm_id"`
	Member    string `json:"member"`
	MemberID  string `json:"member_id"`
	RequestID string `json:"request_id"`
	ReplyID   string `json:"reply_id"`
	Root      string `json:"root"`
}

type streamInference struct {
	Completion string          `json:"completion_id"`
	Format     string          `json:"format"`
	Model      string          `json:"model"`
	Usage      json.RawMessage `json:"usage,omitempty"`
}

func (e streamEvent) agentReply(reply string) bool {
	a, i := e.Agent, e.Inference
	return e.Finish == "stop" && a != nil && i != nil && i.Model == e.Model && i.Format == reply &&
		completionID.MatchString(i.Completion) && i.Completion != e.Completion &&
		(reply == "text" && a.Member == "reader" || reply == "tokens" && a.Member == "calculator") &&
		swarmID.MatchString(a.Swarm) && receiptDigest.MatchString(a.MemberID) && receiptDigest.MatchString(a.Root) &&
		receiptDigest.MatchString(a.RequestID) && receiptDigest.MatchString(a.ReplyID) && a.RequestID != a.ReplyID
}

func listenStream(parent context.Context, in *os.File, format, reply string) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	defer cancel()
	p, err := recordpolicy.Load(recordpolicy.AdaAgents)
	if err != nil {
		return errRecorder
	}
	path, err := recordpolicy.AgentSocket(p)
	if err != nil {
		return errRecorder
	}
	// Connect once before reading. Never retry a missed call or attach its
	// tail to a later grant, including after the operator presses Stop.
	send := agentlisten.OpenStream(ctx, path)
	if send == nil {
		return errRecorder
	}
	stop := context.AfterFunc(ctx, func() { _ = in.Close() })
	defer stop()
	return readAdaStream(ctx, in, format, reply, send)
}

// Only the API's single-line data events, comments and explicit [DONE] are
// accepted. Admit each part live, withhold the final answer until [DONE],
// and leave an interrupted recording as a prefix of what actually arrived.
func readAdaStream(ctx context.Context, in io.Reader, format, reply string, send func(farirecord.Frame) bool) error {
	start := time.Now()
	input := &io.LimitedReader{R: in, N: 8 << 20}
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 4096), 512<<10)
	var data, call, completion, model, end string
	seen := make(map[string]bool)
	var answer *farirecord.Frame
	var done bool
	// The first two frames (teach/echo) are not part of the public feed.
	next, total := 3, 0
	for scan.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := scan.Text()
		if strings.HasPrefix(line, ":") {
			continue
		}
		if line != "" {
			if done || data != "" || !strings.HasPrefix(line, "data:") {
				return errStream
			}
			data = strings.TrimPrefix(line[5:], " ")
			if data == "" {
				return errStream
			}
			continue
		}
		if data == "" {
			continue
		}
		if data == "[DONE]" {
			if answer == nil {
				return errStream
			}
			if !send(*answer) {
				return errRecorder
			}
			done, data = true, ""
			continue
		}
		at := start.Add(time.Since(start)).UnixMilli()
		var e streamEvent
		if answer != nil || fidesjson.Decode([]byte(data), &e) != nil || e.Seq != next ||
			!receiptDigest.MatchString(e.ID) || !receiptDigest.MatchString(e.Root) ||
			seen[e.ID] || seen[e.Root] || e.ID == e.Root {
			return errStream
		}
		data = ""
		seen[e.ID], seen[e.Root] = true, true
		if call == "" {
			if !receiptDigest.MatchString(e.Call) || !completionID.MatchString(e.Completion) ||
				len(e.Model) == 0 || len(e.Model) > 256 || strings.ContainsAny(e.Model, " \t\r\n\x00") {
				return errStream
			}
			call, completion, model = e.Call, e.Completion, e.Model
		}
		if e.Call != call || e.Completion != completion || e.Model != model ||
			e.Object != "fari.reply" && (e.ReplyTo != "" || e.Finish != "" || e.Agent != nil || e.Inference != nil || e.Usage != nil) {
			return errStream
		}
		f := farirecord.Frame{Op: "ada_stream", From: "ada", To: "gateway", Call: call, At: at, ID: e.ID, Root: e.Root}
		encoding := format
		switch e.Object {
		case "fari.part":
			if end != "" || next-3 >= 4096 {
				return errStream
			}
			f.Kind = "part"
			next++
		case "fari.end":
			if end != "" || total == 0 || e.Text != "" && (format != "tokens" || strings.Trim(e.Text, " \t\r\n") != "") {
				return errStream
			}
			f.Kind, end = "end", e.ID
			next += 4 // which/clarify/echo are private to the gateway.
		case "fari.reply":
			if end == "" || e.ReplyTo != end || !e.agentReply(reply) {
				return errStream
			}
			f.Kind, f.ReplyTo, f.AgentSwarm = "refer", e.ReplyTo, e.Agent.Swarm
			f.From, f.To, encoding = e.Agent.Member, "ada", reply
		default:
			return errStream
		}
		if f.Kind != "end" {
			tokens, err := farigateway.ReceiptTokens(encoding, e.Text)
			if err != nil {
				return errStream
			}
			f.Tokens = tokens
			if encoding == "text" {
				f.Payload = e.Text
			}
		}
		if f.Kind == "refer" {
			answer = &f
			continue
		}
		total += len(f.Tokens)
		if total > fari.MaxStreamTokensV1 {
			return errStream
		}
		if !send(f) {
			return errRecorder
		}
	}
	if !done || input.N == 0 || scan.Err() != nil {
		return errStream
	}
	return nil
}
