// Command nectere-local-turn runs one signed cooperation task against loopback
// Ollama. Only the local inference response can supply the output artifact.
package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const maxEnvelope = 128 << 10

var (
	route       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_./:-]{0,127}$`)
	goal        = regexp.MustCompile(`^cooperate/v1 [a-f0-9]{64}$`)
	errInput    = errors.New("invalid local task")
	errResponse = errors.New("invalid or unfinished local response")
)

type task struct {
	Model, Prompt, Goal string
	Schema              map[string]any
}

type node struct {
	Model  string                     `json:"model_enum"`
	Status string                     `json:"status"`
	Output string                     `json:"output"`
	Final  *nexumledger.FinalizedNode `json:"finalized"`
}

type run struct {
	ID    string          `json:"run_id"`
	Nodes map[string]node `json:"nodes"`
}

func readTask(in io.Reader) (task, error) {
	var t task
	raw, err := io.ReadAll(io.LimitReader(in, maxEnvelope+1))
	if err != nil || len(raw) > maxEnvelope || !utf8.Valid(raw) {
		return t, errInput
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if k, e := d.Token(); e != nil || k != json.Delim('{') {
		return t, errInput
	}
	fields := map[string]any{"model": &t.Model, "prompt": &t.Prompt, "goal": &t.Goal, "schema": &t.Schema}
	for d.More() {
		key, e := d.Token()
		name, ok := key.(string)
		if e != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return t, errInput
		}
		delete(fields, name)
	}
	if k, e := d.Token(); e != nil || k != json.Delim('}') || len(fields) != 0 || d.Decode(new(any)) != io.EOF ||
		!route.MatchString(t.Model) || !goal.MatchString(t.Goal) || len(t.Schema) == 0 || strings.TrimSpace(t.Prompt) == "" || len(t.Prompt) > 44000 {
		return t, errInput
	}
	return t, nil
}

func (t task) acceptance() string {
	return fmt.Sprintf("local-turn/v1 %s %x", t.Model, sha256.Sum256([]byte(t.Prompt)))
}

func infer(t task, port int, transport http.RoundTripper) (string, error) {
	body := map[string]any{
		"model": t.Model, "format": t.Schema, "stream": false,
		"messages": []map[string]string{{"role": "user", "content": t.Prompt}},
		"options":  map[string]any{"num_ctx": 16384, "num_predict": 560, "temperature": 0.65},
	}
	if model, _, _ := strings.Cut(t.Model, ":"); model == "qwen3" {
		body["think"] = false
	}
	b, err := json.Marshal(body)
	if err != nil {
		return "", errInput
	}
	client := http.Client{
		Transport: transport, Timeout: 180 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	url := "http://127.0.0.1:" + strconv.Itoa(port) + "/api/chat"
	resp, err := client.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return "", errors.New("local inference unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", errors.New("local inference failed")
	}
	var reply struct {
		Model, Error string
		Done         bool
		DoneReason   string `json:"done_reason"`
		Message      struct {
			Role, Content string
			Tools         []json.RawMessage `json:"tool_calls"`
		}
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxEnvelope+1))
	if err != nil || len(raw) > maxEnvelope || !utf8.Valid(raw) || json.Unmarshal(raw, &reply) != nil ||
		reply.Error != "" || reply.Model != t.Model || !reply.Done || reply.DoneReason != "stop" ||
		reply.Message.Role != "assistant" || len(reply.Message.Tools) != 0 {
		return "", errResponse
	}
	// The caller independently checks the exact schema, bounds and eligibility
	// of each choice before it can be admitted by a home.
	answer := reply.Message.Content
	var obj map[string]json.RawMessage
	if len(answer) > 8192 || json.Unmarshal([]byte(answer), &obj) != nil || len(obj) == 0 {
		return "", errResponse
	}
	return answer, nil
}

func execute(in io.Reader, port int, transport http.RoundTripper) (*run, error) {
	if port < 1 || port > 65535 {
		return nil, errInput
	}
	t, err := readTask(in)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "nectere-turn-")
	if err != nil {
		return nil, errors.New("cannot initialize private run")
	}
	defer os.RemoveAll(dir)
	var nonce [16]byte
	rand.Read(nonce[:])
	id := "local-" + hex.EncodeToString(nonce[:])
	key := make([]byte, 32)
	rand.Read(key)
	defer clear(key)
	ledger, err := nexumledger.OpenRunLedger(dir, id, t.Goal, "loopback inference only", "one bounded JSON response", key)
	if err != nil {
		return nil, errors.New("cannot open run ledger")
	}
	defer ledger.Close()
	attempt, err := ledger.RegisterAndClaimTask("answer", t.Goal, t.acceptance(), nil, nil, 0)
	if err != nil {
		return nil, errors.New("cannot claim task")
	}
	answer, err := infer(t, port, transport)
	if err != nil {
		return nil, err
	}
	fin, err := ledger.CompleteAttempt(attempt, nex.TaskAccepted, answer, "Matched the requested local route and completed a bounded JSON object.", nil)
	if err != nil {
		return nil, errors.New("cannot finalize task")
	}
	var proof nex.TaskHandoffV3
	if json.Unmarshal(fin.HandoffJSON, &proof) != nil || proof.Task.Nonce != "answer" || proof.Task.Purpose != t.Goal ||
		proof.Task.AcceptanceHash != nex.Hash(t.acceptance()) || fin.Outcome != nex.TaskAccepted || fin.Slot != "output" {
		return nil, errors.New("incorrect task binding")
	}
	if _, err = nexumledger.VerifyUpstreamInput(*fin, "answer", answer); err != nil {
		return nil, errors.New("invalid task handoff")
	}
	return &run{ID: id, Nodes: map[string]node{"answer": {Model: t.Model, Status: "completed", Output: answer, Final: fin}}}, nil
}

func main() {
	fs := flag.NewFlagSet("nectere-local-turn", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	port := fs.Int("port", 11434, "loopback Ollama port")
	if fs.Parse(os.Args[1:]) != nil || fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "usage: nectere-local-turn [--port PORT]")
		os.Exit(2)
	}
	// A fresh transport ignores environment proxies.
	result, err := execute(os.Stdin, *port, &http.Transport{DisableKeepAlives: true, MaxResponseHeaderBytes: 64 << 10})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(result) != nil {
		os.Exit(1)
	}
}
