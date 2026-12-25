package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	inboxRequestTimeout   = 30 * time.Second
	maxInboxResponseBytes = 16 << 20
)

type inboxDeps struct {
	loadRuntime func() (*mcp.RuntimeInfo, error)
	client      *http.Client
	baseURL     string
	token       string
}

func defaultInboxDeps() inboxDeps {
	return inboxDeps{
		loadRuntime: loadRuntime,
		client: &http.Client{
			Transport: dagHTTPTransport,
			Timeout:   inboxRequestTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

type inboxHTTPError struct {
	Status int
	Body   []byte
}

func (e *inboxHTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.Status, strings.TrimSpace(string(e.Body)))
}

func cmdInbox(args []string, out io.Writer) error {
	return runInboxWithDeps(args, out, defaultInboxDeps())
}

const inboxUsage = `usage:
  dag-ctl inbox list [--swarm <id>] [--status <status>] [--include-answered] [--json]
  dag-ctl inbox show <id> [--swarm <id>] [--json]
  dag-ctl inbox answer <id> --swarm <id> --revision <n> --answer <text> [--status answered|dismissed] [--request-id <id>] [--json]
  dag-ctl inbox invitations list|show|open|decide|continue`

func runInboxWithDeps(args []string, out io.Writer, deps inboxDeps) error {
	if out == nil {
		out = io.Discard
	}
	if len(args) == 0 {
		return errors.New(inboxUsage)
	}
	switch args[0] {
	case "list":
		return runInboxList(args[1:], out, deps)
	case "show":
		return runInboxShow(args[1:], out, deps)
	case "answer":
		return runInboxAnswer(args[1:], out, deps)
	case "invitations":
		return runInboxInvitations(args[1:], out, deps)
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(out, inboxUsage)
		return flag.ErrHelp
	default:
		return fmt.Errorf("unknown inbox subcommand %q (expected list, show, answer, or invitations)\n%s", args[0], inboxUsage)
	}
}

func (d inboxDeps) doRequest(ctx context.Context, method, pathAndQuery string, body any) ([]byte, error) {
	base := strings.TrimRight(strings.TrimSpace(d.baseURL), "/")
	token := strings.TrimSpace(d.token)
	if base == "" {
		loader := d.loadRuntime
		if loader == nil {
			loader = loadRuntime
		}
		rt, err := loader()
		if err != nil {
			return nil, err
		}
		base = fmt.Sprintf("http://127.0.0.1:%d", rt.Port)
		token = rt.Token
	}
	client := d.client
	if client == nil {
		client = defaultInboxDeps().client
	}
	var rdr io.Reader
	if body != nil {
		raw, isRaw := body.([]byte) // Sealed mail must arrive byte for byte.
		if !isRaw {
			var err error
			if raw, err = json.Marshal(body); err != nil {
				return nil, err
			}
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+pathAndQuery, rdr)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxInboxResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxInboxResponseBytes {
		return nil, errors.New("sidecar response exceeds 16 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &inboxHTTPError{Status: resp.StatusCode, Body: raw}
	}
	return raw, nil
}

func runInboxList(args []string, out io.Writer, deps inboxDeps) error {
	fs := flag.NewFlagSet("inbox list", flag.ContinueOnError)
	fs.SetOutput(out)
	swarmID := fs.String("swarm", "", "filter by swarm ID")
	status := fs.String("status", "", "filter by status (unresolved, answered, dismissed, superseded, all)")
	includeAnswered := fs.Bool("include-answered", false, "include resolved questions")
	asJSON := fs.Bool("json", false, "output JSON response")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional argument(s): %s", strings.Join(fs.Args(), " "))
	}
	q := url.Values{}
	if v := strings.TrimSpace(*swarmID); v != "" {
		q.Set("swarm_id", v)
	}
	if v := strings.TrimSpace(*status); v != "" {
		q.Set("status", v)
	}
	if *includeAnswered {
		q.Set("include_answered", "true")
	}
	path := "/api/inbox/questions"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	raw, err := deps.doRequest(context.Background(), http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(out, raw)
		return nil
	}
	var resp struct {
		Questions []swarm.UnifiedQuestion `json:"questions"`
		Count     int                     `json:"count"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode inbox list: %w", err)
	}
	if len(resp.Questions) == 0 {
		_, _ = fmt.Fprintln(out, "No matching inbox questions.")
		return nil
	}
	for _, item := range resp.Questions {
		_, _ = fmt.Fprintf(out, "%s  [%s]  swarm=%s  rev=%s  %s\n",
			item.QuestionID, item.Status, item.SwarmID, nonEmptyStr(item.Revision, "-"), shortStr(item.Summary, 100))
	}
	return nil
}

func runInboxShow(args []string, out io.Writer, deps inboxDeps) error {
	id, flagArgs := splitSwarmArgs(args, map[string]bool{"swarm": true})
	fs := flag.NewFlagSet("inbox show", flag.ContinueOnError)
	fs.SetOutput(out)
	swarmID := fs.String("swarm", "", "optional swarm ID to disambiguate")
	asJSON := fs.Bool("json", false, "output JSON response")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if id == "" && fs.NArg() > 0 {
		id = fs.Arg(0)
	} else if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional argument(s): %s", strings.Join(fs.Args(), " "))
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return errors.New("usage: dag-ctl inbox show <id> [--swarm <id>] [--json]")
	}
	path := "/api/inbox/questions/" + url.PathEscape(id)
	if v := strings.TrimSpace(*swarmID); v != "" {
		path += "?swarm_id=" + url.QueryEscape(v)
	}
	raw, err := deps.doRequest(context.Background(), http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(out, raw)
		return nil
	}
	var resp struct {
		Question swarm.UnifiedQuestion `json:"question"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode inbox question: %w", err)
	}
	q := resp.Question
	_, _ = fmt.Fprintf(out, "Question: %s\nSwarm:    %s (%s)\nStatus:   %s\nRevision: %s\nSource:   %s\nSummary:  %s\n",
		q.QuestionID, q.SwarmID, nonEmptyStr(q.SwarmTitle, "-"), q.Status, nonEmptyStr(q.Revision, "-"), nonEmptyStr(q.Source, "-"), q.Summary)
	if q.Prompt != "" {
		_, _ = fmt.Fprintf(out, "Prompt:   %s\n", q.Prompt)
	}
	if q.Answer != "" {
		_, _ = fmt.Fprintf(out, "Answer:   %s (by %s)\n", q.Answer, nonEmptyStr(q.AnsweredBy, "-"))
	}
	return nil
}

func runInboxAnswer(args []string, out io.Writer, deps inboxDeps) error {
	id, flagArgs := splitSwarmArgs(args, map[string]bool{
		"swarm":      true,
		"revision":   true,
		"answer":     true,
		"status":     true,
		"request-id": true,
	})
	fs := flag.NewFlagSet("inbox answer", flag.ContinueOnError)
	fs.SetOutput(out)
	swarmID := fs.String("swarm", "", "target swarm ID (required)")
	revision := fs.String("revision", "", "expected revision guard (required)")
	answer := fs.String("answer", "", "answer text (required unless --status dismissed)")
	status := fs.String("status", swarm.UnifiedQuestionStatusAnswered, "target status (answered or dismissed)")
	requestID := fs.String("request-id", "", "optional idempotency key")
	asJSON := fs.Bool("json", false, "output JSON response")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if id == "" && fs.NArg() > 0 {
		id = fs.Arg(0)
	} else if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional argument(s): %s", strings.Join(fs.Args(), " "))
	}
	id = strings.TrimSpace(id)
	sid := strings.TrimSpace(*swarmID)
	rev := strings.TrimSpace(*revision)
	ans := strings.TrimSpace(*answer)
	st := strings.ToLower(strings.TrimSpace(*status))
	if st == "" {
		st = swarm.UnifiedQuestionStatusAnswered
	}
	if id == "" {
		return errors.New("question id is required\nusage: dag-ctl inbox answer <id> --swarm <id> --revision <n> --answer <text> [--json]")
	}
	if sid == "" {
		return errors.New("--swarm is required")
	}
	if rev == "" {
		return errors.New("--revision is required")
	}
	if st != swarm.UnifiedQuestionStatusAnswered && st != swarm.UnifiedQuestionStatusDismissed {
		return fmt.Errorf("invalid --status %q (expected answered or dismissed)", st)
	}
	if st == swarm.UnifiedQuestionStatusAnswered && ans == "" {
		return errors.New("--answer is required")
	}
	reqID := strings.TrimSpace(*requestID)
	if reqID == "" {
		reqID = "cli:" + rand.Text()
	}
	payload := map[string]any{
		"swarm_id":          sid,
		"question_id":       id,
		"expected_revision": rev,
		"request_id":        reqID,
		"status":            st,
		"answer":            ans,
	}
	path := "/api/inbox/questions/" + url.PathEscape(id) + "/answer"
	raw, err := deps.doRequest(context.Background(), http.MethodPost, path, payload)
	if err != nil {
		var httpErr *inboxHTTPError
		if errors.As(err, &httpErr) && httpErr.Status == http.StatusConflict {
			var conflict struct {
				Error           string `json:"error"`
				AlreadyAnswered bool   `json:"already_answered"`
				CurrentRevision string `json:"current_revision"`
				CurrentStatus   string `json:"current_status"`
			}
			_ = json.Unmarshal(httpErr.Body, &conflict)
			msg := nonEmptyStr(conflict.Error, strings.TrimSpace(string(httpErr.Body)))
			if conflict.CurrentRevision != "" || conflict.CurrentStatus != "" {
				return fmt.Errorf("revision conflict (HTTP 409): %s (current_status=%s, current_revision=%s); run `dag-ctl inbox show %s --swarm %s` to inspect latest state",
					msg, nonEmptyStr(conflict.CurrentStatus, "unknown"), nonEmptyStr(conflict.CurrentRevision, "unknown"), id, sid)
			}
			return fmt.Errorf("revision conflict (HTTP 409): %s; run `dag-ctl inbox show %s --swarm %s` to inspect latest state", msg, id, sid)
		}
		return err
	}
	if *asJSON {
		writePrettyJSON(out, raw)
		return nil
	}
	var res swarm.AnswerQuestionAndWeaveResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("decode inbox answer result: %w", err)
	}
	_, _ = fmt.Fprintf(out, "Updated %s (%s): status=%s rev=%s by=%s\n",
		res.Question.QuestionID, res.Question.SwarmID, res.Question.Status, nonEmptyStr(res.Question.Revision, "-"), nonEmptyStr(res.Question.AnsweredBy, "-"))
	if res.IdempotentReplay {
		_, _ = fmt.Fprintln(out, "Note: idempotent replay (already applied).")
	}
	return nil
}
