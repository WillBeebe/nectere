package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/WillBeebe/nectere/internal/accordaction"
	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execagents"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	testSwarmID = "swm-act-1"
	testDest    = "ci"
	testTarget  = "repo/release-pipeline"
	testNowUTC  = "2026-12-15T12:00:00Z"
	testAgent   = "binding-actuation-executor"
)

var expectedCapabilities = []string{
	"verify_accord_bundle", "verify_winning_commitment", "idempotent_actuation",
	"fenced_external_effect", "offline_zero_private_key",
}

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

func check(t *testing.T, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

func must[T any](t *testing.T) func(T, error) T {
	t.Helper()
	return func(v T, err error) T { t.Helper(); check(t, err == nil, "%v", err); return v }
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	return must[[]byte](t)(json.Marshal(v))
}

func clearExecAuthEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{activeconv.EnvExecAuthEnvelope, activeconv.EnvExecSidecarURL, activeconv.EnvExecToken, activeconv.EnvExecSwarmID, activeconv.EnvExecMemberName, activeconv.EnvExecRole, activeconv.EnvExecPublicID, activeconv.EnvExecConvID, activeconv.EnvExecWorkspaceRoot} {
		t.Setenv(k, "")
	}
}

func runCLI(args []string, in string) (int, string, string) {
	var out, errBuf bytes.Buffer
	return run(args, strings.NewReader(in), &out, &errBuf), out.String(), errBuf.String()
}

func requireFrames(t *testing.T, raw string, want int) []execagents.OutgoingMessage {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if strings.TrimSpace(raw) == "" {
		lines = nil
	}
	check(t, len(lines) == want, "got %d frames, want %d:\n%s", len(lines), want, raw)
	out := make([]execagents.OutgoingMessage, len(lines))
	for i, line := range lines {
		check(t, json.Unmarshal([]byte(line), &out[i]) == nil, "invalid frame[%d]=%q", i, line)
	}
	return out
}

func decodeReceipt(t *testing.T, data any) execagents.ActuationReceipt {
	t.Helper()
	var r execagents.ActuationReceipt
	check(t, json.Unmarshal(mustJSON(t, data), &r) == nil, "decode receipt")
	return r
}

func authEnv(url, tok string) activeconv.ExecAuthEnvelope {
	return activeconv.ExecAuthEnvelope{SidecarURL: url, ExecToken: tok, SwarmID: testSwarmID, MemberName: "actuator-1", Role: "operator", PublicID: "pub-act-1"}
}

func buildAccord(t *testing.T) (nex.AccordBundle, string, string) {
	t.Helper()
	ids, pubs := make([]nex.Identity, 3), make([]nex.Public, 3)
	for i := range ids {
		ids[i] = must[nex.Identity](t)(nex.NewIdentity())
		pubs[i] = must[nex.Public](t)(ids[i].Public())
	}
	const scope = "accord/test"
	ac := must[*nex.Accord](t)(nex.NewAccord(nex.AccordSpec{
		Version: nex.AccordVersion, Nonce: "accord-act-1", Purpose: "Choose deploy option", Scope: scope,
		PolicyHash: nex.Hash("policy-1"), VoteByHeight: 10, ResolveByHeight: 20, MaxEvents: 16, Participants: pubs,
		Roles: []nex.AccordRoleGrant{
			{ID: "resolver", Actor: pubs[0].ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitResolve}, ExpiresAtHeight: 20, LimitsHash: nex.Hash("r")},
			{ID: "v1", Actor: pubs[1].ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 15, LimitsHash: nex.Hash("v1")},
			{ID: "v2", Actor: pubs[2].ID(), Scope: scope, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 15, LimitsHash: nex.Hash("v2")},
		},
		Options: []nex.AccordOption{
			{ID: "opt_a", Title: "Release", Binding: accordaction.ExternalBinding(testSwarmID, testDest, testTarget, map[string]any{"branch": "main"})},
			{ID: "opt_b", Title: "Hold", Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("opt_b"), ParametersHash: nex.Hash("params_b")}},
		},
		Rules: nex.DecisionRules{BallotPrivacy: nex.BallotPrivacyPublic, BallotMode: nex.BallotApproval, MinParticipationCount: 2, MinParticipationWeight: 2, MinApprovalCount: 2, MinApprovalWeight: 2, Veto: nex.VetoPolicy{Mode: nex.VetoDisabled}, TieBreak: nex.TieBreakDeadlock, RequireIndependentResolver: true},
	}))
	acID := ac.View().ID
	for i, g := range []string{"v1", "v2"} {
		cmd := nex.AccordCommand{RequestID: "vote-" + g, AccordID: acID, Head: ac.View().Head, Actor: pubs[i+1].ID(), GrantID: g, Scope: scope, Action: "vote", Height: uint64(i + 2), Vote: &nex.VotePayload{OptionID: "opt_a", Position: nex.BallotApprove, RationaleHash: nex.Hash("good")}}
		must[string](t)(ac.Apply(cmd, nex.Sign(ids[i+1], nex.AccordCommandDomain, cmd), cmd.Height))
	}
	res := nex.AccordCommand{RequestID: "res-1", AccordID: acID, Head: ac.View().Head, Actor: pubs[0].ID(), GrantID: "resolver", Scope: scope, Action: "resolve", Height: 11, Resolve: &nex.ResolvePayload{ReasonHash: nex.Hash("decided")}}
	must[string](t)(ac.Apply(res, nex.Sign(ids[0], nex.AccordCommandDomain, res), 11))
	return ac.Bundle(), acID, ac.View().Head
}

func TestRun_FlagsAndExitCodes(t *testing.T) {
	wantVer := "nectere-actuator " + activeconv.BinaryVersion + "\n"
	for _, tc := range []struct {
		args                []string
		wantCode            int
		wantOut, wantErrSub string
	}{
		{[]string{"--version"}, 0, wantVer, ""},
		{[]string{"-version"}, 0, wantVer, ""},
		{[]string{"--help"}, 0, "", "oneshot"},
		{[]string{"-h"}, 0, "", "oneshot"},
		{[]string{"-help"}, 0, "", "oneshot"},
		{[]string{"--bogus"}, 2, "", "flag provided but not defined"},
		{[]string{"--input"}, 2, "", "flag needs an argument"},
	} {
		code, out, errOut := runCLI(tc.args, "")
		check(t, code == tc.wantCode && out == tc.wantOut, "args=%v code=%d out=%q err=%q", tc.args, code, out, errOut)
		check(t, (tc.wantErrSub == "" && errOut == "") || (tc.wantErrSub != "" && strings.Contains(errOut, tc.wantErrSub)), "args=%v err=%q", tc.args, errOut)
	}
}

func TestRun_OneshotAndInput(t *testing.T) {
	clearExecAuthEnv(t)
	bundle, acID, acHead := buildAccord(t)
	dry := execagents.ActuatorPayload{Bundle: bundle, ExpectedAccordID: acID, ExpectedHead: acHead, ActionKind: "verify_only", DryRun: true, NowUTC: testNowUTC}
	dryJSON := mustJSON(t, dry)
	rawDry := string(mustJSON(t, execagents.IncomingMessage{Type: "turn", Payload: dryJSON}))
	rawImplicitTurn := string(mustJSON(t, struct {
		Payload json.RawMessage `json:"payload"`
	}{Payload: dryJSON}))

	c1, o1, e1 := runCLI([]string{"--oneshot"}, rawDry)
	c2, o2, e2 := runCLI([]string{"--oneshot"}, rawImplicitTurn)
	check(t, c1 == 0 && e1 == "" && c2 == 0 && e2 == "", "c1=%d e1=%q c2=%d e2=%q", c1, e1, c2, e2)
	f1, f2 := requireFrames(t, o1, 1)[0], requireFrames(t, o2, 1)[0]
	r1, r2 := decodeReceipt(t, f1.Data), decodeReceipt(t, f2.Data)
	check(t, f1.OK && f1.ZeroLLMTokens && f1.Agent == testAgent && f1.Type == "turn_result" && f1.Action == "verified_dry_run" &&
		r1.Status == "verified_dry_run" && r1.DryRun && r1.AccordID == acID && r1.AccordHead == acHead &&
		r1.WinningOptionID == "opt_a" && r1.ExecutedAtUTC == testNowUTC && r1.IdempotencyKey != "" && r1.ReceiptSHA256 != "" &&
		r1.IdempotencyKey == r2.IdempotencyKey && r1.ReceiptSHA256 == r2.ReceiptSHA256, "f1=%+v r1=%+v r2=%+v", f1, r1, r2)

	reqPath := filepath.Join(t.TempDir(), "req.json")
	check(t, os.WriteFile(reqPath, mustJSON(t, execagents.IncomingMessage{ID: "f1", Type: "turn", Payload: mustJSON(t, dry)}), 0o600) == nil, "write input")
	code, out, errOut := runCLI([]string{"--oneshot", "--input", reqPath}, "")
	f := requireFrames(t, out, 1)[0]
	check(t, code == 0 && errOut == "" && f.OK && f.ID == "f1" && f.Action == "verified_dry_run", "--input: code=%d f=%+v err=%q", code, f, errOut)

	code, out, _ = runCLI([]string{"--oneshot"}, `{"id":"p1","type":"ping"}`)
	f = requireFrames(t, out, 1)[0]
	check(t, code == 0 && f.OK && f.ZeroLLMTokens && f.ID == "p1" && f.Type == "pong" &&
		f.ProtocolVersion == execagents.ProtocolVersion && slices.Equal(f.Capabilities, expectedCapabilities), "ping=%+v", f)

	var ob, eb bytes.Buffer
	check(t, run([]string{"--oneshot", "--input", filepath.Join(t.TempDir(), "missing.json")}, strings.NewReader(""), &ob, &eb) == 1 && ob.Len() == 0 && strings.Contains(eb.String(), "read input:"), "missing err=%q", eb.String())
	eb.Reset()
	check(t, run([]string{"--oneshot"}, iotest.ErrReader(errors.New("stdin boom")), &ob, &eb) == 1 && ob.Len() == 0 && strings.Contains(eb.String(), "stdin boom"), "stdin err=%q", eb.String())

	mod := func(fn func(*execagents.ActuatorPayload)) string {
		p := dry
		fn(&p)
		return string(mustJSON(t, execagents.IncomingMessage{Type: "turn", Payload: mustJSON(t, p)}))
	}
	for _, tc := range []struct{ name, in string }{
		{"empty", ""}, {"malformed", "{bad"},
		{"no_id", mod(func(p *execagents.ActuatorPayload) { p.ExpectedAccordID = "" })},
		{"no_head", mod(func(p *execagents.ActuatorPayload) { p.ExpectedHead = "" })},
		{"bad_action", mod(func(p *execagents.ActuatorPayload) { p.ActionKind = "unknown_kind" })},
		{"bad_now", mod(func(p *execagents.ActuatorPayload) { p.NowUTC = "not-a-time" })},
	} {
		c, o, e := runCLI([]string{"--oneshot"}, tc.in)
		msg := requireFrames(t, o, 1)[0]
		check(t, c == 1 && e == "" && !msg.OK && msg.ZeroLLMTokens && msg.Type == "turn_result" && msg.Error != "", "%s: c=%d msg=%+v", tc.name, c, msg)
	}

	for _, kv := range [][2]string{{activeconv.EnvExecAuthEnvelope, "{bad"}, {activeconv.EnvExecSidecarURL, "http://127.0.0.1:19999"}} {
		t.Run(kv[0], func(t *testing.T) {
			t.Setenv(kv[0], kv[1])
			c, o, e := runCLI([]string{"--oneshot"}, rawDry)
			msg := requireFrames(t, o, 1)[0]
			check(t, c == 1 && e == "" && !msg.OK && msg.ZeroLLMTokens && msg.Type == "turn_result" && msg.Error != "", "c=%d msg=%+v", c, msg)
		})
	}
}

func TestRun_NDJSONSession(t *testing.T) {
	clearExecAuthEnv(t)
	bundle, acID, acHead := buildAccord(t)
	dry := mustJSON(t, execagents.ActuatorPayload{Bundle: bundle, ExpectedAccordID: acID, ExpectedHead: acHead, ActionKind: "verify_only", NowUTC: testNowUTC})
	badEnv := authEnv("https://remote.example.com", "tok-1")
	in := strings.Join([]string{
		`{"id":"1","type":"init"}`,
		string(mustJSON(t, execagents.IncomingMessage{ID: "2", Type: "init", ExecAuth: &badEnv})),
		`{"id":"3","type":"ping"}`, "   ", `{not-json`, `{"id":"4","type":"unknown_op"}`,
		`{"id":"5","type":"refresh_token"}`, `{"id":"6","type":"refresh_token","exec_token":"tok-2"}`,
		string(mustJSON(t, execagents.IncomingMessage{ID: "7", Type: "turn", Payload: dry})),
		`{"id":"8","type":"shutdown"}`, `{"id":"9","type":"ping"}`,
	}, "\n") + "\n"

	code, out, errOut := runCLI(nil, in)
	check(t, code == 0 && errOut == "", "code=%d err=%q", code, errOut)
	want := []struct {
		id, typ, action string
		ok              bool
	}{
		{"1", "init_ack", "", true}, {"2", "init_ack", "", false}, {"3", "pong", "", true},
		{"", "error", "", false}, {"4", "error", "", false}, {"5", "refresh_token_ack", "", false},
		{"6", "refresh_token_ack", "", true}, {"7", "turn_result", "verified_dry_run", true}, {"8", "shutdown_ack", "", true},
	}
	frames := requireFrames(t, out, len(want))
	for i, w := range want {
		f := frames[i]
		check(t, f.ZeroLLMTokens && f.ID == w.id && f.Type == w.typ && f.OK == w.ok && f.Action == w.action, "frame[%d]=%+v want %+v", i, f, w)
	}
	check(t, frames[0].ProtocolVersion == execagents.ProtocolVersion && slices.Equal(frames[0].Capabilities, expectedCapabilities), "init=%+v", frames[0])

	code, out, errOut = runCLI(nil, "")
	check(t, code == 0 && out == "" && errOut == "", "eof: code=%d out=%q err=%q", code, out, errOut)
	var ob, eb bytes.Buffer
	check(t, run(nil, strings.NewReader("{\"type\":\"ping\"}\n"), errWriter{errors.New("write boom")}, &eb) == 1 && strings.Contains(eb.String(), "write boom"), "stdout err=%q", eb.String())
	eb.Reset()
	check(t, run(nil, iotest.ErrReader(errors.New("read boom")), &ob, &eb) == 1 && strings.Contains(eb.String(), "read stdin:"), "stdin err=%q", eb.String())
}

func TestRun_LiveActuationIdempotencyAndErrors(t *testing.T) {
	clearExecAuthEnv(t)
	bundle, acID, acHead := buildAccord(t)
	var (
		mu                                sync.Mutex
		wantTok, respBody, seenTool, fail string
		respStatus                        = http.StatusOK
		hits                              atomic.Int32
	)
	reset := func(tok string, status int, body string) {
		mu.Lock()
		wantTok, respStatus, respBody, seenTool, fail = tok, status, body, "", ""
		mu.Unlock()
		hits.Store(0)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		mu.Lock()
		tok, status, body := wantTok, respStatus, respBody
		mu.Unlock()
		var req struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		argTok, ok := activeconv.ExtractAndStripExecToken(req.Arguments)
		if r.Method != http.MethodPost || r.URL.Path != "/api/mcp/call" ||
			r.Header.Get("Authorization") != "Bearer "+tok || r.Header.Get(execauth.HeaderExecToken) != tok || !ok || argTok != tok {
			mu.Lock()
			fail = fmt.Sprintf("bad auth/path: %s %s", r.Method, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		seenTool = req.Name
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	base := execagents.ActuatorPayload{
		SwarmID: testSwarmID, Bundle: bundle, ExpectedAccordID: acID, ExpectedHead: acHead,
		ActionKind: "external_effect", EffectType: testDest, Target: testTarget,
		Parameters: map[string]any{"branch": "main"}, NowUTC: testNowUTC,
	}
	initLine := func(tok string) string {
		e := authEnv(srv.URL, tok)
		return string(mustJSON(t, execagents.IncomingMessage{ID: "i", Type: "init", ExecAuth: &e}))
	}
	turnLine := func(p execagents.ActuatorPayload) string {
		return string(mustJSON(t, execagents.IncomingMessage{ID: "t", Type: "turn", Payload: mustJSON(t, p)}))
	}

	t.Run("execute_refresh_and_duplicate", func(t *testing.T) {
		reset("tok-2", http.StatusOK, `{"content":[{"type":"text","text":"effect-ok"}]}`)
		in := strings.Join([]string{initLine("tok-1"), `{"id":"rt","type":"refresh_token","exec_token":"tok-2"}`, turnLine(base), turnLine(base), `{"id":"sd","type":"shutdown"}`}, "\n") + "\n"
		code, out, errOut := runCLI(nil, in)
		check(t, code == 0 && errOut == "", "code=%d err=%q", code, errOut)
		fs := requireFrames(t, out, 5)
		r1, r2 := decodeReceipt(t, fs[2].Data), decodeReceipt(t, fs[3].Data)
		check(t, fs[2].OK && fs[2].Action == "executed" && fs[2].MCPCalls == 1 && r1.Status == "executed" && r1.MCPToolCalled == "nex_external_effect" && r1.MCPResultSummary == "effect-ok" && r1.ReceiptSHA256 != "", "t1=%+v r1=%+v", fs[2], r1)
		check(t, fs[3].OK && fs[3].Action == "duplicate_suppressed" && fs[3].MCPCalls == 0 && r2.Duplicate && r2.Status == "duplicate_suppressed" && r2.IdempotencyKey == r1.IdempotencyKey && r2.ReceiptSHA256 == r1.ReceiptSHA256, "t2=%+v r2=%+v", fs[3], r2)
		mu.Lock()
		gotTool, gotFail := seenTool, fail
		mu.Unlock()
		check(t, hits.Load() == 1 && gotTool == "nex_external_effect" && gotFail == "", "hits=%d tool=%q fail=%q", hits.Load(), gotTool, gotFail)
	})

	t.Run("oneshot_env_bootstrap", func(t *testing.T) {
		reset("tok-env", http.StatusOK, `{"content":[{"type":"text","text":"env-ok"}]}`)
		t.Setenv(activeconv.EnvExecAuthEnvelope, string(mustJSON(t, authEnv(srv.URL, "tok-env"))))
		c, o, _ := runCLI([]string{"--oneshot"}, turnLine(base))
		f := requireFrames(t, o, 1)[0]
		check(t, c == 0 && f.OK && f.Action == "executed" && f.MCPCalls == 1 && hits.Load() == 1, "f=%+v hits=%d", f, hits.Load())
	})

	for _, tc := range []struct {
		name, body, wantAction, wantErr string
		status, wantCalls               int
		withInit                        bool
		mutate                          func(*execagents.ActuatorPayload)
	}{
		{"no_init", `{}`, "fail_closed", "sidecar client unavailable", 200, 0, false, nil},
		{"http_500", "boom", "actuation_failed", "HTTP 500", 500, 1, true, nil},
		{"mcp_is_error", `{"isError":true,"content":[{"type":"text","text":"fenced"}]}`, "actuation_failed", "fenced", 200, 1, true, nil},
		{"bad_head", `{}`, "verification_failed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.ExpectedHead = "wrong" }},
		{"bad_policy", `{}`, "verification_failed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.ExpectedPolicyHash = "wrong" }},
		{"bad_params", `{}`, "fail_closed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.Parameters = map[string]any{"branch": "evil"} }},
		{"bad_effect", `{}`, "fail_closed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.EffectType = "deploy" }},
		{"bad_idem", `{}`, "fail_closed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.IdempotencyKey = "wrong" }},
		{"record_receipt", `{}`, "fail_closed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.RecordReceipt = true }},
		{"task_create", `{}`, "fail_closed", "", 200, 0, true, func(p *execagents.ActuatorPayload) { p.ActionKind = "task_create" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset("tok-1", tc.status, tc.body)
			p := base
			if tc.mutate != nil {
				tc.mutate(&p)
			}
			in, wantN := turnLine(p)+"\n", 1
			if tc.withInit {
				in, wantN = initLine("tok-1")+"\n"+in, 2
			}
			c, o, _ := runCLI(nil, in)
			f := requireFrames(t, o, wantN)[wantN-1]
			check(t, c == 0 && !f.OK && f.Action == tc.wantAction && f.MCPCalls == tc.wantCalls && strings.Contains(f.Error, tc.wantErr) && int(hits.Load()) == tc.wantCalls, "f=%+v hits=%d", f, hits.Load())
		})
	}
}

func TestRun_ConcurrentIsolatedOneshot(t *testing.T) {
	clearExecAuthEnv(t)
	bundle, acID, acHead := buildAccord(t)
	raw := string(mustJSON(t, execagents.IncomingMessage{Type: "turn", Payload: mustJSON(t, execagents.ActuatorPayload{Bundle: bundle, ExpectedAccordID: acID, ExpectedHead: acHead, ActionKind: "verify_only", NowUTC: testNowUTC})}))
	errs := make([]string, 8)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, out, errOut := runCLI([]string{"--oneshot"}, raw)
			var f execagents.OutgoingMessage
			if code != 0 || errOut != "" || json.Unmarshal([]byte(out), &f) != nil || !f.OK || f.Action != "verified_dry_run" {
				errs[i] = fmt.Sprintf("code=%d err=%q out=%q", code, errOut, out)
			}
		}()
	}
	wg.Wait()
	for i, e := range errs {
		check(t, e == "", "worker[%d]: %s", i, e)
	}
}
