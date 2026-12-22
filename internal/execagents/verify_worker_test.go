package execagents

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"go/parser"
	"go/token"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
)

func TestVerifyWorkerEngine_ZeroOSExecImportAndMetadata(t *testing.T) {
	t.Parallel()
	eng := NewVerifyWorkerEngine()
	check(t, eng.Name() == "brokered-verify-worker", "name=%q", eng.Name())
	for _, capName := range []string{"brokered_verify_run", "zero_os_exec", "execution_receipt_verify", "nex_work_report", "hazard_advisory"} {
		check(t, slices.Contains(eng.Capabilities(), capName), "missing capability %q", capName)
	}
	parsed := mustParsedImports(t, "verify_worker.go")
	for _, imp := range parsed {
		check(t, imp != "os/exec", "verify_worker.go must NEVER import os/exec (found %q)", imp)
	}
}

func mustParsedImports(t *testing.T, path string) []string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse imports %s: %v", path, err)
	}
	out := make([]string, len(f.Imports))
	for i, imp := range f.Imports {
		out[i] = strings.Trim(imp.Path.Value, `"`)
	}
	return out
}

func TestVerifyWorkerEngine_LiveBuildBrokerSuccessAndNonZeroHazard(t *testing.T) {
	t.Parallel()
	wsDir := t.TempDir()
	var brokerRuns atomic.Int32
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "base123", strings.Repeat("a", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("b", 64), nil
		},
		Runner: func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			brokerRuns.Add(1)
			var outStr string
			exitCode := 0
			if slices.Contains(spec.Argv, "fail-pkg") {
				exitCode = 1
				outStr = "--- FAIL: TestBroken (0.01s)\nFAIL\n"
			} else {
				outStr = "ok  \tpkg/target\t0.02s\n"
			}
			sum := sha256.Sum256([]byte(outStr))
			return buildbroker.ExecOutput{
				ExitCode:     exitCode,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   outStr,
				StdoutBytes:  int64(len(outStr)),
				DurationMs:   15,
			}, nil
		},
	})
	check(t, err == nil, "NewBroker: %v", err)
	t.Cleanup(func() { _ = broker.Close() })

	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-vw-1", "verify-w1", "worker", "pub-vw-1")

	var mu sync.Mutex
	var mcpCalls []mockMCPCall
	var verifyReqs []map[string]any

	swarmPayload := map[string]any{
		"swarm": map[string]any{
			"swarm_id":       "swm-vw-1",
			"workspace_uris": []string{"file://" + wsDir},
			"tasks": map[string]any{
				"t_pass": map[string]any{
					"name":     "t_pass",
					"status":   "active",
					"assignee": "verify-w1",
					"purpose":  mustJSONString(t, map[string]any{"argv": []string{"go", "test", "./..."}, "env": map[string]string{"CGO_ENABLED": "0"}, "timeout_seconds": 45, "bypass_cache": true}),
				},
				"t_fail": map[string]any{
					"name":                "t_fail",
					"status":              "claimed",
					"assignee":            "other-w",
					"purpose":             "Run failing package verification",
					"acceptance_criteria": "```json\n{\"argv\":[\"go\",\"test\",\"fail-pkg\"],\"timeout\":\"20s\",\"workspace_dir\":\"" + strings.ReplaceAll(wsDir, `\`, `\\`) + "\"}\n```",
				},
			},
		},
	}
	swarmJSON, _ := json.Marshal(swarmPayload)

	srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		"/api/swarms/swm-vw-1": writeJSONHandler(string(swarmJSON)),
		"/api/verify/run": func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			verifyReqs = append(verifyReqs, body)
			mu.Unlock()

			rawBody, _ := json.Marshal(body)
			var req struct {
				WorkspaceDir   string            `json:"workspace_dir"`
				Argv           []string          `json:"argv"`
				Env            map[string]string `json:"env"`
				TimeoutSeconds int               `json:"timeout_seconds"`
				TimeoutMS      int64             `json:"timeout_ms"`
				BypassCache    bool              `json:"bypass_cache"`
			}
			_ = json.Unmarshal(rawBody, &req)
			res, rErr := broker.Run(r.Context(), buildbroker.RunRequest{
				WorkspaceDir: req.WorkspaceDir,
				Argv:         req.Argv,
				Env:          req.Env,
				Timeout:      time.Duration(req.TimeoutSeconds) * time.Second,
				BypassCache:  req.BypassCache,
			})
			if rErr != nil {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"` + rErr.Error() + `"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(res)
		},
		"/api/mcp/call": func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			mcpCalls = append(mcpCalls, mockMCPCall{Tool: body.Name, Args: body.Arguments})
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(MCPCallResult{Content: []MCPContentBlock{{Type: "text", Text: "ok"}}})
		},
	})

	auth := activeconv.ExecAuthEnvelope{SidecarURL: srv.URL, ExecToken: tok, SwarmID: "swm-vw-1", MemberName: "verify-w1", Role: "worker", PublicID: "pub-vw-1"}
	cli := must[*HTTPClient](t)(NewHTTPClient(auth))
	eng := NewVerifyWorkerEngine()

	// 1. Auto-discover leased task t_pass via MemberName, verify receipt via hex pubkey, report completed + park=true.
	pubHex := hex.EncodeToString(broker.PublicKey())
	respPass := mustTurn(t, eng, cli, auth, TurnRequest{
		Payload: mustJSON(t, VerifyWorkerPayload{BrokerPublicKey: pubHex}),
	})
	resPass := respPass.Data.(VerifyWorkerResult)
	check(t, respPass.Action == "completed" && resPass.TaskName == "t_pass" && resPass.Outcome == "completed" &&
		resPass.ExitCode == 0 && resPass.ReceiptVerified && !resPass.HazardEmitted &&
		resPass.WorkReported && resPass.Parked && respPass.MCPCalls == 1, "pass turn: resp=%+v res=%+v", respPass, resPass)

	mu.Lock()
	check(t, len(verifyReqs) == 1 && verifyReqs[0]["bypass_cache"] == true && verifyReqs[0]["timeout_seconds"] == float64(45), "verifyReq[0]=%#v", verifyReqs[0])
	check(t, len(mcpCalls) == 1 && mcpCalls[0].Tool == "nex_work_report", "expected only nex_work_report, got %#v", mcpCalls)
	wrArgs := mcpCalls[0].Args
	check(t, wrArgs["task_name"] == "t_pass" && wrArgs["slot"] == "output" && wrArgs["outcome"] == "completed" && wrArgs["park"] == true, "work_report args=%#v", wrArgs)
	addSlots, ok := wrArgs["additional_slots"].(map[string]any)
	check(t, ok && addSlots["execution_receipt"] != "", "missing execution_receipt slot: %#v", wrArgs["additional_slots"])
	var decReceipt buildbroker.ExecutionReceipt
	check(t, json.Unmarshal([]byte(addSlots["execution_receipt"].(string)), &decReceipt) == nil &&
		buildbroker.VerifyExecutionReceipt(decReceipt, broker.PublicKey()) == nil, "reported execution_receipt must verify offline")
	mu.Unlock()

	// 2. Explicit task_name=t_fail with base64 pubkey -> non-zero exit emits hazard BEFORE work_report(failed_safely, park=true).
	pubB64 := base64.StdEncoding.EncodeToString(broker.PublicKey())
	respFail := mustTurn(t, eng, cli, auth, TurnRequest{
		TaskName: "t_fail",
		Payload:  mustJSON(t, VerifyWorkerPayload{BrokerPublicKey: pubB64}),
	})
	resFail := respFail.Data.(VerifyWorkerResult)
	check(t, respFail.Action == "failed_safely" && resFail.Outcome == "failed_safely" &&
		resFail.ExitCode == 1 && resFail.ReceiptVerified && resFail.HazardEmitted &&
		resFail.WorkReported && resFail.Parked && respFail.MCPCalls == 2, "fail turn: resp=%+v res=%+v", respFail, resFail)

	mu.Lock()
	check(t, len(mcpCalls) == 3, "expected 3 total MCP calls, got %d", len(mcpCalls))
	check(t, mcpCalls[1].Tool == "nex_blackboard_put" && mcpCalls[1].Args["kind"] == "hazard", "expected hazard before work_report, got %#v", mcpCalls[1])
	check(t, mcpCalls[2].Tool == "nex_work_report" && mcpCalls[2].Args["outcome"] == "failed_safely" && mcpCalls[2].Args["park"] == true, "expected failed_safely work_report, got %#v", mcpCalls[2])
	check(t, brokerRuns.Load() == 2, "expected 2 broker executions, got %d", brokerRuns.Load())
	mu.Unlock()
}

func TestVerifyWorkerEngine_SpecDefectsReceiptTamperAndBroker400(t *testing.T) {
	t.Parallel()
	wsDir := t.TempDir()
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		TreeHashProvider:   func(context.Context, string) (string, string, error) { return "base", strings.Repeat("c", 64), nil },
		PkgClosureProvider: func(context.Context, string, []string) (string, error) { return strings.Repeat("d", 64), nil },
		Runner: func(context.Context, buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			sum := sha256.Sum256([]byte("ok\n"))
			return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "ok\n", StdoutBytes: 3, DurationMs: 5}, nil
		},
	})
	check(t, err == nil, "NewBroker: %v", err)
	t.Cleanup(func() { _ = broker.Close() })

	cases := []struct {
		name     string
		taskBody map[string]any
		wantSub  string
	}{
		{"missing_argv_prose", map[string]any{"name": "t_bad", "purpose": "Verify everything passes"}, "missing verification command spec"},
		{"malformed_json", map[string]any{"name": "t_bad", "purpose": `{"argv":["go"`}, "unparseable JSON spec"},
		{"non_array_argv", map[string]any{"name": "t_bad", "purpose": `{"argv":"go test"}`}, "invalid command argv"},
		{"empty_argv", map[string]any{"name": "t_bad", "purpose": `{"argv":[]}`}, "cannot be empty"},
		{"bad_env_type", map[string]any{"name": "t_bad", "purpose": `{"argv":["go","test"],"env":{"BAD":123}}`}, "invalid env"},
		{"negative_timeout", map[string]any{"name": "t_bad", "purpose": `{"argv":["go","test"],"timeout_seconds":-5}`}, "must be positive"},
		{"bad_timeout_str", map[string]any{"name": "t_bad", "purpose": `{"argv":["go","test"],"timeout":"not-a-dur"}`}, "invalid timeout duration"},
		{"bad_bypass_cache", map[string]any{"name": "t_bad", "purpose": `{"argv":["go","test"],"bypass_cache":"yes"}`}, "invalid boolean"},
		{"path_traversal_ws", map[string]any{"name": "t_bad", "purpose": `{"argv":["go","test"],"workspace_dir":"../../etc"}`}, "path traversal"},
	}

	eng := NewVerifyWorkerEngine()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cli := newMockVerifySidecar(t, wsDir, tc.taskBody, nil, nil)
			resp := mustTurn(t, eng, cli, activeconv.ExecAuthEnvelope{SwarmID: "swm-def", WorkspaceRoot: wsDir}, TurnRequest{TaskName: "t_bad"})
			res := resp.Data.(VerifyWorkerResult)
			check(t, resp.Action == "specification_defect_reported" && res.Outcome == "specification_defect_reported" &&
				res.WorkReported && res.Parked && strings.Contains(res.DefectReason, tc.wantSub),
				"%s: resp=%+v res=%+v", tc.name, resp, res)
			check(t, len(cli.mcpCalls) == 1 && cli.mcpCalls[0].Tool == "nex_work_report" &&
				cli.mcpCalls[0].Args["outcome"] == "specification_defect_reported" &&
				cli.mcpCalls[0].Args["park"] == true, "%s mcpCalls=%+v", tc.name, cli.mcpCalls)
		})
	}

	// BuildBroker HTTP 400 (disallowed command) -> specification_defect_reported.
	t.Run("broker_http_400", func(t *testing.T) {
		t.Parallel()
		cli := newMockVerifySidecar(t, wsDir, map[string]any{
			"name": "t_400", "purpose": `{"argv":["sh","-c","echo pwn"]}`,
		}, func(any) (*buildbroker.RunResult, error) {
			return nil, contextErrHTTP("execagents: POST /api/verify/run returned HTTP 400: buildbroker: disallowed command")
		}, nil)
		resp := mustTurn(t, eng, cli, activeconv.ExecAuthEnvelope{SwarmID: "swm-def", WorkspaceRoot: wsDir}, TurnRequest{TaskName: "t_400"})
		res := resp.Data.(VerifyWorkerResult)
		check(t, resp.Action == "specification_defect_reported" && res.Outcome == "specification_defect_reported" && res.WorkReported,
			"broker 400: resp=%+v res=%+v", resp, res)
	})

	// Tampered ExecutionReceipt signature when pubkey provided -> fail closed + emit hazard + NEVER report completed.
	t.Run("tampered_receipt_fails_closed", func(t *testing.T) {
		t.Parallel()
		realRes, rErr := broker.Run(context.Background(), buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
		})
		check(t, rErr == nil, "broker.Run: %v", rErr)
		tampered := realRes
		tampered.Receipt.StdoutTail = "TAMPERED"
		cli := newMockVerifySidecar(t, wsDir, map[string]any{
			"name": "t_tamper", "purpose": `{"argv":["go","test","./..."]}`,
		}, func(any) (*buildbroker.RunResult, error) {
			return &tampered, nil
		}, nil)
		resp, turnErr := eng.HandleTurn(context.Background(), cli, activeconv.ExecAuthEnvelope{SwarmID: "swm-def", WorkspaceRoot: wsDir}, TurnRequest{
			TaskName: "t_tamper",
			Payload:  mustJSON(t, VerifyWorkerPayload{BrokerPublicKey: hex.EncodeToString(broker.PublicKey())}),
		})
		check(t, turnErr != nil && resp.Action == "receipt_verification_failed", "expected receipt tamper failure, got resp=%+v err=%v", resp, turnErr)
		check(t, !slices.ContainsFunc(cli.mcpCalls, func(c mockMCPCall) bool { return c.Tool == "nex_work_report" }), "must NOT call nex_work_report on tampered receipt: %+v", cli.mcpCalls)
		check(t, slices.ContainsFunc(cli.mcpCalls, func(c mockMCPCall) bool { return c.Tool == "nex_blackboard_put" && c.Args["kind"] == "hazard" }), "expected hazard on tampered receipt: %+v", cli.mcpCalls)
	})
}

func TestVerifyWorkerEngine_ConcurrentRaceAndNDJSON(t *testing.T) {
	t.Parallel()
	wsDir := t.TempDir()
	eng := NewVerifyWorkerEngine()
	cli := newMockVerifySidecar(t, wsDir, map[string]any{
		"name":     "t_conc",
		"status":   "active",
		"assignee": "vw-conc",
		"argv":     []string{"go", "version"},
	}, func(any) (*buildbroker.RunResult, error) {
		return &buildbroker.RunResult{
			Receipt: buildbroker.ExecutionReceipt{
				CommandArgv:  []string{"go", "version"},
				ExitCode:     0,
				StdoutSHA256: strings.Repeat("e", 64),
				StdoutTail:   "go version go1.26.0 linux/amd64\n",
				DurationMs:   3,
			},
		}, nil
	}, nil)

	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := mustTurn(t, eng, cli, activeconv.ExecAuthEnvelope{SwarmID: "swm-def", MemberName: "vw-conc", WorkspaceRoot: wsDir}, TurnRequest{})
			check(t, resp.Action == "completed", "concurrent resp=%+v", resp)
		}()
	}
	wg.Wait()

	var ndOut bytes.Buffer
	r := NewRunner(eng).WithClientFactory(func(activeconv.ExecAuthEnvelope) (SidecarClient, error) { return cli, nil })
	frames := strings.Join([]string{
		`{"id":"1","type":"init","exec_auth":{"sidecar_url":"http://127.0.0.1:19999","exec_token":"nexexec1.test","swarm_id":"swm-def","member_name":"vw-conc","role":"worker","public_id":"pub-1"}}`,
		`{"id":"2","type":"turn","task_name":"t_conc"}`,
		`{"id":"3","type":"shutdown"}`,
	}, "\n") + "\n"
	check(t, r.Serve(context.Background(), strings.NewReader(frames), &ndOut) == nil, "Serve failed")
	lines := strings.Split(strings.TrimSpace(ndOut.String()), "\n")
	check(t, len(lines) == 3, "expected 3 NDJSON frames, got %d", len(lines))
	var turnOut OutgoingMessage
	check(t, json.Unmarshal([]byte(lines[1]), &turnOut) == nil && turnOut.OK && turnOut.ZeroLLMTokens && turnOut.Action == "completed", "NDJSON turnOut=%+v", turnOut)
}

type mockVerifySidecar struct {
	mockSidecarClient
	swarmJSON []byte
	postFn    func(body any) (*buildbroker.RunResult, error)
}

func newMockVerifySidecar(t *testing.T, wsDir string, taskBody map[string]any, postFn func(any) (*buildbroker.RunResult, error), mcpFn func(string, map[string]any) (*MCPCallResult, error)) *mockVerifySidecar {
	t.Helper()
	taskName, _ := taskBody["name"].(string)
	if taskName == "" {
		taskName = "t_bad"
	}
	raw, err := json.Marshal(map[string]any{
		"swarm": map[string]any{
			"swarm_id":       "swm-def",
			"workspace_uris": []string{wsDir},
			"tasks": map[string]any{
				taskName: taskBody,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &mockVerifySidecar{
		mockSidecarClient: mockSidecarClient{mcpHandler: mcpFn},
		swarmJSON:         raw,
		postFn:            postFn,
	}
}

func (m *mockVerifySidecar) GetJSON(_ context.Context, path string, out any) error {
	if strings.HasPrefix(path, "/api/swarms/") {
		return json.Unmarshal(m.swarmJSON, out)
	}
	return nil
}

func (m *mockVerifySidecar) PostJSON(_ context.Context, path string, body, out any) error {
	if path == "/api/verify/run" && m.postFn != nil {
		res, err := m.postFn(body)
		if err != nil {
			return err
		}
		if res != nil && out != nil {
			raw, _ := json.Marshal(res)
			return json.Unmarshal(raw, out)
		}
	}
	return nil
}

type staticStringErr string

func (e staticStringErr) Error() string { return string(e) }

func contextErrHTTP(msg string) error { return staticStringErr(msg) }

func mustJSONString(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
