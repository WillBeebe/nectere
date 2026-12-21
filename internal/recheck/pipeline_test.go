package recheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testSHA256(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func signedRun(t *testing.T, runID, nodeID string) runEnvelope {
	t.Helper()
	dir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := nexumledger.OpenRunLedger(dir, runID, "Test recheck", "Bound only", "Verify", key)
	if err != nil {
		t.Fatal(err)
	}
	a, err := l.RegisterAndClaimTask(nodeID, "verify evidence", "verified", nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	const output = "accepted-node-output"
	f, err := l.CompleteAttempt(a, nex.TaskAccepted, output, "Verified", nil)
	if err != nil {
		t.Fatal(err)
	}
	n := &engine.NodeRunState{
		ID: nodeID, Status: engine.NodeStatusCompleted, Outcome: string(nex.TaskAccepted),
		NexumTaskID: f.TaskID, NexumProtocolID: f.ProtocolID, NexumHead: f.Head, Finalized: f, Output: output, HandoffDigest: f.Digest,
	}
	return runEnvelope{Run: &runSnapshot{RunID: runID, Status: engine.RunStatusCompleted, Nodes: map[string]*engine.NodeRunState{nodeID: n}}}
}

func TestRejectTamperedHandoff(t *testing.T) {
	for name, tamper := range map[string]func(*engine.NodeRunState){
		"output":    func(n *engine.NodeRunState) { n.Output += "!" },
		"signature": func(n *engine.NodeRunState) { n.Finalized.HandoffJSON[0] ^= 1 },
		"task":      func(n *engine.NodeRunState) { n.NexumTaskID = "another-task" },
		"result":    func(n *engine.NodeRunState) { n.Finalized.Result.Lease.Generation++ },
		"missing":   func(n *engine.NodeRunState) { n.Finalized = nil },
	} {
		t.Run(name, func(t *testing.T) {
			env := signedRun(t, "run-1", "verify")
			tamper(env.Run.Nodes["verify"])
			req := func(context.Context, string, string, any) ([]byte, error) { return json.Marshal(env) }
			receipt, err := PipelineExecutor(req, time.Millisecond)(t.Context(), "build", Binding{PipelineID: "build", Node: "verify"})
			if err == nil || receipt.RunID != "run-1" || receipt.Digest != "" {
				t.Fatalf("accepted tampering: %+v, %v", receipt, err)
			}
		})
	}
}

func TestPipelineExecutorWireShapeAndAcceptedDigest(t *testing.T) {
	wantDigest := testSHA256("accepted-node-output")
	wantRunID := "dag-20261213-165032-deadbeef"

	type recordedCall struct {
		method string
		path   string
		body   []byte
		hasNil bool
	}

	t.Run("pipeline_id with inputs and workspace_uris polls to completed", func(t *testing.T) {
		var calls []recordedCall
		pollStep := 0

		req := func(_ context.Context, method, path string, body any) ([]byte, error) {
			rec := recordedCall{method: method, path: path, hasNil: body == nil}
			if body != nil {
				b, err := json.Marshal(body)
				if err != nil {
					t.Fatalf("marshal request body: %v", err)
				}
				rec.body = b
			}
			calls = append(calls, rec)

			if method == http.MethodPost {
				return []byte(`{"run":{"run_id":"` + wantRunID + `","status":"pending","nodes":{"verify":{"id":"verify","status":"pending"}}}}`), nil
			}
			pollStep++
			switch pollStep {
			case 1:
				return []byte(`{"run":{"run_id":"` + wantRunID + `","status":"running","nodes":{"verify":{"id":"verify","status":"running"}}}}`), nil
			case 2:
				return json.Marshal(signedRun(t, wantRunID, "verify"))
			default:
				t.Fatalf("unexpected extra poll #%d", pollStep)
				return nil, nil
			}
		}

		inputs := map[string]string{"env": "prod", "target": "rbac"}
		ws := []string{"file:///workspace/repo"}
		exec := PipelineExecutor(req, time.Millisecond)
		receipt, err := exec(context.Background(), "claim-rbac", Binding{
			PipelineID:    "audit-rbac",
			Node:          "verify",
			Inputs:        inputs,
			WorkspaceURIs: ws,
			TTL:           "24h",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if receipt.RunID != wantRunID || receipt.Digest != wantDigest {
			t.Fatalf("got receipt %+v, want RunID=%q Digest=%q", receipt, wantRunID, wantDigest)
		}

		if len(calls) != 3 {
			t.Fatalf("expected 3 calls (1 POST + 2 GET), got %d", len(calls))
		}
		if calls[0].method != http.MethodPost || calls[0].path != "/api/runs" || calls[0].hasNil {
			t.Fatalf("unexpected start call: %+v", calls[0])
		}

		var wire map[string]any
		if err := json.Unmarshal(calls[0].body, &wire); err != nil {
			t.Fatalf("unmarshal start wire body: %v", err)
		}
		wantWire := map[string]any{
			"pipeline_id":    "audit-rbac",
			"inputs":         map[string]any{"env": "prod", "target": "rbac"},
			"workspace_uris": []any{"file:///workspace/repo"},
		}
		if !reflect.DeepEqual(wire, wantWire) {
			t.Fatalf("POST /api/runs wire shape = %#v, want %#v", wire, wantWire)
		}

		for i := 1; i < len(calls); i++ {
			if calls[i].method != http.MethodGet || calls[i].path != "/api/runs/"+wantRunID || !calls[i].hasNil {
				t.Fatalf("unexpected poll call #%d: %+v", i, calls[i])
			}
		}
	})

	t.Run("pipeline_path omits empty inputs and workspace_uris", func(t *testing.T) {
		var startBody []byte
		postCount := 0
		getCount := 0

		req := func(_ context.Context, method, path string, body any) ([]byte, error) {
			if method == http.MethodPost {
				postCount++
				b, err := json.Marshal(body)
				if err != nil {
					t.Fatalf("marshal body: %v", err)
				}
				startBody = b
				return json.Marshal(signedRun(t, "run-path-1", "check"))
			}
			getCount++
			t.Fatalf("unexpected GET %s when POST already returned completed", path)
			return nil, nil
		}

		exec := PipelineExecutor(req, 0) // also verifies non-positive poll fallback
		receipt, err := exec(context.Background(), "claim-1", Binding{
			PipelinePath: "/opt/pipelines/check.yaml",
			Node:         "check",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if receipt.RunID != "run-path-1" || receipt.Digest != wantDigest {
			t.Fatalf("got receipt %+v", receipt)
		}
		if postCount != 1 || getCount != 0 {
			t.Fatalf("postCount=%d getCount=%d, want 1 and 0", postCount, getCount)
		}

		var wire map[string]any
		if err := json.Unmarshal(startBody, &wire); err != nil {
			t.Fatalf("unmarshal start body: %v", err)
		}
		wantWire := map[string]any{"pipeline_path": "/opt/pipelines/check.yaml"}
		if !reflect.DeepEqual(wire, wantWire) {
			t.Fatalf("POST /api/runs wire shape = %#v, want %#v", wire, wantWire)
		}
	})
}

func TestPipelineExecutorPreDispatchFailClosed(t *testing.T) {
	called := 0
	stub := func(context.Context, string, string, any) ([]byte, error) {
		called++
		return nil, errors.New("should not be called")
	}

	if receipt, err := PipelineExecutor(nil, time.Millisecond)(context.Background(), "c1", Binding{PipelineID: "p1", Node: "n1"}); err == nil || receipt != (Receipt{}) {
		t.Fatalf("nil request: got receipt=%+v err=%v", receipt, err)
	}

	var nilCtx context.Context
	if receipt, err := PipelineExecutor(stub, time.Millisecond)(nilCtx, "c1", Binding{PipelineID: "p1", Node: "n1"}); err == nil || receipt != (Receipt{}) {
		t.Fatalf("nil context: got receipt=%+v err=%v", receipt, err)
	}

	badBindings := []struct {
		name    string
		binding Binding
	}{
		{name: "neither_pipeline_id_nor_path", binding: Binding{Node: "verify"}},
		{name: "both_pipeline_id_and_path", binding: Binding{PipelineID: "p1", PipelinePath: "/tmp/p1.yaml", Node: "verify"}},
		{name: "empty_node", binding: Binding{PipelineID: "p1"}},
		{name: "whitespace_node", binding: Binding{PipelineID: "p1", Node: " verify "}},
		{name: "control_char_node", binding: Binding{PipelineID: "p1", Node: "verify\nnext"}},
		{name: "whitespace_pipeline_id", binding: Binding{PipelineID: " p1 ", Node: "verify"}},
		{name: "control_char_pipeline_path", binding: Binding{PipelinePath: "/tmp/p\x00.yaml", Node: "verify"}},
	}

	exec := PipelineExecutor(stub, time.Millisecond)
	for _, tc := range badBindings {
		t.Run(tc.name, func(t *testing.T) {
			receipt, err := exec(context.Background(), "c1", tc.binding)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if receipt != (Receipt{}) {
				t.Fatalf("expected empty receipt, got %+v", receipt)
			}
		})
	}
	if called != 0 {
		t.Fatalf("expected 0 requests on pre-dispatch failures, got %d", called)
	}
}

func TestPipelineExecutorStartResponseFailClosedNoRetry(t *testing.T) {
	cases := []struct {
		name       string
		resp       []byte
		reqErr     error
		wantRunID  string
		wantCalled int
	}{
		{name: "request_error", reqErr: errors.New("HTTP 500: boom"), wantCalled: 1},
		{name: "empty_body", resp: []byte(""), wantCalled: 1},
		{name: "malformed_json", resp: []byte("{not-json"), wantCalled: 1},
		{name: "trailing_garbage", resp: []byte(`{"run":{"run_id":"r1","status":"running"}} trailing`), wantCalled: 1},
		{name: "missing_run_key", resp: []byte(`{}`), wantCalled: 1},
		{name: "null_run", resp: []byte(`{"run":null}`), wantCalled: 1},
		{name: "wrong_run_id_type", resp: []byte(`{"run":{"run_id":123,"status":"running"}}`), wantCalled: 1},
		{name: "empty_run_id", resp: []byte(`{"run":{"run_id":"","status":"running"}}`), wantCalled: 1},
		{name: "space_run_id", resp: []byte(`{"run":{"run_id":"run 1","status":"running"}}`), wantCalled: 1},
		{name: "path_traversal_run_id", resp: []byte(`{"run":{"run_id":"../other","status":"running"}}`), wantCalled: 1},
		{name: "slash_run_id", resp: []byte(`{"run":{"run_id":"run/1","status":"running"}}`), wantCalled: 1},
		{name: "query_run_id", resp: []byte(`{"run":{"run_id":"run-1?foo=bar","status":"running"}}`), wantCalled: 1},
		{name: "double_dot_run_id", resp: []byte(`{"run":{"run_id":"run..1","status":"running"}}`), wantCalled: 1},
		{name: "leading_dot_run_id", resp: []byte(`{"run":{"run_id":".run-1","status":"running"}}`), wantCalled: 1},
		{name: "overlong_run_id", resp: []byte(`{"run":{"run_id":"` + strings.Repeat("a", 129) + `","status":"running"}}`), wantCalled: 1},
		{name: "malformed_status_keeps_run_id", resp: []byte(`{"run":{"run_id":"run-bad-st","status":"unknown"}}`), wantRunID: "run-bad-st", wantCalled: 1},
		{name: "empty_status_keeps_run_id", resp: []byte(`{"run":{"run_id":"run-empty-st","status":""}}`), wantRunID: "run-empty-st", wantCalled: 1},
		{name: "single_l_canceled_rejected", resp: []byte(`{"run":{"run_id":"run-1l","status":"canceled"}}`), wantRunID: "run-1l", wantCalled: 1},
		{name: "failed_on_start_keeps_run_id", resp: []byte(`{"run":{"run_id":"run-fail-0","status":"failed"}}`), wantRunID: "run-fail-0", wantCalled: 1},
		{name: "cancelled_on_start_keeps_run_id", resp: []byte(`{"run":{"run_id":"run-cancel-0","status":"cancelled"}}`), wantRunID: "run-cancel-0", wantCalled: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			postCount := 0
			getCount := 0
			req := func(_ context.Context, method, _ string, _ any) ([]byte, error) {
				if method == http.MethodPost {
					postCount++
				} else {
					getCount++
				}
				return tc.resp, tc.reqErr
			}

			receipt, err := PipelineExecutor(req, time.Millisecond)(context.Background(), "c1", Binding{
				PipelineID: "p1",
				Node:       "verify",
			})
			if err == nil {
				t.Fatalf("expected error")
			}
			if receipt.RunID != tc.wantRunID {
				t.Fatalf("RunID = %q, want %q", receipt.RunID, tc.wantRunID)
			}
			if receipt.Digest != "" {
				t.Fatalf("expected empty Digest on failure, got %q", receipt.Digest)
			}
			if postCount != tc.wantCalled || getCount != 0 {
				t.Fatalf("postCount=%d getCount=%d, want %d and 0", postCount, getCount, tc.wantCalled)
			}
		})
	}
}

func TestPipelineExecutorPollAndTerminalFailClosed(t *testing.T) {
	validDigest := testSHA256("valid-evidence")
	otherDigest := testSHA256("other-evidence")
	startRunID := "dag-20261213-165032-11223344"

	cases := []struct {
		name      string
		pollResps [][]byte
		pollErr   error
		wantGets  int
	}{
		{
			name:     "poll_request_error_no_retry",
			pollErr:  errors.New("HTTP 502: bad gateway"),
			wantGets: 1,
		},
		{
			name:      "poll_malformed_json_no_retry",
			pollResps: [][]byte{[]byte("not-json")},
			wantGets:  1,
		},
		{
			name:      "poll_missing_run",
			pollResps: [][]byte{[]byte(`{}`)},
			wantGets:  1,
		},
		{
			name:      "poll_run_id_mismatch",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"dag-different","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "poll_empty_run_id",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"","status":"completed"}}`)},
			wantGets:  1,
		},
		{
			name:      "poll_malformed_status",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"COMPLETED"}}`)},
			wantGets:  1,
		},
		{
			name: "node_completes_early_then_run_fails",
			pollResps: [][]byte{
				[]byte(`{"run":{"run_id":"` + startRunID + `","status":"running","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`),
				[]byte(`{"run":{"run_id":"` + startRunID + `","status":"failed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`),
			},
			wantGets: 2,
		},
		{
			name: "cancelling_then_cancelled",
			pollResps: [][]byte{
				[]byte(`{"run":{"run_id":"` + startRunID + `","status":"cancelling"}}`),
				[]byte(`{"run":{"run_id":"` + startRunID + `","status":"cancelled"}}`),
			},
			wantGets: 2,
		},
		{
			name:      "completed_missing_selected_node",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"other":{"id":"other","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_null_selected_node",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":null}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_node_id_mismatch",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"other","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_empty_node_id_field",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_node_skipped",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"skipped","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_node_failed",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"failed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_node_outcome_rejected",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"rejected","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_node_outcome_incomplete",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"incomplete","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_node_outcome_empty",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"","handoff_digest":"` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_digest_empty",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":""}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_digest_short",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest[:63] + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_digest_uppercase",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + strings.ToUpper(validDigest) + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_digest_prefixed",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"sha256:` + validDigest + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_digest_non_hex",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + strings.Repeat("g", 64) + `"}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_finalized_node_id_mismatch",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `","finalized":{"node_id":"other","outcome":"accepted","digest":"` + validDigest + `"}}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_finalized_outcome_mismatch",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `","finalized":{"node_id":"verify","outcome":"rejected","digest":"` + validDigest + `"}}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_finalized_digest_mismatch",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `","finalized":{"node_id":"verify","outcome":"accepted","digest":"` + otherDigest + `"}}}}}`)},
			wantGets:  1,
		},
		{
			name:      "completed_finalized_empty_object",
			pollResps: [][]byte{[]byte(`{"run":{"run_id":"` + startRunID + `","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `","finalized":{}}}}}`)},
			wantGets:  1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			postCount := 0
			getCount := 0
			req := func(_ context.Context, method, path string, body any) ([]byte, error) {
				if method == http.MethodPost {
					postCount++
					return []byte(`{"run":{"run_id":"` + startRunID + `","status":"running"}}`), nil
				}
				if path != "/api/runs/"+startRunID || body != nil {
					t.Fatalf("unexpected poll %s %s body=%v", method, path, body)
				}
				getCount++
				if tc.pollErr != nil {
					return nil, tc.pollErr
				}
				idx := getCount - 1
				if idx >= len(tc.pollResps) {
					t.Fatalf("unexpected extra poll #%d", getCount)
				}
				return tc.pollResps[idx], nil
			}

			receipt, err := PipelineExecutor(req, time.Millisecond)(context.Background(), "c1", Binding{
				PipelineID: "p1",
				Node:       "verify",
			})
			if err == nil {
				t.Fatalf("expected error")
			}
			if receipt.RunID != startRunID {
				t.Fatalf("RunID = %q, want %q", receipt.RunID, startRunID)
			}
			if receipt.Digest != "" {
				t.Fatalf("Digest = %q, want empty", receipt.Digest)
			}
			if postCount != 1 {
				t.Fatalf("postCount = %d, want 1 (no duplicate dispatch)", postCount)
			}
			if getCount != tc.wantGets {
				t.Fatalf("getCount = %d, want %d", getCount, tc.wantGets)
			}
		})
	}
}

func TestPipelineExecutorCancellation(t *testing.T) {
	validDigest := testSHA256("canceled-check")

	t.Run("canceled_before_dispatch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		called := 0
		req := func(context.Context, string, string, any) ([]byte, error) {
			called++
			return nil, nil
		}
		receipt, err := PipelineExecutor(req, time.Millisecond)(ctx, "c1", Binding{PipelineID: "p1", Node: "verify"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if receipt != (Receipt{}) || called != 0 {
			t.Fatalf("receipt=%+v called=%d, want empty and 0", receipt, called)
		}
	})

	t.Run("deadline_exceeded_before_dispatch", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		called := 0
		req := func(context.Context, string, string, any) ([]byte, error) {
			called++
			return nil, nil
		}
		receipt, err := PipelineExecutor(req, time.Millisecond)(ctx, "c1", Binding{PipelineID: "p1", Node: "verify"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		if receipt != (Receipt{}) || called != 0 {
			t.Fatalf("receipt=%+v called=%d, want empty and 0", receipt, called)
		}
	})

	t.Run("canceled_during_start_request_error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		postCount := 0
		req := func(ctx context.Context, method, _ string, _ any) ([]byte, error) {
			if method == http.MethodPost {
				postCount++
			}
			cancel()
			return nil, fmt.Errorf("http://127.0.0.1:9999/api/runs token=secret: %w", ctx.Err())
		}
		receipt, err := PipelineExecutor(req, time.Millisecond)(ctx, "c1", Binding{PipelineID: "p1", Node: "verify"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if strings.Contains(err.Error(), "127.0.0.1") || strings.Contains(err.Error(), "secret") {
			t.Fatalf("err leaked sensitive info: %q", err.Error())
		}
		if receipt != (Receipt{}) || postCount != 1 {
			t.Fatalf("receipt=%+v postCount=%d, want empty and 1", receipt, postCount)
		}
	})

	t.Run("canceled_during_start_with_known_run_id", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		postCount := 0
		getCount := 0
		req := func(_ context.Context, method, _ string, _ any) ([]byte, error) {
			if method == http.MethodPost {
				postCount++
				cancel()
				return []byte(`{"run":{"run_id":"run-start-cancel","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`), nil
			}
			getCount++
			return nil, nil
		}
		receipt, err := PipelineExecutor(req, time.Millisecond)(ctx, "c1", Binding{PipelineID: "p1", Node: "verify"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if receipt.RunID != "run-start-cancel" || receipt.Digest != "" {
			t.Fatalf("receipt = %+v, want RunID=run-start-cancel and empty Digest", receipt)
		}
		if postCount != 1 || getCount != 0 {
			t.Fatalf("postCount=%d getCount=%d, want 1 and 0", postCount, getCount)
		}
	})

	t.Run("canceled_while_waiting_to_poll_preserves_run_id", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		postCount := 0
		getCount := 0
		req := func(_ context.Context, method, _ string, _ any) ([]byte, error) {
			if method == http.MethodPost {
				postCount++
				go func() {
					time.Sleep(5 * time.Millisecond)
					cancel()
				}()
				return []byte(`{"run":{"run_id":"run-wait-cancel","status":"running"}}`), nil
			}
			getCount++
			return nil, nil
		}

		start := time.Now()
		receipt, err := PipelineExecutor(req, time.Hour)(ctx, "c1", Binding{PipelineID: "p1", Node: "verify"})
		if time.Since(start) > time.Second {
			t.Fatalf("cancellation waited too long: %v", time.Since(start))
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if receipt.RunID != "run-wait-cancel" || receipt.Digest != "" {
			t.Fatalf("receipt = %+v, want RunID=run-wait-cancel and empty Digest", receipt)
		}
		if postCount != 1 || getCount != 0 {
			t.Fatalf("postCount=%d getCount=%d, want 1 and 0", postCount, getCount)
		}
	})

	t.Run("canceled_during_poll_even_if_stub_returns_completed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		postCount := 0
		getCount := 0
		req := func(_ context.Context, method, _ string, _ any) ([]byte, error) {
			if method == http.MethodPost {
				postCount++
				return []byte(`{"run":{"run_id":"run-poll-cancel","status":"running"}}`), nil
			}
			getCount++
			cancel()
			return []byte(`{"run":{"run_id":"run-poll-cancel","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + validDigest + `"}}}}`), nil
		}

		receipt, err := PipelineExecutor(req, time.Millisecond)(ctx, "c1", Binding{PipelineID: "p1", Node: "verify"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if receipt.RunID != "run-poll-cancel" || receipt.Digest != "" {
			t.Fatalf("receipt = %+v, want RunID=run-poll-cancel and empty Digest", receipt)
		}
		if postCount != 1 || getCount != 1 {
			t.Fatalf("postCount=%d getCount=%d, want 1 and 1", postCount, getCount)
		}
	})
}

func TestPipelineExecutorNeverLeaksSecretsURLsOrRawResponses(t *testing.T) {
	const (
		secretURL   = "http://127.0.0.1:43210/api/runs?secret=1"
		secretToken = "tok-super-secret-998877"
		rawBody     = "RAW_INTERNAL_BODY_DO_NOT_LEAK"
	)

	assertNoLeak := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("expected non-nil error")
		}
		msg := err.Error()
		for _, needle := range []string{secretURL, "127.0.0.1:43210", secretToken, rawBody} {
			if strings.Contains(msg, needle) {
				t.Fatalf("error %q leaked sensitive substring %q", msg, needle)
			}
		}
	}

	cases := []struct {
		name string
		req  Request
	}{
		{
			name: "start_url_error_with_token_and_raw_body",
			req: func(context.Context, string, string, any) ([]byte, error) {
				return nil, &url.Error{
					Op:  "Post",
					URL: secretURL,
					Err: fmt.Errorf("HTTP 401 X-Sidecar-Token=%s body=%s", secretToken, rawBody),
				}
			},
		},
		{
			name: "start_url_error_wrapping_context_canceled",
			req: func(context.Context, string, string, any) ([]byte, error) {
				return nil, &url.Error{
					Op:  "Post",
					URL: secretURL + "&token=" + secretToken,
					Err: fmt.Errorf("%s: %w", rawBody, context.Canceled),
				}
			},
		},
		{
			name: "start_malformed_json_with_secret",
			req: func(context.Context, string, string, any) ([]byte, error) {
				return []byte(rawBody + " " + secretURL + " " + secretToken), nil
			},
		},
		{
			name: "start_malformed_run_id_with_secret",
			req: func(context.Context, string, string, any) ([]byte, error) {
				return []byte(`{"run":{"run_id":"` + secretURL + `/` + secretToken + `","status":"running"}}`), nil
			},
		},
		{
			name: "poll_url_error_with_token_and_raw_body",
			req: func(_ context.Context, method, _ string, _ any) ([]byte, error) {
				if method == http.MethodPost {
					return []byte(`{"run":{"run_id":"run-leak-1","status":"running"}}`), nil
				}
				return nil, &url.Error{
					Op:  "Get",
					URL: secretURL,
					Err: fmt.Errorf("HTTP 500 token=%s body=%s", secretToken, rawBody),
				}
			},
		},
		{
			name: "poll_failed_run_with_secret_in_run_error",
			req: func(_ context.Context, method, _ string, _ any) ([]byte, error) {
				if method == http.MethodPost {
					return []byte(`{"run":{"run_id":"run-leak-2","status":"running"}}`), nil
				}
				return []byte(`{"run":{"run_id":"run-leak-2","status":"failed","error":"` + secretURL + ` ` + secretToken + ` ` + rawBody + `"}}`), nil
			},
		},
		{
			name: "poll_malformed_status_with_secret",
			req: func(_ context.Context, method, _ string, _ any) ([]byte, error) {
				if method == http.MethodPost {
					return []byte(`{"run":{"run_id":"run-leak-3","status":"running"}}`), nil
				}
				return []byte(`{"run":{"run_id":"run-leak-3","status":"` + secretURL + ` ` + secretToken + ` ` + rawBody + `"}}`), nil
			},
		},
		{
			name: "poll_invalid_digest_with_secret",
			req: func(_ context.Context, method, _ string, _ any) ([]byte, error) {
				if method == http.MethodPost {
					return []byte(`{"run":{"run_id":"run-leak-4","status":"running"}}`), nil
				}
				return []byte(`{"run":{"run_id":"run-leak-4","status":"completed","nodes":{"verify":{"id":"verify","status":"completed","outcome":"accepted","handoff_digest":"` + secretURL + ` ` + secretToken + ` ` + rawBody + `"}}}}`), nil
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			receipt, err := PipelineExecutor(tc.req, time.Millisecond)(context.Background(), "c1", Binding{
				PipelineID: "p1",
				Node:       "verify",
			})
			assertNoLeak(t, err)
			if receipt.Digest != "" {
				t.Fatalf("expected empty Digest, got %q", receipt.Digest)
			}
		})
	}
}
