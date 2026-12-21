package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
)

func TestRunExecTest_P2CFlagsForwardedToVerifyRun(t *testing.T) {
	var captured map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/verify/run" {
			http.NotFound(w, r)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&captured); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(buildbroker.RunResult{
			RunClass:     buildbroker.RunClassMutableBounded,
			RepetitionID: "rep-42",
			Scope:        "swm-p2c-cli",
			Receipt: buildbroker.ExecutionReceipt{
				RunnerID:     "runner-1",
				CommandArgv:  []string{"go", "test", "./..."},
				ExitCode:     0,
				TreeSHA256:   strings.Repeat("a", 64),
				StdoutSHA256: strings.Repeat("b", 64),
			},
		})
	}))
	defer ts.Close()

	t.Setenv(execauth.EnvExecToken, "nexexec1.test-p2c-cli")
	t.Setenv(activeconv.EnvExecSidecarURL, ts.URL)
	t.Setenv(activeconv.EnvExecAuthEnvelope, "")

	wsDir := t.TempDir()
	var out bytes.Buffer
	code, err := runExecTest([]string{
		"--workspace", wsDir,
		"--run-class", "mutable_bounded",
		"--repetition-id", "rep-42",
		"--scope", "swm-p2c-cli",
		"--principal", "local-operator",
		"--policy-digest", "pol-1",
		"--generated-input", "gen/*.go",
		"--embedded-input", "assets/*.bin",
		"--sibling-module-root", "../nexum",
		"--trusted-runner", "runner-1",
		"--allow-bounded-reuse",
		"--bounded-validity", "45s",
		"--mutable-inputs",
		"--output-rel-path", "out/report.json",
		"--json",
		"--", "go", "test", "./...",
	}, &out)
	if err != nil || code != 0 {
		t.Fatalf("runExecTest failed: code=%d err=%v out=%s", code, err, out.String())
	}

	strField := func(k string) string {
		v, _ := captured[k].(string)
		return v
	}
	sliceField := func(k string) []string {
		raw, _ := captured[k].([]any)
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}

	if strField("run_class") != "mutable_bounded" ||
		strField("repetition_id") != "rep-42" ||
		strField("scope") != "swm-p2c-cli" ||
		strField("principal") != "local-operator" ||
		strField("policy_digest") != "pol-1" ||
		strField("bounded_validity") != "45s" ||
		strField("output_rel_path") != "out/report.json" {
		t.Fatalf("unexpected P2C scalar payload fields: %+v", captured)
	}
	if !slices.Equal(sliceField("generated_inputs"), []string{"gen/*.go"}) ||
		!slices.Equal(sliceField("embedded_inputs"), []string{"assets/*.bin"}) ||
		!slices.Equal(sliceField("sibling_module_roots"), []string{"../nexum"}) ||
		!slices.Equal(sliceField("trusted_runners"), []string{"runner-1"}) {
		t.Fatalf("unexpected P2C slice payload fields: %+v", captured)
	}
	if allow, _ := captured["allow_bounded_reuse"].(bool); !allow {
		t.Fatalf("expected allow_bounded_reuse=true, got %+v", captured)
	}
	if mut, _ := captured["mutable_inputs"].(bool); !mut {
		t.Fatalf("expected mutable_inputs=true, got %+v", captured)
	}
	if _, hasTree := captured["tree_sha256"]; hasTree {
		t.Fatalf("dag-ctl must not send caller-spoofed tree_sha256")
	}

	// Invalid --bounded-validity fails closed before making an HTTP request.
	if badCode, badErr := runExecTest([]string{
		"--workspace", wsDir,
		"--bounded-validity", "not-a-duration",
		"--", "go", "version",
	}, &out); badErr == nil || badCode == 0 {
		t.Fatalf("expected invalid --bounded-validity error, got code=%d err=%v", badCode, badErr)
	}
}
