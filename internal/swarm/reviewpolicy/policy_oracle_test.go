package reviewpolicy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	blockingDissentOraclePath  = "testdata/blocking_dissent_policy_oracle.json"
	infraFailureTextOraclePath = "testdata/is_infra_failure_text_oracle.json"
	infraCredTextOraclePath    = "testdata/is_infra_credential_text_oracle.json"
	infraTimeoutTextOraclePath = "testdata/is_infra_timeout_text_oracle.json"
	infraCSWTTextOraclePath    = "testdata/is_infra_code_sync_or_worktree_text_oracle.json"
	infraRemoteTextOraclePath  = "testdata/is_infra_remote_execution_text_oracle.json"
	quotaTextOraclePath        = "testdata/has_quota_exhausted_text_oracle.json"
)

type stringOracleFixture struct {
	Version int                `json:"version"`
	Site    string             `json:"site"`
	Cases   []stringOracleCase `json:"cases"`
}

type stringOracleCase struct {
	ID   string `json:"id"`
	Text string `json:"text"`
	Want bool   `json:"want"`
}

type textBoolOracleFixture struct {
	Version int                  `json:"version"`
	Site    string               `json:"site"`
	Cases   []textBoolOracleCase `json:"cases"`
}

type textBoolOracleCase struct {
	ID             string `json:"id"`
	Text           string `json:"text"`
	IsFailedSafely bool   `json:"is_failed_safely"`
	Want           bool   `json:"want"`
}

func encodeOracleJSON[T any](v T) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func buildBlockingDissentOracleInputs() []stringOracleCase {
	raws := []struct {
		id, text string
	}{
		{"empty", ""},
		{"space", " "},
		{"tab", "\t"},
		{"block", "block"},
		{"block_fast", "block_fast"},
		{"block_upper", "BLOCK"},
		{"block_fast_upper", "BLOCK_FAST"},
		{"block_space", " block "},
		{"block_fast_newline", "block_fast\n"},
		{"block_nul", "block\x00"},
		{"block_invalid_utf8", "block\xff"},
		{"invalid_utf8_only", "\xff\xfe"},
		{"record", "record"},
		{"advisory", "advisory"},
		{"none", "none"},
		{"len_2048", strings.Repeat("a", 2048)},
		{"len_2049", strings.Repeat("a", 2049)},
		{"block_padded_2049", "block" + strings.Repeat(" ", 2044)},
	}
	out := make([]stringOracleCase, 0, len(raws))
	for _, r := range raws {
		out = append(out, stringOracleCase{ID: r.id, Text: r.text})
	}
	return out
}

func buildInfraCredentialOracleInputs() []stringOracleCase {
	needles := []string{
		"sso credential",
		"credential expired",
		"credentials expired",
		"certificate expired",
		"auth token expired",
	}
	var out []stringOracleCase
	for i, n := range needles {
		out = append(out, stringOracleCase{ID: fmt.Sprintf("needle_%02d", i), Text: "prefix " + n + " suffix"})
		out = append(out, stringOracleCase{ID: fmt.Sprintf("upper_%02d", i), Text: strings.ToUpper(n)})
	}
	out = append(out,
		stringOracleCase{ID: "empty", Text: ""},
		stringOracleCase{ID: "space", Text: "   "},
		stringOracleCase{ID: "unrelated", Text: "unit test assertion failed"},
		stringOracleCase{ID: "broken_by_newline", Text: "sso\ncredential"},
		stringOracleCase{ID: "broken_by_pipe", Text: "sso|credential"},
		stringOracleCase{ID: "broken_by_invalid_utf8", Text: "credential\xffexpired"},
		stringOracleCase{ID: "boundary_2048", Text: strings.Repeat("a", 2042) + "sso credential" + strings.Repeat("b", 10)},
	)
	return out
}

func buildInfraTimeoutOracleInputs() []textBoolOracleCase {
	direct := []string{
		"context deadline exceeded", "deadline exceeded", "rpc timeout", "rpc timed out",
		"command timeout", "command timed out", "execution timeout", "execution timed out",
		"connection timed out", "i/o timeout", "dial tcp", "timed out waiting",
		"transport is closing", "connection reset by peer", "no comlink circuit", "comlink peer offline",
	}
	wfciCues := []string{
		"fail", "timeout", "timed out", "deadline", "rpc", "stalled", "hang", "hung",
		"unavailable", "aborted", "cancel", "waitforconversationfullyidle:",
		"waitforconversationfullyidle err", "in waitforconversationfullyidle",
		"remote verifier", "fail-closed",
	}
	var out []textBoolOracleCase
	for i, d := range direct {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("direct_%02d_false", i), Text: "err: " + d, IsFailedSafely: false})
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("direct_%02d_true", i), Text: "err: " + d, IsFailedSafely: true})
	}
	out = append(out,
		textBoolOracleCase{ID: "wfci_bare_false", Text: "waitforconversationfullyidle ignores err", IsFailedSafely: false},
		textBoolOracleCase{ID: "wfci_bare_true", Text: "waitforconversationfullyidle ignores err", IsFailedSafely: true},
	)
	for i, cue := range wfciCues {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("wfci_cue_%02d", i), Text: "step waitforconversationfullyidle status " + cue, IsFailedSafely: false})
	}
	out = append(out,
		textBoolOracleCase{ID: "timed_out_false", Text: "step timed out", IsFailedSafely: false},
		textBoolOracleCase{ID: "timed_out_true", Text: "step timed out", IsFailedSafely: true},
		textBoolOracleCase{ID: "timed_out_unit_test_true", Text: "unit test timed out", IsFailedSafely: true},
		textBoolOracleCase{ID: "timed_out_go_test_true", Text: "go test timed out", IsFailedSafely: true},
		textBoolOracleCase{ID: "long_wfci_split", Text: "waitforconversationfullyidle " + strings.Repeat("x", 2200) + " cancelled", IsFailedSafely: false},
		textBoolOracleCase{ID: "long_timed_out_excl_far", Text: "timed out " + strings.Repeat("x", 2200) + " go test failed", IsFailedSafely: true},
		textBoolOracleCase{ID: "boundary_2048_cross", Text: strings.Repeat("x", 2040) + "connection reset by peer", IsFailedSafely: false},
		textBoolOracleCase{ID: "invalid_utf8_and_nul", Text: "rpc\xff\x00timeout", IsFailedSafely: true},
		textBoolOracleCase{ID: "empty", Text: "", IsFailedSafely: true},
	)
	return out
}

func buildInfraCodeSyncOracleInputs() []textBoolOracleCase {
	needles := []string{
		"commit not materialized", "commit-not-materialized", "commits not materialized",
		"changes not materialized", "worktree not materialized", "not materialized",
		"code_sync unpack fail", "code_sync unpack error", "code_sync unpack err",
		"code_sync unpack timeout", "code_sync unpack timed out", "code_sync unpack mismatch",
		"code_sync unpack:", "code_sync worktree unpack", "unpacking code_sync",
		"failed to unpack code_sync", "worktree unpack failed", "isolated git worktree setup failed",
		"reverse code_sync failed", "task_dispatch code_sync", "preparecodesync failed",
		"apply incoming code_sync", "apply reverse work_report code_sync", "code_sync transfer failed",
		"review_request code_sync failed", "refusing to queue review without code",
		"refusing to dispatch review without code", "no matching local git repository",
		"repo fingerprint mismatch", "missing code_sync", "code_sync missing",
		"without code_sync", "no code_sync", "code_sync failed", "code_sync error",
		"code_sync timeout", "code_sync timed out", "code_sync mismatch", "code_sync unavailable",
	}
	missCues := []string{
		"missing", "absent", "without", "empty", "lacks", "unavailable",
		"not found", "not present", "not provided", "not attached", "not unpacked",
		"not materialized", "stale", "failed", "error", "mismatch", "no deliverable git worktree",
	}
	var out []textBoolOracleCase
	out = append(out,
		textBoolOracleCase{ID: "index_dot_lock_false", Text: "stale index.lock file", IsFailedSafely: false},
		textBoolOracleCase{ID: "index_dot_lock_true", Text: "stale index.lock file", IsFailedSafely: true},
		textBoolOracleCase{ID: "index_space_lock_false", Text: "acquire index lock", IsFailedSafely: false},
		textBoolOracleCase{ID: "index_space_lock_true", Text: "acquire index lock", IsFailedSafely: true},
		textBoolOracleCase{ID: "index_lock_quote_file_exists", Text: "fatal: 'a/index.lock': file exists", IsFailedSafely: false},
		textBoolOracleCase{ID: "index_lock_colon_file_exists", Text: "index.lock: file exists.", IsFailedSafely: false},
	)
	for i, n := range needles {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("cs_%02d", i), Text: "err: " + n, IsFailedSafely: false})
	}
	out = append(out, textBoolOracleCase{ID: "dgw_bare", Text: "deliverable git worktree exists", IsFailedSafely: false})
	for i, cue := range missCues {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("dgw_cue_%02d", i), Text: "deliverable git worktree is " + cue, IsFailedSafely: true})
	}
	out = append(out,
		textBoolOracleCase{ID: "long_dgw_cue_far", Text: "deliverable git worktree " + strings.Repeat("y", 2200) + " unavailable", IsFailedSafely: false},
		textBoolOracleCase{ID: "boundary_2048_cross", Text: strings.Repeat("y", 2040) + "apply reverse work_report code_sync", IsFailedSafely: false},
		textBoolOracleCase{ID: "invalid_utf8_broken", Text: "code_sync\xfffailed", IsFailedSafely: true},
		textBoolOracleCase{ID: "empty", Text: "", IsFailedSafely: true},
	)
	return out
}

func buildInfraRemoteExecOracleInputs() []textBoolOracleCase {
	direct := []string{
		"fail-closed dissent: remote verifier", "remote verifier execution failed",
		"remote verifier dispatch failed", "remote verifier startcascade failed",
		"remote verifier sendusercascademessage failed", "remote verifier executor error",
		"remote verifier code_sync", "remote verifier returned empty reply",
		"remote verifier provided no assessment", "dispatchremotereview",
		"review dispatch failed", "review_request failed",
	}
	rvCues := []string{
		"failed", "failure", "error", "timeout", "timed out", "offline", "unavailable",
		"unreachable", "dispatch fail", "dispatch error", "dispatch timeout", "dispatch timed out",
		"failed to dispatch", "unable to dispatch", "cannot dispatch", "could not dispatch",
		"empty reply", "no assessment", "not found", "disconnected", "crashed", "panicked",
	}
	rwCues := []string{
		"execution failed", "dispatch failed", "startcascade failed",
		"sendusercascademessage failed", "reverse code_sync failed",
		"worktree setup failed", "executor error", "empty reply", "timed out", "timeout",
	}
	var out []textBoolOracleCase
	for i, d := range direct {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("direct_%02d", i), Text: "msg: " + d, IsFailedSafely: false})
	}
	out = append(out, textBoolOracleCase{ID: "rv_bare", Text: "remote verifier responded lgtm", IsFailedSafely: true})
	for i, cue := range rvCues {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("rv_cue_%02d", i), Text: "remote verifier -> " + cue, IsFailedSafely: false})
	}
	out = append(out,
		textBoolOracleCase{ID: "rw_cue_false", Text: "remote worker execution failed", IsFailedSafely: false},
		textBoolOracleCase{ID: "rw_bare_true", Text: "remote worker completed", IsFailedSafely: true},
	)
	for i, cue := range rwCues {
		out = append(out, textBoolOracleCase{ID: fmt.Sprintf("rw_cue_%02d", i), Text: "remote worker encountered " + cue, IsFailedSafely: true})
	}
	out = append(out,
		textBoolOracleCase{ID: "long_rv_cue_far", Text: "remote verifier " + strings.Repeat("z", 2200) + " panicked", IsFailedSafely: false},
		textBoolOracleCase{ID: "boundary_2048_cross", Text: strings.Repeat("z", 2040) + "remote verifier sendusercascademessage failed", IsFailedSafely: false},
		textBoolOracleCase{ID: "invalid_utf8_broken", Text: "remote\xffverifier crashed", IsFailedSafely: true},
		textBoolOracleCase{ID: "empty", Text: "", IsFailedSafely: true},
	)
	return out
}

func buildQuotaExhaustedOracleInputs() []stringOracleCase {
	needles := []string{
		"resourceexhausted", "resource_exhausted", "http 429", "status 429",
		"too many requests", "individual quota reached", "quota exceeded",
		"quota exhausted", "rate limit exceeded", "rate limit rejected (",
	}
	var out []stringOracleCase
	for i, n := range needles {
		out = append(out, stringOracleCase{ID: fmt.Sprintf("needle_%02d", i), Text: "wrap(" + n + ")"})
		out = append(out, stringOracleCase{ID: fmt.Sprintf("upper_%02d", i), Text: strings.ToUpper(n)})
	}
	out = append(out,
		stringOracleCase{ID: "empty", Text: ""},
		stringOracleCase{ID: "http_500", Text: "http 500 internal error"},
		stringOracleCase{ID: "broken_utf8", Text: "http\xff429"},
		stringOracleCase{ID: "boundary_2048_cross", Text: strings.Repeat("q", 2040) + "individual quota reached"},
	)
	return out
}

func buildInfraFailureTextOracleInputs() []textBoolOracleCase {
	return []textBoolOracleCase{
		{ID: "empty", Text: "", IsFailedSafely: true},
		{ID: "whitespace", Text: " \t\n\r ", IsFailedSafely: true},
		{ID: "cred_mixed_case", Text: "  SSO Credential Expired  ", IsFailedSafely: false},
		{ID: "timeout_mixed_case", Text: "RPC ERROR: CONTEXT DEADLINE EXCEEDED", IsFailedSafely: false},
		{ID: "wfci_kelvin_k", Text: "waitforconversationfullyidle fail", IsFailedSafely: false},
		{ID: "codesync_mixed", Text: "Code_Sync Unpack Failed on host", IsFailedSafely: false},
		{ID: "remote_mixed", Text: "Remote Verifier Disconnected", IsFailedSafely: false},
		{ID: "timed_out_unit_test", Text: "Unit Test Timed Out", IsFailedSafely: true},
		{ID: "timed_out_failed_safely", Text: "Build Timed Out", IsFailedSafely: true},
		{ID: "timed_out_completed", Text: "Build Timed Out", IsFailedSafely: false},
		{ID: "code_dissent", Text: "unit test TestFoo failed: expected 3 got 2", IsFailedSafely: false},
		{ID: "invalid_utf8_infra", Text: "  \xffContext Deadline Exceeded\xfe  ", IsFailedSafely: false},
		{ID: "long_far_timeout", Text: "  timed out " + strings.Repeat("m", 2300) + " GO TEST ", IsFailedSafely: true},
		{ID: "long_boundary_cred", Text: strings.Repeat("m", 2040) + "Auth Token Expired", IsFailedSafely: false},
	}
}

func writeOrCheckStringOracle(t *testing.T, path, site string, cases []stringOracleCase, fn func(string) bool) {
	t.Helper()
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		for i := range cases {
			cases[i].Want = fn(cases[i].Text)
		}
		raw, err := encodeOracleJSON(stringOracleFixture{Version: 1, Site: site, Cases: cases})
		if err != nil {
			t.Fatalf("encode %s: %v", path, err)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read oracle %s: %v", path, err)
	}
	var fix stringOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	if len(fix.Cases) != len(cases) {
		t.Fatalf("%s: expected %d cases, got %d", path, len(cases), len(fix.Cases))
	}
	var tCnt, fCnt int
	for _, tc := range fix.Cases {
		if tc.Want {
			tCnt++
		} else {
			fCnt++
		}
		if got := fn(tc.Text); got != tc.Want {
			t.Fatalf("%s [%s]: %s(%q) = %v, want %v", path, tc.ID, site, tc.Text, got, tc.Want)
		}
	}
	if tCnt == 0 || fCnt == 0 {
		t.Fatalf("%s: expected both true and false cases, got true=%d false=%d", path, tCnt, fCnt)
	}
}

func writeOrCheckTextBoolOracle(t *testing.T, path, site string, cases []textBoolOracleCase, fn func(string, bool) bool) {
	t.Helper()
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		for i := range cases {
			cases[i].Want = fn(cases[i].Text, cases[i].IsFailedSafely)
		}
		raw, err := encodeOracleJSON(textBoolOracleFixture{Version: 1, Site: site, Cases: cases})
		if err != nil {
			t.Fatalf("encode %s: %v", path, err)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read oracle %s: %v", path, err)
	}
	var fix textBoolOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	if len(fix.Cases) != len(cases) {
		t.Fatalf("%s: expected %d cases, got %d", path, len(cases), len(fix.Cases))
	}
	var tCnt, fCnt int
	for _, tc := range fix.Cases {
		if tc.Want {
			tCnt++
		} else {
			fCnt++
		}
		if got := fn(tc.Text, tc.IsFailedSafely); got != tc.Want {
			t.Fatalf("%s [%s]: %s(%q, %v) = %v, want %v", path, tc.ID, site, tc.Text, tc.IsFailedSafely, got, tc.Want)
		}
	}
	if tCnt == 0 || fCnt == 0 {
		t.Fatalf("%s: expected both true and false cases, got true=%d false=%d", path, tCnt, fCnt)
	}
}

func TestBlockingDissentPolicyOracle(t *testing.T) {
	writeOrCheckStringOracle(t, blockingDissentOraclePath, "BlockingDissentPolicy", buildBlockingDissentOracleInputs(), BlockingDissentPolicy)
}

func TestIsInfraFailureTextOracle(t *testing.T) {
	writeOrCheckTextBoolOracle(t, infraFailureTextOraclePath, "isInfraFailureText", buildInfraFailureTextOracleInputs(), isInfraFailureText)
}

func TestIsInfraCredentialTextOracle(t *testing.T) {
	writeOrCheckStringOracle(t, infraCredTextOraclePath, "isInfraCredentialText", buildInfraCredentialOracleInputs(), isInfraCredentialText)
}

func TestIsInfraTimeoutTextOracle(t *testing.T) {
	writeOrCheckTextBoolOracle(t, infraTimeoutTextOraclePath, "isInfraTimeoutText", buildInfraTimeoutOracleInputs(), isInfraTimeoutText)
}

func TestIsInfraCodeSyncOrWorktreeTextOracle(t *testing.T) {
	writeOrCheckTextBoolOracle(t, infraCSWTTextOraclePath, "isInfraCodeSyncOrWorktreeText", buildInfraCodeSyncOracleInputs(), isInfraCodeSyncOrWorktreeText)
}

func TestIsInfraRemoteExecutionTextOracle(t *testing.T) {
	writeOrCheckTextBoolOracle(t, infraRemoteTextOraclePath, "isInfraRemoteExecutionText", buildInfraRemoteExecOracleInputs(), isInfraRemoteExecutionText)
}

func TestHasQuotaExhaustedTextOracle(t *testing.T) {
	writeOrCheckStringOracle(t, quotaTextOraclePath, "hasQuotaExhaustedText", buildQuotaExhaustedOracleInputs(), hasQuotaExhaustedText)
}
