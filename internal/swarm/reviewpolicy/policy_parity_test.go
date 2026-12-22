package reviewpolicy

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

// Original pre-port Go implementations retained verbatim from policy.go
// as a test-only second oracle.

func origBlockingDissentPolicy(policy string) bool {
	return policy == "" || policy == "block" || policy == "block_fast"
}

func origIsInfraFailureText(raw string, isFailedSafely bool) bool {
	low := strings.ToLower(strings.TrimSpace(raw))
	if low == "" {
		return false
	}
	return origIsInfraCredentialText(low) ||
		origIsInfraTimeoutText(low, isFailedSafely) ||
		origIsInfraCodeSyncOrWorktreeText(low, isFailedSafely) ||
		origIsInfraRemoteExecutionText(low, isFailedSafely)
}

func origIsInfraCredentialText(low string) bool {
	for _, needle := range []string{
		"sso credential",
		"credential expired",
		"credentials expired",
		"certificate expired",
		"auth token expired",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func origIsInfraTimeoutText(low string, isFailedSafely bool) bool {
	for _, needle := range []string{
		"context deadline exceeded",
		"deadline exceeded",
		"rpc timeout",
		"rpc timed out",
		"command timeout",
		"command timed out",
		"execution timeout",
		"execution timed out",
		"connection timed out",
		"i/o timeout",
		"dial tcp",
		"timed out waiting",
		"transport is closing",
		"connection reset by peer",
		"no comlink circuit",
		"comlink peer offline",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	if strings.Contains(low, "waitforconversationfullyidle") {
		if isFailedSafely {
			return true
		}
		for _, ctxCue := range []string{
			"fail",
			"timeout",
			"timed out",
			"deadline",
			"rpc",
			"stalled",
			"hang",
			"hung",
			"unavailable",
			"aborted",
			"cancel",
			"waitforconversationfullyidle:",
			"waitforconversationfullyidle err",
			"in waitforconversationfullyidle",
			"remote verifier",
			"fail-closed",
		} {
			if strings.Contains(low, ctxCue) {
				return true
			}
		}
	}
	if isFailedSafely && strings.Contains(low, "timed out") &&
		!strings.Contains(low, "unit test") && !strings.Contains(low, "go test") {
		return true
	}
	return false
}

func origIsInfraCodeSyncOrWorktreeText(low string, isFailedSafely bool) bool {
	if (isFailedSafely && (strings.Contains(low, "index.lock") || strings.Contains(low, "index lock"))) ||
		strings.Contains(low, "index.lock': file exists") ||
		strings.Contains(low, "index.lock: file exists") {
		return true
	}
	for _, needle := range []string{
		"commit not materialized",
		"commit-not-materialized",
		"commits not materialized",
		"changes not materialized",
		"worktree not materialized",
		"not materialized",
		"code_sync unpack fail",
		"code_sync unpack error",
		"code_sync unpack err",
		"code_sync unpack timeout",
		"code_sync unpack timed out",
		"code_sync unpack mismatch",
		"code_sync unpack:",
		"code_sync worktree unpack",
		"unpacking code_sync",
		"failed to unpack code_sync",
		"worktree unpack failed",
		"isolated git worktree setup failed",
		"reverse code_sync failed",
		"task_dispatch code_sync",
		"preparecodesync failed",
		"apply incoming code_sync",
		"apply reverse work_report code_sync",
		"code_sync transfer failed",
		"review_request code_sync failed",
		"refusing to queue review without code",
		"refusing to dispatch review without code",
		"no matching local git repository",
		"repo fingerprint mismatch",
		"missing code_sync",
		"code_sync missing",
		"without code_sync",
		"no code_sync",
		"code_sync failed",
		"code_sync error",
		"code_sync timeout",
		"code_sync timed out",
		"code_sync mismatch",
		"code_sync unavailable",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	if strings.Contains(low, "deliverable git worktree") {
		for _, missCue := range []string{
			"missing",
			"absent",
			"without",
			"empty",
			"lacks",
			"unavailable",
			"not found",
			"not present",
			"not provided",
			"not attached",
			"not unpacked",
			"not materialized",
			"stale",
			"failed",
			"error",
			"mismatch",
			"no deliverable git worktree",
		} {
			if strings.Contains(low, missCue) {
				return true
			}
		}
	}
	return false
}

func origIsInfraRemoteExecutionText(low string, isFailedSafely bool) bool {
	for _, needle := range []string{
		"fail-closed dissent: remote verifier",
		"remote verifier execution failed",
		"remote verifier dispatch failed",
		"remote verifier startcascade failed",
		"remote verifier sendusercascademessage failed",
		"remote verifier executor error",
		"remote verifier code_sync",
		"remote verifier returned empty reply",
		"remote verifier provided no assessment",
		"dispatchremotereview",
		"review dispatch failed",
		"review_request failed",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	if strings.Contains(low, "remote verifier") {
		for _, errCue := range []string{
			"failed",
			"failure",
			"error",
			"timeout",
			"timed out",
			"offline",
			"unavailable",
			"unreachable",
			"dispatch fail",
			"dispatch error",
			"dispatch timeout",
			"dispatch timed out",
			"failed to dispatch",
			"unable to dispatch",
			"cannot dispatch",
			"could not dispatch",
			"empty reply",
			"no assessment",
			"not found",
			"disconnected",
			"crashed",
			"panicked",
		} {
			if strings.Contains(low, errCue) {
				return true
			}
		}
	}
	if isFailedSafely && strings.Contains(low, "remote worker") {
		for _, errCue := range []string{
			"execution failed",
			"dispatch failed",
			"startcascade failed",
			"sendusercascademessage failed",
			"reverse code_sync failed",
			"worktree setup failed",
			"executor error",
			"empty reply",
			"timed out",
			"timeout",
		} {
			if strings.Contains(low, errCue) {
				return true
			}
		}
	}
	return false
}

func origHasQuotaExhaustedText(low string) bool {
	for _, needle := range []string{
		"resourceexhausted",
		"resource_exhausted",
		"http 429",
		"status 429",
		"too many requests",
		"individual quota reached",
		"quota exceeded",
		"quota exhausted",
		"rate limit exceeded",
		"rate limit rejected (",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func checkInfraParity(t *testing.T, label, s string, isFailedSafely bool) {
	t.Helper()
	if got, want := BlockingDissentPolicy(s), origBlockingDissentPolicy(s); got != want {
		t.Fatalf("%s: BlockingDissentPolicy(%q) = %v, want %v", label, s, got, want)
	}
	if got, want := isInfraFailureText(s, isFailedSafely), origIsInfraFailureText(s, isFailedSafely); got != want {
		t.Fatalf("%s: isInfraFailureText(%q, %v) = %v, want %v", label, s, isFailedSafely, got, want)
	}
	if got, want := isInfraCredentialText(s), origIsInfraCredentialText(s); got != want {
		t.Fatalf("%s: isInfraCredentialText(%q) = %v, want %v", label, s, got, want)
	}
	if got, want := isInfraTimeoutText(s, isFailedSafely), origIsInfraTimeoutText(s, isFailedSafely); got != want {
		t.Fatalf("%s: isInfraTimeoutText(%q, %v) = %v, want %v", label, s, isFailedSafely, got, want)
	}
	if got, want := isInfraCodeSyncOrWorktreeText(s, isFailedSafely), origIsInfraCodeSyncOrWorktreeText(s, isFailedSafely); got != want {
		t.Fatalf("%s: isInfraCodeSyncOrWorktreeText(%q, %v) = %v, want %v", label, s, isFailedSafely, got, want)
	}
	if got, want := isInfraRemoteExecutionText(s, isFailedSafely), origIsInfraRemoteExecutionText(s, isFailedSafely); got != want {
		t.Fatalf("%s: isInfraRemoteExecutionText(%q, %v) = %v, want %v", label, s, isFailedSafely, got, want)
	}
	if got, want := hasQuotaExhaustedText(s), origHasQuotaExhaustedText(s); got != want {
		t.Fatalf("%s: hasQuotaExhaustedText(%q) = %v, want %v", label, s, got, want)
	}
}

func TestReviewPolicyParityGoldenSecondOracle(t *testing.T) {
	for _, tc := range buildBlockingDissentOracleInputs() {
		if got, want := BlockingDissentPolicy(tc.Text), origBlockingDissentPolicy(tc.Text); got != want {
			t.Fatalf("golden BlockingDissent[%s]: %v != %v", tc.ID, got, want)
		}
	}
	for _, tc := range buildInfraFailureTextOracleInputs() {
		if got, want := isInfraFailureText(tc.Text, tc.IsFailedSafely), origIsInfraFailureText(tc.Text, tc.IsFailedSafely); got != want {
			t.Fatalf("golden InfraFailure[%s]: %v != %v", tc.ID, got, want)
		}
	}
	for _, tc := range buildInfraCredentialOracleInputs() {
		if got, want := isInfraCredentialText(tc.Text), origIsInfraCredentialText(tc.Text); got != want {
			t.Fatalf("golden Cred[%s]: %v != %v", tc.ID, got, want)
		}
	}
	for _, tc := range buildInfraTimeoutOracleInputs() {
		if got, want := isInfraTimeoutText(tc.Text, tc.IsFailedSafely), origIsInfraTimeoutText(tc.Text, tc.IsFailedSafely); got != want {
			t.Fatalf("golden Timeout[%s]: %v != %v", tc.ID, got, want)
		}
	}
	for _, tc := range buildInfraCodeSyncOracleInputs() {
		if got, want := isInfraCodeSyncOrWorktreeText(tc.Text, tc.IsFailedSafely), origIsInfraCodeSyncOrWorktreeText(tc.Text, tc.IsFailedSafely); got != want {
			t.Fatalf("golden CodeSync[%s]: %v != %v", tc.ID, got, want)
		}
	}
	for _, tc := range buildInfraRemoteExecOracleInputs() {
		if got, want := isInfraRemoteExecutionText(tc.Text, tc.IsFailedSafely), origIsInfraRemoteExecutionText(tc.Text, tc.IsFailedSafely); got != want {
			t.Fatalf("golden Remote[%s]: %v != %v", tc.ID, got, want)
		}
	}
	for _, tc := range buildQuotaExhaustedOracleInputs() {
		if got, want := hasQuotaExhaustedText(tc.Text), origHasQuotaExhaustedText(tc.Text); got != want {
			t.Fatalf("golden Quota[%s]: %v != %v", tc.ID, got, want)
		}
	}
}

func TestReviewPolicyParityGeneratedCorpus(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x7265_7670, 0x2026_1216))

	policyPool := []string{
		"", " ", "\t", "block", "block_fast", "record", "advisory", "none",
		"BLOCK", "block ", " block", "block_fast ", "block\x00", "block\xff",
		"block\n", "\xff\xfe\x80", strings.Repeat("b", 2048), strings.Repeat("b", 2049),
	}
	frags := []string{
		"", " ", "   ", "\t", "\n", "\r\n", "\x00", "|", "\xff", "\xfe\xff", "é", "\u212a", "\u0130",
		"unit test", "go test", "assertion mismatch", "ok", "fail",
		"sso credential", "credential expired", "credentials expired", "certificate expired", "auth token expired",
		"context deadline exceeded", "deadline exceeded", "rpc timeout", "rpc timed out", "command timeout",
		"execution timed out", "i/o timeout", "dial tcp", "timed out waiting", "transport is closing",
		"connection reset by peer", "no comlink circuit", "comlink peer offline", "waitforconversationfullyidle",
		"timed out", "timeout", "deadline", "rpc", "stalled", "hang", "hung", "unavailable", "aborted", "cancel",
		"fail-closed", "index.lock", "index lock", "index.lock': file exists", "index.lock: file exists",
		"commit not materialized", "not materialized", "code_sync unpack fail", "code_sync", "code_sync failed",
		"worktree unpack failed", "deliverable git worktree", "missing", "absent", "not found", "mismatch",
		"remote verifier", "remote verifier execution failed", "remote verifier sendusercascademessage failed",
		"remote worker", "dispatchremotereview", "review dispatch failed", "review_request failed",
		"disconnected", "crashed", "panicked", "empty reply", "no assessment",
		"resourceexhausted", "resource_exhausted", "http 429", "status 429", "too many requests",
		"individual quota reached", "quota exceeded", "quota exhausted", "rate limit exceeded", "rate limit rejected (",
		"fail-closed dissent: remote verifier ", "remote worker ",
	}
	seps := []string{" ", "  ", ":", ": ", "|", "\n", "\t", "\xff", "\x00", "", "/"}

	const totalCases = 3000
	for i := range totalCases {
		var pol string
		if i < 500 && i%2 == 0 {
			pol = policyPool[rng.IntN(len(policyPool))]
		} else {
			n := rng.IntN(4)
			var b strings.Builder
			for range n {
				b.WriteString(frags[rng.IntN(len(frags))])
				b.WriteString(seps[rng.IntN(len(seps))])
			}
			pol = b.String()
		}
		if got, want := BlockingDissentPolicy(pol), origBlockingDissentPolicy(pol); got != want {
			t.Fatalf("gen/%04d: BlockingDissentPolicy(%q) = %v, want %v", i, pol, got, want)
		}

		var sb strings.Builder
		parts := rng.IntN(8)
		for p := range parts {
			if p > 0 {
				sb.WriteString(seps[rng.IntN(len(seps))])
			}
			sb.WriteString(frags[rng.IntN(len(frags))])
		}
		if rng.IntN(20) == 0 {
			// Exercise a multi-kilobyte message with an extra fragment after padding.
			sb.WriteString(strings.Repeat("x", 2100))
			sb.WriteString(frags[rng.IntN(len(frags))])
		}
		s := sb.String()
		switch rng.IntN(4) {
		case 0:
			s = strings.ToUpper(s)
		case 1:
			s = "  " + s + "\t\n"
		}
		checkInfraParity(t, fmt.Sprintf("gen/%04d", i), s, rng.IntN(2) == 1)
	}
}

func TestReviewPolicyParityAdversarialAndBoundary(t *testing.T) {
	pad := strings.Repeat("a", 2040)
	longMid := strings.Repeat("b", 2500)

	cases := []struct {
		id     string
		text   string
		failed bool
	}{
		{"empty", "", false},
		{"empty_failed", "", true},
		{"null_byte", "\x00", false},
		{"invalid_utf8_alone", "\xff\xfe\xfd", true},
		{"block_overlong", "block" + strings.Repeat(" ", 2048), false},
		{"block_invalid_utf8", "block\xff", false},
		{"wfci_cue_far_apart", "waitforconversationfullyidle " + longMid + " cancel", false},
		{"timed_out_unit_test_far", "timed out " + longMid + " unit test", true},
		{"timed_out_go_test_far", "timed out " + longMid + " go test", true},
		{"dgw_miss_far_apart", "deliverable git worktree " + longMid + " not materialized", false},
		{"miss_before_dgw_far", "not found " + longMid + " deliverable git worktree", false},
		{"rv_cue_far_apart", "remote verifier " + longMid + " panicked", false},
		{"cue_before_rv_far", "panicked " + longMid + " remote verifier", false},
		{"rw_cue_far_apart", "remote worker " + longMid + " reverse code_sync failed", true},
		{"cross_2048_boundary_rem", pad + "remote verifier sendusercascademessage failed" + "zzz", false},
		{"cross_2048_boundary_quota", pad + "individual quota reached" + "zzz", false},
		{"invalid_utf8_mid_phrase", "context\xffdeadline exceeded", false},
		{"kelvin_to_k_cred", "auth to\u212aen expired", false},
		{"dotted_i_quota", "rate l\u0130mit exceeded", false},
	}
	for _, tc := range cases {
		checkInfraParity(t, "adv/"+tc.id, tc.text, tc.failed)
	}

	// Verify Fari generated entrypoints themselves reject unsanitized / over-long inputs.
	badBlock := DefaultDecideBlockingDissentInput()
	badBlock.Policy = strings.Repeat("a", 65537)
	if _, err := DecideBlockingDissent(badBlock); err == nil {
		t.Fatal("DecideBlockingDissent accepted >65536-byte input")
	}
	badInfra := DefaultClassifyInfraTextInput()
	badInfra.Text = "hello\xffworld"
	if _, err := ClassifyInfraText(badInfra); err == nil {
		t.Fatal("ClassifyInfraText accepted invalid UTF-8 input")
	}
	badInfra.Text = strings.Repeat("a", 65537)
	if _, err := ClassifyInfraText(badInfra); err == nil {
		t.Fatal("ClassifyInfraText accepted >65536-byte input")
	}
}

var benchSinkBool bool

func BenchmarkOrigBlockingDissentPolicy(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origBlockingDissentPolicy("block_fast")
	}
}

func BenchmarkBlockingDissentPolicy(b *testing.B) {
	for b.Loop() {
		benchSinkBool = BlockingDissentPolicy("block_fast")
	}
}

const benchSampleText = "fail-closed dissent: remote verifier SendUserCascadeMessage failed: status 429 Too Many Requests: ResourceExhausted"

func BenchmarkOrigIsInfraFailureText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origIsInfraFailureText(benchSampleText, false)
	}
}

func BenchmarkIsInfraFailureText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = isInfraFailureText(benchSampleText, false)
	}
}

func BenchmarkOrigIsInfraCredentialText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origIsInfraCredentialText(benchSampleText)
	}
}

func BenchmarkIsInfraCredentialText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = isInfraCredentialText(benchSampleText)
	}
}

func BenchmarkOrigIsInfraTimeoutText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origIsInfraTimeoutText(benchSampleText, false)
	}
}

func BenchmarkIsInfraTimeoutText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = isInfraTimeoutText(benchSampleText, false)
	}
}

func BenchmarkOrigIsInfraCodeSyncOrWorktreeText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origIsInfraCodeSyncOrWorktreeText(benchSampleText, false)
	}
}

func BenchmarkIsInfraCodeSyncOrWorktreeText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = isInfraCodeSyncOrWorktreeText(benchSampleText, false)
	}
}

func BenchmarkOrigIsInfraRemoteExecutionText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origIsInfraRemoteExecutionText(benchSampleText, false)
	}
}

func BenchmarkIsInfraRemoteExecutionText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = isInfraRemoteExecutionText(benchSampleText, false)
	}
}

func BenchmarkOrigHasQuotaExhaustedText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = origHasQuotaExhaustedText(benchSampleText)
	}
}

func BenchmarkHasQuotaExhaustedText(b *testing.B) {
	for b.Loop() {
		benchSinkBool = hasQuotaExhaustedText(benchSampleText)
	}
}

// Project individual flags for comparison with the original Go predicates.
func isInfraCredentialText(low string) bool {
	res, err := evalInfraText(low, false)
	return err == nil && res.Cred
}

func isInfraTimeoutText(low string, isFailedSafely bool) bool {
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Timeout
}

func isInfraCodeSyncOrWorktreeText(low string, isFailedSafely bool) bool {
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Codesync
}

func isInfraRemoteExecutionText(low string, isFailedSafely bool) bool {
	res, err := evalInfraText(low, isFailedSafely)
	return err == nil && res.Remote
}

// hasQuotaExhaustedText reports whether normalized lowercase text contains an
// explicit quota-exhaustion or HTTP 429 marker.
func hasQuotaExhaustedText(low string) bool {
	res, err := evalInfraText(low, false)
	return err == nil && res.Quota
}

func TestInfraTextInputBoundary(t *testing.T) {
	n := limits.V1.InputTextBytes
	for _, tc := range []struct {
		label, text string
		failed      bool
	}{
		{"split_marker", strings.Repeat("x", n-7) + "remote verifier sendusercascademessage failed", false},
		{"late_exclusion", "timed out " + strings.Repeat("x", n) + " go test", true},
		{"late_cue", "remote worker " + strings.Repeat("x", n) + " executor error", true},
		{"late_marker", "panicked " + strings.Repeat("x", n) + " remote verifier", false},
		{"three_windows", "deliverable git worktree " + strings.Repeat("x", 2*n) + " missing", false},
	} {
		checkInfraParity(t, tc.label, tc.text, tc.failed)
	}
	const prefix = "fail-closed dissent: remote verifier execution failed: "
	report := prefix + strings.Repeat("x", n-len(prefix)-4) + "HTTP 429"
	if !IsQuotaExhaustedReview(report) || IsQuotaExhaustedReview(report+" code_sync") {
		t.Fatal("quota marker across input windows or later exclusion misclassified")
	}
	worker := "remote worker " + strings.Repeat("x", n) + " timed out: quota exceeded"
	if !IsQuotaExhaustedWorkReport("", worker) || IsQuotaExhaustedWorkReport("", worker+" packet_mesh") {
		t.Fatal("remote worker quota marker or later exclusion misclassified")
	}
}

func BenchmarkQuotaReviewLong(b *testing.B) {
	assessment := "fail-closed dissent: remote verifier execution failed: " + strings.Repeat("many details to process ", 300) + "HTTP 429"
	b.ReportAllocs()
	for b.Loop() {
		if !IsQuotaExhaustedReview(assessment) {
			b.Fatal("quota marker missed")
		}
	}
}
