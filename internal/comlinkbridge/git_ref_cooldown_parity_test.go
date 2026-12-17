package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const gitRefCooldownOraclePath = "testdata/git_ref_cooldown_oracle.json"

type gitRefCooldownOracleFixture struct {
	Version          int                         `json:"version"`
	LocalURLCases    []gitRefLocalURLOracleCase  `json:"local_url_cases"`
	FetchFailureCase []gitRefFetchFailOracleCase `json:"fetch_failure_cases"`
}

type gitRefLocalURLOracleCase struct {
	Bytes     []byte `json:"bytes"`
	WantLocal bool   `json:"want_local"`
}

type gitRefFetchFailOracleCase struct {
	Bytes    []byte `json:"bytes"`
	WantFail bool   `json:"want_fail"`
}

// origIsLocalFilesystemGitURL retains the pre-port Go implementation verbatim
// from git_ref_cooldown.go:44-47 as a test-only second oracle.
func origIsLocalFilesystemGitURL(raw string) bool {
	u := strings.ToLower(strings.TrimSpace(raw))
	return u == "" || strings.HasPrefix(u, "/") || strings.HasPrefix(u, "file://")
}

// origIsPeerGitRefFetchFailureText retains the pre-port Go implementation verbatim
// from git_ref_cooldown.go:329-358 as a test-only second oracle.
func origIsPeerGitRefFetchFailureText(text string) bool {
	low := strings.ToLower(text)
	if !strings.Contains(low, "git fetch remote ref") {
		return false
	}
	if strings.Contains(low, "couldn't find remote ref") || strings.Contains(low, "could not find remote ref") {
		return false
	}
	for _, needle := range []string{
		"exit status 128",
		"login required",
		"remote helper",
		"authentication failed",
		"could not read from remote",
		"permission denied",
		"terminal prompts disabled",
		"unable to access",
		"does not appear to be a git repository",
		"not a git repository",
		"no such remote",
		"expired",
		"401 unauthorized",
		"403 forbidden",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func gitRefLocalURLBoundaryInputs() []string {
	return []string{
		"",
		"   \t\n\r ",
		"\u00a0",
		"/",
		"///",
		"  /tmp/repo ",
		"file:///tmp/repo",
		"FILE:///TMP/REPO",
		"  File://localhost/repo  ",
		"file:/missing-double-slash",
		"https://github.com/org/repo.git",
		"ssh://git@example.com/repo.git",
		"git@example.com:org/repo.git",
		"ssh://example.com/file://repo",
		"/\xff/bad-utf8",
		"file://\x00\xff",
		"\xff/not-local",
		"file://" + strings.Repeat("a", 3000),
		"https://" + strings.Repeat("b", 3000),
		strings.Repeat(" ", 2500) + "/local",
	}
}

func gitRefFetchFailBoundaryInputs() []string {
	return []string{
		"",
		"   ",
		"exit status 128",
		"git fetch remote ref failed",
		"GIT FETCH REMOTE REF: EXIT STATUS 128",
		"git fetch remote ref: couldn't find remote ref refs/heads/main (exit status 128)",
		"git fetch remote ref: could not find remote ref (permission denied)",
		"git fetch remote ref: Login Required",
		"git fetch remote ref: remote helper died",
		"git fetch remote ref: Authentication Failed",
		"git fetch remote ref: Could Not Read From Remote repository",
		"git fetch remote ref: Permission Denied (publickey)",
		"git fetch remote ref: terminal prompts disabled",
		"git fetch remote ref: unable to access https://x",
		"git fetch remote ref: does not appear to be a git repository",
		"git fetch remote ref: not a git repository",
		"git fetch remote ref: no such remote 'peer'",
		"git fetch remote ref: token expired",
		"git fetch remote ref: 401 Unauthorized",
		"git fetch remote ref: 403 Forbidden",
		"git\nfetch remote ref: permission denied",
		"git fetch remote ref: permission\xffdenied",
		"git fetch remote ref" + strings.Repeat("x", 2200) + "403 forbidden",
		"git fetch remote ref" + strings.Repeat("x", 2038) + "does not appear to be a git repository",
		"git fetch remote ref" + strings.Repeat("x", 2200) + "could not find remote ref" + strings.Repeat("y", 2200) + "exit status 128",
		"git fetch remote ref: \x00\xff permission denied",
	}
}

func TestGitRefCooldownOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		localCases := make([]gitRefLocalURLOracleCase, 0)
		for _, raw := range gitRefLocalURLBoundaryInputs() {
			localCases = append(localCases, gitRefLocalURLOracleCase{
				Bytes:     []byte(raw),
				WantLocal: isLocalFilesystemGitURL(raw),
			})
		}
		failCases := make([]gitRefFetchFailOracleCase, 0)
		for _, text := range gitRefFetchFailBoundaryInputs() {
			failCases = append(failCases, gitRefFetchFailOracleCase{
				Bytes:    []byte(text),
				WantFail: isPeerGitRefFetchFailureText(text),
			})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(gitRefCooldownOracleFixture{
			Version:          1,
			LocalURLCases:    localCases,
			FetchFailureCase: failCases,
		}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(gitRefCooldownOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(gitRefCooldownOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: local=%d fail=%d", gitRefCooldownOraclePath, len(localCases), len(failCases))
	}

	raw, err := os.ReadFile(gitRefCooldownOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", gitRefCooldownOraclePath, err)
	}
	var fix gitRefCooldownOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", gitRefCooldownOraclePath, err)
	}
	if len(fix.LocalURLCases) != len(gitRefLocalURLBoundaryInputs()) {
		t.Fatalf("expected %d local cases, got %d", len(gitRefLocalURLBoundaryInputs()), len(fix.LocalURLCases))
	}
	if len(fix.FetchFailureCase) != len(gitRefFetchFailBoundaryInputs()) {
		t.Fatalf("expected %d fetch fail cases, got %d", len(gitRefFetchFailBoundaryInputs()), len(fix.FetchFailureCase))
	}
	for i, tc := range fix.LocalURLCases {
		rawStr := string(tc.Bytes)
		if got := isLocalFilesystemGitURL(rawStr); got != tc.WantLocal {
			t.Fatalf("local[%d] %q: got %v want %v", i, rawStr, got, tc.WantLocal)
		}
		if got := origIsLocalFilesystemGitURL(rawStr); got != tc.WantLocal {
			t.Fatalf("orig local[%d] %q: got %v want %v", i, rawStr, got, tc.WantLocal)
		}
	}
	for i, tc := range fix.FetchFailureCase {
		textStr := string(tc.Bytes)
		if got := isPeerGitRefFetchFailureText(textStr); got != tc.WantFail {
			t.Fatalf("fail[%d] %q: got %v want %v", i, fmt.Sprintf("%.40q", textStr), got, tc.WantFail)
		}
		if got := origIsPeerGitRefFetchFailureText(textStr); got != tc.WantFail {
			t.Fatalf("orig fail[%d] %q: got %v want %v", i, fmt.Sprintf("%.40q", textStr), got, tc.WantFail)
		}
	}
}

func TestGitRefCooldownParity(t *testing.T) {
	urlCorpus := []string{"/", "file://", "file:///tmp/repo", "https://example.com", "ssh://host/repo"}
	for _, raw := range append(gitRefLocalURLBoundaryInputs(), "  file:///\u017f\u212a  ", "\u017ffile:///x", "\u212a/y") {
		if got, want := isLocalFilesystemGitURL(raw), origIsLocalFilesystemGitURL(raw); got != want {
			t.Fatalf("local boundary %q: got %v want %v", raw, got, want)
		}
	}
	rng := newParityPCG(0x201)
	for i := range 2500 {
		raw := string(rng.genBytes(128, urlCorpus))
		if got, want := isLocalFilesystemGitURL(raw), origIsLocalFilesystemGitURL(raw); got != want {
			t.Fatalf("local generated[%d] %q: got %v want %v", i, fmt.Sprintf("%.40q", raw), got, want)
		}
	}

	failCorpus := []string{
		"git fetch remote ref",
		"couldn't find remote ref",
		"could not find remote ref",
		"exit status 128",
		"login required",
		"remote helper",
		"authentication failed",
		"could not read from remote",
		"permission denied",
		"terminal prompts disabled",
		"unable to access",
		"does not appear to be a git repository",
		"not a git repository",
		"no such remote",
		"expired",
		"401 unauthorized",
		"403 forbidden",
	}
	for _, text := range gitRefFetchFailBoundaryInputs() {
		if got, want := isPeerGitRefFetchFailureText(text), origIsPeerGitRefFetchFailureText(text); got != want {
			t.Fatalf("fail boundary %q: got %v want %v", fmt.Sprintf("%.60q", text), got, want)
		}
	}
	for i := range 2500 {
		var text string
		if i%2 == 0 {
			// Compose multi-phrase texts possibly spanning 2048-byte boundaries.
			p1 := failCorpus[rng.nextIntN(len(failCorpus))]
			p2 := failCorpus[rng.nextIntN(len(failCorpus))]
			padLen := rng.nextIntN(2600)
			pad := strings.Repeat(" ", 1+rng.nextIntN(2)) + strings.Repeat("z", padLen)
			text = p1 + pad + p2
			if rng.nextIntN(4) == 0 {
				text = strings.ToUpper(text)
			}
		} else {
			text = string(rng.genBytes(256, failCorpus))
		}
		if got, want := isPeerGitRefFetchFailureText(text), origIsPeerGitRefFetchFailureText(text); got != want {
			t.Fatalf("fail generated[%d] %q: got %v want %v", i, fmt.Sprintf("%.60q", text), got, want)
		}
	}
}

func BenchmarkIsLocalFilesystemGitURLOld(b *testing.B) {
	inputs := []string{"file:///tmp/repo", "https://github.com/org/repo.git", "/srv/git/r", ""}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsLocalFilesystemGitURL(inputs[i%len(inputs)])
	}
}

func BenchmarkIsLocalFilesystemGitURLNew(b *testing.B) {
	inputs := []string{"file:///tmp/repo", "https://github.com/org/repo.git", "/srv/git/r", ""}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = isLocalFilesystemGitURL(inputs[i%len(inputs)])
	}
}

func BenchmarkIsPeerGitRefFetchFailureTextOld(b *testing.B) {
	inputs := []string{
		"git fetch remote ref: Permission Denied (publickey)",
		"git fetch remote ref: couldn't find remote ref refs/heads/main",
		"unrelated log line without errors",
	}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsPeerGitRefFetchFailureText(inputs[i%len(inputs)])
	}
}

func BenchmarkIsPeerGitRefFetchFailureTextNew(b *testing.B) {
	inputs := []string{
		"git fetch remote ref: Permission Denied (publickey)",
		"git fetch remote ref: couldn't find remote ref refs/heads/main",
		"unrelated log line without errors",
	}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = isPeerGitRefFetchFailureText(inputs[i%len(inputs)])
	}
}

func TestBridgeFariInputWindows(t *testing.T) {
	const width = 64 << 10
	// Cross a window edge with a phrase, then separate the request and
	// error by another full window. A late propagation miss overrides both.
	pad := strings.Repeat(".", width)
	request := pad[:width-5] + "git fetch remote ref"
	failure := request + pad + "permission denied"
	for _, s := range []string{request, failure, failure + pad + "couldn't find remote ref", "exit status 128" + pad + request} {
		if got, want := isPeerGitRefFetchFailureText(s), origIsPeerGitRefFetchFailureText(s); got != want {
			t.Fatalf("fetch classification over %d bytes = %t, want %t", len(s), got, want)
		}
	}
	if !hasModelEnumMarker(pad[:width-2]+"model_") || hasModelEnumMarker(pad+"mod\x00el_") {
		t.Fatal("marker must span windows without joining invalid bytes")
	}
}
