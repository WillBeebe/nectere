package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execagents"
)

func TestMulticall_Argv0DispatchAll8Roles(t *testing.T) {
	t.Parallel()

	wantRoles := []string{
		"nectere-actuator",
		"nectere-budget-treasurer",
		"nectere-event-sentinel",
		"nectere-gate-witness",
		"nectere-liveness-detector",
		"nectere-mesh-broker",
		"nectere-pacer",
		"nectere-proof-verifier",
	}
	gotRoles := canonicalRoleNames()
	if !slices.Equal(gotRoles, wantRoles) {
		t.Fatalf("canonicalRoleNames() = %v, want %v", gotRoles, wantRoles)
	}

	initReq := `{"id":"init-1","type":"init"}`
	for _, role := range wantRoles {
		t.Run(role, func(t *testing.T) {
			t.Parallel()

			// Symlink path with directory prefix -> --version parity.
			var out, errBuf bytes.Buffer
			code := run([]string{filepath.Join("/usr/local/bin", role), "--version"}, strings.NewReader(""), &out, &errBuf)
			if code != 0 {
				t.Fatalf("argv0=%s --version exit=%d stderr=%q", role, code, errBuf.String())
			}
			wantVer := role + " " + activeconv.BinaryVersion + "\n"
			if out.String() != wantVer {
				t.Fatalf("argv0=%s --version stdout=%q, want %q", role, out.String(), wantVer)
			}

			// Windows .exe suffix + --oneshot NDJSON init roundtrip.
			out.Reset()
			errBuf.Reset()
			code = run([]string{role + ".exe", "--oneshot"}, strings.NewReader(initReq), &out, &errBuf)
			if code != 0 {
				t.Fatalf("argv0=%s.exe --oneshot exit=%d stderr=%q stdout=%q", role, code, errBuf.String(), out.String())
			}
			var resp execagents.OutgoingMessage
			if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
				t.Fatalf("decode oneshot response for %s: %v (raw=%q)", role, err, out.String())
			}
			if !resp.OK || !resp.ZeroLLMTokens || resp.ID != "init-1" || len(resp.Capabilities) == 0 {
				t.Fatalf("unexpected init response for %s: %+v", role, resp)
			}
		})
	}
}

func TestMulticall_RoleFlagAndPositionalDispatch(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		argv     []string
		wantRole string
	}{
		{name: "flag_eq_full", argv: []string{"nectere-exec", "--role=nectere-pacer", "--version"}, wantRole: "nectere-pacer"},
		{name: "flag_space_short", argv: []string{"nectere-exec", "--role", "gate-witness", "--version"}, wantRole: "nectere-gate-witness"},
		{name: "single_dash_role", argv: []string{"nectere-exec", "-role=proof-verifier", "--version"}, wantRole: "nectere-proof-verifier"},
		{name: "flag_after_version", argv: []string{"nectere-exec", "--version", "--role", "actuator"}, wantRole: "nectere-actuator"},
		{name: "positional_short", argv: []string{"nectere-exec", "mesh-broker", "--version"}, wantRole: "nectere-mesh-broker"},
		{name: "positional_full", argv: []string{"nectere-exec", "nectere-budget-treasurer", "--version"}, wantRole: "nectere-budget-treasurer"},
		{name: "positional_liveness", argv: []string{"nectere-exec", "liveness-detector", "--version"}, wantRole: "nectere-liveness-detector"},
		{name: "positional_sentinel", argv: []string{"nectere-exec", "event-sentinel", "--version"}, wantRole: "nectere-event-sentinel"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var out, errBuf bytes.Buffer
			code := run(tc.argv, strings.NewReader(""), &out, &errBuf)
			if code != 0 {
				t.Fatalf("argv=%v exit=%d stderr=%q", tc.argv, code, errBuf.String())
			}
			want := tc.wantRole + " " + activeconv.BinaryVersion + "\n"
			if out.String() != want {
				t.Fatalf("argv=%v stdout=%q, want %q", tc.argv, out.String(), want)
			}
		})
	}

	// Verify --role with --oneshot forwards payload to engine cleanly.
	var out, errBuf bytes.Buffer
	code := run([]string{"nectere-exec", "--role", "pacer", "--oneshot"}, strings.NewReader(`{"id":"p-1","type":"init"}`), &out, &errBuf)
	if code != 0 {
		t.Fatalf("--role pacer --oneshot exit=%d stderr=%q", code, errBuf.String())
	}
	var resp execagents.OutgoingMessage
	if err := json.Unmarshal(out.Bytes(), &resp); err != nil || !resp.OK || resp.ID != "p-1" {
		t.Fatalf("unexpected pacer oneshot resp: err=%v resp=%+v", err, resp)
	}

	// Verify --list-roles, --version, and --help on bare nectere-exec.
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"nectere-exec", "--list-roles"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--list-roles exit=%d stderr=%q", code, errBuf.String())
	}
	listed := strings.Split(strings.TrimSpace(out.String()), "\n")
	if !slices.Equal(listed, canonicalRoleNames()) {
		t.Fatalf("--list-roles = %v, want %v", listed, canonicalRoleNames())
	}

	out.Reset()
	errBuf.Reset()
	if code := run([]string{"nectere-exec", "--version"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--version exit=%d stderr=%q", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "nectere-exec "+activeconv.BinaryVersion) {
		t.Fatalf("unexpected --version output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run([]string{"nectere-exec", "--help"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--help exit=%d stderr=%q", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "nectere-pacer") {
		t.Fatalf("expected usage to list roles, got %q", errBuf.String())
	}
}

func TestMulticall_UnknownAndMissingRoleErrors(t *testing.T) {
	t.Parallel()

	badCases := [][]string{
		{"nectere-exec"},
		{"nectere-exec", "--role"},
		{"nectere-exec", "--role="},
		{"nectere-exec", "--role", "does-not-exist"},
		{"nectere-exec", "unknown-subcommand"},
	}
	for _, argv := range badCases {
		var out, errBuf bytes.Buffer
		if code := run(argv, strings.NewReader(""), &out, &errBuf); code != 2 {
			t.Fatalf("argv=%v exit=%d, want 2 (stdout=%q stderr=%q)", argv, code, out.String(), errBuf.String())
		}
		if errBuf.Len() == 0 {
			t.Fatalf("argv=%v expected diagnostic on stderr", argv)
		}
	}
}

func TestMulticall_ParityWithIndividualCmdEntrypoints(t *testing.T) {
	t.Parallel()

	matches, err := filepath.Glob(filepath.Join("..", "nectere-*", "main.go"))
	if err != nil {
		t.Fatalf("glob cmd/nectere-*/main.go: %v", err)
	}
	runCLIRe := regexp.MustCompile(`execagents\.RunCLI\(\s*"([^"]+)"`)
	var discovered []string
	for _, path := range matches {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		m := runCLIRe.FindSubmatch(data)
		if len(m) != 2 {
			continue // skips nectere-mcp, nectere-hook, and nectere-exec itself
		}
		discovered = append(discovered, string(m[1]))
	}
	slices.Sort(discovered)
	want := canonicalRoleNames()
	if !slices.Equal(discovered, want) {
		t.Fatalf("cmd/nectere-*/main.go execagents roles = %v, multicall registered = %v", discovered, want)
	}
}

func TestMulticall_SymlinkBinaryDispatch(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("skipping live go build symlink test in -short; covered by in-process argv[0] dispatch tests")
	}

	tmpDir := t.TempDir()
	binPath := filepath.Join(tmpDir, "nectere-exec")
	build := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build nectere-exec: %v\n%s", err, out)
	}

	for _, role := range canonicalRoleNames() {
		linkPath := filepath.Join(tmpDir, role)
		if err := os.Symlink(binPath, linkPath); err != nil {
			t.Fatalf("symlink %s: %v", role, err)
		}
		cmd := exec.Command(linkPath, "--version")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s --version: %v\n%s", role, err, out)
		}
		want := role + " " + activeconv.BinaryVersion + "\n"
		if string(out) != want {
			t.Fatalf("symlink %s --version = %q, want %q", role, string(out), want)
		}
	}
}
