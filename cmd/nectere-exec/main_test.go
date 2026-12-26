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

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

var expected12Roles = []string{
	"nectere-actuator",
	"nectere-bft-authority",
	"nectere-budget-treasurer",
	"nectere-custody-gate",
	"nectere-event-sentinel",
	"nectere-gate-witness",
	"nectere-liveness-detector",
	"nectere-mesh-broker",
	"nectere-pacer",
	"nectere-proof-verifier",
	"nectere-threshold-custodian",
	"nectere-verify-worker",
}

func TestMulticall_Argv0Dispatch(t *testing.T) {
	t.Parallel()

	gotRoles := canonicalRoleNames()
	if len(gotRoles) != 12 || !slices.Equal(gotRoles, expected12Roles) {
		t.Fatalf("canonicalRoleNames() = %v (len=%d), want %v (len=12)", gotRoles, len(gotRoles), expected12Roles)
	}

	initReq := `{"id":"init-1","type":"init"}`
	for _, role := range expected12Roles {
		// External roles need the signed plugin fixture below.
		if execRolesByBinary[role].newEngine == nil {
			continue
		}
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

	for _, spec := range execRoleSpecs {
		if spec.newEngine == nil {
			continue
		}
		t.Run("all_variants_"+spec.shortName, func(t *testing.T) {
			t.Parallel()
			wantVer := spec.binaryName + " " + activeconv.BinaryVersion + "\n"
			variants := [][]string{
				{"nectere-exec", "--role=" + spec.binaryName, "--version"},
				{"nectere-exec", "--role", spec.shortName, "--version"},
				{"nectere-exec", "-role=" + spec.shortName, "--version"},
				{"nectere-exec", "--version", "--role", spec.shortName},
				{"nectere-exec", spec.shortName, "--version"},
				{"nectere-exec", spec.binaryName, "--version"},
			}
			for _, argv := range variants {
				var out, errBuf bytes.Buffer
				code := run(argv, strings.NewReader(""), &out, &errBuf)
				if code != 0 {
					t.Fatalf("argv=%v exit=%d stderr=%q", argv, code, errBuf.String())
				}
				if out.String() != wantVer {
					t.Fatalf("argv=%v stdout=%q, want %q", argv, out.String(), wantVer)
				}
			}
		})
	}

	// Verify --role and positional --oneshot payload forwarding for legacy and new Style #3 roles.
	for _, tc := range []struct {
		name string
		argv []string
		id   string
	}{
		{name: "verify_worker", argv: []string{"nectere-exec", "--role", "verify-worker", "--oneshot"}, id: "vw-1"},
		{name: "threshold_custodian", argv: []string{"nectere-exec", "threshold-custodian", "--oneshot"}, id: "tc-1"},
		{name: "bft_authority", argv: []string{"nectere-exec", "--role=bft-authority", "--oneshot"}, id: "bft-1"},
		{name: "custody_gate", argv: []string{"nectere-exec", "--role", "custody-gate", "--oneshot"}, id: "cg-1"},
		{name: "custody_gate_pos", argv: []string{"nectere-exec", "nectere-custody-gate", "--oneshot"}, id: "cg-2"},
	} {
		var out, errBuf bytes.Buffer
		req := `{"id":"` + tc.id + `","type":"init"}`
		code := run(tc.argv, strings.NewReader(req), &out, &errBuf)
		if code != 0 {
			t.Fatalf("%s oneshot exit=%d stderr=%q", tc.name, code, errBuf.String())
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal(out.Bytes(), &resp); err != nil || !resp.OK || !resp.ZeroLLMTokens || resp.ID != tc.id || len(resp.Capabilities) == 0 {
			t.Fatalf("unexpected %s oneshot resp: err=%v resp=%+v", tc.name, err, resp)
		}
	}

	// Verify --list-roles, --version, and --help on bare nectere-exec.
	var out, errBuf bytes.Buffer
	if code := run([]string{"nectere-exec", "--list-roles"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--list-roles exit=%d stderr=%q", code, errBuf.String())
	}
	listed := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(listed) != 12 || !slices.Equal(listed, expected12Roles) {
		t.Fatalf("--list-roles = %v (len=%d), want %v", listed, len(listed), expected12Roles)
	}

	out.Reset()
	errBuf.Reset()
	if code := run([]string{"nectere-exec", "--version"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--version exit=%d stderr=%q", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "nectere-exec "+activeconv.BinaryVersion) {
		t.Fatalf("unexpected --version output: %q", out.String())
	}
	for _, role := range expected12Roles {
		if !strings.Contains(out.String(), role) {
			t.Fatalf("--version output missing role %q: %q", role, out.String())
		}
	}

	out.Reset()
	errBuf.Reset()
	if code := run([]string{"nectere-exec", "--help"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--help exit=%d stderr=%q", code, errBuf.String())
	}
	for _, role := range []string{"nectere-pacer", "nectere-verify-worker", "nectere-threshold-custodian", "nectere-bft-authority", "nectere-custody-gate"} {
		if !strings.Contains(errBuf.String(), role) {
			t.Fatalf("expected usage to list %q, got %q", role, errBuf.String())
		}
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

func TestMulticall_ParityWithCmdEntrypointsAndAgents(t *testing.T) {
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
	wantRegistered := canonicalRoleNames()
	for _, role := range discovered {
		if !slices.Contains(wantRegistered, role) {
			t.Fatalf("cmd/nectere-*/main.go role %q not registered in multicall (%v)", role, wantRegistered)
		}
	}
	var multicallOnly []string
	for _, role := range wantRegistered {
		if !slices.Contains(discovered, role) && execRolesByBinary[role].newEngine != nil {
			multicallOnly = append(multicallOnly, role)
		}
	}
	wantMulticallOnly := []string{
		"nectere-bft-authority",
		"nectere-custody-gate",
		"nectere-threshold-custodian",
		"nectere-verify-worker",
	}
	if !slices.Equal(multicallOnly, wantMulticallOnly) {
		t.Fatalf("multicall-only roles = %v, want %v", multicallOnly, wantMulticallOnly)
	}

	// Verify every Style #3 agent.json command_spec referencing bin/nectere-* resolves via nectere-exec.
	agentManifests, err := filepath.Glob(filepath.Join("..", "..", "agents", "*", "agent.json"))
	if err != nil {
		t.Fatalf("glob agents/*/agent.json: %v", err)
	}
	checkedStyle3 := 0
	for _, path := range agentManifests {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var manifest struct {
			Name        string `json:"name"`
			CommandSpec *struct {
				Command string   `json:"command"`
				Args    []string `json:"args"`
			} `json:"command_spec"`
		}
		if err := json.Unmarshal(raw, &manifest); err != nil {
			t.Fatalf("unmarshal %s: %v", path, err)
		}
		if manifest.CommandSpec == nil {
			continue
		}
		cmd := strings.TrimSpace(manifest.CommandSpec.Command)
		if cmd == "bin/nectere-exec" {
			roleArg, _, _, _, _, err := parseMulticallArgs(manifest.CommandSpec.Args)
			if err != nil {
				t.Fatalf("%s parseMulticallArgs(%v): %v", path, manifest.CommandSpec.Args, err)
			}
			if _, ok := lookupExecRole(roleArg); !ok {
				t.Fatalf("%s references unknown nectere-exec role %q", path, roleArg)
			}
			checkedStyle3++
		} else if strings.HasPrefix(cmd, "bin/nectere-") && cmd != "bin/nectere-mcp" && cmd != "bin/nectere-hook" {
			if _, ok := matchArgv0Role(cmd); !ok {
				t.Fatalf("%s command %q does not resolve via multicall symlink dispatch", path, cmd)
			}
			checkedStyle3++
		}
	}
	if checkedStyle3 != 10 {
		t.Fatalf("checked %d Style #3 agent manifests, want 10", checkedStyle3)
	}
	if _, ok := matchArgv0Role("bin/nectere-liveness-detector"); !ok {
		t.Fatalf("hybrid role bin/nectere-liveness-detector does not resolve via multicall symlink dispatch")
	}
}

func TestMulticall_SymlinkBinaryDispatch(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("skipping signed binary builds under -short")
	}
	root := buildIsolatedMulticallPlugin(t)
	tmpDir := t.TempDir()
	binPath := filepath.Join(root, "bin", "nectere-exec")

	// Verify --list-roles, --role, and positional dispatch on the compiled multicall binary.
	listOut, err := exec.Command(binPath, "--list-roles").CombinedOutput()
	if err != nil {
		t.Fatalf("nectere-exec --list-roles: %v\n%s", err, listOut)
	}
	listed := strings.Split(strings.TrimSpace(string(listOut)), "\n")
	if !slices.Equal(listed, expected12Roles) {
		t.Fatalf("compiled --list-roles = %v, want %v", listed, expected12Roles)
	}

	for _, role := range expected12Roles {
		linkPath := filepath.Join(tmpDir, role)
		if err := os.Symlink(binPath, linkPath); err != nil {
			t.Fatalf("symlink %s: %v", role, err)
		}
		out, err := exec.Command(linkPath, "--version").CombinedOutput()
		if err != nil {
			t.Fatalf("%s --version: %v\n%s", role, err, out)
		}
		want := role + " " + activeconv.BinaryVersion + "\n"
		// The two isolated signed fake helpers report their own HelperVersion
		// ("0.1.0-fake"); real external helper builds live in integration/extcompat.
		// Keep their direct CLI and all three dispatch paths in lockstep.
		if role == "nectere-gate-witness" || role == "nectere-pacer" {
			want = role + " 0.1.0-fake\n"
			direct, err := exec.Command(filepath.Join(root, "bin", role), "--version").CombinedOutput()
			if err != nil || string(direct) != want {
				t.Fatalf("direct %s --version = %q, %v, want %q", role, direct, err, want)
			}
		}
		if string(out) != want {
			t.Fatalf("symlink %s --version = %q, want %q", role, string(out), want)
		}

		// Verify --role and positional dispatch for every role against compiled binary.
		spec := execRolesByBinary[role]
		if spec.newEngine == nil {
			for _, argv := range [][]string{{linkPath, "--oneshot"}, {binPath, "--role", spec.shortName, "--oneshot"}, {binPath, spec.binaryName, "--oneshot"}} {
				cmd := exec.Command(argv[0], argv[1:]...)
				cmd.Stdin = strings.NewReader(`{"id":"1","type":"init"}`)
				out, err := cmd.CombinedOutput()
				var resp execagents.OutgoingMessage
				if err != nil || json.Unmarshal(out, &resp) != nil || !resp.OK || !resp.ZeroLLMTokens || resp.ID != "1" || len(resp.Capabilities) == 0 {
					t.Fatalf("delegated %v: %v %s", argv, err, out)
				}
			}
			cmd := exec.Command(linkPath, "--unknown-argument")
			if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 2 {
				t.Fatalf("%s flag syntax exit code: %v", role, err)
			}
		}
		for _, argv := range [][]string{{"--role", spec.shortName, "--version"}, {spec.shortName, "--version"}} {
			out, err := exec.Command(binPath, argv...).CombinedOutput()
			if err != nil {
				t.Fatalf("nectere-exec %v: %v\n%s", argv, err, out)
			}
			if string(out) != want {
				t.Fatalf("nectere-exec %v = %q, want %q", argv, string(out), want)
			}
		}
	}

	// An unsigned sibling with the expected filename must never run, even
	// for an informational request through the compatibility alias. Replace via
	// temp file + atomic rename so a recently executed inode never hits ETXTBSY.
	pacerPath := filepath.Join(root, "bin", "nectere-pacer")
	tamperedTmp := pacerPath + ".tampered"
	if err := os.WriteFile(tamperedTmp, []byte("#!/bin/sh\necho tampered\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tamperedTmp, pacerPath); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binPath, "--role", "pacer", "--version")
	if out, err := cmd.Output(); err == nil || cmd.ProcessState.ExitCode() != 1 || len(out) > 0 {
		t.Fatalf("modified helper accepted: %v %q", err, out)
	}
}
