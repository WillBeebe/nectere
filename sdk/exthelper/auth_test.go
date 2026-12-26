package exthelper_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/sdk/exthelper"
)

func TestExecAuthEnvelope_RoundTripAndEnv(t *testing.T) {
	exp := time.Date(2026, 12, 26, 5, 0, 0, 0, time.UTC)
	env := exthelper.ExecAuthEnvelope{
		SidecarURL:    "http://127.0.0.1:18999/",
		ExecToken:     "nexexec1.payload.sig",
		SwarmID:       "swm-exec-1",
		MemberName:    "gate-witness",
		Role:          "verifier",
		PublicID:      "pub-hex-1234",
		WorkspaceRoot: "/tmp/ws",
		ExpiresAt:     exp,
	}

	raw, err := exthelper.MarshalExecAuthEnvelope(env)
	if err != nil {
		t.Fatalf("MarshalExecAuthEnvelope: %v", err)
	}
	for _, payload := range []string{raw, `{"type":"init","exec_auth":` + raw + `}`} {
		p, err := exthelper.ParseExecAuthEnvelope([]byte(payload))
		if err != nil {
			t.Fatalf("ParseExecAuthEnvelope(%s): %v", payload, err)
		}
		if p.Version != exthelper.ExecAuthEnvelopeVersion ||
			p.SidecarURL != "http://127.0.0.1:18999" ||
			p.ConversationID != "exec:swm-exec-1:gate-witness" ||
			!exthelper.IsExecConvID(p.ConversationID) ||
			!p.ExpiresAt.Equal(exp) {
			t.Fatalf("unexpected parsed envelope: %+v", p)
		}
	}

	extraEnv, err := exthelper.ExecAuthEnvelopeToEnv(env)
	if err != nil {
		t.Fatalf("ExecAuthEnvelopeToEnv: %v", err)
	}
	sanitized := exthelper.SanitizedSubprocessEnv([]string{
		"PATH=/usr/bin",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=secret-master",
		"NECTERE_RUNTIME_FILE=/tmp/runtime.json",
	}, extraEnv)
	envMap := make(map[string]string, len(sanitized))
	for _, kv := range sanitized {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	if _, leaked := envMap["ANTIGRAVITY_SIDECAR_UI_TOKEN"]; leaked {
		t.Fatal("SanitizedSubprocessEnv leaked master UI token")
	}

	fromEnv, found, err := exthelper.ParseExecAuthEnvelopeFromEnv(func(k string) string { return envMap[k] })
	if err != nil || !found || fromEnv.ExecToken != env.ExecToken || fromEnv.ConversationID != "exec:swm-exec-1:gate-witness" {
		t.Fatalf("ParseExecAuthEnvelopeFromEnv got (%+v, %v, %v)", fromEnv, found, err)
	}

	// Individual env overrides take precedence over JSON envelope.
	envMap[exthelper.EnvExecToken] = "nexexec1.override.sig"
	overridden, found, err := exthelper.ParseExecAuthEnvelopeFromEnv(func(k string) string { return envMap[k] })
	if err != nil || !found || overridden.ExecToken != "nexexec1.override.sig" {
		t.Fatalf("expected env override token, got (%+v, %v, %v)", overridden, found, err)
	}

	// Absent bootstrap vars return found=false, err=nil even when stray non-primary keys exist.
	for _, lookup := range []func(string) string{
		func(string) string { return "" },
		func(k string) string {
			if k == exthelper.EnvExecSwarmID || k == exthelper.EnvExecMemberName {
				return "stray"
			}
			return ""
		},
	} {
		_, found, err := exthelper.ParseExecAuthEnvelopeFromEnv(lookup)
		if found || err != nil {
			t.Fatalf("expected found=false err=nil, got found=%v err=%v", found, err)
		}
	}

	// Malformed JSON in env returns found=true and ErrInvalidExecAuthEnvelope.
	_, found, err = exthelper.ParseExecAuthEnvelopeFromEnv(func(k string) string {
		if k == exthelper.EnvExecAuthEnvelope {
			return "{bad"
		}
		return ""
	})
	if !found || !errors.Is(err, exthelper.ErrInvalidExecAuthEnvelope) {
		t.Fatalf("expected found=true ErrInvalidExecAuthEnvelope, got found=%v err=%v", found, err)
	}

	if _, err := exthelper.ParseExecAuthEnvelope([]byte("   ")); !errors.Is(err, exthelper.ErrInvalidExecAuthEnvelope) {
		t.Fatalf("expected empty payload ErrInvalidExecAuthEnvelope, got %v", err)
	}
}

func TestExecAuthEnvelope_ValidationRejectsInvalid(t *testing.T) {
	base := exthelper.ExecAuthEnvelope{
		SidecarURL:    "http://127.0.0.1:8080",
		ExecToken:     "tok-1",
		SwarmID:       "swm-1",
		MemberName:    "helper-1",
		Role:          "verifier",
		PublicID:      "pub-1",
		WorkspaceRoot: "/tmp/ws",
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("expected valid base envelope, got %v", err)
	}

	badCases := []struct {
		name string
		edit func(*exthelper.ExecAuthEnvelope)
	}{
		{"remote_https", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "https://evil.example.com" }},
		{"non_loopback_ip", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://10.0.0.1:8080" }},
		{"ftp_scheme", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "ftp://127.0.0.1:21" }},
		{"schemeless", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "//127.0.0.1:8080" }},
		{"userinfo_smuggle", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://user:pass@127.0.0.1:8080" }},
		{"query_in_base", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://127.0.0.1:8080?x=1" }},
		{"fragment_in_base", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://127.0.0.1:8080#frag" }},
		{"missing_token", func(e *exthelper.ExecAuthEnvelope) { e.ExecToken = "" }},
		{"missing_swarm", func(e *exthelper.ExecAuthEnvelope) { e.SwarmID = "" }},
		{"missing_member", func(e *exthelper.ExecAuthEnvelope) { e.MemberName = "" }},
		{"missing_role", func(e *exthelper.ExecAuthEnvelope) { e.Role = "" }},
		{"missing_public_id", func(e *exthelper.ExecAuthEnvelope) { e.PublicID = "" }},
		{"unsupported_version", func(e *exthelper.ExecAuthEnvelope) { e.Version = 99 }},
		{"ctrl_in_token", func(e *exthelper.ExecAuthEnvelope) { e.ExecToken = "tok\nbad" }},
		{"ctrl_in_url", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://127.0.0.1:8080\r" }},
		{"ctrl_in_workspace", func(e *exthelper.ExecAuthEnvelope) { e.WorkspaceRoot = "/tmp/ws\nEVIL=1" }},
		{"del_in_role", func(e *exthelper.ExecAuthEnvelope) { e.Role = "ver\x7ff" }},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := base
			tc.edit(&bad)
			err := exthelper.ValidateExecAuthEnvelope(bad)
			if !errors.Is(err, exthelper.ErrInvalidExecAuthEnvelope) {
				t.Fatalf("case %s: got %v, want ErrInvalidExecAuthEnvelope", tc.name, err)
			}
			if strings.Contains(err.Error(), "tok-1") || strings.Contains(err.Error(), "tok\nbad") {
				t.Fatalf("case %s: error leaked ExecToken: %v", tc.name, err)
			}
		})
	}
}

func TestExecAuthEnvelope_RedactsTokenInString(t *testing.T) {
	env := exthelper.ExecAuthEnvelope{
		Version:    1,
		SidecarURL: "http://127.0.0.1:8080",
		ExecToken:  "super-secret-exec-token-xyz",
		SwarmID:    "swm-1",
		MemberName: "m1",
		Role:       "verifier",
		PublicID:   "p1",
	}
	for _, formatted := range []string{env.String(), fmt.Sprintf("%v", env), fmt.Sprintf("%#v", env)} {
		if strings.Contains(formatted, env.ExecToken) {
			t.Fatalf("formatted envelope leaked ExecToken: %s", formatted)
		}
		if !strings.Contains(formatted, "[REDACTED]") {
			t.Fatalf("expected [REDACTED] placeholder in %s", formatted)
		}
	}
}

func TestIsLoopbackURL(t *testing.T) {
	cases := map[string]bool{
		"http://127.0.0.1:5387":         true,
		"http://127.0.1.1:8080/api":     true,
		"http://[::1]:5387":             true,
		"http://localhost:5387":         true,
		"http://LOCALHOST:5387":         true,
		"https://127.0.0.1:8443":        true,
		"https://api.example.com/mcp":   false,
		"http://10.0.0.1:5387":          false,
		"http://0.0.0.0:5387":           false,
		"http://[::]:5387":              false,
		"http://localhost.evil.com":     false,
		"http://127.0.0.1@evil.com":     false,
		"http://user:pass@127.0.0.1:80": false,
		"ftp://127.0.0.1:21":            false,
		"javascript://localhost/%0a1":   false,
		"//127.0.0.1:5387":              false,
		"":                              false,
		"://bad":                        false,
	}
	for raw, want := range cases {
		if got := exthelper.IsLoopbackURL(raw); got != want {
			t.Errorf("IsLoopbackURL(%q) = %v, want %v", raw, got, want)
		}
	}
}

func TestNormalizeToolName(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"nex_swarm_init", "nex_swarm_init"},
		{"  nex_wait  ", "nex_wait"},
		{"mcp_nectere_nex_swarm_init", "nex_swarm_init"},
		{"mcp_antigravity-nectere_nex_board_read", "nex_board_read"},
		{"mcp__nectere__nex_swarm_status", "nex_swarm_status"},
		{"mcp__plugin_nectere_nectere__nex_wait", "nex_wait"},
		{"mcp_nectere_custom", "custom"},
		{"mcp_other_tool", "mcp_other_tool"},
		{"nectere_nex_swarm_init", "nex_swarm_init"},
		{"my_nectere_nex_wait", "nex_wait"},
		{"claude-nectere_nex_board_read", "nex_board_read"},
		{"opencode-nectere_nex_work_report", "nex_work_report"},
		{"bash", "bash"},
		{"custom_nex_helper", "custom_nex_helper"},
		{"notnectere_nex_swarm_init", "notnectere_nex_swarm_init"},
	}
	for _, tc := range cases {
		if got := exthelper.NormalizeToolName(tc.in); got != tc.want {
			t.Errorf("NormalizeToolName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestExtractAndStripExecToken(t *testing.T) {
	args := map[string]any{
		exthelper.CallerExecTokenField: "  nexexec1.tok.sig  ",
		"task_name":                    "t1",
	}
	tok, ok := exthelper.ExtractAndStripExecToken(args)
	if !ok || tok != "nexexec1.tok.sig" {
		t.Fatalf("ExtractAndStripExecToken got (%q, %v)", tok, ok)
	}
	if _, exists := args[exthelper.CallerExecTokenField]; exists {
		t.Fatal("expected CallerExecTokenField stripped from args")
	}
	if tok, ok := exthelper.ExtractAndStripExecToken(nil); ok || tok != "" {
		t.Fatalf("nil map expected empty, got (%q, %v)", tok, ok)
	}
}

func TestSubprocessEnvAndSanitizedSubprocessEnv(t *testing.T) {
	in := []string{
		"PATH=/usr/bin:/bin",
		"HTTPS_PROXY=http://127.0.0.1:8888",
		"NO_PROXY=127.0.0.1,localhost",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=secret-ui",
		"antigravity_csrf_token=secret-csrf",
		"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:5387",
		"NECTERE_RUNTIME_FILE=/tmp/rt.json",
		"ANTIGRAVITY_DAG_RUNTIME_FILE=/tmp/dag.json",
		"NECTERE_EXEC_AUTH_ENVELOPE={\"exec_token\":\"secret\"}",
		"nectere_exec_token=secret-exec",
		"GIT_TERMINAL_PROMPT=1",
	}
	gotChild := exthelper.SubprocessEnv(in)
	wantChild := []string{
		"PATH=/usr/bin:/bin",
		"HTTPS_PROXY=http://127.0.0.1:8888",
		"NO_PROXY=127.0.0.1,localhost",
		"GIT_TERMINAL_PROMPT=1",
	}
	if !slices.Equal(gotChild, wantChild) {
		t.Fatalf("SubprocessEnv = %q, want %q", gotChild, wantChild)
	}

	gotSanitized := exthelper.SanitizedSubprocessEnv(in[:len(in)-3], []string{"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"})
	for _, want := range []string{"PATH=/usr/bin:/bin", "HTTPS_PROXY=http://127.0.0.1:8888", "NO_PROXY=127.0.0.1,localhost", "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"} {
		if !slices.Contains(gotSanitized, want) {
			t.Fatalf("SanitizedSubprocessEnv missing %q in %q", want, gotSanitized)
		}
	}
	for _, forbidden := range []string{"ANTIGRAVITY_SIDECAR_UI_TOKEN=secret-ui", "antigravity_csrf_token=secret-csrf", "NECTERE_RUNTIME_FILE=/tmp/rt.json"} {
		if slices.Contains(gotSanitized, forbidden) {
			t.Fatalf("SanitizedSubprocessEnv leaked %q", forbidden)
		}
	}
}
