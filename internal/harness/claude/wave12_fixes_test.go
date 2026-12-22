package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestReadOnlyAllowedToolsCoversVerifierManifest(t *testing.T) {
	allowed := strings.Split(readOnlyAllowedTools, ",")
	if slices.Contains(allowed, "LS") {
		t.Fatalf("readOnlyAllowedTools still contains nonexistent LS: %q", readOnlyAllowedTools)
	}
	for _, base := range []string{"Read", "Grep", "Glob"} {
		if !slices.Contains(allowed, base) {
			t.Fatalf("readOnlyAllowedTools missing base tool %q", base)
		}
	}
	requiredMCP := []string{
		"nex_swarm_status",
		"nex_board_read",
		"nex_board_post",
		"nex_blackboard_query",
		"nex_artifact_read",
		"nex_wait",
		"nex_work_report",
		"nex_witness_review",
		"nex_verify_run",
		"nex_accord_vote",
		"nex_accord_attest",
		"nex_accord_propose",
		"nex_codex",
		"nex_fari",
		"nex_scriptum",
		"nex_workspace",
	}
	for _, tool := range requiredMCP {
		want := "mcp__nectere__" + tool
		if !slices.Contains(allowed, want) {
			t.Fatalf("readOnlyAllowedTools missing %q", want)
		}
	}

	manifestPath := filepath.Join("..", "..", "..", "claude", "agents", "nexum-verifier.md")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read verifier manifest %q: %v", manifestPath, err)
	}
	re := regexp.MustCompile(`\bnex_[a-z_]+\b`)
	matches := re.FindAllString(string(raw), -1)
	if len(matches) == 0 {
		t.Fatalf("no nex_* tools found in %q", manifestPath)
	}
	seen := make(map[string]bool, len(matches))
	for _, m := range matches {
		if seen[m] {
			continue
		}
		seen[m] = true
		want := "mcp__nectere__" + m
		if !slices.Contains(allowed, want) {
			t.Errorf("nexum-verifier.md references %q, but readOnlyAllowedTools omits %q", m, want)
		}
	}
}

func TestRestartAndUnknownSessionFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("persisted_verifier_and_revoked_member_across_restart", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		dataDir := t.TempDir()
		const sidecarTok = "sidecar-tok-restart"
		const hmacKey = "hmac-key-restart"

		tr1 := &mockTransport{}
		drv1Raw, err := harness.Open(ctx, harness.Config{
			Host:              harness.HostClaude,
			DataDir:           dataDir,
			MCPURL:            "http://127.0.0.1:44199/mcp",
			AuthToken:         sidecarTok,
			ExecTokenResolver: func(string) string { return "nexexec1.live.tok" },
			Options:           map[string]any{"hmac_key": hmacKey, "transport": tr1},
		})
		if err != nil {
			t.Fatalf("Open drv1: %v", err)
		}
		drv1 := drv1Raw.(*Driver)

		verifierID, err := drv1.StartCascade(ctx, lsclient.StartCascadeParams{
			AgentName: "nexum-verifier",
			Tags:      []string{"nexum-swarm:sw1", "member:v1", "role:verifier"},
		})
		if err != nil {
			t.Fatalf("StartCascade verifier: %v", err)
		}
		workerID, err := drv1.StartCascade(ctx, lsclient.StartCascadeParams{
			AgentName: "nexum-worker",
			Tags:      []string{"nexum-swarm:sw1", "member:w1"},
		})
		if err != nil {
			t.Fatalf("StartCascade worker: %v", err)
		}
		dashID, err := drv1.StartCascade(ctx, lsclient.StartCascadeParams{
			WorkspaceURIs: []string{"file:///tmp/dash-restart-ws"},
		})
		if err != nil {
			t.Fatalf("StartCascade dashboard: %v", err)
		}

		for _, id := range []string{verifierID, workerID, dashID} {
			if err := drv1.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: id, Prompt: "turn 1"}); err != nil {
				t.Fatalf("turn 1 (%s): %v", id, err)
			}
			if _, err := drv1.WaitForConversationFullyIdle(ctx, id, true); err != nil {
				t.Fatalf("wait 1 (%s): %v", id, err)
			}
		}
		if err := drv1.Close(); err != nil {
			t.Fatalf("Close drv1: %v", err)
		}

		// Reopen driver after restart with revoked exec tokens (resolver returns "").
		var seenMCP map[string][]byte = make(map[string][]byte)
		tr2 := &mockTransport{}
		tr2.turnHandler = func(req TurnRequest) (TurnStream, error) {
			raw, _ := os.ReadFile(req.MCPConfigPath)
			seenMCP[req.SessionID] = raw
			return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
		}
		drv2Raw, err := harness.Open(ctx, harness.Config{
			Host:              harness.HostClaude,
			DataDir:           dataDir,
			MCPURL:            "http://127.0.0.1:44199/mcp",
			AuthToken:         sidecarTok,
			ExecTokenResolver: func(string) string { return "" },
			Options:           map[string]any{"hmac_key": hmacKey, "transport": tr2},
		})
		if err != nil {
			t.Fatalf("Open drv2: %v", err)
		}
		drv2 := drv2Raw.(*Driver)
		defer func() { _ = drv2.Close() }()

		for _, id := range []string{verifierID, workerID, dashID} {
			if err := drv2.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: id, Prompt: "turn 2"}); err != nil {
				t.Fatalf("turn 2 (%s): %v", id, err)
			}
			if _, err := drv2.WaitForConversationFullyIdle(ctx, id, true); err != nil {
				t.Fatalf("wait 2 (%s): %v", id, err)
			}
		}

		tr2.mu.Lock()
		reqs := slices.Clone(tr2.turnReqs)
		tr2.mu.Unlock()
		if len(reqs) != 3 {
			t.Fatalf("expected 3 post-restart turn requests, got %d", len(reqs))
		}

		// 1. Verifier: stays ReadOnly=true, Resume=true, fail-closed (no convAuth).
		vReq := reqs[0]
		if !vReq.ReadOnly || !vReq.Resume {
			t.Fatalf("post-restart verifier req = %+v, want ReadOnly=true Resume=true", vReq)
		}
		var vDoc convAuthMCPDoc
		if err := json.Unmarshal(seenMCP[verifierID], &vDoc); err != nil {
			t.Fatalf("unmarshal verifier mcp.json: %v", err)
		}
		if len(vDoc.MCPServers["nectere"].Headers) != 0 || vReq.ExtraEnv[envSidecarToken] != "" {
			t.Fatalf("post-restart verifier escalated to convAuth: headers=%v env=%v", vDoc.MCPServers["nectere"].Headers, vReq.ExtraEnv)
		}

		// 2. Revoked worker: Resume=true, fail-closed (no convAuth).
		wReq := reqs[1]
		if !wReq.Resume {
			t.Fatalf("post-restart worker req = %+v, want Resume=true", wReq)
		}
		var wDoc convAuthMCPDoc
		if err := json.Unmarshal(seenMCP[workerID], &wDoc); err != nil {
			t.Fatalf("unmarshal worker mcp.json: %v", err)
		}
		if len(wDoc.MCPServers["nectere"].Headers) != 0 || wReq.ExtraEnv[envSidecarToken] != "" {
			t.Fatalf("post-restart revoked worker escalated to convAuth: headers=%v env=%v", wDoc.MCPServers["nectere"].Headers, wReq.ExtraEnv)
		}

		// 3. Dashboard session: rehydrates ReadOnly=false, Resume=true, keeps convAuth + workspace.
		dReq := reqs[2]
		if dReq.ReadOnly || !dReq.Resume || dReq.WorkDir != "/tmp/dash-restart-ws" {
			t.Fatalf("post-restart dashboard req = %+v, want ReadOnly=false Resume=true WorkDir=/tmp/dash-restart-ws", dReq)
		}
		var dDoc convAuthMCPDoc
		if err := json.Unmarshal(seenMCP[dashID], &dDoc); err != nil {
			t.Fatalf("unmarshal dashboard mcp.json: %v", err)
		}
		if dDoc.MCPServers["nectere"].Headers["X-Nectere-Workspace"] != "${NECTERE_CONV_WORKSPACE}" || dReq.ExtraEnv[envConvWorkspace] != "/tmp/dash-restart-ws" {
			t.Fatalf("post-restart dashboard lost convAuth workspace: headers=%v env=%v", dDoc.MCPServers["nectere"].Headers, dReq.ExtraEnv)
		}
	})

	t.Run("unknown_session_without_metadata_fails_closed_and_resumes_when_transcript_exists", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		dataDir := t.TempDir()
		const sidecarTok = "sidecar-tok-unknown"

		// Pre-populate an on-disk transcript for existingID, but NO persisted metadata.
		const existingID = "existing-restarted-session"
		projDir := filepath.Join(dataDir, "projects", "proj-1")
		if err := os.MkdirAll(projDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(projDir, existingID+".jsonl"), []byte(`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"prior"}]}}`+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		var mcpByID = make(map[string][]byte)
		tr := &mockTransport{}
		tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
			raw, _ := os.ReadFile(req.MCPConfigPath)
			mcpByID[req.SessionID] = raw
			return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
		}
		drvRaw, err := harness.Open(ctx, harness.Config{
			Host:              harness.HostClaude,
			DataDir:           dataDir,
			MCPURL:            "http://127.0.0.1:44199/mcp",
			AuthToken:         sidecarTok,
			ExecTokenResolver: func(string) string { return "" },
			Options:           map[string]any{"hmac_key": "hmac-k", "transport": tr},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		drv := drvRaw.(*Driver)
		defer func() { _ = drv.Close() }()

		// CancelCascadeInvocation on unknown ID must not create a permissive session.
		const brandNewUnknown = "unknown-no-transcript"
		if err := drv.CancelCascadeInvocation(ctx, brandNewUnknown, false); err != nil {
			t.Fatalf("CancelCascadeInvocation unknown: %v", err)
		}

		for _, id := range []string{existingID, brandNewUnknown} {
			if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: id, Prompt: "follow up"}); err != nil {
				t.Fatalf("SendUserCascadeMessage(%s): %v", id, err)
			}
			if _, err := drv.WaitForConversationFullyIdle(ctx, id, true); err != nil {
				t.Fatalf("Wait(%s): %v", id, err)
			}
		}

		tr.mu.Lock()
		reqs := slices.Clone(tr.turnReqs)
		tr.mu.Unlock()
		if len(reqs) != 2 {
			t.Fatalf("expected 2 requests, got %d", len(reqs))
		}

		// existingID has transcript -> ReadOnly=true, fail-closed, Resume=true (--resume).
		if !reqs[0].ReadOnly || !reqs[0].Resume {
			t.Fatalf("existingID req = %+v, want ReadOnly=true Resume=true", reqs[0])
		}
		args := BuildCLIArgs(reqs[0], nil)
		if !slices.Contains(args, "--resume") || slices.Contains(args, "--session-id") {
			t.Fatalf("existingID args = %v, want --resume without --session-id", args)
		}
		// brandNewUnknown has no transcript -> ReadOnly=true, fail-closed, Resume=false.
		if !reqs[1].ReadOnly || reqs[1].Resume {
			t.Fatalf("brandNewUnknown req = %+v, want ReadOnly=true Resume=false", reqs[1])
		}

		for i, id := range []string{existingID, brandNewUnknown} {
			var doc convAuthMCPDoc
			if err := json.Unmarshal(mcpByID[id], &doc); err != nil {
				t.Fatalf("unmarshal %s mcp.json: %v", id, err)
			}
			if len(doc.MCPServers["nectere"].Headers) != 0 {
				t.Fatalf("%s escalated to convAuth headers: %v", id, doc.MCPServers["nectere"].Headers)
			}
			if reqs[i].ExtraEnv[envSidecarToken] != "" || reqs[i].ExtraEnv[envConvSig] != "" {
				t.Fatalf("%s leaked convAuth env: %v", id, reqs[i].ExtraEnv)
			}
		}
	})
}

func TestConvAuthWorkspaceHeaderAndFirstWorkspaceDir(t *testing.T) {
	t.Run("printable_ascii_absolute_path_sends_placeholder_and_env", func(t *testing.T) {
		ws := "/tmp/nectere-dash-ws"
		req, raw := runConvAuthTurn(t, harness.Config{
			AuthToken:         "sidecar-token-secret",
			WorkspaceDir:      ws,
			ExecTokenResolver: func(string) string { return "" },
			Options:           map[string]any{"hmac_key": "hmac-key-secret"},
		})
		if bytes.Contains(raw, []byte(ws)) {
			t.Fatalf("workspace path should use env placeholder, not literal in mcp.json: %s", raw)
		}
		var doc convAuthMCPDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("invalid mcp.json: %v", err)
		}
		hdrs := doc.MCPServers["nectere"].Headers
		if got := hdrs["X-Nectere-Workspace"]; got != "${NECTERE_CONV_WORKSPACE}" {
			t.Fatalf("X-Nectere-Workspace = %q, want ${NECTERE_CONV_WORKSPACE} (headers=%v)", got, hdrs)
		}
		if got := req.ExtraEnv[envConvWorkspace]; got != ws {
			t.Fatalf("ExtraEnv[NECTERE_CONV_WORKSPACE] = %q, want %q", got, ws)
		}
		// Ensure CLITransport.buildEnv preserves NECTERE_CONV_WORKSPACE.
		env := (&CLITransport{}).buildEnv(req.ExtraEnv, req.ExecToken)
		if !slices.Contains(env, envConvWorkspace+"="+ws) {
			t.Fatalf("buildEnv missing %s=%s", envConvWorkspace, ws)
		}
	})

	t.Run("omits_workspace_header_for_invalid_or_non_ascii_paths", func(t *testing.T) {
		cases := []struct {
			name string
			dir  string
		}{
			{"empty", ""},
			{"relative", "relative/repo"},
			{"env_expansion", "/tmp/ws-${HOME}/repo"},
			{"non_ascii", "/tmp/ws-日本"},
			{"control_char", "/tmp/ws\ninjected"},
			{"del_char", "/tmp/ws\x7fdel"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req, raw := runConvAuthTurn(t, harness.Config{
					AuthToken:         "sidecar-token-secret",
					WorkspaceDir:      tc.dir,
					ExecTokenResolver: func(string) string { return "" },
					Options:           map[string]any{"hmac_key": "hmac-key-secret"},
				})
				var doc convAuthMCPDoc
				if err := json.Unmarshal(raw, &doc); err != nil {
					t.Fatalf("invalid mcp.json: %v", err)
				}
				if _, ok := doc.MCPServers["nectere"].Headers["X-Nectere-Workspace"]; ok {
					t.Fatalf("unexpected X-Nectere-Workspace header for %q: %v", tc.dir, doc.MCPServers["nectere"].Headers)
				}
				if _, ok := req.ExtraEnv[envConvWorkspace]; ok {
					t.Fatalf("unexpected NECTERE_CONV_WORKSPACE env for %q: %v", tc.dir, req.ExtraEnv)
				}
			})
		}
	})

	t.Run("firstWorkspaceDir_decodes_file_uris", func(t *testing.T) {
		cases := []struct {
			uris     []string
			fallback string
			want     string
		}{
			{[]string{"file:///tmp/my%20repo%231%25"}, "", "/tmp/my repo#1%"},
			{[]string{"file:///C:/work/repo"}, "", "C:/work/repo"},
			{[]string{"file:///tmp/ws-%E6%97%A5%E6%9C%AC"}, "", "/tmp/ws-日本"},
			{[]string{"file://localhost/tmp/ok"}, "", "/tmp/ok"},
			{[]string{"file://evil.example/etc/passwd"}, "/tmp/fallback", "/tmp/fallback"},
			{[]string{"file:///tmp/bad?q=1"}, "/tmp/fallback", "/tmp/fallback"},
			{nil, "/tmp/plain", "/tmp/plain"},
		}
		for _, tc := range cases {
			if got := firstWorkspaceDir(tc.uris, tc.fallback); got != tc.want {
				t.Errorf("firstWorkspaceDir(%v, %q) = %q, want %q", tc.uris, tc.fallback, got, tc.want)
			}
		}
	})
}

func TestClaudeEffortOptionFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cases := []struct {
		name       string
		optEffort  string
		planModel  string
		wantModel  string
		wantEffort string
	}{
		{"option_high_used_when_model_has_no_effort", "high", "sonnet", "sonnet", "high"},
		{"option_med_normalized_to_medium", "med", "opus", "opus", "medium"},
		{"model_effort_overrides_option", "low", "sonnet:max", "sonnet", "max"},
		{"invalid_option_ignored", "bogus-level", "sonnet", "sonnet", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := &mockTransport{}
			drv := New(tr, WithConfig(harness.Config{
				DataDir: t.TempDir(),
				Options: map[string]any{"claude_effort": tc.optEffort},
			}))
			defer func() { _ = drv.Close() }()

			sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
			if err != nil {
				t.Fatalf("StartCascade: %v", err)
			}
			if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID: sid,
				Prompt:    "hi",
				PlanModel: tc.planModel,
			}); err != nil {
				t.Fatalf("SendUserCascadeMessage: %v", err)
			}
			if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
				t.Fatalf("Wait: %v", err)
			}
			tr.mu.Lock()
			req := tr.turnReqs[len(tr.turnReqs)-1]
			tr.mu.Unlock()
			if req.Model != tc.wantModel || req.Effort != tc.wantEffort {
				t.Fatalf("got (model=%q, effort=%q), want (%q, %q)", req.Model, req.Effort, tc.wantModel, tc.wantEffort)
			}
		})
	}
}

func TestRootDefaultPermissionModeStartTurnUsesInjectedEUID(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "argv.txt")
	script := filepath.Join(dir, "fake-claude")
	body := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argsFile + "\nprintf '{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"ok\"}\\n'\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}

	rootTr := NewCLITransport(CLIConfig{
		Binary:  script,
		geteuid: func() int { return 0 },
	})
	defer func() { _ = rootTr.Close() }()

	// Empty ApprovalPolicy as root must succeed with dontAsk + broad worker allowedTools.
	stream, err := rootTr.StartTurn(context.Background(), TurnRequest{
		SessionID: "root-default-test",
		Prompt:    "hello",
	})
	if err != nil {
		t.Fatalf("StartTurn(root default) err = %v", err)
	}
	for {
		if _, nErr := stream.Next(context.Background()); nErr != nil {
			break
		}
	}
	_ = stream.Close()

	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read captured args: %v", err)
	}
	argv := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	pIdx := slices.Index(argv, "--permission-mode")
	if pIdx < 0 || pIdx+1 >= len(argv) || argv[pIdx+1] != "dontAsk" {
		t.Fatalf("root default argv missing --permission-mode dontAsk: %v", argv)
	}
	aIdx := slices.Index(argv, "--allowedTools")
	if aIdx < 0 || aIdx+1 >= len(argv) || argv[aIdx+1] != rootDefaultWorkerAllowedTools {
		t.Fatalf("root default argv missing --allowedTools %q: %v", rootDefaultWorkerAllowedTools, argv)
	}
}

func TestForkCascadeInheritsParentReadOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("in_memory_read_only_parent", func(t *testing.T) {
		tr := &mockTransport{}
		drv := New(tr, WithConfig(harness.Config{
			DataDir:           t.TempDir(),
			MCPURL:            "http://127.0.0.1:44199/mcp",
			AuthToken:         "sidecar-tok",
			ExecTokenResolver: func(string) string { return "" },
			Options:           map[string]any{"hmac_key": "hmac-k"},
		}))
		defer func() { _ = drv.Close() }()

		parentID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			AgentName: "nexum-verifier",
		})
		if err != nil {
			t.Fatalf("StartCascade parent: %v", err)
		}
		// Child omits AgentName and Tags — must still inherit parent readOnly=true.
		childID, err := drv.ForkCascade(ctx, parentID, lsclient.StartCascadeParams{})
		if err != nil {
			t.Fatalf("ForkCascade child: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: childID, Prompt: "inspect"}); err != nil {
			t.Fatalf("SendUserCascadeMessage child: %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, childID, true); err != nil {
			t.Fatalf("Wait child: %v", err)
		}

		tr.mu.Lock()
		req := tr.turnReqs[len(tr.turnReqs)-1]
		tr.mu.Unlock()
		if !req.ReadOnly {
			t.Fatalf("forked child lost ReadOnly=true: %+v", req)
		}
		if req.ExtraEnv[envSidecarToken] != "" {
			t.Fatalf("forked read-only child unexpectedly received convAuth: %v", req.ExtraEnv)
		}
	})

	t.Run("persisted_read_only_parent_after_restart", func(t *testing.T) {
		dataDir := t.TempDir()
		drv1 := New(&mockTransport{}, WithConfig(harness.Config{DataDir: dataDir}))
		parentID, err := drv1.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"read_only"},
		})
		if err != nil {
			t.Fatalf("StartCascade parent: %v", err)
		}
		_ = drv1.Close()

		tr2 := &mockTransport{}
		drv2 := New(tr2, WithConfig(harness.Config{DataDir: dataDir}))
		defer func() { _ = drv2.Close() }()

		childID, err := drv2.ForkCascade(ctx, parentID, lsclient.StartCascadeParams{AgentName: "nexum-worker"})
		if err != nil {
			t.Fatalf("ForkCascade after restart: %v", err)
		}
		if err := drv2.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: childID, Prompt: "inspect"}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		if _, err := drv2.WaitForConversationFullyIdle(ctx, childID, true); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		tr2.mu.Lock()
		req := tr2.turnReqs[len(tr2.turnReqs)-1]
		tr2.mu.Unlock()
		if !req.ReadOnly {
			t.Fatalf("post-restart forked child lost inherited ReadOnly=true: %+v", req)
		}
	})
}
