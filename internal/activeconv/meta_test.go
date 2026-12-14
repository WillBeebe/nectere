package activeconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRuntimeAndActiveConvsPathsIncludeAntigravity(t *testing.T) {
	home := t.TempDir()
	for _, k := range []string{"PLUGIN_DATA", "ANTIGRAVITY_EXECUTABLE_DATA_DIR", "NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE"} {
		t.Setenv(k, "")
	}
	t.Setenv("HOME", home)
	for _, tc := range []struct {
		name, file string
		paths      []string
	}{
		{"RuntimePaths", "runtime.json", RuntimePaths()},
		{"ActiveConvsPaths", "active_convs.json", ActiveConvsPaths()},
	} {
		for _, appDir := range []string{"antigravity", AntigravityHostID, "antigravity-ide", "antigravity-cli"} {
			for _, pluginName := range []string{"nectere", AntigravityHostID + "-nectere"} {
				for _, sub := range [][]string{{"plugin_data", pluginName, tc.file}, {"sidecar_data", pluginName, "dag_runner", "data", tc.file}} {
					want := filepath.Join(append([]string{home, ".gemini", appDir}, sub...)...)
					acReq(t, slices.Contains(tc.paths, want), "%s missing %q; got %v", tc.name, want, tc.paths)
				}
			}
		}
	}
}

func TestResolveBrainDirAndDefaultSidecarDataDir(t *testing.T) {
	home := t.TempDir()
	for _, tc := range []struct{ plugin, data, want string }{
		{filepath.Join(home, ".gemini", "antigravity", "plugin_data", "nectere"), "", filepath.Join(home, ".gemini", "antigravity", "brain")},
		{"", filepath.Join(home, ".gemini", "antigravity-ide", "sidecar_data", "nectere", "dag_runner", "data"), filepath.Join(home, ".gemini", "antigravity-ide", "brain")},
	} {
		acReq(t, ResolveBrainDir(tc.plugin, tc.data, home) == tc.want, "ResolveBrainDir(%q,%q) != %q", tc.plugin, tc.data, tc.want)
	}
	legacyRoot := filepath.Join(home, ".gemini", AntigravityHostID)
	legacyBrain := filepath.Join(legacyRoot, "brain")
	acReq(t, os.MkdirAll(legacyBrain, 0o700) == nil, "mkdir legacy brain")
	acReq(t, ResolveBrainDir("", "", home) == legacyBrain, "discover existing legacy brain")
	acReq(t, DefaultSidecarDataDir(home) == filepath.Join(legacyRoot, "sidecar_data", "nectere", "dag_runner", "data"), "discover existing legacy data")

	agyBrain := filepath.Join(home, ".gemini", "antigravity", "brain")
	acReq(t, os.MkdirAll(agyBrain, 0o700) == nil, "mkdir brain")
	acReq(t, ResolveBrainDir("", "", home) == agyBrain, "ResolveBrainDir fallback")
	acReq(t, DefaultSidecarDataDir(home) == filepath.Join(home, ".gemini", "antigravity", "sidecar_data", "nectere", "dag_runner", "data"), "DefaultSidecarDataDir mismatch")
}

func TestShardedActiveConvMeta_PathsTraversalPrefixAndComlink(t *testing.T) {
	base := t.TempDir()
	traversalID := "../../etc/passwd"
	pTrav := ShardPath(base, traversalID)
	wantSum := sha256.Sum256([]byte(traversalID))
	wantName := hex.EncodeToString(wantSum[:]) + ".json"
	acReq(t, filepath.Dir(pTrav) == ShardsDir(base) && filepath.Base(pTrav) == wantName && len(strings.TrimSuffix(filepath.Base(pTrav), ".json")) == 64, "bad shard path %q vs %q", pTrav, wantName)
	prefix := strings.Repeat("a", 64)
	acReq(t, ShardPath(base, prefix+"-worker-alpha") != ShardPath(base, prefix+"-worker-beta"), "long ID prefix collision")

	for _, synth := range []string{"", "   ", "comlink:swm-1:w1", " comlink:swm-2:v1", "exec:swm-1:gate-witness", " exec:swm-2:pacer"} {
		acReq(t, IsSyntheticConvID(synth) && ShardPath(base, synth) == "" && WriteConvMeta(base, synth, Meta{SwarmID: "swm-1"}) == nil, "synthetic conv %q failed", synth)
	}
	_, err := os.Lstat(ShardsDir(base))
	acReq(t, os.IsNotExist(err), "active_convs/ should not exist for synthetic IDs, err=%v", err)
}

func TestShardedActiveConvMeta_WriteReadPermissionsAndMultiSwarm(t *testing.T) {
	base := t.TempDir()
	convID := "conv-multi-1"
	acReq(t, WriteConvMeta(base, convID, Meta{
		Swarms: []SwarmMetaEntry{
			{SwarmID: "swm-parent", MemberName: "w1", Role: "worker", Status: "working", Depth: 0, RelevantBoardSeq: 10, BoardSeq: 15, LastSeenSeq: 7, HasPendingAction: true},
			{SwarmID: "swm-child", MemberName: "coord", Role: "coordinator", Status: "waiting", Depth: 1, ParentSwarmID: "swm-parent", RelevantBoardSeq: 22, BoardSeq: 22, LastSeenSeq: 22},
			{SwarmID: "swm-killed", MemberName: "coord", Role: "coordinator", Status: "killed", Depth: 2, ParentSwarmID: "swm-child", RelevantBoardSeq: 5, BoardSeq: 5, LastSeenSeq: 5},
		},
	}) == nil, "WriteConvMeta")

	dirInfo, err := os.Lstat(ShardsDir(base))
	acReq(t, err == nil && dirInfo.Mode().Perm() == 0o700, "active_convs/ perm=%v err=%v", dirInfo.Mode().Perm(), err)
	shardInfo, err := os.Lstat(ShardPath(base, convID))
	acReq(t, err == nil && shardInfo.Mode().Perm() == 0o600, "shard perm=%v err=%v", shardInfo.Mode().Perm(), err)

	got, ok, err := ReadConvMeta(base, convID)
	acReq(t, err == nil && ok && got.ConversationID == convID && got.AnyUnread && got.AnyPendingAction && got.SwarmID == "swm-child" && got.Role == "coordinator" && got.BoardSeq == 22, "got=%+v ok=%v err=%v", got, ok, err)

	acReq(t, WriteConvMeta(base, "conv-quiet", Meta{Swarms: []SwarmMetaEntry{{SwarmID: "swm-parent", MemberName: "w2", Role: "worker", Status: "working", RelevantBoardSeq: 4, BoardSeq: 50, LastSeenSeq: 4}}}) == nil, "WriteConvMeta quiet")
	quiet, ok, err := ReadConvMeta(base, "conv-quiet")
	acReq(t, err == nil && ok && !quiet.AnyUnread && !quiet.AnyPendingAction, "quiet=%+v ok=%v err=%v", quiet, ok, err)
}

func TestShardedActiveConvMeta_RejectsCorruptSiblingsMismatchAndSymlink(t *testing.T) {
	base := t.TempDir()
	acReq(t, WriteConvMeta(base, "conv-target", Meta{SwarmID: "swm-1", MemberName: "w1", Role: "worker", Status: "working", BoardSeq: 9, LastSeenSeq: 9}) == nil, "WriteConvMeta")
	acReq(t, os.WriteFile(ShardPath(base, "conv-corrupt-sibling"), []byte("{not-json"), 0o600) == nil, "write corrupt sibling")
	got, ok, err := ReadConvMeta(base, "conv-target")
	acReq(t, err == nil && ok && got.SwarmID == "swm-1", "corrupt sibling broke ReadConvMeta: ok=%v err=%v", ok, err)

	writeJSONFile(t, ShardPath(base, "conv-mismatch"), Meta{ConversationID: "conv-other", SwarmID: "swm-1"})
	_, ok, err = ReadConvMeta(base, "conv-mismatch")
	acReq(t, err != nil && !ok, "expected mismatch rejection, ok=%v err=%v", ok, err)

	outside := filepath.Join(t.TempDir(), "outside.json")
	writeJSONFile(t, outside, Meta{ConversationID: "conv-sym", SwarmID: "swm-1"})
	acReq(t, os.Symlink(outside, ShardPath(base, "conv-sym")) == nil, "symlink")
	_, ok, err = ReadConvMeta(base, "conv-sym")
	acReq(t, err != nil && !ok, "expected symlink read error")
	acReq(t, WriteConvMeta(base, "conv-sym", Meta{SwarmID: "swm-1"}) != nil, "expected symlink write error")
	acReq(t, RemoveConvMeta(base, "conv-sym") != nil, "expected symlink remove error")
	_, err = os.Stat(outside)
	acReq(t, err == nil, "outside target tampered: %v", err)
}

func TestShardedActiveConvMeta_LegacyFallbackAndReconcile(t *testing.T) {
	base := t.TempDir()
	legacyPath := filepath.Join(base, "active_convs.json")
	writeJSONFile(t, legacyPath, map[string]Meta{"conv-legacy-1": {SwarmID: "swm-legacy", MemberName: "w1", Role: "worker", Status: "working", BoardSeq: 4, LastSeenSeq: 4}})

	got, ok, err := ReadConvMeta(base, "conv-legacy-1")
	acReq(t, err == nil && ok && got.SwarmID == "swm-legacy", "legacy fallback failed: ok=%v err=%v", ok, err)

	for _, id := range []string{"conv-active", "conv-orphan", "conv-terminal"} {
		acReq(t, WriteConvMeta(base, id, Meta{SwarmID: "swm-" + id, Status: "working", BoardSeq: 5, LastSeenSeq: 5}) == nil, "write %s", id)
	}
	acReq(t, RemoveConvMeta(base, "conv-terminal") == nil, "remove terminal")
	for _, missing := range []string{"conv-legacy-1", "conv-terminal"} {
		_, ok, err := ReadConvMeta(base, missing)
		acReq(t, err == nil && !ok, "%s should be absent, ok=%v err=%v", missing, ok, err)
	}

	acReq(t, ReconcileShards(base, map[string]struct{}{"conv-active": {}}) == nil, "ReconcileShards")
	_, ok, err = ReadConvMeta(base, "conv-active")
	acReq(t, err == nil && ok, "conv-active lost")
	for _, pruned := range []string{ShardPath(base, "conv-orphan"), legacyPath} {
		_, err := os.Lstat(pruned)
		acReq(t, os.IsNotExist(err), "%s not pruned, err=%v", pruned, err)
	}
}

func TestExecAuthEnvelope_RoundTripEnvAndHookCompatibility(t *testing.T) {
	exp := time.Date(2026, 12, 9, 5, 0, 0, 0, time.UTC)
	env := ExecAuthEnvelope{
		SidecarURL: "http://127.0.0.1:18999/", ExecToken: "nexexec1.payload.sig", SwarmID: "swm-exec-1",
		MemberName: "gate-witness", Role: "verifier", PublicID: "pub-hex-1234", WorkspaceRoot: "/tmp/ws", ExpiresAt: exp,
	}
	raw, err := MarshalExecAuthEnvelope(env)
	acReq(t, err == nil, "MarshalExecAuthEnvelope: %v", err)
	for _, payload := range []string{raw, `{"type":"init","exec_auth":` + raw + `}`} {
		p, err := ParseExecAuthEnvelope([]byte(payload))
		acReq(t, err == nil && p.Version == ExecAuthEnvelopeVersion && p.SidecarURL == "http://127.0.0.1:18999" && p.ConversationID == "exec:swm-exec-1:gate-witness" && IsExecConvID(p.ConversationID) && IsSyntheticConvID(p.ConversationID), "ParseExecAuthEnvelope: %+v err=%v", p, err)
	}

	extraEnv, err := ExecAuthEnvelopeToEnv(env)
	acReq(t, err == nil, "ExecAuthEnvelopeToEnv: %v", err)
	sanitized := SanitizedSubprocessEnv([]string{"PATH=/usr/bin", "ANTIGRAVITY_SIDECAR_UI_TOKEN=secret-master", "NECTERE_RUNTIME_FILE=/tmp/runtime.json"}, extraEnv)
	envMap := make(map[string]string, len(sanitized))
	for _, kv := range sanitized {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	_, leaked := envMap["ANTIGRAVITY_SIDECAR_UI_TOKEN"]
	acReq(t, !leaked, "SanitizedSubprocessEnv leaked master UI token")
	fromEnv, found, err := ParseExecAuthEnvelopeFromEnv(func(k string) string { return envMap[k] })
	acReq(t, err == nil && found && fromEnv.ExecToken == env.ExecToken && fromEnv.ConversationID == "exec:swm-exec-1:gate-witness", "fromEnv=%+v found=%v err=%v", fromEnv, found, err)

	for _, lookup := range []func(string) string{
		func(string) string { return "" },
		func(k string) string {
			if k == EnvExecSwarmID || k == EnvExecMemberName {
				return "stray"
			}
			return ""
		},
	} {
		_, found, err := ParseExecAuthEnvelopeFromEnv(lookup)
		acReq(t, !found && err == nil, "expected found=false err=nil, got found=%v err=%v", found, err)
	}

	for i, bad := range []ExecAuthEnvelope{
		{SidecarURL: "https://evil.example.com", ExecToken: "t", SwarmID: "s", MemberName: "m", Role: "r", PublicID: "p"},
		{SidecarURL: "http://127.0.0.1:8080", ExecToken: "", SwarmID: "s", MemberName: "m", Role: "r", PublicID: "p"},
		{Version: 99, SidecarURL: "http://127.0.0.1:8080", ExecToken: "t", SwarmID: "s", MemberName: "m", Role: "r", PublicID: "p"},
		{SidecarURL: "http://127.0.0.1:8080", ExecToken: "t\nbad", SwarmID: "s", MemberName: "m", Role: "r", PublicID: "p"},
	} {
		acReq(t, errors.Is(ValidateExecAuthEnvelope(bad), ErrInvalidExecAuthEnvelope), "badEnvs[%d] expected ErrInvalidExecAuthEnvelope", i)
	}

	args := map[string]any{
		CallerConvField: "conv-hook-1", CallerStepField: 7,
		CallerSigField: SignCaller("hmac-secret-key", "conv-hook-1", 7, "nex_witness_review"), CallerExecTokenField: "nexexec1.tok.sig", "task_name": "t1",
	}
	tok, ok := ExtractAndStripExecToken(args)
	_, stillThere := args[CallerExecTokenField]
	acReq(t, ok && tok == "nexexec1.tok.sig" && !stillThere, "ExtractAndStripExecToken failed")
	convID, verified, err := VerifyAndStripCaller("hmac-secret-key", "nex_witness_review", args)
	acReq(t, err == nil && verified && convID == "conv-hook-1", "VerifyAndStripCaller failed: conv=%q ok=%v err=%v", convID, verified, err)
}

func TestCodexPathsAndRuntimeHost(t *testing.T) {
	home := t.TempDir()
	codexHome := filepath.Join(t.TempDir(), "custom-codex-home")
	nectereData := filepath.Join(t.TempDir(), "custom-nectere-data")
	for _, k := range []string{
		"PLUGIN_DATA", "ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE",
		"NECTERE_DATA_DIR", "CODEX_HOME",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("HOME", home)
	acReq(t, DefaultCodexDataDir("") == "", "DefaultCodexDataDir empty home should be empty")
	acReq(t, DefaultCodexDataDir("  ") == "", "DefaultCodexDataDir whitespace home should be empty")
	wantDefault := filepath.Join(home, ".codex", "plugin_data", "codex-nectere")
	acReq(t, DefaultCodexDataDir(home) == wantDefault, "DefaultCodexDataDir=%q want %q", DefaultCodexDataDir(home), wantDefault)

	t.Setenv("NECTERE_DATA_DIR", nectereData)
	t.Setenv("CODEX_HOME", codexHome)

	for _, tc := range []struct {
		name, file string
		paths      []string
	}{
		{"RuntimePaths", "runtime.json", RuntimePaths()},
		{"ActiveConvsPaths", "active_convs.json", ActiveConvsPaths()},
	} {
		for _, want := range []string{
			filepath.Join(nectereData, tc.file),
			filepath.Join(codexHome, "plugin_data", "codex-nectere", tc.file),
			filepath.Join(wantDefault, tc.file),
		} {
			acReq(t, slices.Contains(tc.paths, want), "%s missing %q; got %v", tc.name, want, tc.paths)
		}
	}

	rt := RuntimeInfo{
		Port:      43123,
		Token:     "tok-codex",
		Host:      "codex",
		PID:       os.Getpid(),
		StartedAt: time.Now().UTC(),
	}
	rawRT, err := json.Marshal(rt)
	acReq(t, err == nil && strings.Contains(string(rawRT), `"host":"codex"`), "marshal RuntimeInfo.Host: %s err=%v", rawRT, err)
	rawNoHost, err := json.Marshal(RuntimeInfo{Port: 1, Token: "t"})
	acReq(t, err == nil && !strings.Contains(string(rawNoHost), `"host"`), "expected host omitempty, got %s", rawNoHost)

	codexDataDir := filepath.Join(codexHome, "plugin_data", "codex-nectere")
	acReq(t, os.MkdirAll(codexDataDir, 0o700) == nil, "mkdir codexDataDir")
	writeJSONFile(t, filepath.Join(codexDataDir, "runtime.json"), rt)
	// A Codex tool call should bootstrap its configured daemon even when generic
	// discovery can already find another runtime.
	_, path, err := DiscoverCodexRuntime()
	acReq(t, errors.Is(err, os.ErrNotExist) && path == filepath.Join(nectereData, "runtime.json"), "DiscoverCodexRuntime with cold data dir: path=%q err=%v", path, err)
	got, path, err := DiscoverRuntime()
	acReq(t, err == nil && got.Host == "codex" && got.Port == 43123 && path == filepath.Join(codexDataDir, "runtime.json"), "DiscoverRuntime codex=%+v path=%q err=%v", got, path, err)

	acReq(t, os.MkdirAll(nectereData, 0o700) == nil, "mkdir nectereData")
	rt2 := RuntimeInfo{
		Port:      43124,
		Token:     "tok-nectere",
		Host:      "codex",
		PID:       os.Getpid(),
		StartedAt: rt.StartedAt.Add(time.Second),
	}
	writeJSONFile(t, filepath.Join(nectereData, "runtime.json"), rt2)
	got, path, err = DiscoverRuntime()
	acReq(t, err == nil && got.Port == 43124 && path == filepath.Join(nectereData, "runtime.json"), "DiscoverRuntime NECTERE_DATA_DIR=%+v path=%q err=%v", got, path, err)

	baseDirs := ActiveConvsBaseDirs()
	acReq(t, slices.Contains(baseDirs, nectereData) && slices.Contains(baseDirs, codexDataDir) && slices.Contains(baseDirs, wantDefault),
		"ActiveConvsBaseDirs missing expected dirs: %v", baseDirs)
}

func TestClaudeAndOpenCodePathsAndRuntimeHost(t *testing.T) {
	home := t.TempDir()
	claudePluginData := filepath.Join(t.TempDir(), "claude-plugin-data")
	claudeConfig := filepath.Join(t.TempDir(), "custom-claude-config")
	opencodeConfig := filepath.Join(t.TempDir(), "custom-opencode-config")
	xdgData := filepath.Join(t.TempDir(), "xdg-data-home")
	nectereData := filepath.Join(t.TempDir(), "custom-nectere-data")
	for _, k := range []string{
		"PLUGIN_DATA", "ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE",
		"NECTERE_DATA_DIR", "CODEX_HOME", "CURSOR_CONFIG_DIR",
		"CLAUDE_PLUGIN_DATA", "CLAUDE_CONFIG_DIR",
		"OPENCODE_CONFIG_DIR", "XDG_DATA_HOME",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("HOME", home)

	acReq(t, DefaultClaudeDataDir("") == "", "DefaultClaudeDataDir empty home should be empty")
	acReq(t, DefaultClaudeDataDir("  ") == "", "DefaultClaudeDataDir whitespace home should be empty")
	wantClaudeDefault := filepath.Join(home, ".claude", "plugin_data", "claude-nectere")
	acReq(t, DefaultClaudeDataDir(home) == wantClaudeDefault, "DefaultClaudeDataDir=%q want %q", DefaultClaudeDataDir(home), wantClaudeDefault)

	acReq(t, DefaultOpenCodeDataDir("") == "", "DefaultOpenCodeDataDir empty home should be empty")
	acReq(t, DefaultOpenCodeDataDir("  ") == "", "DefaultOpenCodeDataDir whitespace home should be empty")
	wantOpenCodeHomeDefault := filepath.Join(home, ".local", "share", "opencode", "plugin_data", "opencode-nectere")
	acReq(t, DefaultOpenCodeDataDir(home) == wantOpenCodeHomeDefault, "DefaultOpenCodeDataDir=%q want %q", DefaultOpenCodeDataDir(home), wantOpenCodeHomeDefault)

	t.Setenv("XDG_DATA_HOME", xdgData)
	wantOpenCodeXDG := filepath.Join(xdgData, "opencode", "plugin_data", "opencode-nectere")
	acReq(t, DefaultOpenCodeDataDir(home) == wantOpenCodeXDG, "DefaultOpenCodeDataDir(XDG)=%q want %q", DefaultOpenCodeDataDir(home), wantOpenCodeXDG)

	t.Setenv("NECTERE_DATA_DIR", nectereData)
	t.Setenv("CLAUDE_PLUGIN_DATA", claudePluginData)
	t.Setenv("CLAUDE_CONFIG_DIR", claudeConfig)
	t.Setenv("OPENCODE_CONFIG_DIR", opencodeConfig)

	for _, tc := range []struct {
		name, file string
		paths      []string
	}{
		{"RuntimePaths", "runtime.json", RuntimePaths()},
		{"ActiveConvsPaths", "active_convs.json", ActiveConvsPaths()},
	} {
		for _, want := range []string{
			filepath.Join(nectereData, tc.file),
			filepath.Join(claudePluginData, tc.file),
			filepath.Join(claudeConfig, "plugin_data", "claude-nectere", tc.file),
			filepath.Join(wantClaudeDefault, tc.file),
			filepath.Join(opencodeConfig, "plugin_data", "opencode-nectere", tc.file),
			filepath.Join(wantOpenCodeXDG, tc.file),
		} {
			acReq(t, slices.Contains(tc.paths, want), "%s missing %q; got %v", tc.name, want, tc.paths)
		}
	}

	rt := RuntimeInfo{
		Port:      43323,
		Token:     "tok-claude",
		Host:      "claude",
		PID:       os.Getpid(),
		StartedAt: time.Now().UTC(),
	}
	acReq(t, os.MkdirAll(claudePluginData, 0o700) == nil, "mkdir claudePluginData")
	writeJSONFile(t, filepath.Join(claudePluginData, "runtime.json"), rt)
	got, path, err := DiscoverRuntime()
	acReq(t, err == nil && got.Host == "claude" && got.Port == 43323 && path == filepath.Join(claudePluginData, "runtime.json"), "DiscoverRuntime claude=%+v path=%q err=%v", got, path, err)

	ocDir := filepath.Join(opencodeConfig, "plugin_data", "opencode-nectere")
	acReq(t, os.MkdirAll(ocDir, 0o700) == nil, "mkdir opencode data dir")
	rtOC := RuntimeInfo{
		Port:      43324,
		Token:     "tok-opencode",
		Host:      "opencode",
		PID:       os.Getpid(),
		StartedAt: rt.StartedAt.Add(time.Second),
	}
	writeJSONFile(t, filepath.Join(ocDir, "runtime.json"), rtOC)
	got, path, err = DiscoverRuntime()
	acReq(t, err == nil && got.Host == "opencode" && got.Port == 43324 && path == filepath.Join(ocDir, "runtime.json"), "DiscoverRuntime opencode=%+v path=%q err=%v", got, path, err)

	baseDirs := ActiveConvsBaseDirs()
	acReq(t, slices.Contains(baseDirs, claudePluginData) && slices.Contains(baseDirs, ocDir) && slices.Contains(baseDirs, wantClaudeDefault) && slices.Contains(baseDirs, wantOpenCodeXDG),
		"ActiveConvsBaseDirs missing expected dirs: %v", baseDirs)
}

func TestNormalizeToolName_MCPAndOpenCodePrefixes(t *testing.T) {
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
		acReq(t, NormalizeToolName(tc.in) == tc.want, "NormalizeToolName(%q) = %q, want %q", tc.in, NormalizeToolName(tc.in), tc.want)
	}

	// Verify HMAC signatures across normalized tool names match canonical bare name.
	sigOpenCode := SignCaller("secret-key", "conv-1", 3, "nectere_nex_witness_review")
	args := map[string]any{
		CallerConvField: "conv-1",
		CallerStepField: 3,
		CallerSigField:  sigOpenCode,
	}
	convID, ok, err := VerifyAndStripCaller("secret-key", "mcp_nectere_nex_witness_review", args)
	acReq(t, err == nil && ok && convID == "conv-1", "cross-prefix caller verify failed: conv=%q ok=%v err=%v", convID, ok, err)
}

func TestDiscoverCodexRuntime_CrossHostOptInAndIsolation(t *testing.T) {
	clearRuntimeEnv := func(t *testing.T, home string) {
		t.Helper()
		t.Setenv("HOME", home)
		t.Setenv("CODEX_HOME", "")
		t.Setenv("CLAUDE_PLUGIN_DATA", "")
		t.Setenv("PLUGIN_DATA", "")
		t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", "")
		t.Setenv("NECTERE_DATA_DIR", "")
		t.Setenv("NECTERE_RUNTIME_FILE", "")
		t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "")
		t.Setenv(EnvAllowCrossHostRuntime, "")
	}

	home := t.TempDir()
	clearRuntimeEnv(t, home)

	agRTFile := filepath.Join(home, "ag-runtime.json")
	writeJSONFile(t, agRTFile, RuntimeInfo{Port: 44101, Token: "ag-tok", Host: "antigravity", PID: os.Getpid()})
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", agRTFile)

	coldCodexData := filepath.Join(home, "cold-codex")
	t.Setenv("NECTERE_DATA_DIR", coldCodexData)

	// Default isolated: missing Codex runtime does not fall back to Antigravity runtime.
	acReq(t, !AllowCrossHostRuntime(), "AllowCrossHostRuntime should default false")
	_, gotPath, err := DiscoverCodexRuntime()
	acReq(t, errors.Is(err, os.ErrNotExist) && gotPath == filepath.Join(coldCodexData, "runtime.json"),
		"default DiscoverCodexRuntime should isolate missing runtime: path=%q err=%v", gotPath, err)

	// Explicitly disabled values keep isolation intact.
	for _, v := range []string{"0", "false", "off", "no", "invalid"} {
		t.Setenv(EnvAllowCrossHostRuntime, v)
		acReq(t, !AllowCrossHostRuntime(), "AllowCrossHostRuntime(%q) should be false", v)
		_, _, err := DiscoverCodexRuntime()
		acReq(t, errors.Is(err, os.ErrNotExist), "DiscoverCodexRuntime with %q should remain isolated, got err=%v", v, err)
	}

	// Default isolated: direct non-codex host file is rejected.
	t.Setenv(EnvAllowCrossHostRuntime, "")
	t.Setenv("NECTERE_RUNTIME_FILE", agRTFile)
	_, gotPath, err = DiscoverCodexRuntime()
	acReq(t, err != nil && gotPath == agRTFile, "default DiscoverCodexRuntime should reject non-codex host file: path=%q err=%v", gotPath, err)

	// Explicit NECTERE_ALLOW_CROSS_HOST_RUNTIME=1 allows fallback when Codex runtime is absent.
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	t.Setenv(EnvAllowCrossHostRuntime, "1")
	acReq(t, AllowCrossHostRuntime(), "AllowCrossHostRuntime(1) should be true")
	rt, gotPath, err := DiscoverCodexRuntime()
	acReq(t, err == nil && rt != nil && rt.Host == "antigravity" && rt.Port == 44101 && gotPath == agRTFile,
		"DiscoverCodexRuntime cross-host fallback failed: rt=%+v path=%q err=%v", rt, gotPath, err)

	// Explicit opt-in also accepts direct non-codex host in NECTERE_DATA_DIR/runtime.json.
	acReq(t, os.MkdirAll(coldCodexData, 0o700) == nil, "mkdir coldCodexData")
	codexDirectPath := filepath.Join(coldCodexData, "runtime.json")
	writeJSONFile(t, codexDirectPath, RuntimeInfo{Port: 44102, Token: "claude-tok", Host: "claude", PID: os.Getpid()})
	rt, gotPath, err = DiscoverCodexRuntime()
	acReq(t, err == nil && rt != nil && rt.Host == "claude" && rt.Port == 44102 && gotPath == codexDirectPath,
		"DiscoverCodexRuntime cross-host direct failed: rt=%+v path=%q err=%v", rt, gotPath, err)

	// Invalid port is still rejected even with cross-host opt-in enabled.
	writeJSONFile(t, codexDirectPath, RuntimeInfo{Port: 0, Token: "bad", Host: "claude"})
	_, _, err = DiscoverCodexRuntime()
	acReq(t, err != nil, "DiscoverCodexRuntime must reject port<=0 even when cross-host is enabled")
}

func TestRelayConvIDPrefix_IsSynthetic(t *testing.T) {
	acReq(t, RelayConvIDPrefix == "relay:", "RelayConvIDPrefix = %q, want %q", RelayConvIDPrefix, "relay:")

	dataDir := t.TempDir()
	relayID := RelayConvIDPrefix + "operator-session-1"
	acReq(t, IsSyntheticConvID(relayID), "IsSyntheticConvID(%q) must be true", relayID)
	acReq(t, IsSyntheticConvID("  "+relayID+"  "), "IsSyntheticConvID with whitespace must be true")
	acReq(t, !IsSyntheticConvID("real-conv-123"), "IsSyntheticConvID must be false for normal conv IDs")

	acReq(t, ShardPath(dataDir, relayID) == "", "ShardPath for relay synthetic conv must be empty")
	acReq(t, RemoveConvMeta(dataDir, relayID) == nil, "RemoveConvMeta for relay synthetic conv should be a no-op")
	acReq(t, WriteConvMeta(dataDir, relayID, Meta{Role: "coordinator"}) == nil,
		"WriteConvMeta for relay synthetic conv should be a no-op")
	acReq(t, ShardPath(dataDir, relayID) == "", "no shard file may be written for relay synthetic conv")
}

func TestDiscoverClaudeRuntime_IgnoresLiveAntigravityRuntime(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, k := range []string{"CODEX_HOME", "CLAUDE_PLUGIN_DATA", "CLAUDE_CONFIG_DIR", "PLUGIN_DATA",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR", "NECTERE_DATA_DIR", "NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE", EnvAllowCrossHostRuntime} {
		t.Setenv(k, "")
	}

	// A live Antigravity runtime in the ~/.gemini fallback path must not win.
	agDir := filepath.Join(home, ".gemini", knownAppDataDirs[0], "plugin_data", "nectere")
	acReq(t, os.MkdirAll(agDir, 0o700) == nil, "mkdir agDir")
	writeJSONFile(t, filepath.Join(agDir, "runtime.json"), RuntimeInfo{Port: 52321, Token: "ag", Host: "antigravity", PID: os.Getpid()})

	_, _, err := DiscoverClaudeRuntime()
	acReq(t, errors.Is(err, os.ErrNotExist), "cold Claude runtime must stay isolated, got err=%v", err)

	claudeDir := DefaultClaudeDataDir(home)
	acReq(t, os.MkdirAll(claudeDir, 0o700) == nil, "mkdir claudeDir")
	claudePath := filepath.Join(claudeDir, "runtime.json")
	writeJSONFile(t, claudePath, RuntimeInfo{Port: 53167, Token: "cl", Host: "claude", PID: os.Getpid()})
	rt, gotPath, err := DiscoverClaudeRuntime()
	acReq(t, err == nil && rt != nil && rt.Port == 53167 && gotPath == claudePath,
		"DiscoverClaudeRuntime: rt=%+v path=%q err=%v", rt, gotPath, err)

	// Non-claude host file in the Claude slot is rejected without opt-in.
	writeJSONFile(t, claudePath, RuntimeInfo{Port: 1, Token: "x", Host: "antigravity", PID: os.Getpid()})
	_, _, err = DiscoverClaudeRuntime()
	acReq(t, err != nil, "DiscoverClaudeRuntime must reject non-claude host runtime")

	// CLAUDE_PLUGIN_DATA takes precedence.
	custom := filepath.Join(home, "custom")
	acReq(t, os.MkdirAll(custom, 0o700) == nil, "mkdir custom")
	writeJSONFile(t, filepath.Join(custom, "runtime.json"), RuntimeInfo{Port: 9, Token: "c", Host: "claude"})
	t.Setenv("CLAUDE_PLUGIN_DATA", custom)
	rt, _, err = DiscoverClaudeRuntime()
	acReq(t, err == nil && rt.Port == 9, "CLAUDE_PLUGIN_DATA precedence: rt=%+v err=%v", rt, err)
}

func TestDiscoverAntigravityRuntime_IgnoresLiveCodexAndClaudeRuntimes(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, k := range []string{"CODEX_HOME", "CLAUDE_PLUGIN_DATA", "CLAUDE_CONFIG_DIR", "PLUGIN_DATA",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR", "NECTERE_DATA_DIR", "NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE", EnvAllowCrossHostRuntime} {
		t.Setenv(k, "")
	}

	// Live Codex and Claude runtimes must NOT hijack Antigravity when AGY is cold or restarting.
	codexDir := DefaultCodexDataDir(home)
	acReq(t, os.MkdirAll(codexDir, 0o700) == nil, "mkdir codexDir")
	writeJSONFile(t, filepath.Join(codexDir, "runtime.json"), RuntimeInfo{Port: 51542, Token: "cdx", Host: "codex", PID: os.Getpid(), StartedAt: time.Now().UTC()})
	claudeDir := DefaultClaudeDataDir(home)
	acReq(t, os.MkdirAll(claudeDir, 0o700) == nil, "mkdir claudeDir")
	writeJSONFile(t, filepath.Join(claudeDir, "runtime.json"), RuntimeInfo{Port: 53167, Token: "cl", Host: "claude", PID: os.Getpid(), StartedAt: time.Now().UTC()})

	_, _, err := DiscoverAntigravityRuntime()
	acReq(t, errors.Is(err, os.ErrNotExist), "cold Antigravity runtime must stay isolated from Codex/Claude, got err=%v", err)

	// Stale (dead PID) Antigravity runtime must still beat live Codex/Claude rather than crossing hosts.
	agSidecarDir := filepath.Join(home, ".gemini", knownAppDataDirs[0], "sidecar_data", "nectere", "dag_runner", "data")
	acReq(t, os.MkdirAll(agSidecarDir, 0o700) == nil, "mkdir agSidecarDir")
	agPath := filepath.Join(agSidecarDir, "runtime.json")
	writeJSONFile(t, agPath, RuntimeInfo{Port: 52118, Token: "ag-stale", Host: AntigravityHostID, PID: 999999999, StartedAt: time.Now().UTC().Add(-time.Minute)})
	rt, gotPath, err := DiscoverAntigravityRuntime()
	acReq(t, err == nil && rt != nil && rt.Port == 52118 && gotPath == agPath, "stale AGY runtime should not fall through to Codex/Claude: rt=%+v path=%q err=%v", rt, gotPath, err)

	// Live Antigravity runtime wins once respawned.
	writeJSONFile(t, agPath, RuntimeInfo{Port: 52321, Token: "ag-live", Host: AntigravityHostID, PID: os.Getpid(), StartedAt: time.Now().UTC()})
	rt, gotPath, err = DiscoverAntigravityRuntime()
	acReq(t, err == nil && rt != nil && rt.Port == 52321 && gotPath == agPath, "live AGY runtime: rt=%+v path=%q err=%v", rt, gotPath, err)

	// Explicit cross-host opt-in allows fallback when AGY is absent.
	acReq(t, os.Remove(agPath) == nil, "remove agPath")
	t.Setenv(EnvAllowCrossHostRuntime, "1")
	rt, _, err = DiscoverAntigravityRuntime()
	acReq(t, err == nil && rt != nil && (rt.Host == "codex" || rt.Host == "claude"), "cross-host opt-in should allow fallback: rt=%+v err=%v", rt, err)
}
