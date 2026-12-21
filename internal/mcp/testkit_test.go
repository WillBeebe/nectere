package mcp

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type tkMCPStubLS struct {
	models      []lsclient.ModelInfo
	startPrefix string
	idle        bool
	seq         atomic.Int64
}

func (l *tkMCPStubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return l.models, nil }
func (l *tkMCPStubLS) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{}, nil
}
func (l *tkMCPStubLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	pfx := l.startPrefix
	if pfx == "" {
		pfx = "conv-mcp-"
	}
	return pfx + strconv.FormatInt(l.seq.Add(1), 10), nil
}
func (l *tkMCPStubLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (l *tkMCPStubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return l.idle, nil
}
func (l *tkMCPStubLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (l *tkMCPStubLS) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (l *tkMCPStubLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (l *tkMCPStubLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (l *tkMCPStubLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func mergeArgs(maps ...map[string]any) map[string]any {
	out := map[string]any{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

type mcpTestHarness struct {
	Dir     string
	Mgr     *swarm.Manager
	Exec    *Executor
	Token   string
	HMACKey string
	step    int
}

func newMCPTestHarness(t *testing.T, opts ...func(*Executor, *swarm.Manager)) *mcpTestHarness {
	return newMCPTestHarnessWithLS(t, nil, false, opts...)
}

func newMCPTestHarnessWithLS(t *testing.T, ls lsclient.API, withDataDir bool, opts ...func(*Executor, *swarm.Manager)) *mcpTestHarness {
	t.Helper()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mgr.Close() })
	tok := "mcp-test-token-32-bytes-minimum!"
	exec := &Executor{Swarms: mgr, LS: ls, Token: tok}
	if withDataDir {
		exec.DataDir = dir
	}
	for _, o := range opts {
		o(exec, mgr)
	}
	return &mcpTestHarness{
		Dir: dir, Mgr: mgr, Exec: exec, Token: exec.Token, HMACKey: exec.HMACKey,
	}
}

func (h *mcpTestHarness) signKey() string {
	if h.HMACKey != "" {
		return h.HMACKey
	}
	return h.Token
}

func (h *mcpTestHarness) call(convID, tool string, args map[string]any) CallResult {
	return h.callWithKey(h.signKey(), convID, tool, args)
}

func (h *mcpTestHarness) callWithKey(signKey, convID, tool string, args map[string]any) CallResult {
	h.step++
	cp := mergeArgs(args, map[string]any{
		CallerConvField: convID, CallerStepField: h.step, CallerSigField: SignCaller(signKey, convID, h.step, tool),
	})
	return h.Exec.Execute(context.Background(), tool, cp)
}

func (h *mcpTestHarness) mustCall(t *testing.T, convID, tool string, args map[string]any) CallResult {
	t.Helper()
	res := h.call(convID, tool, args)
	if res.IsError {
		t.Fatalf("%s failed: %+v", tool, res)
	}
	return res
}

func (h *mcpTestHarness) assertErr(t *testing.T, convID, tool string, args map[string]any, wantSub string) {
	t.Helper()
	res := h.call(convID, tool, args)
	if !res.IsError || (wantSub != "" && !strings.Contains(firstTextBlock(res.Content), wantSub)) {
		t.Fatalf("%s expected error containing %q, got %+v", tool, wantSub, res)
	}
}

func (h *mcpTestHarness) init(t *testing.T, convID, title, purpose string, extra map[string]any) *swarm.SwarmSnapshot {
	t.Helper()
	// These fixtures declare their own task queues. Exercise the local
	// default separately through nex_swarm_init without a planner field.
	return h.mustCall(t, convID, "nex_swarm_init", mergeArgs(map[string]any{"title": title, "goal_purpose": purpose, "planner": "manual"}, extra)).StructuredContent.(*swarm.SwarmSnapshot)
}

func (h *mcpTestHarness) spawnMap(t *testing.T, convID, sid string, extra map[string]any, members []map[string]any) map[string]string {
	t.Helper()
	var base map[string]any
	if len(members) > 0 {
		base = map[string]any{"members": members}
	}
	h.mustCall(t, convID, "nex_worker_spawn", mergeArgs(base, extra))
	snap, _ := h.Mgr.GetSwarm(sid)
	out := make(map[string]string, len(snap.Members))
	for name, m := range snap.Members {
		out[name] = m.ConversationID
	}
	return out
}

func (h *mcpTestHarness) sc(t *testing.T, convID, tool string, args map[string]any) map[string]any {
	t.Helper()
	return h.mustCall(t, convID, tool, args).StructuredContent.(map[string]any)
}

func (h *mcpTestHarness) unverified(convID, tool string, args map[string]any) CallResult {
	return h.Exec.Execute(context.Background(), tool, mergeArgs(args, map[string]any{"caller_conv_id": convID}))
}

func (h *mcpTestHarness) mustUnverified(t *testing.T, convID, tool string, args map[string]any) CallResult {
	t.Helper()
	res := h.unverified(convID, tool, args)
	if res.IsError {
		t.Fatalf("%s failed: %+v", tool, res)
	}
	return res
}

func (h *mcpTestHarness) unvSC(t *testing.T, convID, tool string, args map[string]any) map[string]any {
	t.Helper()
	return h.mustUnverified(t, convID, tool, args).StructuredContent.(map[string]any)
}

func assertHasText(t *testing.T, label, hay string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(hay, w) {
			t.Fatalf("%s missing %q:\n%s", label, w, hay)
		}
	}
}

func (h *mcpTestHarness) initWithMembers(t *testing.T, convID, title, purpose string, extra map[string]any, members []map[string]any) (string, map[string]string) {
	t.Helper()
	sid := h.init(t, convID, title, purpose, extra).SwarmID
	return sid, h.spawnMap(t, convID, sid, nil, members)
}

func (h *mcpTestHarness) mustText(t *testing.T, convID, tool string, args map[string]any, wants ...string) CallResult {
	t.Helper()
	res := h.mustCall(t, convID, tool, args)
	assertHasText(t, tool, firstTextBlock(res.Content), wants...)
	return res
}

type stepMCP struct {
	conv, tool string
	args       map[string]any
}

func (h *mcpTestHarness) runAll(t *testing.T, sid string, steps ...stepMCP) {
	t.Helper()
	for _, st := range steps {
		var base map[string]any
		if sid != "" {
			base = map[string]any{"swarm_id": sid}
		}
		h.mustCall(t, st.conv, st.tool, mergeArgs(base, st.args))
	}
}

func (h *mcpTestHarness) spawn(t *testing.T, sid, convID string, req swarm.SpawnMemberRequest) *swarm.MemberRecord {
	t.Helper()
	req.SwarmID, req.CallerConvID = sid, convID
	m, err := h.Mgr.SpawnMember(context.Background(), req)
	if err != nil {
		t.Fatalf("SpawnMember(%s): %v", req.Name, err)
	}
	return m
}

func findToolDef(t *testing.T, name string) ToolDef {
	t.Helper()
	for _, d := range ToolDefinitions() {
		if d.Name == name {
			return d
		}
	}
	t.Fatalf("%s missing from ToolDefinitions()", name)
	return ToolDef{}
}

func assertToolProps(t *testing.T, name string, want ...string) ToolDef {
	t.Helper()
	d := findToolDef(t, name)
	props, ok := d.InputSchema["properties"].(map[string]any)
	if !ok {
		t.Fatalf("%s missing InputSchema.properties", name)
	}
	for _, w := range want {
		if _, ok := props[w]; !ok {
			t.Fatalf("%s schema missing property %q", name, w)
		}
	}
	return d
}

func mustWriteFile(t *testing.T, path string, data []byte, perm os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, perm); err != nil {
		t.Fatal(err)
	}
}

func gitRun(t *testing.T, dir string, args ...string) {
	t.Helper()
	if out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
}

func gitCommitTestFile(t *testing.T, dir, rel, content, msg string) {
	t.Helper()
	mustWriteFile(t, filepath.Join(dir, rel), []byte(content), 0o644)
	gitRun(t, dir, "config", "user.email", "test@example.com")
	gitRun(t, dir, "config", "user.name", "Test")
	gitRun(t, dir, "add", rel)
	gitRun(t, dir, "commit", "-m", msg)
}

func initTestGitRepoMCP(t *testing.T) string {
	t.Helper()
	repoDir := t.TempDir()
	gitRun(t, repoDir, "init", "-b", "main")
	gitRun(t, repoDir, "config", "user.email", "test@example.com")
	gitRun(t, repoDir, "config", "user.name", "Test")
	for _, f := range []string{"file_a.go", "file_b.go"} {
		mustWriteFile(t, filepath.Join(repoDir, f), []byte("package main\n"), 0o644)
	}
	gitRun(t, repoDir, "add", "file_a.go", "file_b.go")
	gitRun(t, repoDir, "commit", "-m", "init")
	return repoDir
}
