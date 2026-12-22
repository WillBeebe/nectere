package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestInitRegistersAntigravityAndOpenVariants(t *testing.T) {
	if !slices.Contains(harness.Registered(), harness.HostAntigravity) {
		t.Fatalf("harness.Registered() = %v missing %q", harness.Registered(), harness.HostAntigravity)
	}
	for _, k := range []string{harness.EnvHost, "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"} {
		t.Setenv(k, "")
	}

	// Default unconfigured open yields degraded offline driver safely.
	offDrv, err := harness.Open(context.Background(), harness.Config{Host: harness.HostAntigravity})
	if err != nil {
		t.Fatalf("offline Open err = %v", err)
	}
	meta := offDrv.DriverMeta()
	if meta.Name != harness.HostAntigravity || meta.DisplayName != "Antigravity" || meta.Connected {
		t.Fatalf("offline meta mismatch: %+v", meta)
	}
	if !meta.Capabilities.SupportsAuxPane || !meta.Capabilities.SupportsProactiveQuota || meta.Capabilities.SupportsStreamableHTTPMCP || !meta.Capabilities.SupportsThreadFork || !meta.Capabilities.SupportsTranscriptRead || !meta.Capabilities.CrossFamilyNative || meta.Capabilities.ModelProfile != harness.HostAntigravity {
		t.Fatalf("unexpected Antigravity capabilities: %+v", meta.Capabilities)
	}
	if lsclient.SupportsContextCompact(offDrv, "worker") {
		t.Fatal("offline driver cannot compact")
	}
	_ = offDrv.Close()

	// Built-in "agy" alias opens the Antigravity driver cleanly.
	agyDrv, err := harness.Open(context.Background(), harness.Config{Host: "agy"})
	if err != nil {
		t.Fatalf("Open(agy) err = %v", err)
	}
	if agyDrv.DriverMeta().Name != harness.HostAntigravity {
		t.Fatalf("Open(agy) DriverMeta().Name = %q, want %q", agyDrv.DriverMeta().Name, harness.HostAntigravity)
	}
	_ = agyDrv.Close()

	// Partial credentials or RequireOnline without creds fail closed.
	if _, err := Open(context.Background(), harness.Config{
		ExtraEnv: map[string]string{"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:5387"},
	}); err == nil {
		t.Fatal("expected error for partial LS credentials")
	}
	if _, err := Open(context.Background(), harness.Config{RequireOnline: true}); err == nil {
		t.Fatal("expected error when RequireOnline=true without credentials")
	}

	// Open via Endpoint + AuthToken sanitizes userinfo/query in Meta.Endpoint.
	drv, err := harness.Open(context.Background(), harness.Config{
		Host:      "antigravity",
		Endpoint:  "http://user:secret@127.0.0.1:5399/path?token=bad#frag",
		AuthToken: "csrf-1",
	})
	if err != nil {
		t.Fatalf("Open(Endpoint+AuthToken) err = %v", err)
	}
	m := drv.DriverMeta()
	if !m.Connected || m.Endpoint != "http://127.0.0.1:5399" {
		t.Fatalf("meta = %+v, want Connected=true Endpoint=http://127.0.0.1:5399", m)
	}
	if !lsclient.SupportsContextCompact(drv, "worker") {
		t.Fatal("connected Antigravity driver must support native compaction")
	}
	_ = drv.Close()
	if lsclient.SupportsContextCompact(drv, "worker") {
		t.Fatal("closed driver cannot compact")
	}

	// Open via Config.ExtraEnv ANTIGRAVITY_* vars.
	envDrv, err := Open(context.Background(), harness.Config{
		ExtraEnv: map[string]string{
			"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:5401",
			"ANTIGRAVITY_CSRF_TOKEN": "csrf-env",
		},
	})
	if err != nil {
		t.Fatalf("Open(ExtraEnv) err = %v", err)
	}
	if !envDrv.DriverMeta().Connected || envDrv.DriverMeta().Endpoint != "http://127.0.0.1:5401" {
		t.Fatalf("env meta = %+v", envDrv.DriverMeta())
	}
	_ = envDrv.Close()

	// Open via Options["ls_client"].
	pre := lsclient.New("http://127.0.0.1:5402", "csrf-opt")
	optDrv, err := Open(context.Background(), harness.Config{
		Options: map[string]any{"ls_client": pre},
	})
	if err != nil {
		t.Fatalf("Open(Options) err = %v", err)
	}
	if optDrv.(*Driver).Client() != pre {
		t.Fatal("Driver.Client() did not wrap pre-constructed lsclient.Client")
	}

	// Canceled context fails Open.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Open(cctx, harness.Config{LSClient: pre}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open(canceled) err = %v, want context.Canceled", err)
	}
}

func TestDriver_ForwardsLSClientAPIAndOptionalInterfaces(t *testing.T) {
	var seenPaths []string
	var mu sync.Mutex
	var rateLimited atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-codeium-csrf-token") != "csrf-tok" {
			http.Error(w, "missing csrf", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		seenPaths = append(seenPaths, r.URL.Path)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/exa.language_server_pb.LanguageServerService/GetCascadeModelConfigData":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientModelConfigs": []map[string]any{
					{"label": "Gemini Flash Lite", "modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_LITE"}},
				},
				"defaultOverrideModelConfig": map[string]any{"modelOrAlias": map[string]any{"model": "MODEL_TEST_FLASH_LITE"}},
			})
		case "/exa.language_server_pb.LanguageServerService/RetrieveUserQuotaSummary",
			"/exa.language_server_pb.LanguageServerService/GetAvailableModels":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/StartCascade":
			_, _ = w.Write([]byte(`{"cascadeId":"conv-new"}`))
		case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
			_, _ = w.Write([]byte(`{"timedOut":false}`))
		case "/exa.language_server_pb.LanguageServerService/GetAllCascadeTrajectories":
			_, _ = w.Write([]byte(`{"trajectorySummaries":{"conv-new":{"trajectoryId":"traj-1","status":"CASCADE_RUN_STATUS_IDLE","stepCount":2}}}`))
		case "/exa.language_server_pb.LanguageServerService/GetCascadeTrajectory":
			_, _ = w.Write([]byte(`{"status":"CASCADE_RUN_STATUS_IDLE","numTotalSteps":3,"trajectory":{"trajectoryId":"traj-1","steps":[{"type":"CORTEX_STEP_TYPE_USER_INPUT","status":"CORTEX_STEP_STATUS_DONE"},{"type":"CORTEX_STEP_TYPE_MCP_TOOL","status":"CORTEX_STEP_STATUS_RUNNING","mcpTool":{"toolName":"nex_work_report"}},{"type":"CORTEX_STEP_TYPE_PLANNER_RESPONSE","status":"CORTEX_STEP_STATUS_DONE","plannerResponse":{"response":"all good"}}]}}`))
		case "/exa.language_server_pb.LanguageServerService/HandleCascadeUserInteraction":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/CancelCascadeInvocation":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/GetCascadeTrajectoryGeneratorMetadata":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["generator_metadata_offset"] == float64(0) {
				_, _ = w.Write([]byte(`{"generatorMetadata":[{"chatModel":{"usage":{"inputTokens":12,"outputTokens":8,"thinkingOutputTokens":4,"cacheReadTokens":3}}}]}`))
			} else {
				_, _ = w.Write([]byte(`{"generatorMetadata":[]}`))
			}
		case "/exa.language_server_pb.LanguageServerService/GetSlashCommands":
			_, _ = w.Write([]byte(`{"commands":[{"name":"swarm","displayName":"Swarm"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	drv := New(lsclient.New(srv.URL, "csrf-tok"), WithEndpoint(srv.URL))
	ctx := context.Background()

	// Optional interfaces & rate-limit hook.
	drv.SetOnRateLimit(func(string, int) { rateLimited.Store(true) })
	if cnt, ok := drv.CachedModelStatus(); ok || cnt != 0 {
		t.Fatalf("initial CachedModelStatus = (%d, %v), want (0, false)", cnt, ok)
	}

	models, err := drv.GetModels(ctx)
	if err != nil || len(models) != 1 || models[0].ModelEnum != "MODEL_TEST_FLASH_LITE" {
		t.Fatalf("GetModels = %+v err=%v", models, err)
	}
	if cnt, ok := drv.CachedModelStatus(); !ok || cnt != 1 {
		t.Fatalf("post-GetModels CachedModelStatus = (%d, %v), want (1, true)", cnt, ok)
	}
	drv.InvalidateModelsCache()

	resolved, err := drv.ResolveModel(ctx, "flash-lite")
	if err != nil || resolved.Enum != "MODEL_TEST_FLASH_LITE" {
		t.Fatalf("ResolveModel = %+v err=%v", resolved, err)
	}

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{AgentName: "worker"})
	if err != nil || cid != "conv-new" {
		t.Fatalf("StartCascade = %q err=%v", cid, err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "hi"}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}
	if timedOut, err := drv.WaitForConversationFullyIdle(ctx, cid, true); err != nil || timedOut {
		t.Fatalf("WaitForConversationFullyIdle = (%v, %v)", timedOut, err)
	}
	trajs, err := drv.GetAllCascadeTrajectories(ctx)
	if err != nil || trajs[cid].TrajectoryID != "traj-1" {
		t.Fatalf("GetAllCascadeTrajectories = %+v err=%v", trajs, err)
	}
	fresh, err := drv.GetAllCascadeTrajectoriesFresh(ctx)
	if err != nil || fresh[cid].StepCount != 2 {
		t.Fatalf("GetAllCascadeTrajectoriesFresh = %+v err=%v", fresh, err)
	}
	drv.InvalidateTrajectoriesCache()

	snap, err := drv.GetCascadeTrajectory(ctx, cid)
	if err != nil || snap.LastReply != "all good" {
		t.Fatalf("GetCascadeTrajectory = %+v err=%v", snap, err)
	}
	if err := drv.HandleAskQuestion(ctx, cid, "traj-1", 1, []lsclient.AskQuestionEntry{{Question: "ok?"}}); err != nil {
		t.Fatalf("HandleAskQuestion err = %v", err)
	}
	if err := drv.HandlePermission(ctx, cid, "traj-1", 2, true, "", ""); err != nil {
		t.Fatalf("HandlePermission err = %v", err)
	}
	if err := drv.CancelCascadeInvocation(ctx, cid, true); err != nil {
		t.Fatalf("CancelCascadeInvocation err = %v", err)
	}
	usage, err := drv.GetCascadeTokenUsage(ctx, cid)
	if err != nil || usage.InputTokens != 12 || usage.OutputTokens != 8 || usage.ThinkingTokens != 4 || usage.CacheReadTokens != 3 || usage.ModelCalls != 1 {
		t.Fatalf("GetCascadeTokenUsage = %+v err=%v", usage, err)
	}
	var sessProvider lsclient.SessionStateProvider = drv
	sessState, err := sessProvider.GetCascadeSessionState(nil, cid)
	if err != nil || sessState == nil || sessState.CascadeID != cid || sessState.UserTurns != 1 || sessState.MCPSteps != 1 || sessState.PlannerResponses != 1 || !sessState.ReportingWork || sessState.LastReplyExcerpt != "all good" || sessState.Usage == nil || sessState.Usage.ModelCalls != 1 || sessState.Usage.ThinkingTokens != 4 {
		t.Fatalf("GetCascadeSessionState = %+v err=%v", sessState, err)
	}
	cmdInfo, err := drv.GetSlashCommand(ctx, cid, "swarm")
	if err != nil || cmdInfo.Name != "swarm" {
		t.Fatalf("GetSlashCommand = %+v err=%v", cmdInfo, err)
	}

	// Proactive quota reporting via optional harness.QuotaReporter interface.
	qSnap, qSupported, qErr := harness.ReportDriverQuota(ctx, drv)
	if qErr != nil || !qSupported || qSnap == nil || qSnap.Driver != harness.HostAntigravity || len(qSnap.Models) == 0 {
		t.Fatalf("ReportDriverQuota(drv) = (%+v, %v, %v)", qSnap, qSupported, qErr)
	}

	// Fallback live GetTranscript when transcript.jsonl is absent on disk.
	liveTr, err := drv.GetTranscript(ctx, cid)
	if err != nil || liveTr.Driver != harness.HostAntigravity || liveTr.Status != "CASCADE_RUN_STATUS_IDLE" || len(liveTr.Items) != 1 || liveTr.Items[0].Text != "all good" {
		t.Fatalf("live GetTranscript fallback = %+v err=%v", liveTr, err)
	}

	// Close is idempotent and blocks subsequent RPCs with ErrClosed.
	if err := drv.Close(); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	if err := drv.Close(); err != nil {
		t.Fatalf("second Close err = %v", err)
	}
	if drv.DriverMeta().Connected {
		t.Fatal("expected Connected=false after Close")
	}
	if _, err := drv.GetModels(ctx); !errors.Is(err, ErrClosed) || !errors.Is(err, harness.ErrClosed) {
		t.Fatalf("post-close GetModels err = %v, want ErrClosed", err)
	}
	if _, err := drv.GetCascadeSessionState(ctx, cid); !errors.Is(err, ErrClosed) || !errors.Is(err, harness.ErrClosed) {
		t.Fatalf("post-close GetCascadeSessionState err = %v, want ErrClosed", err)
	}
	if rateLimited.Load() {
		t.Fatal("unexpected rate limit callback")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenPaths) < 10 {
		t.Fatalf("expected >=10 RPC calls, saw %v", seenPaths)
	}
}

func TestDriver_NilAndOfflineSafety(t *testing.T) {
	ctx := context.Background()
	for name, d := range map[string]*Driver{
		"nil_driver": nil,
		"nil_client": New(nil),
	} {
		t.Run(name, func(t *testing.T) {
			if d.Client() != nil {
				t.Fatal("expected nil Client()")
			}
			if meta := d.DriverMeta(); meta.Name != harness.HostAntigravity || meta.Connected {
				t.Fatalf("offline meta = %+v", meta)
			}
			if cnt, conn := d.CachedModelStatus(); cnt != 0 || conn {
				t.Fatalf("CachedModelStatus = (%d, %v), want (0, false)", cnt, conn)
			}
			d.InvalidateModelsCache()
			d.InvalidateTrajectoriesCache()
			d.SetOnRateLimit(func(string, int) {})

			checkOffline := func(op string, err error) {
				t.Helper()
				if !errors.Is(err, ErrOffline) || !errors.Is(err, harness.ErrOffline) {
					t.Fatalf("%s err = %v, want ErrOffline", op, err)
				}
			}

			_, err := d.GetModels(ctx)
			checkOffline("GetModels", err)
			_, err = d.ReportQuota(ctx)
			checkOffline("ReportQuota", err)
			_, err = d.ResolveModel(ctx, "flash-lite")
			checkOffline("ResolveModel", err)
			_, err = d.StartCascade(ctx, lsclient.StartCascadeParams{})
			checkOffline("StartCascade", err)
			checkOffline("SendUserCascadeMessage", d.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{}))
			_, err = d.WaitForConversationFullyIdle(ctx, "c1", true)
			checkOffline("WaitForConversationFullyIdle", err)
			_, err = d.GetAllCascadeTrajectories(ctx)
			checkOffline("GetAllCascadeTrajectories", err)
			_, err = d.GetAllCascadeTrajectoriesFresh(ctx)
			checkOffline("GetAllCascadeTrajectoriesFresh", err)
			_, err = d.GetCascadeTrajectory(ctx, "c1")
			checkOffline("GetCascadeTrajectory", err)
			checkOffline("HandleAskQuestion", d.HandleAskQuestion(ctx, "c1", "t1", 0, nil))
			checkOffline("HandlePermission", d.HandlePermission(ctx, "c1", "t1", 0, true, "", ""))
			checkOffline("CancelCascadeInvocation", d.CancelCascadeInvocation(ctx, "c1", false))
			_, err = d.GetCascadeTokenUsage(ctx, "c1")
			checkOffline("GetCascadeTokenUsage", err)
			_, err = d.GetCascadeSessionState(ctx, "c1")
			checkOffline("GetCascadeSessionState", err)
			_, err = d.GetSlashCommand(ctx, "c1", "swarm")
			checkOffline("GetSlashCommand", err)

			if err := d.Close(); err != nil {
				t.Fatalf("Close() err = %v", err)
			}
		})
	}
}

func TestDriver_GetTranscriptFileSecurityAndConcurrency(t *testing.T) {
	brainDir := t.TempDir()
	convID := "conv-transcript-1"
	logDir := filepath.Join(brainDir, convID, ".system_generated", "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	raw := "{\"step\":1,\"type\":\"CORTEX_STEP_TYPE_USER_INPUT\",\"timestamp\":\"2026-12-12T00:00:01Z\",\"userInput\":{\"items\":[{\"text\":\"ship it\"}]}}\n" +
		"{\"step\":2,\"type\":\"CORTEX_STEP_TYPE_PLANNER_RESPONSE\",\"plannerResponse\":{\"response\":\"shipped\"}}\n"
	txPath := filepath.Join(logDir, "transcript.jsonl")
	if err := os.WriteFile(txPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	drv := New(nil, WithBrainDir(brainDir))
	tp, ok := harness.Driver(drv).(harness.TranscriptProvider)
	if !ok {
		t.Fatal("Driver does not satisfy harness.TranscriptProvider")
	}

	tr, err := tp.GetTranscript(context.Background(), convID)
	if err != nil {
		t.Fatalf("GetTranscript err = %v", err)
	}
	if tr.ConversationID != convID || tr.Driver != harness.HostAntigravity || tr.Status != "recorded" || strings.TrimSpace(tr.UpdatedAt) == "" {
		t.Fatalf("Transcript header mismatch: %+v", tr)
	}
	if len(tr.Items) != 2 || tr.Items[0].Text != "ship it" || tr.Items[1].Text != "shipped" {
		t.Fatalf("Transcript items mismatch: %+v", tr.Items)
	}

	// Missing conversation preserves os.ErrNotExist when offline.
	if _, err := tp.GetTranscript(context.Background(), "missing-conv"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing conv err = %v, want os.ErrNotExist", err)
	}

	// Rejects empty and path-traversal IDs.
	for _, bad := range []string{"", " ", ".", "..", "../secret", "a/b", `a\b`} {
		if _, err := tp.GetTranscript(context.Background(), bad); err == nil {
			t.Fatalf("expected error for invalid conversationID %q", bad)
		}
	}

	// Rejects symlinked transcript files.
	symConv := "conv-symlink"
	symLogDir := filepath.Join(brainDir, symConv, ".system_generated", "logs")
	if err := os.MkdirAll(symLogDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(txPath, filepath.Join(symLogDir, "transcript.jsonl")); err != nil {
		t.Skipf("symlink creation unsupported: %v", err)
	}
	if _, err := tp.GetTranscript(context.Background(), symConv); err == nil {
		t.Fatal("expected symlink transcript rejection")
	}

	// Concurrent reads + metadata checks under -race.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				got, err := tp.GetTranscript(context.Background(), convID)
				if err != nil || len(got.Items) != 2 {
					t.Errorf("concurrent GetTranscript = %+v err=%v", got, err)
					return
				}
				_ = drv.DriverMeta()
			}
		}()
	}
	wg.Wait()

	// Closed driver rejects GetTranscript with ErrClosed.
	_ = drv.Close()
	if _, err := tp.GetTranscript(context.Background(), convID); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close GetTranscript err = %v, want ErrClosed", err)
	}
	if _, err := (*Driver)(nil).GetTranscript(context.Background(), convID); !errors.Is(err, ErrOffline) {
		t.Fatalf("nil driver GetTranscript err = %v, want ErrOffline", err)
	}
}
