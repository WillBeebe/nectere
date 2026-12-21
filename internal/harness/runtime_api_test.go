package harness

import (
	"context"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type stubLSClientAPI struct {
	calls  []string
	models []lsclient.ModelInfo
}

func (s *stubLSClientAPI) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	s.calls = append(s.calls, "GetModels")
	return s.models, nil
}
func (s *stubLSClientAPI) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	s.calls = append(s.calls, "ResolveModel:"+q)
	return lsclient.ResolvedModel{Enum: q, Label: q}, nil
}
func (s *stubLSClientAPI) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	s.calls = append(s.calls, "StartCascade:"+p.AgentName)
	return "sess-1", nil
}
func (s *stubLSClientAPI) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	s.calls = append(s.calls, "SendUserCascadeMessage:"+p.CascadeID)
	return nil
}
func (s *stubLSClientAPI) WaitForConversationFullyIdle(_ context.Context, id string, _ bool) (bool, error) {
	s.calls = append(s.calls, "WaitForConversationFullyIdle:"+id)
	return true, nil
}
func (s *stubLSClientAPI) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	s.calls = append(s.calls, "GetAllCascadeTrajectories")
	return map[string]lsclient.TrajectorySummary{"sess-1": {CascadeID: "sess-1"}}, nil
}
func (s *stubLSClientAPI) GetCascadeTrajectory(_ context.Context, id string) (*lsclient.TrajectorySnapshot, error) {
	s.calls = append(s.calls, "GetCascadeTrajectory:"+id)
	return &lsclient.TrajectorySnapshot{CascadeID: id}, nil
}
func (s *stubLSClientAPI) HandleAskQuestion(_ context.Context, id, _ string, _ uint32, _ []lsclient.AskQuestionEntry) error {
	s.calls = append(s.calls, "HandleAskQuestion:"+id)
	return nil
}
func (s *stubLSClientAPI) HandlePermission(_ context.Context, id, _ string, _ uint32, _ bool, _, _ string) error {
	s.calls = append(s.calls, "HandlePermission:"+id)
	return nil
}
func (s *stubLSClientAPI) CancelCascadeInvocation(_ context.Context, id string, _ bool) error {
	s.calls = append(s.calls, "CancelCascadeInvocation:"+id)
	return nil
}

type stubQuotaDriver struct {
	stubLSClientAPI
	meta Meta
}

func (d *stubQuotaDriver) DriverMeta() Meta { return d.meta }
func (d *stubQuotaDriver) Close() error     { return nil }
func (d *stubQuotaDriver) ReportQuota(ctx context.Context) (*QuotaSnapshot, error) {
	models, err := d.GetModels(ctx)
	if err != nil {
		return nil, err
	}
	return QuotaSnapshotFromModels(d.meta.Name, models), nil
}

type stubPureRuntimeAPI struct {
	calls []string
}

func (r *stubPureRuntimeAPI) ListModels(context.Context) ([]ModelInfo, error) {
	r.calls = append(r.calls, "ListModels")
	return []ModelInfo{{ModelEnum: "m1", Label: "M1", QuotaPct: 75, QuotaKnown: true}}, nil
}
func (r *stubPureRuntimeAPI) ResolveModel(_ context.Context, q string) (ResolvedModel, error) {
	r.calls = append(r.calls, "ResolveModel:"+q)
	return ResolvedModel{Enum: q}, nil
}
func (r *stubPureRuntimeAPI) StartSession(_ context.Context, p StartSessionParams) (string, error) {
	r.calls = append(r.calls, "StartSession:"+p.AgentName)
	return "rt-sess-1", nil
}
func (r *stubPureRuntimeAPI) SendMessage(_ context.Context, p SendMessageParams) error {
	r.calls = append(r.calls, "SendMessage:"+p.CascadeID)
	return nil
}
func (r *stubPureRuntimeAPI) WaitForIdle(_ context.Context, id string, _ bool) (bool, error) {
	r.calls = append(r.calls, "WaitForIdle:"+id)
	return true, nil
}
func (r *stubPureRuntimeAPI) ListTrajectories(context.Context) (map[string]TrajectorySummary, error) {
	r.calls = append(r.calls, "ListTrajectories")
	return map[string]TrajectorySummary{"rt-sess-1": {CascadeID: "rt-sess-1"}}, nil
}
func (r *stubPureRuntimeAPI) GetTrajectory(_ context.Context, id string) (*TrajectorySnapshot, error) {
	r.calls = append(r.calls, "GetTrajectory:"+id)
	return &TrajectorySnapshot{CascadeID: id}, nil
}
func (r *stubPureRuntimeAPI) AnswerQuestion(_ context.Context, id, _ string, _ uint32, _ []AskQuestionEntry) error {
	r.calls = append(r.calls, "AnswerQuestion:"+id)
	return nil
}
func (r *stubPureRuntimeAPI) AnswerPermission(_ context.Context, id, _ string, _ uint32, _ bool, _, _ string) error {
	r.calls = append(r.calls, "AnswerPermission:"+id)
	return nil
}
func (r *stubPureRuntimeAPI) CancelSession(_ context.Context, id string, _ bool) error {
	r.calls = append(r.calls, "CancelSession:"+id)
	return nil
}

func TestRuntimeAPIAndLSClientAdaptersRoundTrip(t *testing.T) {
	ctx := context.Background()

	if RuntimeFromLSClient(nil) != nil || LSClientFromRuntime(nil) != nil || AsRuntimeAPI(nil) != nil {
		t.Fatal("nil inputs must return nil adapters")
	}

	// 1. lsclient.API -> RuntimeAPI -> lsclient.API unwraps losslessly.
	rawLS := &stubLSClientAPI{
		models: []lsclient.ModelInfo{{ModelEnum: "flash", Label: "Flash", QuotaPct: 90, QuotaKnown: true}},
	}
	rt := RuntimeFromLSClient(rawLS)
	if LSClientFromRuntime(rt) != rawLS {
		t.Fatal("LSClientFromRuntime(RuntimeFromLSClient(rawLS)) did not unwrap to rawLS")
	}

	if models, err := rt.ListModels(ctx); err != nil || len(models) != 1 || models[0].ModelEnum != "flash" {
		t.Fatalf("ListModels = %+v err=%v", models, err)
	}
	if _, err := rt.ResolveModel(ctx, "auto"); err != nil {
		t.Fatal(err)
	}
	id, err := rt.StartSession(ctx, StartSessionParams{AgentName: "worker"})
	if err != nil || id != "sess-1" {
		t.Fatalf("StartSession = %q err=%v", id, err)
	}
	if err := rt.SendMessage(ctx, SendMessageParams{CascadeID: id, Prompt: "hi"}); err != nil {
		t.Fatal(err)
	}
	if ok, err := rt.WaitForIdle(ctx, id, true); err != nil || !ok {
		t.Fatalf("WaitForIdle = %v err=%v", ok, err)
	}
	if _, err := rt.ListTrajectories(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.GetTrajectory(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := rt.AnswerQuestion(ctx, id, "tr-1", 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := rt.AnswerPermission(ctx, id, "tr-1", 2, true, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := rt.CancelSession(ctx, id, true); err != nil {
		t.Fatal(err)
	}
	if len(rawLS.calls) != 10 {
		t.Fatalf("expected all 10 RuntimeAPI methods forwarded, got %d (%v)", len(rawLS.calls), rawLS.calls)
	}

	// 2. RuntimeAPI -> lsclient.API -> RuntimeAPI unwraps losslessly.
	pureRT := &stubPureRuntimeAPI{}
	ls := LSClientFromRuntime(pureRT)
	if RuntimeFromLSClient(ls) != pureRT {
		t.Fatal("RuntimeFromLSClient(LSClientFromRuntime(pureRT)) did not unwrap to pureRT")
	}
	if _, err := ls.GetModels(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ls.ResolveModel(ctx, "m1"); err != nil {
		t.Fatal(err)
	}
	cid, err := ls.StartCascade(ctx, lsclient.StartCascadeParams{AgentName: "ver"})
	if err != nil || cid != "rt-sess-1" {
		t.Fatalf("StartCascade = %q err=%v", cid, err)
	}
	if err := ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid}); err != nil {
		t.Fatal(err)
	}
	if ok, err := ls.WaitForConversationFullyIdle(ctx, cid, false); err != nil || !ok {
		t.Fatalf("WaitForConversationFullyIdle = %v err=%v", ok, err)
	}
	if _, err := ls.GetAllCascadeTrajectories(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ls.GetCascadeTrajectory(ctx, cid); err != nil {
		t.Fatal(err)
	}
	if err := ls.HandleAskQuestion(ctx, cid, "t1", 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := ls.HandlePermission(ctx, cid, "t1", 2, false, "", "deny"); err != nil {
		t.Fatal(err)
	}
	if err := ls.CancelCascadeInvocation(ctx, cid, false); err != nil {
		t.Fatal(err)
	}
	if len(pureRT.calls) != 10 {
		t.Fatalf("expected all 10 lsclient.API methods forwarded, got %d (%v)", len(pureRT.calls), pureRT.calls)
	}

	// 3. QuotaReporter discovery works directly and through RuntimeFromLSClient adapter.
	if snap, ok, err := ReportDriverQuota(ctx, rawLS); ok || snap != nil || err != nil {
		t.Fatalf("non-quota driver returned (%v, %v, %v), want (nil, false, nil)", snap, ok, err)
	}
	qDrv := &stubQuotaDriver{
		stubLSClientAPI: stubLSClientAPI{
			models: []lsclient.ModelInfo{{
				ModelEnum:  "gemini-flash",
				Label:      "Gemini Flash",
				QuotaPct:   82.5,
				QuotaKnown: true,
				BucketID:   "pool-a",
			}},
		},
		meta: Meta{Name: HostAntigravity, Capabilities: Capabilities{SupportsProactiveQuota: true}},
	}
	adaptedQ := AsRuntimeAPI(qDrv)
	snap, supported, err := ReportDriverQuota(ctx, adaptedQ)
	if err != nil || !supported || snap == nil || snap.Driver != HostAntigravity || len(snap.Models) != 1 || snap.Models[0].QuotaPct != 82.5 || snap.Models[0].BucketID != "pool-a" {
		t.Fatalf("ReportDriverQuota(adapted) = (%+v, %v, %v)", snap, supported, err)
	}
}

func TestNeedsCrossFamilyOffloadAndTargets(t *testing.T) {
	claudeMeta := Meta{Name: HostClaude, Capabilities: Capabilities{CrossFamilyNative: false}}
	codexMeta := Meta{Name: HostCodex, Capabilities: Capabilities{CrossFamilyNative: false}}
	cursorMeta := Meta{Name: HostCursor, Capabilities: Capabilities{CrossFamilyNative: true}}
	agMeta := Meta{Name: HostAntigravity, Capabilities: Capabilities{CrossFamilyNative: true}}

	if !NeedsCrossFamilyOffload(claudeMeta, "cross_family") {
		t.Fatal("Claude cross_family should need offload")
	}
	if !NeedsCrossFamilyOffload(codexMeta, "cross-family") {
		t.Fatal("Codex cross-family should need offload")
	}
	if NeedsCrossFamilyOffload(codexMeta, "") || NeedsCrossFamilyOffload(codexMeta, "least_loaded") {
		t.Fatal("empty/least_loaded strategy should not force cross-family offload")
	}
	if NeedsCrossFamilyOffload(claudeMeta, "same_family") {
		t.Fatal("Claude same_family should not need offload")
	}
	if NeedsCrossFamilyOffload(cursorMeta, "cross_family") || NeedsCrossFamilyOffload(agMeta, "cross_family") {
		t.Fatal("multi-family native hosts should not require offload")
	}
	if NeedsCrossFamilyOffload(Meta{Name: HostCursor}, "cross_family") {
		t.Fatal("multi-family host even with zero Capabilities should not require offload")
	}
	if NeedsCrossFamilyOffload(Meta{}, "cross_family") {
		t.Fatal("unnamed host should not offload")
	}

	if got := PreferredCrossFamilyTargets(HostClaude); !slices.Equal(got, []string{"google", "openai"}) {
		t.Fatalf("Claude targets = %v", got)
	}
	if got := PreferredCrossFamilyTargets(HostCodex); !slices.Equal(got, []string{"anthropic", "google"}) {
		t.Fatalf("Codex targets = %v", got)
	}
	if got := PreferredCrossFamilyTargets(HostCursor); len(got) != 0 {
		t.Fatalf("Cursor targets = %v, want empty", got)
	}
}
