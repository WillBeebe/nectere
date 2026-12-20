package server

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/voicegraph"
)

func TestVoiceGraphDemoEndToEnd(t *testing.T) {
	mockAda := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"hold security audit"}`))
	}))
	defer mockAda.Close()
	t.Setenv("ADA_BASE_URL", mockAda.URL+"/v1")
	t.Setenv("ADA_API_KEY", "test-key")

	h := newServerTestHarness(t, true)

	// 1. UI and compiled Fari 4 voicehud surface serve 200.
	for _, path := range []string{"/voice", "/voice.js", "/assets/fari/voice-hud.v2.json", "/api/voice-demo/config"} {
		rec := h.doRec(http.MethodGet, path, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, rec.Code)
		}
	}

	// 2. Seed the 5-node demo swarm.
	var seedResp struct {
		Swarm *swarm.SwarmSnapshot `json:"swarm"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/voice-demo/seed", nil, &seedResp); code != http.StatusOK {
		t.Fatalf("POST /api/voice-demo/seed = %d, want 200", code)
	}
	swarmID := seedResp.Swarm.SwarmID
	if len(seedResp.Swarm.Tasks) != 5 {
		t.Fatalf("seeded tasks=%d, want 5", len(seedResp.Swarm.Tasks))
	}

	// 3. Provisional <part> frame runs transactional Preview* without mutating the swarm.
	var partResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "part",
		"transcript": "hold auth tests",
		"source":     "speech_rec",
	}, &partResp); code != http.StatusOK {
		t.Fatalf("POST voice-frame part = %d, want 200", code)
	}
	if partResp.Applied || partResp.Frame.Kind != "part" || !partResp.Frame.Pending {
		t.Fatalf("unexpected part response: %+v", partResp)
	}
	if partResp.Preview == nil || !partResp.Preview.Valid {
		t.Fatalf("expected valid transactional Preview* on <part>, got %+v", partResp.Preview)
	}

	// 4. <cancel> frame ("wait scratch that") clears provisional draft.
	var cancelResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "cancel",
		"transcript": "wait scratch that",
		"source":     "speech_rec",
	}, &cancelResp); code != http.StatusOK {
		t.Fatalf("POST voice-frame cancel = %d, want 200", code)
	}
	if cancelResp.Applied || cancelResp.Frame.Kind != "cancel" || cancelResp.Frame.Pending {
		t.Fatalf("unexpected cancel response: %+v", cancelResp)
	}

	// 5. Exercise all native single ops: hold, resume, insert_between, unlink, update, pause/resume swarm.
	for _, cmd := range []struct {
		transcript string
		wantAction string
	}{
		{"hold auth tests", "task_held"},
		{"resume auth tests", "task_resumed"},
		{"insert security scan between api build and auth tests", "task_inserted"},
		{"unlink ui build from auth tests", "task_unlinked"},
		{"make spec read only", "task_updated"},
		{"add witness verifier to release", "task_updated"},
		{"pause the swarm", "swarm_paused"},
		{"resume the swarm", "swarm_resumed"},
		{"add security audit after api build", "task_created"},
	} {
		var resp voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
			"kind":       "end",
			"transcript": cmd.transcript,
		}, &resp); code != http.StatusOK {
			t.Fatalf("%q: status=%d, want 200", cmd.transcript, code)
		}
		if !resp.Applied || resp.Action != cmd.wantAction {
			t.Fatalf("%q: applied=%v action=%q error=%q, want action=%q",
				cmd.transcript, resp.Applied, resp.Action, resp.Error, cmd.wantAction)
		}
	}

	snap, ok := h.Swarms.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		t.Fatalf("GetSwarmReadOnly: swarm not found")
	}
	if _, ok := snap.Tasks["security_scan"]; !ok {
		t.Fatalf("expected security_scan inserted into DAG")
	}
	// auth_tests should now depend on security_scan and NOT ui_build (unlinked) or api_build (spliced).
	var authDeps []string
	for _, d := range snap.Tasks["auth_tests"].PendingDeps {
		authDeps = append(authDeps, d.TaskName)
	}
	if !slices.Contains(authDeps, "security_scan") || slices.Contains(authDeps, "ui_build") || slices.Contains(authDeps, "api_build") {
		t.Fatalf("auth_tests deps=%v, want [security_scan] only", authDeps)
	}
	if !snap.Tasks["spec"].ReadOnly {
		t.Fatalf("expected spec.ReadOnly=true")
	}
	if !slices.Contains(snap.Tasks["release"].RequiredWitnesses, "verifier") {
		t.Fatalf("expected verifier witness on release, got %v", snap.Tasks["release"].RequiredWitnesses)
	}
	if snap.Paused {
		t.Fatalf("expected swarm resumed (paused=false)")
	}

	// 6. Compound multi-op voice batch in ONE verified Fari frame!
	var batchResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "end",
		"transcript": "skip ui build, add fuzz tests after api build, and make fuzz tests critical",
	}, &batchResp); code != http.StatusOK {
		t.Fatalf("compound batch status=%d, want 200", code)
	}
	if !batchResp.Applied || len(batchResp.BatchResults) != 3 {
		t.Fatalf("expected 3 batch outcomes, got applied=%v results=%+v err=%q", batchResp.Applied, batchResp.BatchResults, batchResp.Error)
	}
	snap, _ = h.Swarms.GetSwarmReadOnly(swarmID)
	if snap.Tasks["ui_build"].Status != swarm.TaskStatusSkipped {
		t.Fatalf("ui_build status=%s, want skipped", snap.Tasks["ui_build"].Status)
	}
	if snap.Tasks["fuzz_tests"] == nil || snap.Tasks["fuzz_tests"].CostTier != "critical" {
		t.Fatalf("expected fuzz_tests created with cost_tier=critical, got %+v", snap.Tasks["fuzz_tests"])
	}

	// 7. Standalone POST /api/swarms/{id}/dag/batch (dry_run preview + live commit).
	var dryResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/dag/batch", dagBatchReq{
		DryRun: true,
		Ops: []voicegraph.GraphEdit{
			{Op: "replace", Task: "fuzz_tests", Subtasks: []string{"fuzz_v2"}},
		},
	}, &dryResp); code != http.StatusOK {
		t.Fatalf("dag/batch dry_run status=%d", code)
	}
	if dryResp.Applied || dryResp.Preview == nil || !dryResp.Preview.Valid {
		t.Fatalf("expected dry_run preview valid & unapplied, got %+v", dryResp)
	}
	var commitBatch voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/dag/batch", dagBatchReq{
		Ops: []voicegraph.GraphEdit{
			{Op: "replace", Task: "fuzz_tests", Subtasks: []string{"fuzz_v2"}},
			{Op: "cancel_task", Task: "fuzz_v2", Cascade: true},
		},
	}, &commitBatch); code != http.StatusOK {
		t.Fatalf("dag/batch commit status=%d", code)
	}
	if !commitBatch.Applied || len(commitBatch.BatchResults) != 2 {
		t.Fatalf("dag/batch commit failed: %+v", commitBatch)
	}

	// 8. Audio upload -> mock Ada -> Fari -> DAG hold.
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "utterance.wav")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fw.Write([]byte("RIFFmockwav"))
	_ = mw.WriteField("kind", "end")
	_ = mw.WriteField("source", "path_b_browser")
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/swarms/"+swarmID+"/voice-audio", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /voice-audio = %d: %s", rec.Code, rec.Body.String())
	}
	var audioResp voiceFrameResp
	if err := json.Unmarshal(rec.Body.Bytes(), &audioResp); err != nil {
		t.Fatalf("decode audioResp: %v", err)
	}
	if !audioResp.Applied || audioResp.Action != "task_held" || audioResp.Frame.Edit.Task != "security_audit" {
		t.Fatalf("unexpected audio response: %+v", audioResp)
	}
}

type gatedUpload struct {
	io.Reader
	gate func()
	once sync.Once
}

func (g *gatedUpload) Read(b []byte) (int, error) {
	g.once.Do(g.gate)
	return g.Reader.Read(b)
}

func TestVoiceLateTranscriptionCannotCommitAfterCancel(t *testing.T) {
	for _, phase := range []string{"recognition", "audio upload", "frame upload"} {
		t.Run(phase, func(t *testing.T) { testVoiceLateResult(t, phase) })
	}
}
func testVoiceLateResult(t *testing.T, phase string) {
	entered, finish := make(chan struct{}), make(chan struct{})
	ada := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if phase == "recognition" {
			close(entered)
			select {
			case <-finish:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"hold auth tests"}`))
	}))
	defer ada.Close()
	defer func() {
		select {
		case <-finish:
		default:
			close(finish)
		}
	}()
	t.Setenv("ADA_BASE_URL", ada.URL+"/v1")
	t.Setenv("ADA_API_KEY", "test-key")
	h := newServerTestHarness(t, true)
	var seed struct {
		Swarm *swarm.SwarmSnapshot `json:"swarm"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/voice-demo/seed", nil, &seed); code != http.StatusOK {
		t.Fatal(code)
	}
	base := "/api/swarms/" + seed.Swarm.SwarmID
	submit := func(kind string) voiceFrameResp {
		t.Helper()
		var res voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, base+"/voice-frame", map[string]any{"kind": kind, "transcript": "hold auth tests"}, &res); code != http.StatusOK {
			t.Fatal(code)
		}
		return res
	}
	if res := submit("part"); !res.Frame.Pending {
		t.Fatal("draft not open")
	}
	path, ctype, data := "/voice-audio?kind=end", "audio/wav", "RIFFmockwav"
	if phase == "frame upload" {
		path, ctype, data = "/voice-frame", "application/json", `{"kind":"end","transcript":"hold auth tests"}`
	}
	var body io.Reader = bytes.NewBufferString(data)
	if phase != "recognition" {
		body = &gatedUpload{Reader: body, gate: func() { close(entered); <-finish }}
	}
	req := httptest.NewRequest(http.MethodPost, base+path, body)
	req.Header.Set("Content-Type", ctype)
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	rec := httptest.NewRecorder()
	returned := make(chan struct{})
	go func() { defer close(returned); h.Handler.ServeHTTP(rec, req) }()
	select {
	case <-entered:
	case <-returned:
		t.Fatalf("early response %d", rec.Code)
	case <-time.After(5 * time.Second):
		t.Fatal("recognizer not invoked")
	}
	cancelled := submit("cancel")
	if cancelled.Frame.Pending || cancelled.Applied {
		t.Fatal("cancel failed")
	}
	close(finish)
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("recognizer did not drain")
	}
	if rec.Code != http.StatusConflict {
		t.Fatalf("late final returned %d: %s", rec.Code, rec.Body.String())
	}
	next := submit("say")
	if next.Frame.Seq != cancelled.Frame.Seq+1 || !next.Applied {
		t.Fatalf("late result consumed or applied a turn: %+v", next)
	}
}
