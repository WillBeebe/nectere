package server

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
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

	// 3. Provisional <part> frame does not mutate the swarm.
	var partResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "part",
		"transcript": "add security audit after api build",
		"source":     "path_a_daemon",
	}, &partResp); code != http.StatusOK {
		t.Fatalf("POST voice-frame part = %d, want 200", code)
	}
	if partResp.Applied || partResp.Frame.Kind != "part" || !partResp.Frame.Pending {
		t.Fatalf("unexpected part response: %+v", partResp)
	}

	// 4. <cancel> frame ("wait scratch that") clears provisional draft.
	var cancelResp voiceFrameResp
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swarmID+"/voice-frame", map[string]any{
		"kind":       "cancel",
		"transcript": "wait scratch that",
		"source":     "path_a_daemon",
	}, &cancelResp); code != http.StatusOK {
		t.Fatalf("POST voice-frame cancel = %d, want 200", code)
	}
	if cancelResp.Applied || cancelResp.Frame.Kind != "cancel" || cancelResp.Frame.Pending {
		t.Fatalf("unexpected cancel response: %+v", cancelResp)
	}

	// 5. Commit <end> frames mutate Nectere's real DAG (hold, resume, add_task, skip).
	for _, cmd := range []struct {
		transcript string
		wantAction string
	}{
		{"hold auth tests", "task_held"},
		{"resume auth tests", "task_resumed"},
		{"add security audit after api build", "task_created"},
		{"skip ui build", "task_skipped"},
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
	if _, ok := snap.Tasks["security_audit"]; !ok {
		t.Fatalf("expected security_audit task created in DAG")
	}
	if snap.Tasks["ui_build"].Status != swarm.TaskStatusSkipped {
		t.Fatalf("ui_build status=%s, want skipped", snap.Tasks["ui_build"].Status)
	}

	// 6. Path B / Path A audio upload -> mock Ada server -> Fari -> DAG hold.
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
