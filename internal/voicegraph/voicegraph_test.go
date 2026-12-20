package voicegraph

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestParseSpokenEdit(t *testing.T) {
	tasks := []string{"spec", "api_build", "ui_build", "auth_tests", "release"}

	cases := []struct {
		spoken   string
		wantOp   string
		wantTask string
		wantDeps int
		wantSubs int
	}{
		{"hold auth tests", "hold", "auth_tests", 0, 0},
		{"hey nectere please resume auth tests", "resume", "auth_tests", 0, 0},
		{"skip ui build", "skip", "ui_build", 0, 0},
		{"cancel release", "cancel_task", "release", 0, 0},
		{"add security audit after api build", "add_task", "security_audit", 1, 0},
		{"link ui build to release", "link", "release", 1, 0},
		{"split auth tests into unit and integration", "split", "auth_tests", 0, 2},
		{"wait scratch that", "cancel_draft", "", 0, 0},
	}

	for _, tc := range cases {
		got := ParseSpokenEdit(tc.spoken, tasks)
		if got.Op != tc.wantOp {
			t.Errorf("%q: op=%q, want %q", tc.spoken, got.Op, tc.wantOp)
		}
		if tc.wantTask != "" && got.Task != tc.wantTask {
			t.Errorf("%q: task=%q, want %q", tc.spoken, got.Task, tc.wantTask)
		}
		if len(got.After) != tc.wantDeps {
			t.Errorf("%q: deps=%v, want len %d", tc.spoken, got.After, tc.wantDeps)
		}
		if len(got.Subtasks) != tc.wantSubs {
			t.Errorf("%q: subtasks=%v, want len %d", tc.spoken, got.Subtasks, tc.wantSubs)
		}
	}
}

func TestVoiceSessionFariStreaming(t *testing.T) {
	vs, err := NewVoiceSession("swarm-test-1")
	if err != nil {
		t.Fatalf("NewVoiceSession: %v", err)
	}

	// 1. Provisional <part> opens a pending Fari stream
	p1, err := vs.Submit("part", GraphEdit{Op: "add_task", Task: "security_audit", After: []string{"api_build"}})
	if err != nil {
		t.Fatalf("submit part: %v", err)
	}
	if p1.Kind != "part" || !p1.Pending || p1.Seq != 1 || p1.Root == "" {
		t.Fatalf("unexpected part result: %+v", p1)
	}
	if vs.Draft() == nil || vs.Draft().Task != "security_audit" {
		t.Fatalf("expected active draft, got %+v", vs.Draft())
	}

	// 2. <cancel> aborts the open <part> cleanly
	c1, err := vs.Submit("cancel", GraphEdit{Op: "cancel_draft"})
	if err != nil {
		t.Fatalf("submit cancel: %v", err)
	}
	if c1.Kind != "cancel" || c1.Pending || c1.Seq != 2 {
		t.Fatalf("unexpected cancel result: %+v", c1)
	}
	if vs.Draft() != nil {
		t.Fatalf("expected draft cleared after cancel")
	}

	// 3. New <part> -> <end> commits cleanly
	if _, err := vs.Submit("part", GraphEdit{Op: "hold", Task: "auth_tests"}); err != nil {
		t.Fatalf("submit second part: %v", err)
	}
	e1, err := vs.Submit("end", GraphEdit{Op: "hold", Task: "auth_tests"})
	if err != nil {
		t.Fatalf("submit end: %v", err)
	}
	if e1.Kind != "end" || e1.Pending || e1.Seq != 4 {
		t.Fatalf("unexpected end result: %+v", e1)
	}
}

func TestAdaTranscribeAudio(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/audio/transcriptions" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-ada-key" {
			t.Errorf("unexpected auth header %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"hold auth tests"}`))
	}))
	defer srv.Close()

	c := NewAdaClient(AdaConfig{
		BaseURL:    srv.URL + "/v1",
		APIKey:     "test-ada-key",
		AudioModel: "whisper-1",
	})
	res, err := c.TranscribeAudio(context.Background(), []byte("RIFFmockwav"), "utterance.wav", "", "hint")
	if err != nil {
		t.Fatalf("TranscribeAudio: %v", err)
	}
	if res.Text != "hold auth tests" {
		t.Fatalf("got %q, want %q", res.Text, "hold auth tests")
	}
}
