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
		spoken      string
		wantOp      string
		wantTask    string
		wantDeps    int
		wantBefore  int
		wantSubs    int
		wantCascade bool
		wantTier    string
	}{
		{"hold auth tests", "hold", "auth_tests", 0, 0, 0, false, ""},
		{"hey nectere please resume auth tests", "resume", "auth_tests", 0, 0, 0, false, ""},
		{"skip ui build", "skip", "ui_build", 0, 0, 0, false, ""},
		{"skip ui build cascading", "skip", "ui_build", 0, 0, 0, true, ""},
		{"cancel release", "cancel_task", "release", 0, 0, 0, false, ""},
		{"cancel api build and everything downstream", "cancel_task", "api_build", 0, 0, 0, true, ""},
		{"add security audit after api build", "add_task", "security_audit", 1, 0, 0, false, ""},
		{"add fuzz tests after api build as critical", "add_task", "fuzz_tests", 1, 0, 0, false, "critical"},
		{"link ui build to release", "link", "release", 1, 0, 0, false, ""},
		{"unlink ui build from auth tests", "unlink", "auth_tests", 1, 0, 0, false, ""},
		{"make release only depend on api build", "replace_deps", "release", 1, 0, 0, false, ""},
		{"insert security scan between api build and auth tests", "insert_between", "security_scan", 1, 1, 0, false, ""},
		{"split auth tests into unit and integration", "split", "auth_tests", 0, 0, 2, false, ""},
		{"Replace the auth test with something else.", "replace", "auth_tests", 0, 0, 1, false, ""},
		{"replace ui build with fari canvas", "replace", "ui_build", 0, 0, 1, false, ""},
		{"set auth tests to critical tier", "update", "auth_tests", 0, 0, 0, false, "critical"},
		{"make spec read only", "update", "spec", 0, 0, 0, false, ""},
		{"add witness verifier to release", "update", "release", 0, 0, 0, false, ""},
		{"pause the swarm", "pause_swarm", "", 0, 0, 0, false, ""},
		{"resume swarm", "resume_swarm", "", 0, 0, 0, false, ""},
		{"wait scratch that", "cancel_draft", "", 0, 0, 0, false, ""},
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
			t.Errorf("%q: after=%v, want len %d", tc.spoken, got.After, tc.wantDeps)
		}
		if len(got.Before) != tc.wantBefore {
			t.Errorf("%q: before=%v, want len %d", tc.spoken, got.Before, tc.wantBefore)
		}
		if len(got.Subtasks) != tc.wantSubs {
			t.Errorf("%q: subtasks=%v, want len %d", tc.spoken, got.Subtasks, tc.wantSubs)
		}
		if got.Cascade != tc.wantCascade {
			t.Errorf("%q: cascade=%v, want %v", tc.spoken, got.Cascade, tc.wantCascade)
		}
		if tc.wantTier != "" && got.CostTier != tc.wantTier {
			t.Errorf("%q: cost_tier=%q, want %q", tc.spoken, got.CostTier, tc.wantTier)
		}
	}
}

func TestParseSpokenEditsCompoundBatch(t *testing.T) {
	tasks := []string{"spec", "api_build", "ui_build", "auth_tests", "release"}

	// Multi-op compound sentence with 3 distinct operations
	edits := ParseSpokenEdits("skip ui build, add fuzz tests after api build, and make release critical", tasks)
	if len(edits) != 3 {
		t.Fatalf("got %d ops (%+v), want 3", len(edits), edits)
	}
	if edits[0].Op != "skip" || edits[0].Task != "ui_build" {
		t.Errorf("op0=%+v", edits[0])
	}
	if edits[1].Op != "add_task" || edits[1].Task != "fuzz_tests" || len(edits[1].After) != 1 || edits[1].After[0] != "api_build" {
		t.Errorf("op1=%+v", edits[1])
	}
	if edits[2].Op != "update" || edits[2].Task != "release" || edits[2].CostTier != "critical" {
		t.Errorf("op2=%+v", edits[2])
	}

	// Sequential reference: op2 modifies a task created by op1!
	chain := ParseSpokenEdits("add perf bench after api build, then set perf bench to complex tier", tasks)
	if len(chain) != 2 {
		t.Fatalf("got %d ops (%+v), want 2", len(chain), chain)
	}
	if chain[0].Op != "add_task" || chain[0].Task != "perf_bench" {
		t.Errorf("chain[0]=%+v", chain[0])
	}
	if chain[1].Op != "update" || chain[1].Task != "perf_bench" || chain[1].CostTier != "complex" {
		t.Errorf("chain[1]=%+v", chain[1])
	}

	// Bulk add N tasks ("add 10 tasks to look up info about birds")
	bulk := ParseSpokenEdits("add 10 tasks to look up info about birds after spec", tasks)
	if len(bulk) != 10 {
		t.Fatalf("bulk got %d ops, want 10", len(bulk))
	}
	if bulk[0].Task != "birds_1" || bulk[9].Task != "birds_10" || len(bulk[0].After) != 1 || bulk[0].After[0] != "spec" {
		t.Errorf("unexpected bulk tasks: first=%+v last=%+v", bulk[0], bulk[9])
	}
}

func TestVoiceSessionFariStreaming(t *testing.T) {
	vs, err := NewVoiceSession("swarm-test-1")
	if err != nil {
		t.Fatalf("NewVoiceSession: %v", err)
	}

	// 1. Provisional <part> opens a pending Fari stream with multi-op batch
	p1, err := vs.SubmitBatch("part", []GraphEdit{
		{Op: "skip", Task: "ui_build"},
		{Op: "add_task", Task: "security_audit", After: []string{"api_build"}},
	})
	if err != nil {
		t.Fatalf("submit part: %v", err)
	}
	if p1.Kind != "part" || !p1.Pending || p1.Seq != 1 || p1.Root == "" || len(p1.Edits) != 2 {
		t.Fatalf("unexpected part result: %+v", p1)
	}
	if len(vs.Drafts()) != 2 {
		t.Fatalf("expected 2 active drafts, got %d", len(vs.Drafts()))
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
		AudioModel: "groq/whisper-large-v3-turbo",
	})
	res, err := c.TranscribeAudio(context.Background(), []byte("RIFFmockwav"), "utterance.wav", "", "hint")
	if err != nil {
		t.Fatalf("TranscribeAudio: %v", err)
	}
	if res.Text != "hold auth tests" {
		t.Fatalf("got %q, want %q", res.Text, "hold auth tests")
	}
}

func TestLocalWhisperInferenceSTT(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/inference" {
			t.Errorf("unexpected path %s, want /inference", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "" {
			t.Errorf("expected no Authorization header for local STT, got %q", r.Header.Get("Authorization"))
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Errorf("parse multipart: %v", err)
		}
		if got := r.FormValue("response_format"); got != "json" {
			t.Errorf("response_format=%q, want json", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"add security audit after api build"}`))
	}))
	defer srv.Close()

	c := NewAdaClient(AdaConfig{
		BaseURL:      "https://ada.containerlabs.io/v1",
		AudioBaseURL: srv.URL + "/inference",
		APIKey:       "secret-ada-key",
	})
	if !c.IsLocalSTT() {
		t.Fatalf("expected IsLocalSTT()=true for %s", c.AudioBaseURL())
	}
	res, err := c.TranscribeAudio(context.Background(), []byte("RIFFmockwav"), "utterance.wav", "", "Tasks: api_build")
	if err != nil {
		t.Fatalf("TranscribeAudio local: %v", err)
	}
	if res.Text != "add security audit after api build" {
		t.Fatalf("got %q, want %q", res.Text, "add security audit after api build")
	}
}
