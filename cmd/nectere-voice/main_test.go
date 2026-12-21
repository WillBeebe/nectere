package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestVoiceClientKeepsLatestPreviewAcrossTransports(t *testing.T) {
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got struct {
			draft
			Kind string `json:"kind"`
		}
		if r.URL.Path == "/api/swarms/test/voice-frame" {
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
				t.Error(err)
			}
		} else {
			got.Kind = r.FormValue("kind")
			got.DraftID = r.FormValue("draft_id")
			got.StreamGeneration = r.FormValue("stream_generation")
		}
		switch {
		case got.Kind == "part" && got.draft == (draft{}):
			_, _ = w.Write([]byte(`{"frame":{"kind":"part","stream_generation":"mic","draft_id":"first"}}`))
		case got.Kind == "part" && got.draft == (draft{"mic", "first"}):
			_, _ = w.Write([]byte(`{"frame":{"kind":"part","stream_generation":"mic","draft_id":"latest"}}`))
		case got.Kind == "end" && got.draft == (draft{"mic", "latest"}):
			_, _ = w.Write([]byte(`{"frame":{"kind":"end"}}`))
		default:
			t.Errorf("unexpected request: %+v", got)
			w.WriteHeader(http.StatusConflict)
		}
	}))
	defer mock.Close()
	var current draft
	if current.finalKind() != "say" {
		t.Fatal("expected standalone command")
	}
	text := func(kind string) {
		t.Helper()
		if err := current.sendTextFrame(t.Context(), mock.Client(), mock.URL, "test", "", "", kind, "hold build"); err != nil {
			t.Fatal(err)
		}
	}
	text("part")
	if err := current.sendAudio(t.Context(), mock.Client(), mock.URL, "test", "", "", "", "part", []byte("RIFF")); err != nil {
		t.Fatal(err)
	}
	text(current.finalKind())
	if current.finalKind() != "say" {
		t.Fatal("completed draft leaked into next command")
	}
}
