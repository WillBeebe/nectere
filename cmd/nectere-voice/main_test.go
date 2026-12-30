package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/voicecli"
)

func TestVoiceClientKeepsLatestPreviewAcrossTransports(t *testing.T) {
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got struct {
			voicecli.Draft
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
		case got.Kind == "part" && got.Draft == (voicecli.Draft{}):
			_, _ = w.Write([]byte(`{"frame":{"kind":"part","stream_generation":"mic","draft_id":"first"}}`))
		case got.Kind == "part" && got.Draft == (voicecli.Draft{StreamGeneration: "mic", DraftID: "first"}):
			_, _ = w.Write([]byte(`{"frame":{"kind":"part","stream_generation":"mic","draft_id":"latest"}}`))
		case got.Kind == "end" && got.Draft == (voicecli.Draft{StreamGeneration: "mic", DraftID: "latest"}):
			_, _ = w.Write([]byte(`{"frame":{"kind":"end"}}`))
		default:
			t.Errorf("unexpected request: %+v", got)
			w.WriteHeader(http.StatusConflict)
		}
	}))
	defer mock.Close()
	var current voicecli.Draft
	if current.FinalKind() != "say" {
		t.Fatal("expected standalone command")
	}
	text := func(kind string) {
		t.Helper()
		if err := current.SendTextFrame(t.Context(), mock.Client(), mock.URL, "test", "", "", kind, "hold build", io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	text("part")
	if err := current.SendAudio(t.Context(), mock.Client(), mock.URL, "test", "", "", "", "part", []byte("RIFF"), io.Discard); err != nil {
		t.Fatal(err)
	}
	text(current.FinalKind())
	if current.FinalKind() != "say" {
		t.Fatal("completed draft leaked into next command")
	}
}

func TestStockVoiceCLIRejectsAdaConversationBeforeSideEffects(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var out, errOut bytes.Buffer
	code := voicecli.Run(t.Context(), []string{
		"-nectere", srv.URL, "-seed", "-wav", "/nonexistent/voice.wav",
		"-adapter=ada-conversation", "-token", "op-tok-synthetic",
	}, nil, &out, &errOut, nil)
	if code != voicecli.ExitUnavailable {
		t.Fatalf("code=%d, want ExitUnavailable (%d); stderr=%q", code, voicecli.ExitUnavailable, errOut.String())
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests on unavailable adapter, got %d", hits.Load())
	}
	msg := errOut.String()
	if !strings.Contains(msg, "ada-conversation") || !strings.Contains(msg, "nectere/voice") || !strings.Contains(msg, "-adapter-rollback") {
		t.Fatalf("stderr missing guidance: %q", msg)
	}
	if strings.Contains(msg, "op-tok-synthetic") {
		t.Fatalf("stderr leaked operator token: %q", msg)
	}
}

// minimalTestWAV produces a valid 16 kHz mono PCM16 WAV without importing ada-conversation.
func minimalTestWAV(samples int) []byte {
	dataLen := uint32(samples * 2)
	var b bytes.Buffer
	b.WriteString("RIFF")
	_ = binary.Write(&b, binary.LittleEndian, uint32(36+dataLen))
	b.WriteString("WAVEfmt ")
	_ = binary.Write(&b, binary.LittleEndian, uint32(16))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))
	_ = binary.Write(&b, binary.LittleEndian, uint32(16000))
	_ = binary.Write(&b, binary.LittleEndian, uint32(32000))
	_ = binary.Write(&b, binary.LittleEndian, uint16(2))
	_ = binary.Write(&b, binary.LittleEndian, uint16(16))
	b.WriteString("data")
	_ = binary.Write(&b, binary.LittleEndian, dataLen)
	b.Write(make([]byte, dataLen))
	return b.Bytes()
}
