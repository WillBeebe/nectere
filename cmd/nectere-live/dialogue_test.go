package main

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/jpeg"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/memoria/scene"
)

func cameraQuestion(t *testing.T) question {
	t.Helper()
	var b bytes.Buffer
	if err := jpeg.Encode(&b, image.NewRGBA(image.Rect(0, 0, 128, 72)), nil); err != nil {
		t.Fatal(err)
	}
	return question{Still: b.Bytes(), Video: [][]byte{b.Bytes(), b.Bytes()}, PCM: make([]byte, 64000)}
}

func TestQuestionBounds(t *testing.T) {
	q := cameraQuestion(t)
	if !q.valid() {
		t.Fatal("valid sample rejected")
	}
	for _, bad := range []question{{Reset: true, PCM: q.PCM}, {Still: q.Still, Video: q.Video, PCM: q.PCM[:15]}, {Still: q.Still, Video: q.Video[:1], PCM: q.PCM}, {Still: q.Still, Video: q.Video, PCM: make([]byte, 17*32000)}, {Still: q.Still[:30], Video: q.Video, PCM: q.PCM}} {
		if bad.valid() {
			t.Fatal("malformed media accepted")
		}
	}
}

func TestLocalDialogueHistory(t *testing.T) {
	var c conversation
	q := cameraQuestion(t)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string
			Messages []message
			Tools    []any
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Model != visionModel || len(req.Tools) != 0 || len(req.Messages) != 2 {
			t.Error("unbounded history or unexpected model tools")
			return
		}
		for _, m := range req.Messages[:len(req.Messages)-1] {
			if len(m.Images) != 0 {
				t.Error("past images reused")
			}
		}
		last := req.Messages[len(req.Messages)-1]
		if len(last.Images) != 3 || last.Role != "user" {
			t.Error("missing current images")
		}
		if last.Content != "what happened?" || strings.Contains(req.Messages[0].Content, "earlier view") {
			t.Error("history leaked")
		}
		json.NewEncoder(w).Encode(obj{"done": true, "message": message{Role: "assistant", Content: `{"answer":"earlier view","focus":{"object":"book","color":"blue"}}`}})
	}))
	defer s.Close()
	for i := 0; i < 7; i++ {
		a := c.respond(t.Context(), "what happened?", q, s.URL)
		if a.Problem != "" || a.Response != "earlier view" || a.Heard != "what happened?" {
			t.Fatal("missing reply")
		}
	}
	if v, ok := c.memory.Recall(0); !ok || v.Color != "blue" || c.count != 7 {
		t.Fatal("missing typed estimate")
	}
}

func TestContextSelection(t *testing.T) {
	var m scene.Session
	m.Remember(scene.Estimate{Object: "book", Color: "blue", Action: "held"})
	m.Remember(scene.Estimate{Object: "cup", Color: "red"})
	for question, want := range map[string]scene.Estimate{
		"What color was it 19 turns ago?":  {},
		"What color is it?":                {},
		"What color is the shirt?":         {},
		"What color was the book?":         {Color: "blue"},
		"What color was the laptop?":       {},
		"What color was it two turns ago?": {Color: "blue"},
		"What color was it before?":        {Color: "red"},
		"What changed?":                    {Object: "cup", Color: "red"},
	} {
		if got := reference(&m, question); got != want {
			t.Errorf("%q: %#v", question, got)
		}
	}
	m.Clear()
	if reference(&m, "What changed?") != (scene.Estimate{}) {
		t.Fatal("context leaked after reset")
	}
}

func TestTruncatedOrInvalidAnswersDoNotChangeMemory(t *testing.T) {
	var c conversation
	for _, reply := range []obj{
		{"done": true, "done_reason": "length", "message": message{Role: "assistant", Content: `{"answer":"partial","focus":{"color":"green"}}`}},
		{"done": true, "message": message{Role: "assistant", Content: "plain text"}},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(reply) }))
		a := c.respond(t.Context(), "question", cameraQuestion(t), s.URL)
		s.Close()
		if a.Problem == "" || c.count != 0 || c.memory != (scene.Session{}) {
			t.Fatal("unusable answer retained")
		}
	}
}

func TestLocalDialogueNoRedirect(t *testing.T) {
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("followed redirect") }))
	defer dst.Close()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, dst.URL, 307) }))
	defer s.Close()
	var c conversation
	if a := c.respond(t.Context(), "question", cameraQuestion(t), s.URL); a.Problem == "" || c.memory != (scene.Session{}) {
		t.Fatal("unverified reply")
	}
}

func TestWakeParkedHandsetOnce(t *testing.T) {
	wakes, reads := 0, 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health":
			reads++
			state := "unavailable"
			if reads > 2 {
				state = "connected"
			}
			json.NewEncoder(w).Encode(obj{"status": "ok", "comlink_bridge_state": state})
		case "/api/comlink/reconnect":
			if r.Method != "POST" {
				t.Error("expected POST")
			}
			wakes++
			w.WriteHeader(202)
			json.NewEncoder(w).Encode(obj{"triggered": true})
		default:
			t.Error("unexpected call")
		}
	}))
	d := daemon{Port: s.Listener.Addr().(*net.TCPAddr).Port}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	err := d.connect(ctx)
	s.Close()
	if err != nil || wakes != 1 {
		t.Fatalf("wake attempts %d, err %v", wakes, err)
	}
}

func TestRecallSkipsVision(t *testing.T) {
	var c conversation
	c.memory.Remember(scene.Estimate{Object: "cup", Color: "red"})
	before := c.memory
	a := c.respond(t.Context(), "What color was it before?", cameraQuestion(t), ":invalid")
	if a.Response != "It looked red." || c.memory != before || c.count != 1 {
		t.Fatal("recall failed")
	}
	c.memory.Clear()
	a = c.respond(t.Context(), "What color was it before?", cameraQuestion(t), ":invalid")
	if !strings.Contains(a.Response, "don't have") {
		t.Fatal("unexpected fallback")
	}
}

func TestPreviousColorCannotPrimeNewFocus(t *testing.T) {
	var c conversation
	c.memory.Remember(scene.Estimate{Color: "green"})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []message }
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) != 2 || strings.Contains(req.Messages[1].Content, "green") {
			t.Error("previous value leaked to recognizer")
		}
		json.NewEncoder(w).Encode(obj{"done": true, "message": message{Role: "assistant", Content: `{"answer":"Blue.","focus":{"color":"blue"}}`}})
	}))
	defer s.Close()
	a := c.respond(t.Context(), "What color is it now, and what color was it before?", cameraQuestion(t), s.URL)
	if a.Response != "It looks blue now. It looked green before." || recall(&c.memory, "What color was it before?") != "It looked blue." {
		t.Fatal("mixed current and previous views")
	}
}
