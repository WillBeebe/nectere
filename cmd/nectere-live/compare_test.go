package main

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestComparisonMemoryIsolation(t *testing.T) {
	var qwenCalls, lunaCalls int
	q := cameraQuestion(t)
	lunaStarted := make(chan struct{})
	qwenStarted := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		qwenCalls++
		close(qwenStarted)
		select {
		case <-lunaStarted:
		case <-ctx.Done():
			t.Error("Luna did not start concurrently")
		}
		var request struct{ Messages []message }
		if json.NewDecoder(r.Body).Decode(&request) != nil || len(request.Messages) != 2 || !bytes.Equal(request.Messages[1].Images[0], q.Still) || request.Messages[1].Content != "What color is it?" {
			t.Error("wrong Qwen input")
		}
		json.NewEncoder(w).Encode(obj{"done": true, "message": message{Role: "assistant", Content: `{"answer":"Blue","focus":{"object":"book","color":"blue","position":"center","action":"held"}}`}})
	}))
	defer server.Close()
	luna := func(_ context.Context, prompt string, images [][]byte) (string, error) {
		lunaCalls++
		close(lunaStarted)
		select {
		case <-qwenStarted:
		case <-ctx.Done():
			t.Error("Qwen did not start concurrently")
		}
		if prompt != "What color is it?" || len(images) != 3 || !bytes.Equal(images[0], q.Still) || !bytes.Equal(images[1], q.Video[0]) || !bytes.Equal(images[2], q.Video[1]) {
			t.Error("wrong Luna input")
		}
		return `{"answer":"Red","focus":{"object":"cup","color":"red","position":"center","action":"held"}}`, nil
	}
	var c conversation
	a := c.respondComparison(ctx, "What color is it?", q, server.URL, luna)
	if len(a.Models) != 2 || a.Models[0].Response != "Blue" || a.Models[1].Response != "Red" || a.Models[0].Focus.Color != "blue" || a.Models[1].Focus.Color != "red" {
		t.Fatalf("wrong comparison: %#v", a.Models)
	}
	// Both histories are consulted directly and neither provider sees a second image.
	a = c.respondComparison(ctx, "What color was it before?", q, server.URL, luna)
	for i, want := range []string{"blue", "red"} {
		if !a.Models[i].Memory || !strings.Contains(a.Models[i].Response, want) || a.Models[i].Previous.Color != want {
			t.Fatalf("wrong recall: %#v", a.Models[i])
		}
	}
	if qwenCalls != 1 || lunaCalls != 1 {
		t.Fatal("recall invoked inference")
	}
	if raw, err := json.Marshal(a); err != nil || !bytes.Contains(raw, []byte(`"Model":"Luna"`)) || !bytes.Contains(raw, []byte(`"Memory":true`)) {
		t.Fatal("comparison not transmitted")
	}
}

// Optional synthetic smoke test against the actual two installed models.
func TestLiveComparison(t *testing.T) {
	if os.Getenv("NECTERE_LUNA_LIVE") != "1" {
		t.Skip("set NECTERE_LUNA_LIVE for local Qwen and authenticated Luna")
	}
	img := image.NewRGBA(image.Rect(0, 0, 480, 270))
	for y := 0; y < 270; y++ {
		for x := 0; x < 480; x++ {
			img.Set(x, y, color.RGBA{R: 220, A: 255})
		}
	}
	var frame bytes.Buffer
	if err := jpeg.Encode(&frame, img, nil); err != nil {
		t.Fatal(err)
	}
	q := question{Still: frame.Bytes(), Video: [][]byte{frame.Bytes(), frame.Bytes()}}
	var c conversation
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	a := c.respondComparison(ctx, "What is the dominant color?", q, visionURL, lunaVision)
	for _, r := range a.Models {
		if r.Problem != "" || r.Focus == nil {
			t.Errorf("%s: %s", r.Model, r.Problem)
			continue
		}
		t.Logf("%s in %d ms: %s, stored %+v", r.Model, r.ElapsedMS, r.Response, *r.Focus)
	}
	b := c.respondComparison(ctx, "What color was it before?", q, visionURL, lunaVision)
	for _, r := range b.Models {
		t.Logf("%s memory in %d ms: %s", r.Model, r.ElapsedMS, r.Response)
	}
}
