package main

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVoiceTicket(t *testing.T) {
	var p playback
	ticket := p.prepare(answer{Response: "One\n[[rate 0]] two."})
	calls := 0
	play := func(id, body string) int {
		r := httptest.NewRequest("POST", "/play", strings.NewReader(body))
		r.Header.Set("X-Playback", id)
		w := httptest.NewRecorder()
		p.play(w, r, func(ctx context.Context, in io.Reader) error {
			calls++
			if raw, err := io.ReadAll(in); err != nil || string(raw) != "One rate 0 two.\n" {
				t.Fatal("unsafe voice input")
			}
			return nil
		})
		return w.Code
	}
	if play("", "") != 409 || play(ticket, "other") != 409 || play(ticket, "") != 204 || play(ticket, "") != 204 {
		t.Fatal("ticket or replay failed")
	}
	p.prepare(answer{})
	if play(ticket, "") != 409 || calls != 2 {
		t.Fatal("stale voice")
	}
}

func TestResetInterruptsSpeech(t *testing.T) {
	var p playback
	r := httptest.NewRequest("POST", "/play", nil)
	r.Header.Set("X-Playback", p.prepare(answer{Response: "answer"}))
	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.play(httptest.NewRecorder(), r, func(ctx context.Context, _ io.Reader) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-started
	p.prepare(answer{})
	<-done
}
