package main

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Only the Mac holds a playback ticket. The page can replay the last
// answer but cannot supply text or arguments to the system voice.
type playback struct {
	mu           sync.Mutex
	stop         context.CancelFunc
	ticket, text string
}

func (p *playback) prepare(a answer) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stop != nil {
		p.stop()
		p.stop = nil
	}
	p.ticket, p.text = "", ""
	if a.Problem != "" || len(a.Response) > 4096 {
		return ""
	}
	// Flatten lines for say's stdin and strip embedded speech command delimiters.
	plain := strings.NewReplacer("[", " ", "]", " ", "\x00", " ").Replace(a.Response)
	p.text = strings.Join(strings.Fields(plain), " ")
	if p.text != "" {
		p.ticket = rand.Text()
	}
	return p.ticket
}

func (p *playback) play(w http.ResponseWriter, r *http.Request, speak func(context.Context, io.Reader) error) {
	p.mu.Lock()
	if p.ticket == "" || r.Header.Get("X-Playback") != p.ticket || r.ContentLength != 0 {
		p.mu.Unlock()
		http.Error(w, "No current reply.", 409)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()
	if p.stop != nil {
		p.stop()
	}
	p.stop = cancel
	text := p.text
	p.mu.Unlock()
	if err := speak(ctx, strings.NewReader(text+"\n")); err != nil {
		http.Error(w, "Voice unavailable.", 503)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func systemVoice(ctx context.Context, text io.Reader) error {
	cmd := exec.CommandContext(ctx, "/usr/bin/say")
	cmd.Stdin = text
	return cmd.Run()
}
