package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

type transcriber interface{ Transcribe([]byte) (string, error) }
type view struct {
	Name     string        `json:"name"`
	Us       int64         `json:"us"`
	Preview  bool          `json:"preview"`
	Proposal meaning.Frame `json:"proposal"`
}
type comparison struct {
	Text   string `json:"text"`
	ASR    int64  `json:"asrUs"`
	Models []view `json:"models"`
}

// Only the local preview may submit audio. There are no memory handles,
// persistence, transcript logs or automatic actions in this handler.
func instrument(host string, asr transcriber, models [3]engine) http.Handler {
	busy := make(chan struct{}, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		origin := r.Header.Get("Origin")
		if r.Host != host || (origin != "" && origin != "http://"+host) {
			http.Error(w, "Open the local preview to compare models.", 403)
			return
		}
		if r.Method == "GET" {
			switch r.URL.Path {
			case "/":
				http.ServeFile(w, r, "web/index.html")
			case "/favicon.ico":
				http.ServeFile(w, r, "../lab/web/icon.svg")
			case "/mic.js":
				http.ServeFile(w, r, "../lab/web/mic.js")
			case "/style.css", "/app.js":
				http.ServeFile(w, r, "web"+r.URL.Path)
			default:
				http.NotFound(w, r)
			}
			return
		}
		if r.URL.Path != "/compare" || r.Method != "POST" || r.Header.Get("X-Compare") != "1" {
			http.Error(w, "Expected a comparison request.", 400)
			return
		}
		select {
		case busy <- struct{}{}:
			defer func() { <-busy }()
		default:
			http.Error(w, "Another comparison is running. Try again.", 429)
			return
		}
		media, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
		size := int64(1024)
		switch media {
		case "application/octet-stream":
			size = 13 * 16000 * 2
		case "text/plain":
		default:
			http.Error(w, "Expected text or mono PCM16.", 415)
			return
		}
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, size))
		if err != nil {
			http.Error(w, "Try a shorter phrase.", 413)
			return
		}
		var result comparison
		if media == "text/plain" {
			if !utf8.Valid(data) {
				http.Error(w, "Expected UTF-8.", 400)
				return
			}
			result.Text = strings.TrimSpace(string(data))
		} else {
			if len(data) == 0 || len(data)%2 != 0 {
				http.Error(w, "No complete audio frames received.", 400)
				return
			}
			start := time.Now()
			result.Text, err = asr.Transcribe(data)
			result.ASR = time.Since(start).Microseconds()
			if err != nil {
				http.Error(w, "Speech recognizer unavailable. Try typing instead.", 503)
				return
			}
		}
		if strings.TrimSpace(result.Text) == "" {
			http.Error(w, "No words detected. Please try again.", 422)
			return
		}
		if len(tokens(result.Text)) > maxWords {
			http.Error(w, "Try one clause of up to 32 words.", 422)
			return
		}
		for i, name := range []string{"Original", "745K", "20.2M"} {
			start := time.Now()
			f, ok := models[i].predict(result.Text)
			result.Models = append(result.Models, view{name, time.Since(start).Microseconds(), ok, f})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
}

func serve(dir string, port int) {
	if port < 1 || port > 65535 {
		panic("invalid port")
	}
	host := fmt.Sprintf("127.0.0.1:%d", port)
	asr := voice.NewStreaming()
	defer asr.Close()
	models := [3]engine{{}, loadEngine(dir, "small"), loadEngine(dir, "large")}
	if err := asr.Start(); err != nil {
		log.Print("Speech unavailable. Typed comparisons still work.")
	}
	srv := &http.Server{Addr: host, Handler: instrument(host, asr, models), ReadTimeout: 15 * time.Second, WriteTimeout: 55 * time.Second, IdleTimeout: 45 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); _ = srv.Close() }()
	log.Println("Read-only model comparison at http://" + host)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		must(err)
	}
}
