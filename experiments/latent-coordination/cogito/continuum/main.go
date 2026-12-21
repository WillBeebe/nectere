// Continuum is a private, single-user preview. It never listens off loopback.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/chat"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

//go:embed web
var web embed.FS

type service struct {
	store        *store
	voice        *voice.Engine
	speech, chat atomic.Bool
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func (s *service) handler(host string) http.Handler {
	assets, _ := fs.Sub(web, "web")
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(assets))
	mux.HandleFunc("POST /api", func(w http.ResponseWriter, r *http.Request) {
		var c command
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		dec.DisallowUnknownFields()
		if dec.Decode(&c) != nil || dec.Decode(&struct{}{}) != io.EOF {
			http.Error(w, "Invalid request", 400)
			return
		}
		p, err := s.store.run(c)
		if err != nil {
			var problem *os.PathError
			var link *os.LinkError
			if errors.As(err, &problem) || errors.As(err, &link) {
				http.Error(w, "Unable to save. Check disk space.", 500)
				return
			}
			http.Error(w, err.Error(), 409)
			return
		}
		p.Voice = s.speech.Load()
		p.Chat = s.chat.Load()
		reply(w, p)
	})
	mux.HandleFunc("POST /listen", func(w http.ResponseWriter, r *http.Request) {
		pcm, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 60*32000))
		if err != nil || len(pcm) < 640 || len(pcm)%2 != 0 {
			http.Error(w, "Please speak for up to one minute.", 400)
			return
		}
		line, err := s.voice.Transcribe(pcm)
		if err != nil {
			http.Error(w, "Local speech recognition is unavailable.", 503)
			return
		}
		s.speech.Store(true)
		reply(w, map[string]string{"text": line})
	})
	mux.HandleFunc("POST /speak", func(w http.ResponseWriter, r *http.Request) {
		var c struct{ Text, Mind string }
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&c) != nil || c.Mind != "atlas" && c.Mind != "lumen" || len(strings.TrimSpace(c.Text)) == 0 {
			http.Error(w, "Invalid speech request", 400)
			return
		}
		audio, err := s.voice.Speak(string([]rune(c.Text)[:min(len([]rune(c.Text)), 1024)]), c.Mind)
		if err != nil {
			http.Error(w, "Local voice is unavailable.", 503)
			return
		}
		s.speech.Store(true)
		w.Header().Set("Content-Type", "audio/wav")
		w.Write(audio)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; media-src 'self' blob:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Permissions-Policy", "microphone=(self), camera=()")
		if r.Host != host || (r.Header.Get("Origin") != "" && r.Header.Get("Origin") != "http://"+host) || (r.Method == http.MethodPost && r.Header.Get("X-Continuum") != "1") {
			http.Error(w, "Local requests only", 403)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
func main() {
	home, err := os.UserHomeDir()
	if err != nil {
		log.Fatal(err)
	}
	dir := flag.String("data", filepath.Join(home, "Library", "Application Support", "Cogitamus", "Continuum"), "private memory directory")
	port := flag.Uint("port", 8178, "loopback port")
	flag.Parse()
	if err = os.MkdirAll(*dir, 0700); err != nil {
		log.Fatal(err)
	}
	lock, err := os.OpenFile(filepath.Join(*dir, ".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		log.Fatal(err)
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		log.Fatal("Another process owns this memory directory")
	}
	llm := chat.New()
	defer llm.Close()
	disk, err := open(*dir, llm)
	if err != nil {
		log.Fatal(err)
	}
	svc := &service{store: disk, voice: voice.New()}
	defer svc.voice.Close()
	host := fmt.Sprintf("127.0.0.1:%d", *port)
	srv := &http.Server{Addr: host, Handler: svc.handler(host), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 110 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 8192}
	go func() {
		err := llm.Start()
		svc.chat.Store(err == nil)
		log.Printf("Local dialogue ready = %t", err == nil)
	}()
	go func() {
		err := svc.voice.Start()
		svc.speech.Store(err == nil)
		log.Printf("Local voice ready = %t", err == nil)
	}()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); srv.Close() }()
	log.Printf("Cogitamus • http://%s", host)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
