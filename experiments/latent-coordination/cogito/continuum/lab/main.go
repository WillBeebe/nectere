// Voice lab is an isolated, ephemeral local instrument for comparing
// incrementally decoded speech against three independent conversations.
package main

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing/ollama"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/lab/transcriber"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/quickvoice"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/roundtable"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

//go:embed web
var assets embed.FS
var minds = []string{"atlas", "lumen", "nova"}

type speech interface {
	Feed(string, []byte, bool) (voice.Partial, error)
	Discard(string) error
	Speak(string, string) ([]byte, error)
}
type lab struct {
	remote       *privateOrigin
	engine       speech
	localName    string
	provider     finalRecognizer
	providerHost string
	interpreter  phrasing.Interpreter
	online       atomic.Bool
	fast         atomic.Bool
	mu           sync.Mutex
	rooms        map[string]*room
}

// privateOrigin is only for a single Tailscale Serve proxy on this host.
// Serve removes incoming identity headers and sets the authenticated login.
// The listener must remain on loopback. Never enable this behind a generic proxy.
type privateOrigin struct {
	host, login string
}

func privateServe(origin, login string) (*privateOrigin, error) {
	if origin == "" {
		return nil, nil
	}
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || origin != "https://"+u.Host ||
		login == "" || strings.TrimSpace(login) != login {
		return nil, fmt.Errorf("private serving requires a bare HTTPS origin and COGITAMUS_SERVE_LOGIN")
	}
	return &privateOrigin{host: u.Host, login: login}, nil
}

func (l *lab) allowed(r *http.Request, host string) bool {
	origin := "http://" + host
	if p := l.remote; p != nil {
		ids := r.Header.Values("Tailscale-User-Login")
		if len(ids) != 1 || ids[0] != p.login {
			return false
		}
		host, origin = p.host, "https://"+p.host
	}
	from := r.Header.Values("Origin")
	if r.Host != host || len(from) > 1 || len(from) == 1 && from[0] != origin {
		return false
	}
	return r.Method != http.MethodPost || r.Header.Get("X-Continuum") == "1" && (l.remote == nil || len(from) == 1)
}

type room struct {
	mu                sync.Mutex
	panel             *roundtable.Panel
	active            string
	last              time.Time
	seq, bytes, turns int
	targets           []string
	previous          string
	mic               *microphone
}
type update struct {
	Recognizer string                `json:"recognizer,omitempty"`
	Language   string                `json:"language,omitempty"`
	Transcript string                `json:"transcript"`
	Voiced     bool                  `json:"voiced"`
	Quiet      int                   `json:"quiet"`
	Final      bool                  `json:"final"`
	AudioMS    int                   `json:"audioMs"`
	ASR        int64                 `json:"recognitionUs"`
	Reactions  []roundtable.Reaction `json:"reactions,omitempty"`
	Graph      int64                 `json:"panelUs,omitempty"`
}

func jsonReply(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}
func valid(ids []string) bool {
	if len(ids) < 1 || len(ids) > len(minds) {
		return false
	}
	for i, id := range ids {
		if !slices.Contains(minds, id) || slices.Contains(ids[:i], id) {
			return false
		}
	}
	return true
}
func (l *lab) room(w http.ResponseWriter, r *http.Request) (*room, bool) {
	id := r.Header.Get("X-Room")
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.URL.Path == "/open" {
		if len(l.rooms) >= 48 {
			http.Error(w, "Too many open labs. Reset a lab or wait for idle labs to close.", 429)
			return nil, false
		}
		id = rand.Text()
		l.rooms[id] = &room{panel: roundtable.New(), last: time.Now()}
		jsonReply(w, map[string]string{"room": id, "model": meaning.Fingerprint(), "recognizer": l.localName, "provider": l.providerHost})
		return nil, false
	}
	s := l.rooms[id]
	if s == nil {
		http.Error(w, "This lab expired. Reload to start a new one.", 410)
		return nil, false
	}
	s.last = time.Now()
	if r.URL.Path == "/close" {
		delete(l.rooms, id)
	}
	return s, true
}
func (l *lab) reap(now time.Time) {
	l.mu.Lock()
	var idle []*room
	for id, s := range l.rooms {
		if now.Sub(s.last) > time.Hour {
			delete(l.rooms, id)
			idle = append(idle, s)
		}
	}
	l.mu.Unlock()
	for _, s := range idle {
		s.mu.Lock()
		s.stop(l.engine)
		s.mu.Unlock()
	}
}
func (s *room) stop(e speech) {
	if s.active != "" && s.bytes > 0 {
		_ = e.Discard(s.active)
	}
	s.active = ""
	s.mic = nil
	s.previous = ""
	s.bytes = 0
	s.seq = 0
}
func (l *lab) process(w http.ResponseWriter, r *http.Request) {
	s, ok := l.room(w, r)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch r.URL.Path {
	case "/close", "/reset":
		s.stop(l.engine)
		s.panel.Reset()
		s.turns = 0
		jsonReply(w, s.panel.Counts())
		return
	case "/start":
		if s.turns >= 1000 {
			http.Error(w, "Reset the lab after 1,000 turns.", 409)
			return
		}
		ids := strings.Split(r.Header.Get("X-Targets"), ",")
		if !valid(ids) {
			http.Error(w, "Select at least one mind.", 400)
			return
		}
		if s.active != "" {
			http.Error(w, "Another turn is still running.", 409)
			return
		}
		input, mode := r.Header.Get("X-Input"), r.Header.Get("X-Recognition")
		review := r.Header.Get("X-Review")
		if review != "" && (review != "1" || input != "microphone") {
			http.Error(w, "Unsupported review setting.", 400)
			return
		}
		if input != "" && input != "microphone" || mode != "" && mode != "local" && mode != "api" {
			http.Error(w, "Unsupported audio input.", 400)
			return
		}
		if mode == "api" && (input != "microphone" || l.provider == nil) {
			http.Error(w, "External transcription is unavailable. Choose local speech.", 400)
			return
		}
		if input == "microphone" {
			s.mic = &microphone{remote: mode == "api", review: review == "1"}
		}
		s.targets = ids
		s.active = rand.Text()
		jsonReply(w, map[string]string{"stream": s.active})
		return
	}
	if s.active == "" || s.active != r.Header.Get("X-Stream") {
		http.Error(w, "Stale microphone turn.", 409)
		return
	}
	if r.URL.Path == "/cancel" {
		s.stop(l.engine)
		jsonReply(w, s.panel.Counts())
		return
	}
	if r.Header.Get("X-Sequence") != strconv.Itoa(s.seq) {
		http.Error(w, "Out-of-order audio.", 409)
		return
	}
	final := r.URL.Path == "/finish"
	pcm, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32000))
	if err != nil || len(pcm)%640 != 0 || !final && len(pcm) == 0 || s.bytes+len(pcm) > 60*32000 || len(pcm)+s.bytes == 0 {
		http.Error(w, "Expected up to a minute of whole 20 ms frames.", 400)
		return
	}
	start := time.Now()
	s.bytes += len(pcm)
	s.seq++
	if s.mic != nil {
		s.mic.prepare(pcm)
	}
	p, err := l.engine.Feed(s.active, pcm, final)
	if err != nil {
		s.stop(l.engine)
		http.Error(w, "Speech stream interrupted. Try a new turn.", 503)
		return
	}
	recognizer := l.localName
	if !p.Voiced {
		p.Text = ""
	} else if final && s.mic != nil && s.mic.remote {
		// Only explicitly opted-in microphone turns leave the service. No
		// partials, synthetic examples, or conversation context are sent.
		p.Text, err = l.provider.Transcribe(r.Context(), s.mic.pcm)
		if err != nil {
			s.stop(l.engine)
			http.Error(w, "Transcription failed. No memory changed. Try local speech.", 502)
			return
		}
		recognizer = "api"
	}
	p.Text = transcript(p.Text)
	us := time.Since(start).Microseconds()
	if r.Context().Err() != nil {
		s.stop(l.engine)
		return
	}
	packet := update{Transcript: p.Text, Voiced: p.Voiced, Quiet: p.QuietMS, AudioMS: s.bytes / 32, Final: final, ASR: us}
	if final {
		s.active = ""
		packet.Recognizer = recognizer
		packet.Language = "en"
	}
	if p.Text != "" && (final || p.Text != s.previous) {
		t := time.Now()
		opts := roundtable.Options{Interpreter: l.interpreter, Review: s.mic != nil && s.mic.review}
		packet.Reactions, err = s.panel.Listen(r.Context(), voice.Normalize(p.Text), s.targets, final, opts)
		packet.Graph = time.Since(t).Microseconds()
		if err != nil {
			s.stop(l.engine)
			http.Error(w, "Please try a shorter utterance.", 400)
			return
		}
		if final {
			s.turns++
		}
	}
	s.previous = p.Text
	if final {
		s.stop(l.engine)
	}
	jsonReply(w, packet)
}
func (l *lab) speak(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text, Mind string
		Natural    bool
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&struct{}{}) != io.EOF || !slices.Contains(minds, req.Mind) || strings.TrimSpace(req.Text) == "" || len([]rune(req.Text)) > 300 {
		http.Error(w, "Expected 1–300 characters of speech.", 400)
		return
	}
	var wav []byte
	var err error
	if !req.Natural {
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		wav, err = quickvoice.Speak(ctx, req.Text, req.Mind)
	}
	if req.Natural || err != nil {
		wav, err = l.engine.Speak(req.Text, req.Mind)
	}
	if err != nil {
		http.Error(w, "Voice unavailable. Read the live cards or try again.", 503)
		return
	}
	w.Header().Set("Content-Type", "audio/wav")
	w.Write(wav)
}
func (l *lab) handler(host string) http.Handler {
	files, _ := fs.Sub(assets, "web")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /study", serveStudy)
	mux.Handle("GET /", http.FileServerFS(files))
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		jsonReply(w, map[string]bool{"ready": l.online.Load(), "fast": l.fast.Load()})
	})
	for _, p := range []string{"open", "close", "reset", "start", "chunk", "finish", "cancel"} {
		mux.HandleFunc("POST /"+p, l.process)
	}
	mux.HandleFunc("POST /speak", l.speak)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Permissions-Policy", "microphone=(self), camera=()")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'; object-src 'none'")
		if !l.allowed(r, host) {
			http.Error(w, "Voice lab access denied.", 403)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
func main() {
	port := flag.Uint("port", 8179, "loopback port")
	origin := flag.String("serve-origin", "", "private HTTPS origin via Tailscale Serve (requires COGITAMUS_SERVE_LOGIN)")
	flag.Parse()
	remote, err := privateServe(*origin, os.Getenv("COGITAMUS_SERVE_LOGIN"))
	if err != nil {
		log.Fatal(err)
	}
	host := fmt.Sprintf("127.0.0.1:%d", *port)
	e := voice.NewStreaming()
	defer e.Close()
	defer quickvoice.Close()
	l := &lab{remote: remote, engine: e, rooms: map[string]*room{}}
	l.localName = "Zipformer"
	if endpoint := os.Getenv("COGITAMUS_INTERPRETER_URL"); endpoint != "" {
		interpreter, err := ollama.New(endpoint, os.Getenv("COGITAMUS_INTERPRETER_MODEL"))
		if err != nil {
			log.Fatal("Check the local language interpreter configuration.")
		}
		l.interpreter = interpreter
	}
	if os.Getenv("COGITAMUS_SPEECH_MODELS") != "" {
		l.localName = "Parakeet"
	}
	if endpoint := os.Getenv("COGITAMUS_TRANSCRIPTION_URL"); endpoint != "" {
		client, err := transcriber.New(endpoint, os.Getenv("COGITAMUS_TRANSCRIPTION_TOKEN"), os.Getenv("COGITAMUS_TRANSCRIPTION_MODEL"))
		if err != nil {
			log.Fatal("Check transcription service configuration.")
		}
		u, _ := url.Parse(endpoint)
		l.provider, l.providerHost = client, u.Hostname()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		for {
			if err := e.Start(); err == nil {
				l.online.Store(true)
				log.Print("Speech ready")
				return
			}
			log.Print("Speech unavailable. Check the voice environment and model cache.")
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Second):
			}
		}
	}()
	go func() {
		err := quickvoice.Warm(ctx)
		l.fast.Store(err == nil)
		log.Printf("Fast voice ready = %t", err == nil)
	}()
	srv := &http.Server{Addr: host, Handler: l.handler(host), ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 70 * time.Second, MaxHeaderBytes: 8192}
	go func() {
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				srv.Close()
				return
			case now := <-tick.C:
				l.reap(now)
			}
		}
	}()
	log.Printf("Cogitamus voice lab on http://%s", host)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
