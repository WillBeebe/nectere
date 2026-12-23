// Voice lab is an isolated, ephemeral local instrument for comparing
// incrementally decoded speech against three independent conversations.
package main

import (
	"bytes"
	"container/list"
	"context"
	"crypto/rand"
	"embed"
	"encoding/binary"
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
var minds = roundtable.Minds()

type speech interface {
	Feed(string, []byte, bool) (voice.Partial, error)
	Discard(string) error
	Speak(string, string) ([]byte, error)
}

type streamSpeech interface {
	SpeakStream(context.Context, string, string, func([]byte, uint32) error) error
}

type ttsKey struct {
	mind    string
	natural bool
	text    string
}

type ttsEntry struct {
	key ttsKey
	wav []byte
}

type ttsInFlight struct {
	done chan struct{}
	wav  []byte
	err  error
}

// ttsCache provides bounded LRU caching (64 entries / 16 MiB) + singleflight
// deduplication so speculative prefetches and repeated replies return in <1ms.
type ttsCache struct {
	mu       sync.Mutex
	maxItems int
	maxBytes int
	curBytes int
	order    *list.List
	items    map[ttsKey]*list.Element
	inflight map[ttsKey]*ttsInFlight
}

func newTTSCache() *ttsCache {
	return &ttsCache{
		maxItems: 64,
		maxBytes: 16 << 20,
		order:    list.New(),
		items:    make(map[ttsKey]*list.Element),
		inflight: make(map[ttsKey]*ttsInFlight),
	}
}

func (c *ttsCache) get(k ttsKey) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.order.MoveToFront(el)
		return el.Value.(*ttsEntry).wav, true
	}
	return nil, false
}

func (c *ttsCache) put(k ttsKey, wav []byte) {
	if len(wav) == 0 || len(wav) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		ent := el.Value.(*ttsEntry)
		c.curBytes -= len(ent.wav)
		ent.wav = wav
		c.curBytes += len(wav)
		c.order.MoveToFront(el)
	} else {
		el := c.order.PushFront(&ttsEntry{key: k, wav: wav})
		c.items[k] = el
		c.curBytes += len(wav)
	}
	for len(c.items) > c.maxItems || c.curBytes > c.maxBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*ttsEntry)
		delete(c.items, ent.key)
		c.order.Remove(back)
		c.curBytes -= len(ent.wav)
	}
}

func (c *ttsCache) do(ctx context.Context, k ttsKey, synth func(context.Context) ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	if el, ok := c.items[k]; ok {
		c.order.MoveToFront(el)
		wav := el.Value.(*ttsEntry).wav
		c.mu.Unlock()
		return wav, nil
	}
	if flight, ok := c.inflight[k]; ok {
		c.mu.Unlock()
		select {
		case <-flight.done:
			return flight.wav, flight.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	flight := &ttsInFlight{done: make(chan struct{})}
	c.inflight[k] = flight
	c.mu.Unlock()

	wav, err := synth(ctx)
	if err == nil && len(wav) > 0 {
		c.put(k, wav)
	}
	c.mu.Lock()
	flight.wav, flight.err = wav, err
	delete(c.inflight, k)
	close(flight.done)
	c.mu.Unlock()
	return wav, err
}

type lab struct {
	remote          *privateOrigin
	engine          speech
	localName       string
	provider        finalRecognizer
	providerHost    string
	interpreter     phrasing.Interpreter
	online          atomic.Bool
	fast            atomic.Bool
	liveSpeak       atomic.Int32
	cache           *ttsCache
	prefetchMu      sync.Mutex
	prefetchRunning bool
	prefetchPending *speakReq
	mu              sync.Mutex
	rooms           map[string]*room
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
	voiced            bool
	quiet             int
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
	s.voiced = false
	s.quiet = 0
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
	var p voice.Partial
	if final && s.mic != nil && s.mic.remote && s.voiced {
		// Remote/local external final recognizer overrides Zipformer: skip redundant tail flush.
		_ = l.engine.Discard(s.active)
		p = voice.Partial{Voiced: true, QuietMS: s.quiet}
	} else {
		p, err = l.engine.Feed(s.active, pcm, final)
		if err != nil {
			s.stop(l.engine)
			http.Error(w, "Speech stream interrupted. Try a new turn.", 503)
			return
		}
		if p.Voiced {
			s.voiced = true
		}
		s.quiet = p.QuietMS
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

type speakReq struct {
	Text    string `json:"text"`
	Mind    string `json:"mind"`
	Natural bool   `json:"natural"`
}

func decodeSpeakReq(w http.ResponseWriter, r *http.Request) (speakReq, bool) {
	var req speakReq
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&struct{}{}) != io.EOF || !slices.Contains(minds, req.Mind) || strings.TrimSpace(req.Text) == "" || len([]rune(req.Text)) > 300 {
		http.Error(w, "Expected 1–300 characters of speech.", 400)
		return speakReq{}, false
	}
	req.Text = strings.TrimSpace(req.Text)
	return req, true
}

func (l *lab) ensureCache() *ttsCache {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cache == nil {
		l.cache = newTTSCache()
	}
	return l.cache
}

func (l *lab) synthUncached(ctx context.Context, req speakReq) ([]byte, error) {
	var wav []byte
	var err error
	if !req.Natural {
		qctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		wav, err = quickvoice.Speak(qctx, req.Text, req.Mind)
	}
	if req.Natural || err != nil {
		wav, err = l.engine.Speak(req.Text, req.Mind)
	}
	return wav, err
}

func (l *lab) synthCached(ctx context.Context, req speakReq) ([]byte, error) {
	key := ttsKey{mind: req.Mind, natural: req.Natural, text: req.Text}
	return l.ensureCache().do(ctx, key, func(c context.Context) ([]byte, error) {
		return l.synthUncached(c, req)
	})
}

func (l *lab) clearPendingPrefetch() {
	l.prefetchMu.Lock()
	l.prefetchPending = nil
	l.prefetchMu.Unlock()
}

func (l *lab) speak(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeSpeakReq(w, r)
	if !ok {
		return
	}
	l.liveSpeak.Add(1)
	defer l.liveSpeak.Add(-1)
	l.clearPendingPrefetch()
	wav, err := l.synthCached(r.Context(), req)
	if err != nil {
		http.Error(w, "Voice unavailable. Read the live cards or try again.", 503)
		return
	}
	w.Header().Set("Content-Type", "audio/wav")
	w.Write(wav)
}

func wavPCMAndRate(wav []byte) ([]byte, uint32, bool) {
	if len(wav) <= 44 || string(wav[:4]) != "RIFF" || string(wav[8:12]) != "WAVE" {
		return nil, 0, false
	}
	rate := binary.LittleEndian.Uint32(wav[24:28])
	return wav[44:], rate, true
}

func buildCanonicalWAV(pcm []byte, rate uint32) []byte {
	out := make([]byte, 44+len(pcm))
	copy(out[0:4], "RIFF")
	binary.LittleEndian.PutUint32(out[4:8], uint32(36+len(pcm)))
	copy(out[8:16], "WAVEfmt ")
	binary.LittleEndian.PutUint32(out[16:20], 16)
	binary.LittleEndian.PutUint16(out[20:22], 1)
	binary.LittleEndian.PutUint16(out[22:24], 1)
	binary.LittleEndian.PutUint32(out[24:28], rate)
	binary.LittleEndian.PutUint32(out[28:32], rate*2)
	binary.LittleEndian.PutUint16(out[32:34], 2)
	binary.LittleEndian.PutUint16(out[34:36], 16)
	copy(out[36:40], "data")
	binary.LittleEndian.PutUint32(out[40:44], uint32(len(pcm)))
	copy(out[44:], pcm)
	return out
}

func (l *lab) speakStream(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeSpeakReq(w, r)
	if !ok {
		return
	}
	l.liveSpeak.Add(1)
	defer l.liveSpeak.Add(-1)
	l.clearPendingPrefetch()
	cache := l.ensureCache()
	key := ttsKey{mind: req.Mind, natural: req.Natural, text: req.Text}
	// Fast path: LRU hit returns raw PCM immediately (<0.2ms).
	if wav, hit := cache.get(key); hit {
		if pcm, rate, ok := wavPCMAndRate(wav); ok {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Audio-Rate", strconv.FormatUint(uint64(rate), 10))
			w.Header().Set("X-TTS-Cache", "hit")
			_, _ = w.Write(pcm)
			return
		}
	}
	// Stream clauses live for Natural voice when engine supports streaming and no prefetch is already in flight.
	if req.Natural {
		if streamer, ok := l.engine.(streamSpeech); ok {
			cache.mu.Lock()
			_, inFlight := cache.inflight[key]
			cache.mu.Unlock()
			if !inFlight {
				var full bytes.Buffer
				var rate uint32 = 24000
				headersSent := false
				flusher, canFlush := w.(http.Flusher)
				err := streamer.SpeakStream(r.Context(), req.Text, req.Mind, func(pcm []byte, rRate uint32) error {
					if rRate > 0 {
						rate = rRate
					}
					if !headersSent {
						w.Header().Set("Content-Type", "application/octet-stream")
						w.Header().Set("X-Audio-Rate", strconv.FormatUint(uint64(rate), 10))
						w.Header().Set("X-TTS-Cache", "stream")
						w.WriteHeader(http.StatusOK)
						headersSent = true
					}
					full.Write(pcm)
					if _, werr := w.Write(pcm); werr != nil {
						return werr
					}
					if canFlush {
						flusher.Flush()
					}
					return nil
				})
				if err != nil {
					if !headersSent {
						http.Error(w, "Voice unavailable. Read the live cards or try again.", 503)
					}
					return
				}
				if full.Len() > 0 {
					cache.put(key, buildCanonicalWAV(full.Bytes(), rate))
				}
				return
			}
		}
	}
	// Fallback (Fast voice or joining an active prefetch singleflight):
	wav, err := l.synthCached(r.Context(), req)
	if err != nil {
		http.Error(w, "Voice unavailable. Read the live cards or try again.", 503)
		return
	}
	pcm, rate, ok := wavPCMAndRate(wav)
	if !ok {
		http.Error(w, "Voice unavailable. Read the live cards or try again.", 503)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Audio-Rate", strconv.FormatUint(uint64(rate), 10))
	w.Header().Set("X-TTS-Cache", "joined")
	_, _ = w.Write(pcm)
}

func (l *lab) prefetch(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeSpeakReq(w, r)
	if !ok {
		return
	}
	key := ttsKey{mind: req.Mind, natural: req.Natural, text: req.Text}
	if _, hit := l.ensureCache().get(key); hit {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	// Latest-wins 1-slot scheduler: stale intermediate partials are overwritten
	// instead of stacking behind each other in the TTS worker queue, and live
	// /speak or /speak-stream calls preempt queued prefetches immediately.
	l.prefetchMu.Lock()
	rCopy := req
	l.prefetchPending = &rCopy
	start := !l.prefetchRunning
	if start {
		l.prefetchRunning = true
	}
	l.prefetchMu.Unlock()
	if start {
		go l.drainPrefetch()
	}
	w.WriteHeader(http.StatusAccepted)
}

func (l *lab) drainPrefetch() {
	for {
		l.prefetchMu.Lock()
		next := l.prefetchPending
		l.prefetchPending = nil
		if next == nil || l.liveSpeak.Load() > 0 {
			l.prefetchRunning = false
			l.prefetchMu.Unlock()
			return
		}
		l.prefetchMu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, _ = l.synthCached(ctx, *next)
		cancel()
	}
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
	mux.HandleFunc("POST /speak-stream", l.speakStream)
	mux.HandleFunc("POST /prefetch", l.prefetch)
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
	l := &lab{remote: remote, engine: e, cache: newTTSCache(), rooms: map[string]*room{}}
	go phrasing.Warm()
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
