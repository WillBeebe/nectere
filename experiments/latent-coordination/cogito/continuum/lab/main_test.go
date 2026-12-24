package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

const testHost = "127.0.0.1:8179"

func TestPrivateServe(t *testing.T) {
	const host = "voice.example:8443"
	const origin = "https://" + host
	const login = "listener@example.org"
	for _, bad := range []string{"http://" + host, origin + "/", origin + "?a", origin + "#more", "https://user@" + host, "https://"} {
		if _, err := privateServe(bad, login); err == nil {
			t.Errorf("accepted invalid origin %q", bad)
		}
	}
	if _, err := privateServe(origin, ""); err == nil {
		t.Fatal("accepted a missing login")
	}
	p, err := privateServe(origin, login)
	if err != nil {
		t.Fatal(err)
	}
	l, c := fresh()
	check := func(method, authority, from, user string, want int) {
		t.Helper()
		path := "/status"
		if method == "POST" {
			path = "/open"
		}
		r := httptest.NewRequest(method, "https://"+authority+path, nil)
		r.Header.Set("X-Continuum", "1")
		if from != "" {
			r.Header.Set("Origin", from)
		}
		if user != "" {
			r.Header.Set("Tailscale-User-Login", user)
		}
		w := httptest.NewRecorder()
		c.handler.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("%s %s from %q user %q got %d, want %d", method, authority, from, user, w.Code, want)
		}
	}
	check("GET", host, "", login, 403)
	l.remote = p
	check("GET", host, "", login, 200)
	check("GET", host, "", "", 403)
	check("GET", testHost, "", login, 403)
	check("POST", host, "", login, 403)
	check("POST", host, "https://other.example", login, 403)
	check("POST", host, origin, "other@example.org", 403)
	check("POST", host, origin, login, 200)
	if len(l.rooms) != 1 {
		t.Fatal("access checks must run before allocating a room")
	}
}

func TestPrivateStudyPage(t *testing.T) {
	_, c := fresh()
	req := httptest.NewRequest(http.MethodGet, "http://"+testHost+"/study", nil)
	w := httptest.NewRecorder()
	c.handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), studyPage) || !strings.Contains(w.Header().Get("Content-Security-Policy"), "script-src 'sha256-") || !strings.Contains(w.Header().Get("Permissions-Policy"), "microphone=()") {
		t.Fatal(w.Code, w.Header())
	}
}

type fakeSpeech struct {
	next              voice.Partial
	calls             int
	speakCalls        int
	stream, discarded string
	final             bool
	err               error
}

func (f *fakeSpeech) Feed(id string, _ []byte, final bool) (voice.Partial, error) {
	f.calls++
	f.stream, f.final = id, final
	return f.next, f.err
}
func (f *fakeSpeech) Discard(id string) error { f.discarded = id; return nil }
func (f *fakeSpeech) Speak(text, mind string) ([]byte, error) {
	f.speakCalls++
	return []byte(mind + " " + text), f.err
}

type client struct {
	handler               http.Handler
	speech                *fakeSpeech
	room, stream, targets string
	input, mode, review   string
}

func fresh() (*lab, client) {
	f := new(fakeSpeech)
	l := &lab{engine: f, rooms: make(map[string]*room)}
	return l, client{handler: l.handler(testHost), speech: f}
}

func (c client) post(t *testing.T, path string, seq int, body []byte, status int) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "http://"+testHost+path, bytes.NewReader(body))
	r.Header.Set("Origin", "http://"+testHost)
	r.Header.Set("X-Continuum", "1")
	r.Header.Set("X-Room", c.room)
	r.Header.Set("X-Stream", c.stream)
	r.Header.Set("X-Targets", c.targets)
	r.Header.Set("X-Input", c.input)
	r.Header.Set("X-Recognition", c.mode)
	r.Header.Set("X-Review", c.review)
	r.Header.Set("X-Sequence", strconv.Itoa(seq))
	w := httptest.NewRecorder()
	c.handler.ServeHTTP(w, r)
	if w.Code != status || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%s: want %d, got %d %q", path, status, w.Code, w.Body.String())
	}
	return w
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var value T
	if w.Header().Get("Content-Type") != "application/json" {
		t.Fatal(w.Header())
	}
	if err := json.Unmarshal(w.Body.Bytes(), &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func (c *client) open(t *testing.T) {
	t.Helper()
	r := decode[map[string]string](t, c.post(t, "/open", 0, nil, 200))
	if r["room"] == "" || r["model"] != meaning.Fingerprint() {
		t.Fatal(r)
	}
	c.room = r["room"]
}

func (c *client) start(t *testing.T, targets string) {
	t.Helper()
	c.targets = targets
	c.stream = decode[map[string]string](t, c.post(t, "/start", 0, nil, 200))["stream"]
	if c.stream == "" {
		t.Fatal("missing stream")
	}
}

func (c client) feed(t *testing.T, text string, seq, frames int, final bool) update {
	t.Helper()
	c.speech.next = voice.Partial{Text: text, Voiced: true, QuietMS: 20}
	path := "/chunk"
	if final {
		path = "/finish"
	}
	p := decode[update](t, c.post(t, path, seq, make([]byte, 640*frames), 200))
	if p.Transcript != text || !p.Voiced || p.Quiet != 20 || p.Final != final || c.speech.stream != c.stream || c.speech.final != final || p.ASR < 0 || p.Graph < 0 {
		t.Fatalf("bad recognition packet %+v", p)
	}
	return p
}

func TestOnlyFinalChangesSelectedMinds(t *testing.T) {
	_, c := fresh()
	c.open(t)
	c.start(t, "atlas,lumen")
	p := c.feed(t, "my keys are in the green bag", 0, 5, false)
	if p.AudioMS != 100 || len(p.Reactions) != 2 || p.Reactions[0].Op != "save" || p.Reactions[0].Count != 0 || p.Reactions[1].Count != 0 {
		t.Fatal(p)
	}
	// A repeated partial should not retrigger the panel.
	if p = c.feed(t, p.Transcript, 1, 4, false); p.AudioMS != 180 || len(p.Reactions) != 0 {
		t.Fatal(p)
	}
	p = c.feed(t, "my keys are in the red bag", 2, 2, false)
	if len(p.Reactions) != 2 || p.Reactions[1].Count != 0 {
		t.Fatal(p)
	}
	// The final can be identical to the last partial and contain no new samples.
	p = c.feed(t, p.Transcript, 3, 0, true)
	if p.AudioMS != 220 || len(p.Reactions) != 2 || p.Reactions[0].Count != 1 || p.Reactions[1].Count != 1 {
		t.Fatal(p)
	}
	c.post(t, "/finish", 3, nil, 409)
	if c.speech.calls != 4 {
		t.Fatal("final delivered twice")
	}
	c.start(t, "atlas")
	c.feed(t, "actually the bag is in the car", 0, 5, true)
	c.start(t, "lumen,nova,atlas")
	c.targets = "nova" // a packet cannot change a turn's selected recipients
	p = c.feed(t, "where are my keys", 0, 5, true)
	if len(p.Reactions) != 3 {
		t.Fatal(p)
	}
	a, b, d := p.Reactions[0], p.Reactions[1], p.Reactions[2]
	if a.Mind != "lumen" || a.Count != 1 || !strings.Contains(a.Answer, "red bag") || strings.Contains(a.Answer, "car") ||
		b.Mind != "nova" || b.Op != "unknown" || b.Count != 0 || d.Mind != "atlas" || d.Count != 2 || !strings.Contains(d.Answer, "car") {
		t.Fatal(p)
	}
}

func TestCancellationResetAndRoomIsolation(t *testing.T) {
	l, c := fresh()
	c.open(t)
	other := c
	other.open(t)
	if c.room == other.room {
		t.Fatal("room ID reused")
	}
	c.start(t, "atlas")
	c.feed(t, "my keys are in the green bag", 0, 5, false)
	stale := c
	counts := decode[map[string]int](t, c.post(t, "/cancel", 0, nil, 200))
	wantZero := map[string]int{}
	for _, id := range minds {
		wantZero[id] = 0
	}
	if c.speech.discarded != c.stream || !maps.Equal(counts, wantZero) {
		t.Fatal(counts)
	}
	c.start(t, "atlas")
	stale.post(t, "/finish", 1, nil, 409)
	p := c.feed(t, "where are my keys", 0, 1, true)
	if len(p.Reactions) != 1 || p.Reactions[0].Op != "unknown" {
		t.Fatal(p)
	}
	c.start(t, "atlas")
	c.feed(t, "my keys are in the green bag", 0, 2, true)
	other.start(t, "atlas")
	p = other.feed(t, "where are my keys", 0, 5, true)
	if len(p.Reactions) != 1 || p.Reactions[0].Op != "unknown" {
		t.Fatal(p)
	}
	c.start(t, "atlas")
	c.feed(t, "my keys are in the blue bag", 0, 1, false)
	if got := decode[map[string]int](t, c.post(t, "/reset", 0, nil, 200)); !maps.Equal(got, counts) || c.speech.discarded != c.stream {
		t.Fatal(got)
	}
	c.post(t, "/finish", 1, nil, 409)
	c.start(t, "atlas")
	if p = c.feed(t, "where are my keys", 0, 3, true); len(p.Reactions) != 1 || p.Reactions[0].Op != "unknown" {
		t.Fatal(p)
	}
	c.post(t, "/close", 0, nil, 200)
	c.post(t, "/start", 0, nil, 410)
	other.start(t, "nova")
	other.feed(t, "my wallet is in the car", 0, 4, false)
	l.reap(time.Now().Add(2 * time.Hour))
	if c.speech.discarded != other.stream {
		t.Fatal("idle recognition stream leaked")
	}
	other.post(t, "/cancel", 1, nil, 410)
}

func TestMalformedAndSilentAudio(t *testing.T) {
	_, c := fresh()
	c.post(t, "/start", 0, nil, 410)
	c.open(t)
	for _, bad := range []string{"", "atlas,lumen,atlas", "nova,missing"} {
		c.targets = bad
		c.post(t, "/start", 0, nil, 400)
	}
	c.start(t, "nova")
	c.post(t, "/start", 0, nil, 409)
	for _, size := range []int{0, 1, 639, 641, 32640} {
		c.post(t, "/chunk", 0, make([]byte, size), 400)
	}
	c.post(t, "/finish", 0, nil, 400)
	c.post(t, "/chunk", 1, make([]byte, 640), 409)
	if c.speech.calls != 0 {
		t.Fatal("bad packet consumed audio")
	}
	c.speech.next = voice.Partial{Text: "my keys are in the bag", Voiced: false}
	silent := decode[update](t, c.post(t, "/finish", 0, make([]byte, 640), 200))
	if silent.Transcript != "" || !silent.Final || len(silent.Reactions) > 0 || silent.Voiced {
		t.Fatal(silent)
	}
	c.start(t, "nova")
	c.speech.err = errors.New("internal speech detail")
	w := c.post(t, "/chunk", 0, make([]byte, 640), 503)
	if c.speech.discarded != c.stream || strings.Contains(w.Body.String(), c.speech.err.Error()) {
		t.Fatal("failed stream not discarded privately")
	}
	c.speech.err = nil
	c.start(t, "nova")
	if p := c.feed(t, "where are my keys", 0, 1, true); len(p.Reactions) != 1 || p.Reactions[0].Op != "unknown" {
		t.Fatal(p)
	}
}

func TestLocalGuardAndVoice(t *testing.T) {
	l, c := fresh()
	const origin = "http://" + testHost
	for _, tc := range []struct{ host, origin, marker string }{{"localhost:8179", origin, "1"}, {testHost, "https://example.org", "1"}, {testHost, origin, ""}} {
		r := httptest.NewRequest("POST", origin+"/open", nil)
		r.Host = tc.host
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("X-Continuum", tc.marker)
		w := httptest.NewRecorder()
		c.handler.ServeHTTP(w, r)
		if w.Code != 403 || len(l.rooms) > 0 {
			t.Fatal("unexpected local access", tc)
		}
	}
	l.online.Store(true)
	w := httptest.NewRecorder()
	c.handler.ServeHTTP(w, httptest.NewRequest("GET", origin+"/status", nil))
	if status := decode[map[string]bool](t, w); !status["ready"] || status["fast"] {
		t.Fatal(status)
	}
	for name, fragment := range map[string]string{"Permissions-Policy": "microphone=(self)", "Content-Security-Policy": "frame-ancestors 'none'", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer", "Cache-Control": "no-store"} {
		if !strings.Contains(w.Header().Get(name), fragment) {
			t.Errorf("expected %s containing %s", name, fragment)
		}
	}
	for _, bad := range []string{
		`{}`,
		`{"mind":"unknown","natural":true,"text":"test"}`,
		`{"mind":"atlas","natural":true,"text":"` + strings.Repeat("ø", 301) + `"}`,
		`{"mind":"nova","natural":true,"text":"hello","extra":1}`,
		`{"mind":"nova","natural":true,"text":"hello"}{}`,
		`{"mind":"nova","natural":true,"text":"hello"}` + strings.Repeat(" ", 4096),
	} {
		c.post(t, "/speak", 0, []byte(bad), 400)
	}
	w = c.post(t, "/speak", 0, []byte(`{"mind":"nova","natural":true,"text":"hello"}`), 200)
	if w.Header().Get("Content-Type") != "audio/wav" || w.Body.String() != "nova hello" {
		t.Fatal(w.Header(), w.Body)
	}
	// Second identical /speak hits LRU cache without invoking engine.Speak again.
	w2 := c.post(t, "/speak", 0, []byte(`{"mind":"nova","natural":true,"text":"hello"}`), 200)
	if w2.Body.String() != "nova hello" || c.speech.speakCalls != 1 {
		t.Fatalf("expected LRU cache hit (speakCalls=%d), got %q", c.speech.speakCalls, w2.Body.String())
	}
	// /prefetch on cached entry returns 204 immediately; uncached returns 202.
	c.post(t, "/prefetch", 0, []byte(`{"mind":"nova","natural":true,"text":"hello"}`), 204)
	c.post(t, "/prefetch", 0, []byte(`{"mind":"atlas","natural":true,"text":"your keys are in the car"}`), 202)
}
