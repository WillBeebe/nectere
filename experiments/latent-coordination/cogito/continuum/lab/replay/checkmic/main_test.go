package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/roundtable"
)

func TestFixtures(t *testing.T) {
	wav, err := os.ReadFile("../../web/car.wav")
	if err != nil {
		t.Fatal(err)
	}
	pcm, err := pcm16(wav)
	if err != nil || len(pcm) != 2040*bytesPerMS {
		t.Fatal(len(pcm), err)
	}
	if _, err := pcm16(wav[:len(wav)-2]); err == nil {
		t.Fatal("accepted truncated fixture")
	}
	if normalize("Actually, the BAG is in the car.") != story[1].words {
		t.Fatal("normalization")
	}
}

func TestOrigins(t *testing.T) {
	for _, raw := range []string{"https://example.com/path", "https://name@example.com", "http://example.com", "http://127.0.0.1/?x=1", "ftp://127.0.0.1"} {
		if _, err := originFor(raw); err == nil {
			t.Errorf("unexpected origin %q", raw)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:8179", "https://example.com/"} {
		if got, err := originFor(raw); err != nil || got != strings.TrimSuffix(raw, "/") {
			t.Error(raw, got, err)
		}
	}
}

type transport func(*http.Request) (*http.Response, error)

func (fn transport) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestEarlyBlankPartial(t *testing.T) {
	p := update{Voiced: true, Quiet: 800}
	if endpoint(p, 800) || !endpoint(p, 160) {
		t.Fatal("empty partial must wait in the new default only")
	}
	p.Quiet = 1200
	if !endpoint(p, 800) {
		t.Fatal("short speech should eventually flush without an interim result")
	}
}

// Use real panel semantics with a deterministic transcript oracle. No socket,
// audio model or device is involved. This verifies the diagnostic, not ASR.
func TestReplay(t *testing.T) {
	const origin = "https://example.com"
	var panel *roundtable.Panel
	var targets []string
	var seq, turn, closed int
	client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		h := req.Header
		if req.Method != "POST" || h.Get("Origin") != origin || h.Get("X-Continuum") != "1" || req.URL.Path != "/open" && h.Get("X-Room") != "room" {
			t.Fatal(req.URL.Path, h)
		}
		var result any
		switch req.URL.Path {
		case "/open":
			panel = roundtable.New()
			result = map[string]string{"room": "room"}
		case "/start":
			if h.Get("X-Input") != "microphone" || h.Get("X-Recognition") != "local" {
				t.Fatal(h)
			}
			targets = strings.Split(h.Get("X-Targets"), ",")
			seq = 0
			result = map[string]string{"stream": "stream"}
		case "/chunk", "/finish":
			if h.Get("X-Stream") != "stream" || h.Get("X-Sequence") != strconv.Itoa(seq) {
				t.Fatal(h)
			}
			p := update{Voiced: turn < 13, Final: req.URL.Path == "/finish"}
			if !p.Final {
				if req.ContentLength != packet {
					t.Fatal(req.ContentLength)
				}
				seq++
				if seq >= 20 {
					p.Quiet = 800
					if p.Voiced {
						p.Transcript = "tentative"
					}
				}
			} else {
				if p.Voiced {
					if seq != 20 {
						t.Fatalf("missed endpoint at %d", seq)
					}
					// Count 12 normal turns and the independent paused example.
					p.Transcript = story[turn%4].words
					if turn == 12 {
						p.Transcript = story[1].words
					}
					replies, err := panel.React(p.Transcript, targets, true)
					if err != nil {
						t.Fatal(err)
					}
					for _, v := range replies {
						p.Reactions = append(p.Reactions, reaction{v.Mind, v.Op, v.Answer, v.Count})
					}
				}
				turn++
			}
			p.AudioMS = seq * 80
			result = p
		case "/close":
			closed++
			result = map[string]int{}
		default:
			t.Fatal(req.URL.Path)
		}
		var buf bytes.Buffer
		if err := json.NewEncoder(&buf).Encode(result); err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(&buf)}, nil
	})}
	r, err := (lab{client, origin, 800}).run("../../web")
	if err != nil {
		t.Fatal(err)
	}
	if closed != 5 || r.Speech != 13 || r.Exact != 13 || r.Correct != 13 || r.CorrectChains != 3 || r.Rejected != 2 {
		t.Errorf("closed=%d exact=%d correct=%d chains=%d rejected=%d", closed, r.Exact, r.Correct, r.CorrectChains, r.Rejected)
		for _, turn := range r.Turns {
			if !turn.Correct {
				t.Logf("%+v", turn)
			}
		}
	}
}
