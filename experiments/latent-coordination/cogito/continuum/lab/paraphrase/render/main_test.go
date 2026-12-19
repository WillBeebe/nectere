package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

// Simulate the service without using a microphone, network or speech models.
type transport func(*http.Request) (*http.Response, error)

func (fn transport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func wavFixture() []byte {
	w := make([]byte, 50)
	copy(w, "RIFF")
	copy(w[8:], "WAVEfmt ")
	copy(w[36:], "data")
	le := binary.LittleEndian
	le.PutUint32(w[4:], 42)
	le.PutUint32(w[16:], 16)
	le.PutUint16(w[20:], 1)
	le.PutUint16(w[22:], 1)
	le.PutUint32(w[24:], 24000)
	le.PutUint32(w[28:], 48000)
	le.PutUint16(w[32:], 2)
	le.PutUint16(w[34:], 16)
	le.PutUint32(w[40:], 6)
	le.PutUint16(w[44:], 300)
	le.PutUint16(w[48:], 65536-300)
	return w
}

func TestReplay(t *testing.T) {
	l, err := newLab("https://lab.example/", "atlas")
	if err != nil {
		t.Fatal(err)
	}
	var opened, closed, seq int
	l.client.Transport = transport(func(req *http.Request) (*http.Response, error) {
		h := req.Header
		if h.Get("Origin") != "https://lab.example" || h.Get("X-Continuum") != "1" || req.Method != "POST" {
			t.Fatalf("bad origin or method: %v", req)
		}
		if req.URL.Path != "/open" && h.Get("X-Room") != strconv.Itoa(opened) {
			t.Fatal("room mismatch")
		}
		body, err := io.ReadAll(req.Body)
		if err != nil || bytes.Contains(body, []byte("hidden-label")) {
			t.Fatal("unexpected body")
		}
		var reply string
		switch req.URL.Path {
		case "/open":
			if opened != closed {
				t.Fatal("previous room still open")
			}
			opened++
			reply = fmt.Sprintf(`{"room":"%d"}`, opened)
		case "/speak":
			if string(body) != `{"mind":"atlas","natural":true,"text":"Prompt."}` {
				t.Fatalf("unexpected TTS request %s", body)
			}
			reply = string(wavFixture())
		case "/start":
			if h.Get("X-Input") != "microphone" || h.Get("X-Recognition") != "local" || h.Get("X-Targets") != "atlas" {
				t.Fatal("incorrect input mode")
			}
			seq = 0
			reply = `{"stream":"speech"}`
		case "/chunk", "/finish":
			if h.Get("X-Stream") != "speech" || h.Get("X-Sequence") != strconv.Itoa(seq) {
				t.Fatal("incorrect sequence")
			}
			if req.URL.Path == "/finish" {
				if seq != 21 || len(body) != 0 {
					t.Fatal("did not stop after 1600 ms of quiet")
				}
				reply = `{"audioMs":1680,"final":true,"recognizer":"local","transcript":"Heard."}`
				break
			}
			if len(body) != packetBytes {
				t.Fatal("expected 80 ms")
			}
			if seq == 0 && !bytes.Equal(body[:4], []byte{200, 0, 56, 255}) {
				t.Fatal("incorrect resampling")
			}
			seq++
			reply = fmt.Sprintf(`{"audioMs":%d,"quiet":%d,"voiced":true,"transcript":"Partial."}`, seq*80, (seq-1)*80)
		case "/close":
			closed++
			reply = "{}"
		default:
			t.Fatalf("unexpected route %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	const row = `{"text":"Prompt.","op":"hidden-label"}` + "\n"
	var output strings.Builder
	if err := l.run(strings.NewReader(row+row), &output); err != nil {
		t.Fatal(err)
	}
	if closed != 2 || output.String() != `{"index":1,"text":"Heard.","recognizer":"local"}
{"index":2,"text":"Heard.","recognizer":"local"}
` {
		t.Fatalf("closed %d rooms, got %s", closed, output.String())
	}
}

func TestCloseOnBadAudio(t *testing.T) {
	l, err := newLab("http://127.0.0.1:8179", "nova")
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	l.client.Transport = transport(func(req *http.Request) (*http.Response, error) {
		body := map[string]string{"/open": `{"room":"one"}`, "/speak": "bad WAV", "/close": "{}"}[req.URL.Path]
		closed = req.URL.Path == "/close" && req.Header.Get("X-Room") == "one"
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	if _, err := l.render(1, "Prompt."); err == nil || !closed {
		t.Fatal("expected error and room closure")
	}
}
