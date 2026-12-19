package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadingWER(t *testing.T) {
	for _, tc := range []struct {
		ref, hyp string
		edits    int
	}{
		{"DON'T stop there", "Don't stop, there!", 0},
		{"DON'T stop there", "Don’t STOP THERE.", 0},
		{"a b c", "a x y c", 2},
		{"alpha beta", "", 2},
		{"", "alpha beta", 2},
		{"one one two", "one two", 1},
	} {
		if got := edits(words(tc.ref), words(tc.hyp)); got != tc.edits {
			t.Errorf("%q -> %q got %d, want %d", tc.ref, tc.hyp, got, tc.edits)
		}
	}
}

func TestReadingLoopbackOnly(t *testing.T) {
	_, err := (lab{origin: "https://example.com"}).readSpeech(t.TempDir(), 1)
	if err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatal(err)
	}
}

func TestReadingOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "7")
	for _, chapter := range []string{"3", "10"} {
		d := filepath.Join(dir, chapter)
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
		stem := "7-" + chapter
		rows := stem + "-0001 SECOND\n" + stem + "-0000 FIRST\n"
		if err := os.WriteFile(filepath.Join(d, stem+".trans.txt"), []byte(rows), 0600); err != nil {
			t.Fatal(err)
		}
	}
	path, ref, err := reading(dir, 1)
	if err != nil || path != filepath.Join(dir, "10", "7-10-0000.flac") || strings.Join(ref, " ") != "first" {
		t.Fatal(path, ref, err)
	}
	path, ref, err = reading(dir, 2)
	if err != nil || path != filepath.Join(dir, "10", "7-10-0001.flac") || strings.Join(ref, " ") != "second" {
		t.Fatal(path, ref, err)
	}
	if _, _, err := reading(dir, 3); err == nil {
		t.Fatal("substituted missing utterance")
	}
}

func TestReadingAggregate(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	root := t.TempDir()
	// Pure silence for decoder and framing checks. The fake transport
	// supplies one correct and one blank output, with fresh rooms.
	for _, id := range []string{"1", "2"} {
		dir := filepath.Join(root, id, "9")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		stem := id + "-9"
		if err := os.WriteFile(filepath.Join(dir, stem+".trans.txt"), []byte(stem+"-0000 DON'T STOP\n"), 0600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", "s16le", "-ar", "16000", "-ac", "1", "-i", "pipe:0", filepath.Join(dir, stem+"-0000.flac"))
		cmd.Stdin = bytes.NewReader(make([]byte, packet))
		if err := cmd.Run(); err != nil {
			t.Fatal(err)
		}
	}
	for _, pause := range []int{160, 800} {
		opens, closed, chunks := 0, 0, 0
		client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
			body := "{}"
			switch req.URL.Path {
			case "/open":
				opens++
				body = `{"room":"room"}`
			case "/start":
				if req.Header.Get("X-Recognition") != "local" || req.Header.Get("X-Input") != "microphone" {
					t.Fatal(req.Header)
				}
				chunks = 0
				body = `{"stream":"stream"}`
			case "/chunk":
				chunks++
				body = fmt.Sprintf(`{"voiced":true,"transcript":"partial","quiet":%d,"audioMs":%d}`, chunks*80, chunks*80)
			case "/finish":
				if chunks*80 != pause {
					t.Fatal("unexpected endpoint", chunks*80)
				}
				text := ""
				if opens == 1 {
					text = "don’t stop."
				}
				body = fmt.Sprintf(`{"final":true,"audioMs":%d,"transcript":%q}`, pause, text)
			case "/close":
				closed++
			default:
				t.Fatal(req.URL.Path)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		r, err := (lab{client, "http://127.0.0.1:8179", pause}).readSpeech(root, 1)
		if err != nil || opens != 2 || closed != 2 || r.Speakers != 2 || r.NoSpeech != 1 || r.Exact != 1 || r.Words != 4 || r.Edits != 2 || r.WERPercent != 50 {
			t.Fatal(err, r, opens, closed)
		}
	}
}
