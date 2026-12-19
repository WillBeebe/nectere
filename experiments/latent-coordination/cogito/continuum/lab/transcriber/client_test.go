package transcriber

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfiguration(t *testing.T) {
	for _, endpoint := range []string{
		"https://voice.example/api/v1/audio/transcriptions",
		"https://voice.example:8443/custom",
		"http://127.0.0.1:9000/stt",
		"http://[::1]:9000/stt",
		"http://localhost/stt",
	} {
		c, err := New(endpoint, "test-token", "")
		if err != nil || c.endpoint != endpoint || c.http.Timeout <= 0 || c.http.Timeout > 30*time.Second {
			t.Errorf("expected exact endpoint and bounded timeout for %q", endpoint)
		}
	}
	for _, endpoint := range []string{
		"", "/relative", "//voice.example", "https:voice.example", "https://:443/test",
		"https://voice.example:", "https://voice.example:0/", "https://voice.example:65536/",
		"https://voice.example:abc/", "https://voice.example/?", "https://voice.example/#",
		"https://voice.example/?key=private", "https://voice.example/#private", "https://private@voice.example",
		"https://name:private@voice.example", "https://voice.example/%zz", "https://voice.example/\n", "https://voice.example/file ",
		"http://voice.example/", "http://127.0.0.1.example", "http://localhost.example",
		"http://0.0.0.0", "http://[::]", "http://192.168.1.2", "ftp://localhost/stt",
	} {
		if c, err := New(endpoint, "test-token", ""); c != nil || err != errConfig {
			t.Errorf("expected generic configuration failure for %q", endpoint)
		}
	}
	for _, invalid := range [][2]string{{"", ""}, {"  ", ""}, {"token\r\n", ""}, {"x", "bad\nmodel"}, {"x", " "}} {
		if c, err := New("https://voice.example", invalid[0], invalid[1]); c != nil || err != errConfig {
			t.Error("expected invalid token or model to be rejected")
		}
	}
}

func localClient(t *testing.T, model string, handle http.HandlerFunc) *Client {
	t.Helper()
	s := httptest.NewServer(handle)
	t.Cleanup(s.Close)
	c, err := New(s.URL+"/audio/transcriptions", "test-token", model)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestTranscribeMultipart(t *testing.T) {
	for _, model := range []string{"", "example/english"} {
		t.Run("model="+model, func(t *testing.T) {
			pcm := bytes.Repeat([]byte{0x34, 0x12, 0x00, 0x80}, 60*16000/2)
			var calls atomic.Int32
			c := localClient(t, model, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "POST" || r.RequestURI != "/audio/transcriptions" ||
					r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get("Accept") != "application/json" {
					t.Error("unexpected request method, endpoint, or headers")
				}
				if err := r.ParseMultipartForm(2 << 20); err != nil {
					t.Error(err)
					return
				}
				form := r.MultipartForm
				if r.FormValue("language") != "en" || r.FormValue("response_format") != "json" ||
					r.FormValue("model") != model || (form.Value["model"] == nil) != (model == "") {
					t.Error("wrong speech options")
				}
				if len(form.File) != 1 || len(form.File["file"]) != 1 {
					t.Error("expected one audio file")
					return
				}
				file, header, err := r.FormFile("file")
				if err != nil {
					t.Error(err)
					return
				}
				defer file.Close()
				if header.Filename != "turn.wav" || header.Header.Get("Content-Type") != "audio/wav" {
					t.Error("expected a WAV part")
				}
				b, err := io.ReadAll(file)
				if err != nil || len(b) != 44+len(pcm) || !bytes.Equal(b[44:], pcm) {
					t.Error("unexpected PCM bytes")
					return
				}
				le := binary.LittleEndian
				if string(b[:4]) != "RIFF" || le.Uint32(b[4:]) != uint32(len(b)-8) ||
					string(b[8:16]) != "WAVEfmt " || le.Uint32(b[16:]) != 16 ||
					le.Uint16(b[20:]) != 1 || le.Uint16(b[22:]) != 1 || le.Uint32(b[24:]) != 16000 ||
					le.Uint32(b[28:]) != 32000 || le.Uint16(b[32:]) != 2 || le.Uint16(b[34:]) != 16 ||
					string(b[36:40]) != "data" || le.Uint32(b[40:]) != uint32(len(pcm)) {
					t.Error("incorrect WAV format")
				}
				io.WriteString(w, `{"text":"  Where\nare\t Ana’s   keys? ","usage":{"seconds":60}}`)
			})
			text, err := c.Transcribe(t.Context(), pcm)
			if err != nil || text != "Where are Ana’s keys?" || calls.Load() != 1 {
				t.Fatalf("unexpected response: %q, %v, %d calls", text, err, calls.Load())
			}
		})
	}
}

func TestNoUpload(t *testing.T) {
	c := localClient(t, "", func(http.ResponseWriter, *http.Request) {
		t.Error("invalid, empty, silent, or canceled audio reached the server")
	})
	for _, pcm := range [][]byte{nil, {1}, make([]byte, 60*16000*2+2)} {
		if text, err := c.Transcribe(t.Context(), pcm); text != "" || err != errAudio {
			t.Error("invalid PCM accepted")
		}
	}
	if text, err := c.Transcribe(t.Context(), make([]byte, 32000)); text != "" || err != nil {
		t.Error("digital silence should produce an empty transcript")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if text, err := c.Transcribe(ctx, []byte{1, 0}); text != "" || !errors.Is(err, context.Canceled) {
		t.Error("expected canceled turn")
	}
}

func TestResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
		want string
		err  error
	}{
		{"blank", 200, `{"text":"  \n "}`, "", nil},
		{"empty", 200, `{"text":""}`, "", nil},
		{"limit", 200, `{"text":"` + strings.Repeat("á", 512) + `"}`, strings.Repeat("á", 512), nil},
		{"too long", 200, `{"text":"` + strings.Repeat("á", 513) + `"}`, "", errRemote},
		{"too large", 200, `{"text":"secret"}` + strings.Repeat(" ", 64<<10), "", errRemote},
		{"missing", 200, `{"error":"secret"}`, "", errRemote},
		{"null", 200, `{"text":null}`, "", errRemote},
		{"invalid", 200, `{"text":"secret"}{}`, "", errRemote},
		{"bad UTF-8", 200, "{\"text\":\"\xff\"}", "", errRemote},
		{"control", 200, `{"text":"secret\u0000"}`, "", errRemote},
		{"unauthorized", 401, `{"text":"secret"}`, "", errRemote},
		{"rate limited", 429, "test-token", "", errRemote},
		{"unavailable", 503, "secret", "", errRemote},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			c := localClient(t, "", func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(tc.code)
				io.WriteString(w, tc.body)
			})
			text, err := c.Transcribe(t.Context(), []byte{1, 0})
			if text != tc.want || err != tc.err || calls.Load() != 1 {
				t.Error("unexpected transcript, error, or number of attempts")
			}
		})
	}
}

func TestNoRedirects(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		var calls atomic.Int32
		c := localClient(t, "", func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			http.Redirect(w, r, "/other", code)
		})
		if text, err := c.Transcribe(t.Context(), []byte{1, 0}); text != "" || err != errRemote || calls.Load() != 1 {
			t.Errorf("unexpected redirect behavior for %d", code)
		}
	}
}

func TestCancelInFlight(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := localClient(t, "", func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		cancel()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
			t.Error("request was not canceled")
		}
	})
	if text, err := c.Transcribe(ctx, []byte{1, 0}); text != "" || !errors.Is(err, context.Canceled) {
		t.Error("canceled request returned a result or leaked an upstream error")
	}
}

func TestSlowResponse(t *testing.T) {
	c := localClient(t, "", func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, `{"text":"incomplete`)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
			t.Error("client did not abandon stalled response")
		}
	})
	c.http.Timeout = 100 * time.Millisecond
	if text, err := c.Transcribe(t.Context(), []byte{1, 0}); text != "" || err != errRemote {
		t.Error("timed-out request leaked a result or raw transport error")
	}
}
