package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPlayerOriginAndAssets(t *testing.T) {
	const host = "127.0.0.1:8765"
	handler := (&player{}).handler(host, "../../site/player")
	for _, tc := range []struct {
		path, host, origin string
	}{
		{"/api/run", "other.local", "http://" + host},
		{"/api/run", host, "http://other.local"},
		{"/api/next/any", host, ""},
	} {
		r := httptest.NewRequest("POST", tc.path, nil)
		r.Host = tc.host
		r.Header.Set("Origin", tc.origin)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Errorf("%v: expected forbidden, got %d", tc, w.Code)
		}
	}
	r := httptest.NewRequest("GET", "http://"+host+"/player/", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `<html lang="en" data-runner>`) {
		t.Fatal("local runner not enabled")
	}
}

// Stand-in for the Fari checkout so these tests also run in a standalone clone.
// Emit markers on stderr and receipts on stdout exactly like the native binary.
const fakeCompiler = `#!/bin/sh
set -e
test "$*" = "build -target go -trace -o program score.fari"
if grep -q '^invalid' score.fari; then
  echo 'faric: score.fari: line 1: invalid program' >&2
  exit 1
fi
cat > program <<'PROGRAM'
#!/bin/sh
set -e
test "$FARI_STEP" = 1
echo '{"step":3,"test":false}' >&2
if [ "$*" = '-json' ]; then
  echo 'actor result'
else
  test "$*" = '-json -plan -decision greet'
  read -r ack
  echo '{"Line":3}'
  echo '{"step":4,"iteration":2}' >&2
  read -r ack
  echo 'ruling: grant'
fi
PROGRAM
chmod 700 program
`

type slotRecorder struct {
	*httptest.ResponseRecorder
	player *player
	active int
}

func (r *slotRecorder) Flush() {
	r.active = len(r.player.slots)
	r.ResponseRecorder.Flush()
}

func TestReleaseSlotBeforeFinalFrame(t *testing.T) {
	p := &player{dir: t.TempDir(), slots: make(chan struct{}, 1)}
	p.faric = filepath.Join(p.dir, "faric")
	if err := os.WriteFile(p.faric, []byte(fakeCompiler), 0700); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{"fari 3\nspawn singer", "invalid"} {
		data, _ := json.Marshal(request{Source: src})
		w := &slotRecorder{ResponseRecorder: httptest.NewRecorder(), player: p}
		p.run(w, httptest.NewRequest("POST", "/api/run", strings.NewReader(string(data))))
		if !w.Flushed || w.active != 0 {
			t.Fatalf("slot still occupied when client received final frame for %q", src)
		}
	}
}

func TestNativeProtocol(t *testing.T) {
	p := &player{dir: t.TempDir(), slots: make(chan struct{}, 1)}
	p.faric = filepath.Join(p.dir, "faric")
	if err := os.WriteFile(p.faric, []byte(fakeCompiler), 0700); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewUnstartedServer(nil)
	ts.Config.Handler = p.handler(ts.Listener.Addr().String(), "../../site/player")
	ts.Start()
	defer ts.Close()
	client := ts.Client()
	client.Timeout = 5 * time.Second
	post := func(t *testing.T, path, body string, want int) io.ReadCloser {
		t.Helper()
		r, err := http.NewRequest("POST", ts.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Origin", ts.URL)
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want {
			resp.Body.Close()
			t.Fatalf("%s returned %d, want %d", path, resp.StatusCode, want)
		}
		return resp.Body
	}
	type event struct {
		ID, Text, Error string
		Done, Actors    bool
	}
	run := func(t *testing.T, source string) (io.ReadCloser, func() event) {
		data, _ := json.Marshal(request{Source: source, Decision: "greet"})
		body := post(t, "/api/run", string(data), http.StatusOK)
		dec := json.NewDecoder(body)
		return body, func() event {
			t.Helper()
			var e event
			if err := dec.Decode(&e); err != nil {
				t.Fatal(err)
			}
			return e
		}
	}
	t.Run("one acknowledgement per instruction", func(t *testing.T) {
		body, read := run(t, "fari 1\n# spawn singer\nspawn = a <say><05>")
		defer body.Close()
		first := read()
		if first.ID == "" || first.Actors {
			t.Fatal(first)
		}
		ack := "/api/next/" + first.ID
		if line := read().Text; line != `{"step":3,"test":false}` {
			t.Fatal(line)
		}
		post(t, ack, "", 204).Close()
		if line := read().Text; line != `{"Line":3}` {
			t.Fatal(line)
		}
		if line := read().Text; line != `{"step":4,"iteration":2}` {
			t.Fatal(line)
		}
		post(t, ack, "", 204).Close()
		if line := read().Text; line != "ruling: grant" {
			t.Fatal(line)
		}
		if !read().Done {
			t.Fatal("missing completion")
		}
		post(t, ack, "", 409).Close()
	})
	t.Run("actors do not wait", func(t *testing.T) {
		body, read := run(t, "fari 3\nspawn singer")
		defer body.Close()
		if !read().Actors || read().Text == "" || read().Text != "actor result" || !read().Done {
			t.Fatal("missing native actor output")
		}
	})
	t.Run("compiler diagnostics", func(t *testing.T) {
		body, read := run(t, "invalid")
		defer body.Close()
		read()
		if msg := read().Error; !strings.Contains(msg, "line 1: invalid program") {
			t.Fatal(msg)
		}
	})
	t.Run("disconnect removes suspended program", func(t *testing.T) {
		body, read := run(t, "fari 2")
		id := read().ID
		read()
		body.Close()
		deadline := time.Now().Add(time.Second)
		for len(p.slots) > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if _, ok := p.waiting.Load(id); ok {
			t.Fatal("still waiting after disconnect")
		}
		if dirs, err := filepath.Glob(filepath.Join(p.dir, "run-*")); err != nil || len(dirs) > 0 {
			t.Fatal("run directories remaining:", dirs, err)
		}
	})
}
