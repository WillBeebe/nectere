package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/chat"
)

const testHost = "127.0.0.1:8178"

func testApp(t *testing.T, dir string, model decoder) http.Handler {
	t.Helper()
	s, err := open(dir, model)
	if err != nil {
		t.Fatal(err)
	}
	return (&service{store: s}).handler(testHost)
}

// Exercise the same JSON boundary as the browser without opening a listener.
func post(h http.Handler, path, host, origin, marker, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "http://"+host+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", origin)
	req.Header.Set("X-Continuum", marker)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

type browser struct {
	http.Handler
	mind, session string
}

func (c browser) do(t *testing.T, action, text string, id uint64, status int) page {
	t.Helper()
	body, err := json.Marshal(command{Mind: c.mind, Session: c.session, Action: action, Text: text, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	w := post(c.Handler, "/api", testHost, "http://"+testHost, "1", string(body))
	if w.Code != status {
		t.Fatalf("%s %s HTTP %d, expected %d: %s", c.mind, action, w.Code, status, w.Body.String())
	}
	if status != 200 {
		if strings.Contains(w.Body.String(), ".writing-") || strings.Contains(w.Body.String(), ".json") {
			t.Fatal("error response exposed a storage path")
		}
		return page{}
	}
	var p page
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.Model == "" || p.Model != meaning.Fingerprint() {
		t.Fatal("response omitted the active model fingerprint")
	}
	return p
}

func (c browser) turn(t *testing.T, text, op string) page {
	t.Helper()
	p := c.do(t, "turn", text, 0, 200)
	if p.Reply == nil || p.Reply.Op != op {
		t.Fatalf("%q expected %s, got %+v", text, op, p.Reply)
	}
	return p
}

func TestSelectiveTeachingAndRestart(t *testing.T) {
	dir := t.TempDir()
	h := testApp(t, dir, nil)
	a := browser{h, "atlas", "first"}
	b := browser{h, "lumen", "first"}
	keys := a.turn(t, "My keys are in the blue bag.", "save")
	a.turn(t, "My sister is Maya.", "save")
	b.turn(t, "I left the blue bag in the car.", "save")
	b.turn(t, "Where are my keys?", "unknown")
	if got := a.turn(t, "Where are my keys?", "where"); len(got.Reply.Evidence) != 1 {
		t.Fatal("Atlas saw Lumen's private location")
	}
	receipt := a.do(t, "teach", "", keys.Facts[0].ID, 200).Receipt
	if receipt == nil || receipt.Root == "" || receipt.Words < 2 || receipt.From != "atlas" || receipt.To != "lumen" {
		t.Fatalf("missing delivery receipt: %+v", receipt)
	}
	for _, mind := range []string{"atlas", "lumen"} {
		path := filepath.Join(dir, mind+".json")
		if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0077 != 0 {
			t.Fatalf("expected private memory file for %s", mind)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte("Where are my keys?")) || bytes.Contains(data, []byte("My keys are in the blue bag.")) ||
			(mind == "lumen" && bytes.Contains(data, []byte("Maya"))) || (mind == "atlas" && bytes.Contains(data, []byte("car"))) {
			t.Fatalf("%s persisted a transcript or unshared fact", mind)
		}
	}

	// New store, no dialogue context, and a different visitor. Only the
	// selected edge and Lumen's existing knowledge can supply the answer.
	h = testApp(t, dir, nil)
	b = browser{h, "lumen", "second"}
	b.turn(t, "Where are they now?", "clarify")
	got := b.turn(t, "Where are my keys?", "where")
	ev := got.Reply.Evidence
	if got.Model != keys.Model || len(got.Facts) != 2 || len(ev) != 2 ||
		ev[0].Proof != receipt.Root || ev[0].From != "atlas" || ev[0].Edge != keys.Facts[0].Edge ||
		ev[1].Subject != "blue bag" || ev[1].Object != "car" || ev[1].From != "" ||
		!strings.Contains(got.Reply.Answer, "car") {
		t.Fatalf("missing cross-mind evidence after restart: %+v", got.Reply)
	}
	b.turn(t, "Who is my sister?", "unknown")
	b.do(t, "teach", "", ev[0].ID, 409) // no forwarding imported memories
	b.do(t, "remove", "", ev[0].ID, 200)
	b.turn(t, "Where are they now?", "clarify")
	b.do(t, "remove", "", ev[0].ID, 409)
	h = testApp(t, dir, nil)
	b.Handler = h
	a.Handler = h
	if p := b.turn(t, "Where are my keys?", "unknown"); len(p.Facts) != 1 {
		t.Fatal("removal changed an unrelated memory")
	}
	a.turn(t, "Where are my keys?", "where")
	a.turn(t, "Who is my sister?", "who")
}

func TestRevisionAndRemoval(t *testing.T) {
	dir := t.TempDir()
	a := browser{testApp(t, dir, nil), "atlas", "speaker"}
	initial := a.turn(t, "The blue bag is in the car.", "save").Facts[0]
	changed := a.turn(t, "I moved the blue bag to the garage.", "save").Facts[0]
	a.do(t, "teach", "", initial.ID, 409)
	a.do(t, "remove", "", initial.ID, 409)
	a.do(t, "new", "", 0, 200)
	a.turn(t, "Where is it?", "clarify")
	if got := a.turn(t, "Where is the blue bag?", "where"); len(got.Reply.Evidence) != 1 || got.Reply.Evidence[0].Object != "garage" {
		t.Fatal("new conversation lost the corrected fact")
	}
	a.do(t, "remove", "", changed.ID, 200)
	a.Handler = testApp(t, dir, nil)
	a.turn(t, "Where was the blue bag before?", "unknown")
}

type preferenceDecoder struct{ calls int }

func (d *preferenceDecoder) Ask(m []chat.Message) (string, error) {
	d.calls++
	if len(m) != 2 || m[0].Role != "system" || m[1].Role != "user" || m[1].Content != "My favorite color is vermilion" {
		return "I don't know.", nil
	}
	return `["you","favorite color","vermilion"]`, nil
}

func TestPreferenceNeedsSameSessionConfirmation(t *testing.T) {
	dir := t.TempDir()
	mock := &preferenceDecoder{}
	h := testApp(t, dir, mock)
	a := browser{h, "atlas", "first"}
	other := browser{h, "atlas", "second"}
	p := a.turn(t, "My favorite color is vermilion", "confirm")
	if len(p.Facts) != 0 || mock.calls != 1 || !strings.Contains(p.Reply.Answer, "vermilion") {
		t.Fatal("expected exactly one uncommitted proposal")
	}
	if len(other.do(t, "turn", "Yes.", 0, 200).Facts) != 0 {
		t.Fatal("another session confirmed the pending proposal")
	}
	a.turn(t, "Yes.", "save")
	// No decoder is present after restart. Recall must cite the saved record.
	other.Handler = testApp(t, dir, nil)
	found := other.turn(t, "What is my favorite color?", "what")
	if len(found.Reply.Evidence) != 1 || found.Reply.Evidence[0].Object != "vermilion" ||
		!strings.Contains(found.Reply.Answer, "vermilion") {
		t.Fatalf("missing personal preference: %+v", found.Reply)
	}
}

func TestFailedWriteCannotPublish(t *testing.T) {
	dir := t.TempDir()
	h := testApp(t, dir, nil)
	a, b := browser{h, "atlas", "first"}, browser{h, "lumen", "first"}
	key := a.turn(t, "My keys are in the blue bag.", "save").Facts[0]
	// Block rename even when the tests run as a privileged account.
	if err := os.Mkdir(filepath.Join(dir, "lumen.json"), 0700); err != nil {
		t.Fatal(err)
	}
	b.do(t, "turn", "I left the blue bag in the car.", 0, 500)
	a.do(t, "teach", "", key.ID, 500)
	if p := b.do(t, "state", "", 0, 200); len(p.Facts) != 0 {
		t.Fatal("failed write leaked into the live graph")
	}
	if matches, err := filepath.Glob(filepath.Join(dir, ".writing-*")); err != nil || len(matches) != 0 {
		t.Fatal("failed write left a staging file")
	}
	a.turn(t, "Where are my keys?", "where")
}

func TestLocalOnlyAndInputBounds(t *testing.T) {
	h := testApp(t, t.TempDir(), nil)
	const origin = "http://" + testHost
	const valid = `{"mind":"atlas","session":"first","action":"turn","text":"My keys are in the blue bag."}`
	for _, tc := range []struct {
		path, host, origin, marker, body string
		status                           int
	}{
		{"/api", "localhost:8178", origin, "1", valid, 403},
		{"/api", testHost, "http://localhost:8178", "1", valid, 403},
		{"/api", testHost, origin, "", valid, 403},
		{"/api", testHost, origin, "1", valid + "{}", 400},
		{"/api", testHost, origin, "1", strings.TrimSuffix(valid, "}") + `,"extra":true}`, 400},
		{"/api", testHost, origin, "1", strings.Repeat(" ", 8192) + valid, 400},
		{"/listen", testHost, origin, "1", strings.Repeat("a", 641), 400},
		{"/speak", testHost, origin, "1", `{"mind":"unlisted","text":"hello"}`, 400},
	} {
		w := post(h, tc.path, tc.host, tc.origin, tc.marker, tc.body)
		if w.Code != tc.status || w.Header().Get("Cache-Control") != "no-store" || bytes.Contains(w.Body.Bytes(), []byte("blue bag")) {
			t.Fatalf("%s returned %d, expected private error %d", tc.path, w.Code, tc.status)
		}
	}
	a := browser{h, "atlas", "first"}
	a.do(t, "turn", strings.Repeat("a", 1025), 0, 409)
	a.do(t, "teach", "", 123, 409)
	if p := a.do(t, "state", "", 0, 200); len(p.Facts) != 0 {
		t.Fatal("rejected requests mutated memory")
	}
}
