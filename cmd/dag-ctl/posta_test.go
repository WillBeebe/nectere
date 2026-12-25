package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
)

// Tests against a real daemon are in integration/posta_test.go, because the
// daemon links SQLite and this package must not, even in tests.

func TestPostaCLIRefusesWorkersAndBadInput(t *testing.T) {
	called := false
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { called = true; _, _ = w.Write([]byte("{}")) }))
	defer ts.Close()
	deps := inboxDeps{client: ts.Client(), baseURL: ts.URL, token: "t"}
	run := func(args ...string) error {
		var out bytes.Buffer
		if args[0] == "posta" {
			return runPosta(args[1:], strings.NewReader(""), &out, deps)
		}
		return runInboxWithDeps(args, &out, deps)
	}
	for _, args := range [][]string{
		{"posta"}, {"posta", "nope"}, {"posta", "contacts", "nope"}, {"posta", "contacts", "refresh", "bob"}, {"posta", "contacts", "update", "bob", "--approve", "--disable"},
		{"posta", "invite", "bob"}, {"posta", "invite", "--summary", "x"}, {"posta", "outbox", "cancel", "x"}, {"posta", "outbox", "export", "x"},
		{"posta", "receive", "--exchange"}, {"posta", "receive", "--peer", "bob"}, {"posta", "sync", "extra"},
		{"invitations"}, {"invitations", "nope"}, {"invitations", "show"}, {"invitations", "decide", "x", "--decision", "decline"}, {"invitations", "decide", "x", "--revision", "1"},
	} {
		if err := run(args...); err == nil {
			t.Errorf("%v succeeded", args)
		}
	}
	if called {
		t.Error("bad input reached the daemon")
	}

	t.Setenv(execauth.EnvExecToken, "worker-token")
	for _, args := range [][]string{
		{"posta", "status"}, {"posta", "invite", "bob", "--work-ref", "a", "--action", "review", "--summary", "s"}, {"posta", "sync"},
		{"invitations", "open", "x"}, {"invitations", "decide", "x", "--decision", "decline", "--revision", "1"}, {"invitations", "continue", "x"},
	} {
		if err := run(args...); err == nil || !strings.Contains(err.Error(), "swarm worker") {
			t.Errorf("worker ran %v: %v", args, err)
		}
	}
	if called {
		t.Error("a worker request reached the daemon")
	}
}

func TestPostaReceiveDoesNotGuessWhenTheDaemonStopsAnswering(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = c.Close()
		}
	}))
	defer ts.Close()
	var out bytes.Buffer
	err := runPosta([]string{"receive"}, strings.NewReader("{}"), &out, inboxDeps{client: ts.Client(), baseURL: ts.URL})
	if err == nil || out.Len() != 0 {
		t.Fatalf("err = %v, output = %q", err, out.String())
	}
	off := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer off.Close()
	if err := runPosta([]string{"receive"}, strings.NewReader("{}"), &out, inboxDeps{client: off.Client(), baseURL: off.URL}); err != nil || !strings.Contains(out.String(), `"retry"`) {
		t.Fatalf("Posta off = %q, %v", out.String(), err)
	}
}

func TestHeldEnvelopesAreBounded(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	for i := range maxHeldEnvelopes {
		name := filepath.Join(dir, "e"+strings.Repeat("x", i%50)+"-"+time.Duration(i).String())
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if !full(dir, now) {
		t.Fatal("a full spool still accepts mail")
	}
	if full(dir, now.Add(heldEnvelopeAge+time.Minute)) {
		t.Fatal("old files count against new mail")
	}
}
