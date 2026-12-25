package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestInvitationsCLIRequests(t *testing.T) {
	type seen struct{ method, path, query string }
	var reqs []seen
	var body map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs = append(reqs, seen{r.Method, r.URL.EscapedPath(), r.URL.RawQuery})
		body = nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		_, _ = w.Write([]byte(`{"enabled":true,"invitations":[],"invitation":{"envelope_id":"e/1","revision":4,"state":"received","operation":{"operation_id":"op-1"}},"operation":{"operation_id":"op-1","state":"running"}}`))
	}))
	defer ts.Close()
	deps := inboxDeps{client: ts.Client(), baseURL: ts.URL, token: "t"}
	run := func(args ...string) string {
		t.Helper()
		reqs = nil
		var out bytes.Buffer
		if err := runInboxWithDeps(append([]string{"invitations"}, args...), &out, deps); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out.String()
	}

	run("list", "--contact", "bob", "--all")
	if len(reqs) != 1 || reqs[0] != (seen{"GET", "/api/inbox/invitations", "contact=bob&include_decided=true"}) {
		t.Fatalf("list = %v", reqs)
	}
	// show must never reach the endpoint that opens mail.
	run("show", "e/1")
	if len(reqs) != 1 || reqs[0] != (seen{"GET", "/api/inbox/invitations/e%2F1", ""}) {
		t.Fatalf("show = %v", reqs)
	}
	run("open", "e/1")
	if len(reqs) != 2 || reqs[1].path != "/api/inbox/invitations/e%2F1/open" || body["expected_revision"] != float64(4) || !strings.HasPrefix(body["request_id"].(string), "cli:") {
		t.Fatalf("open = %v %v", reqs, body)
	}
	run("decide", "e/1", "--decision", "decline", "--revision", "0", "--request-id", "mine")
	if len(reqs) != 1 || body["expected_revision"] != float64(0) || body["request_id"] != "mine" || body["reply"] != nil || body["operation"] != nil {
		t.Fatalf("decide = %v %v", reqs, body)
	}
	run("decide", "e/1", "--decision", "accept_offline", "--revision", "4", "--reply", "--workflow", "w", "--input-digests", "d", "--policy-revision", "p")
	if body["reply"] == nil || body["operation"].(map[string]any)["workflow_kind"] != "w" {
		t.Fatalf("accept = %v", body)
	}
	run("continue", "e/1", "--outcome", "failed")
	if len(reqs) != 2 || body["operation_id"] != "op-1" || body["outcome"] != "failed" {
		t.Fatalf("continue = %v %v", reqs, body)
	}

	var out bytes.Buffer
	if err := runInboxWithDeps([]string{"invitations", "--help"}, &out, deps); !errors.Is(err, flag.ErrHelp) || !strings.Contains(out.String(), "read metadata only") {
		t.Fatalf("help = %v %q", err, out.String())
	}
}

func TestInvitationsCLIShowsOffStateAndPlainErrors(t *testing.T) {
	status, reply := http.StatusOK, `{"enabled":false,"reason":"disabled"}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(reply))
	}))
	defer ts.Close()
	deps := inboxDeps{client: ts.Client(), baseURL: ts.URL}
	var out bytes.Buffer
	if err := runInboxWithDeps([]string{"invitations", "list"}, &out, deps); err != nil || !strings.Contains(out.String(), "Posta is not running (disabled)") {
		t.Fatalf("off = %q, %v", out.String(), err)
	}
	status, reply = http.StatusGone, `{"error":"this invitation has expired","code":"expired"}`
	if err := runInboxWithDeps([]string{"invitations", "show", "x"}, &out, deps); err == nil || err.Error() != "this invitation has expired" {
		t.Fatalf("error = %v", err)
	}
	status, reply = http.StatusBadGateway, "<html>"
	if err := runInboxWithDeps([]string{"invitations", "show", "x"}, &out, deps); err == nil || err.Error() != "the daemon answered HTTP 502" {
		t.Fatalf("error = %v", err)
	}
}

func TestSafeJSONKeepsItsMeaning(t *testing.T) {
	in := map[string]string{"a": "x\u009b31m\u202e\U000e0041\ny é 漢"}
	raw, _ := json.Marshal(in)
	var out bytes.Buffer
	writeSafeJSON(&out, raw)
	if strings.ContainsAny(out.String(), "\u009b\u202e\U000e0041") {
		t.Fatalf("unsafe output %q", out.String())
	}
	var back map[string]string
	if err := json.Unmarshal(out.Bytes(), &back); err != nil || back["a"] != in["a"] {
		t.Fatalf("round trip = %q, %v", back["a"], err)
	}
}
