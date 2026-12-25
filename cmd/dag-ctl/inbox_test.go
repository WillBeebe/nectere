package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestInboxCLI_ListShowAnswerAndErrors(t *testing.T) {
	var lastMethod, lastRawPath, lastQuery, lastToken string
	var lastBody map[string]any
	mode := "ok"

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastRawPath = r.URL.EscapedPath()
		lastQuery = r.URL.RawQuery
		lastToken = r.Header.Get("X-Sidecar-Token")
		lastBody = nil
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&lastBody)
		}
		w.Header().Set("Content-Type", "application/json")
		switch mode {
		case "409":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":            "revision mismatch",
				"conflict":         true,
				"current_revision": "rev-2",
				"current_status":   "answered",
			})
		case "404":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "question not found"})
		case "400":
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "bad status"})
		case "list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"count": 1,
				"questions": []map[string]any{
					{"question_id": "q-1", "swarm_id": "swm-1", "status": "unresolved", "revision": "rev-1", "summary": "Proceed?"},
				},
			})
		case "show":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"question": map[string]any{
					"question_id": "q/1", "swarm_id": "swm-1", "swarm_title": "Demo", "status": "unresolved", "revision": "rev-1", "source": "memoria_handoff", "summary": "Proceed?",
				},
			})
		case "answer":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"question": map[string]any{
					"question_id": "q/1", "swarm_id": "swm-1", "status": "answered", "revision": "rev-2", "answered_by": "operator",
				},
			})
		}
	}))
	defer ts.Close()

	deps := inboxDeps{baseURL: ts.URL, token: "cli-secret", client: ts.Client()}

	// List text + query params.
	mode = "list"
	var out bytes.Buffer
	if err := runInboxWithDeps([]string{"list", "--swarm", "swm-1", "--status", "unresolved", "--include-answered"}, &out, deps); err != nil {
		t.Fatalf("list: %v", err)
	}
	if lastMethod != http.MethodGet || lastRawPath != "/api/inbox/questions" || lastToken != "cli-secret" {
		t.Fatalf("unexpected list request: %s %s tok=%q", lastMethod, lastRawPath, lastToken)
	}
	if !strings.Contains(lastQuery, "swarm_id=swm-1") || !strings.Contains(lastQuery, "status=unresolved") || !strings.Contains(lastQuery, "include_answered=true") {
		t.Fatalf("unexpected list query: %q", lastQuery)
	}
	if !strings.Contains(out.String(), "q-1") || !strings.Contains(out.String(), "Proceed?") {
		t.Fatalf("unexpected list text: %s", out.String())
	}

	// List JSON.
	out.Reset()
	if err := runInboxWithDeps([]string{"list", "--json"}, &out, deps); err != nil {
		t.Fatalf("list --json: %v", err)
	}
	if !strings.Contains(out.String(), `"question_id": "q-1"`) {
		t.Fatalf("unexpected list json: %s", out.String())
	}

	// Show with path-escaped ID and flag after positional arg.
	mode = "show"
	out.Reset()
	if err := runInboxWithDeps([]string{"show", "q/1", "--swarm", "swm-1"}, &out, deps); err != nil {
		t.Fatalf("show: %v", err)
	}
	if lastRawPath != "/api/inbox/questions/q%2F1" || lastQuery != "swarm_id=swm-1" {
		t.Fatalf("unexpected show path/query: %s ? %s", lastRawPath, lastQuery)
	}
	if !strings.Contains(out.String(), "Revision: rev-1") {
		t.Fatalf("unexpected show output: %s", out.String())
	}

	// Answer success.
	mode = "answer"
	out.Reset()
	if err := runInboxWithDeps([]string{"answer", "q/1", "--swarm", "swm-1", "--revision", "rev-1", "--answer", "yes"}, &out, deps); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if lastMethod != http.MethodPost || lastRawPath != "/api/inbox/questions/q%2F1/answer" {
		t.Fatalf("unexpected answer request: %s %s", lastMethod, lastRawPath)
	}
	if lastBody["expected_revision"] != "rev-1" || lastBody["answer"] != "yes" || lastBody["swarm_id"] != "swm-1" {
		t.Fatalf("unexpected answer body: %+v", lastBody)
	}
	if reqID, _ := lastBody["request_id"].(string); !strings.HasPrefix(reqID, "cli:") {
		t.Fatalf("expected auto-generated cli: request_id, got %q", reqID)
	}
	if !strings.Contains(out.String(), "status=answered") {
		t.Fatalf("unexpected answer output: %s", out.String())
	}

	// 409 conflict diagnostic.
	mode = "409"
	err := runInboxWithDeps([]string{"answer", "q/1", "--swarm", "swm-1", "--revision", "rev-1", "--answer", "yes"}, &out, deps)
	if err == nil || !strings.Contains(err.Error(), "409") || !strings.Contains(err.Error(), "rev-2") || !strings.Contains(err.Error(), "answered") {
		t.Fatalf("expected rich 409 conflict diagnostic, got: %v", err)
	}

	// 404 and 400 errors.
	mode = "404"
	if err := runInboxWithDeps([]string{"show", "missing"}, &out, deps); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected 404 error, got: %v", err)
	}
	mode = "400"
	if err := runInboxWithDeps([]string{"list", "--status", "nope"}, &out, deps); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("expected 400 error, got: %v", err)
	}

	// Local flag validation (no server call needed).
	for _, bad := range [][]string{
		{},
		{"bogus"},
		{"show"},
		{"answer"},
		{"answer", "q1", "--revision", "r1", "--answer", "ok"},
		{"answer", "q1", "--swarm", "s1", "--answer", "ok"},
		{"answer", "q1", "--swarm", "s1", "--revision", "r1"},
		{"answer", "q1", "--swarm", "s1", "--revision", "r1", "--status", "bogus"},
	} {
		if err := runInboxWithDeps(bad, &out, deps); err == nil {
			t.Fatalf("expected validation error for args %v", bad)
		}
	}
}
