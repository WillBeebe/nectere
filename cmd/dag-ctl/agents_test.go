package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func setTestRuntimeForServer(t *testing.T, ts *httptest.Server, token string) {
	t.Helper()
	rt := runtimeForTestServer(t, ts, token)
	rt.Host = "test"
	raw, err := json.Marshal(rt)
	if err != nil {
		t.Fatalf("marshal runtime: %v", err)
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write runtime file: %v", err)
	}
	t.Setenv("NECTERE_RUNTIME_FILE", path)
}

func TestAgentsCLIGetSearchJSONAndSanitization(t *testing.T) {
	const sidecarToken = "super-secret-sidecar-token-9911"
	const leakedPrompt = "RAW-SYSTEM-PROMPT-DO-NOT-PRINT"
	const leakedCommand = "RAW-EXEC-COMMAND-SECRET"

	var getCalls atomic.Int32
	var writeCalls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != sidecarToken {
			t.Errorf("unexpected sidecar token %q", r.Header.Get("X-Sidecar-Token"))
			http.Error(w, "unauthorized raw secret body", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet {
			writeCalls.Add(1)
			http.Error(w, "unexpected write", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/api/agents/inventory" || r.URL.RawQuery != "" {
			t.Errorf("unexpected path %q query %q", r.URL.Path, r.URL.RawQuery)
			http.NotFound(w, r)
			return
		}
		getCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{
			"version": "v1-1234567890abcdef",
			"credentials": %q,
			"profiles": [
				{
					"id": "nexum-worker",
					"label": "Nexum Worker",
					"role": "worker",
					"status": "core",
					"purpose": "Default implementation worker",
					"limits": "Obeys task path leases",
					"source_version": "0.4.0",
					"host_file": "agents/nexum-worker.md",
					"default": true,
					"present": true,
					"available": true,
					"trusted": true,
					"prompt": %q
				},
				{
					"id": "accord-stage-architect",
					"label": "Accord Stage Architect",
					"role": "worker",
					"status": "specialist",
					"purpose": "Design formal vote stages and ballots",
					"limits": "Advisory design only",
					"fallback": "nexum-worker",
					"source_version": "0.4.0",
					"host_file": "agents/accord-stage-architect.md",
					"present": true,
					"available": true,
					"trusted": true,
					"quota_class": "complex",
					"read_only": true,
					"capability_tags": ["accord", "governance"],
					"signals": ["formal_vote"]
				},
				{
					"id": "external-ci-incident-responder",
					"label": "External CI Incident Responder",
					"role": "worker",
					"status": "specialist",
					"purpose": "Triage external CI failures",
					"limits": "Requires exec consent",
					"manual_reason": "Verify signed extension pin before use",
					"source_version": "0.4.0",
					"host_file": "agents/external-ci-incident-responder/agent.json",
					"present": true,
					"available": false,
					"trusted": false,
					"signed_extension": true,
					"executable": true,
					"command_spec": %q
				}
			]
		}`, sidecarToken, leakedPrompt, leakedCommand)
	}))
	defer ts.Close()
	setTestRuntimeForServer(t, ts, sidecarToken)

	// Default human text output.
	var out bytes.Buffer
	if err := cmdAgents(nil, &out); err != nil {
		t.Fatalf("cmdAgents default failed: %v", err)
	}
	if got := out.String(); !strings.Contains(got, "nexum-worker (available)") || !strings.Contains(got, "2 other profiles") ||
		!strings.Contains(got, "--search") || strings.Contains(got, "accord-stage-architect") || strings.Contains(got, sidecarToken) {
		t.Fatalf("expected compact defaults and discovery hint, got %s", got)
	}
	out.Reset()
	if err := cmdAgents([]string{"--all"}, &out); err != nil {
		t.Fatalf("cmdAgents --all failed: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"Agent inventory (version v1-1234567890abcdef): 3 profiles (2 available, 1 default)",
		"nexum-worker (Nexum Worker) [role=worker availability=available status=core default]",
		"accord-stage-architect (Accord Stage Architect) [role=worker availability=available status=specialist read-only]",
		"tags: accord, governance",
		"signals: formal_vote",
		"external-ci-incident-responder (External CI Incident Responder) [role=worker availability=unavailable status=specialist executable signed-extension]",
		"present=yes | trusted=no",
		"manual_note: Verify signed extension pin before use",
		"Availability is display metadata only",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("agents output missing %q:\n%s", want, text)
		}
	}
	for _, forbidden := range []string{sidecarToken, leakedPrompt, leakedCommand, `"credentials"`} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("agents output leaked %q:\n%s", forbidden, text)
		}
	}

	// Case-insensitive --search filtering on signal/tag/purpose.
	out.Reset()
	if err := cmdAgents([]string{"--search", "FORMAL_VOTE"}, &out); err != nil {
		t.Fatalf("cmdAgents --search failed: %v", err)
	}
	searchText := out.String()
	if !strings.Contains(searchText, `search="FORMAL_VOTE"): 1 of 3 profiles (1 available)`) ||
		!strings.Contains(searchText, "accord-stage-architect") ||
		strings.Contains(searchText, "nexum-worker (") {
		t.Fatalf("unexpected search output:\n%s", searchText)
	}

	// --search with no matches.
	out.Reset()
	if err := cmdAgents([]string{"--search=no-such-profile"}, &out); err != nil {
		t.Fatalf("cmdAgents empty search failed: %v", err)
	}
	if !strings.Contains(out.String(), "0 of 3 profiles") || !strings.Contains(out.String(), "No matching agent profiles.") {
		t.Fatalf("unexpected zero-match output:\n%s", out.String())
	}

	// --json with --search returns sanitized typed JSON (strips unknown wire fields).
	out.Reset()
	if err := cmdAgents([]string{"--json", "--search", "external"}, &out); err != nil {
		t.Fatalf("cmdAgents --json --search failed: %v", err)
	}
	jsonText := out.String()
	for _, forbidden := range []string{sidecarToken, leakedPrompt, leakedCommand, `"credentials"`, `"prompt"`, `"command_spec"`} {
		if strings.Contains(jsonText, forbidden) {
			t.Fatalf("agents --json leaked %q:\n%s", forbidden, jsonText)
		}
	}
	var decoded struct {
		Version  string               `json:"version"`
		Profiles []swarm.AgentProfile `json:"profiles"`
	}
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode agents --json: %v\n%s", err, jsonText)
	}
	if decoded.Version != "v1-1234567890abcdef" || len(decoded.Profiles) != 1 || decoded.Profiles[0].ID != "external-ci-incident-responder" {
		t.Fatalf("unexpected decoded inventory: %+v", decoded)
	}

	if writeCalls.Load() != 0 {
		t.Fatalf("agents command must be read-only, saw %d write calls", writeCalls.Load())
	}
	if getCalls.Load() != 5 {
		t.Fatalf("expected 5 GET calls, got %d", getCalls.Load())
	}
}

func TestAgentsCLIParsingAndLegacyUnavailableErrors(t *testing.T) {
	const sidecarToken = "agents-err-token-7788"
	const rawSensitiveBody = "Bearer LEAKED-CREDENTIAL-BODY stacktrace=/private/secret"

	// Argument parsing errors never make HTTP requests.
	t.Setenv("NECTERE_RUNTIME_FILE", filepath.Join(t.TempDir(), "missing-runtime.json"))
	for _, args := range [][]string{
		{"unexpected-positional"},
		{"--unknown-flag"},
	} {
		var out bytes.Buffer
		err := cmdAgents(args, &out)
		if err == nil {
			t.Fatalf("expected error for args %v", args)
		}
		if !strings.Contains(err.Error(), "usage: dag-ctl agents") {
			t.Fatalf("expected usage in error for %v, got %v", args, err)
		}
	}

	// --help prints usage and returns flag.ErrHelp.
	var helpBuf bytes.Buffer
	if err := cmdAgents([]string{"--help"}, &helpBuf); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	if !strings.Contains(helpBuf.String(), "usage: dag-ctl agents") {
		t.Fatalf("missing usage on --help: %q", helpBuf.String())
	}

	// Missing / unreachable sidecar: point NECTERE_RUNTIME_FILE to a closed loopback listener
	// so DiscoverRuntime stays hermetic and never falls back to a live host daemon.
	closedTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	setTestRuntimeForServer(t, closedTS, sidecarToken)
	closedTS.Close()
	var out bytes.Buffer
	err := cmdAgents(nil, &out)
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "unable to reach local nectere sidecar") {
		t.Fatalf("expected unreachable sidecar error, got %v", err)
	}
	if strings.Contains(err.Error(), sidecarToken) {
		t.Fatalf("unreachable sidecar error leaked token: %v", err)
	}

	// Legacy and unavailable server responses never leak raw bodies or tokens.
	cases := []struct {
		name       string
		status     int
		body       string
		location   string
		wantSubstr string
	}{
		{name: "legacy_404", status: http.StatusNotFound, body: rawSensitiveBody, wantSubstr: "not supported on this sidecar (HTTP 404)"},
		{name: "legacy_405", status: http.StatusMethodNotAllowed, body: rawSensitiveBody, wantSubstr: "not supported on this sidecar (HTTP 405)"},
		{name: "forbidden_403", status: http.StatusForbidden, body: rawSensitiveBody, wantSubstr: "requires operator access (HTTP 403)"},
		{name: "unavailable_503", status: http.StatusServiceUnavailable, body: rawSensitiveBody, wantSubstr: "currently unavailable on this sidecar (HTTP 503)"},
		{name: "server_500", status: http.StatusInternalServerError, body: rawSensitiveBody, wantSubstr: "request failed (HTTP 500)"},
		{name: "redirect_blocked", status: http.StatusFound, location: "http://127.0.0.1:1/steal", body: rawSensitiveBody, wantSubstr: "HTTP 302"},
		{name: "legacy_descriptor_shape", status: http.StatusOK, body: `{"agents":[{"name":"nexum-worker","prompt":"` + rawSensitiveBody + `"}]}`, wantSubstr: "legacy or unsupported response"},
		{name: "invalid_json", status: http.StatusOK, body: `<html>` + rawSensitiveBody + `</html>`, wantSubstr: "invalid agent inventory response"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.location != "" {
					w.Header().Set("Location", tc.location)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ts.Close()
			setTestRuntimeForServer(t, ts, sidecarToken)

			var buf bytes.Buffer
			err := cmdAgents(nil, &buf)
			if err == nil {
				t.Fatalf("expected error for %s, output=%q", tc.name, buf.String())
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("error %q missing %q", err.Error(), tc.wantSubstr)
			}
			combined := err.Error() + "\n" + buf.String()
			for _, forbidden := range []string{sidecarToken, rawSensitiveBody, "LEAKED-CREDENTIAL-BODY", "/private/secret"} {
				if strings.Contains(combined, forbidden) {
					t.Fatalf("%s leaked sensitive string %q in %q", tc.name, forbidden, combined)
				}
			}
		})
	}
}

func TestSwarmRoutingReadOnlyRenderingAndDecline(t *testing.T) {
	const sidecarToken = "routing-sidecar-secret-4422"
	const leakedBodySecret = "PRIVATE-WIRE-SECRET-TOKEN"

	var getCalls atomic.Int32
	var postCalls atomic.Int32
	var declined atomic.Bool
	var lastDeclineID atomic.Value

	workMS := int64(1450)
	now := time.Date(2026, 12, 15, 3, 0, 0, 0, time.UTC)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != sidecarToken {
			http.Error(w, "bad token "+leakedBodySecret, http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/swarms/swm-demo/routing":
			getCalls.Add(1)
		case r.Method == http.MethodPost && r.URL.Path == "/api/swarms/swm-demo/routing/decline":
			postCalls.Add(1)
			var req struct {
				ID string `json:"id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
				http.Error(w, "bad request "+leakedBodySecret, http.StatusBadRequest)
				return
			}
			if req.ID != "dec-cand" {
				http.Error(w, "stale "+leakedBodySecret, http.StatusConflict)
				return
			}
			lastDeclineID.Store(req.ID)
			declined.Store(true)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.Error(w, leakedBodySecret, http.StatusNotFound)
			return
		}

		candDeclined := declined.Load()
		payload := map[string]any{
			"secret_extra": leakedBodySecret,
			"routing": map[string]any{
				"mode":     "suggest",
				"version":  "v1-abcdef0123456789",
				"total":    6,
				"dropped":  2,
				"raw_body": leakedBodySecret,
				"decisions": []map[string]any{
					{
						"task":        "audit_locked",
						"id":          "dec-block",
						"considered":  42,
						"eligible":    []string{},
						"exclusions":  map[string]int{"pinned": 41, "missing": 1},
						"reason_code": "missing",
						"reason":      "The named profile is ineligible (missing). Resolve the requirement before enrollment.",
						"blocker":     "The named profile is ineligible (missing). Resolve the requirement before enrollment.",
					},
					{
						"task":         "ci_triage",
						"id":           "dec-req",
						"considered":   42,
						"eligible":     []string{"external-ci-incident-responder"},
						"exclusions":   map[string]int{"pinned": 41},
						"suggested_id": "external-ci-incident-responder",
						"reason_code":  "required",
						"reason":       "The task requires this profile.",
					},
					{
						"task":         "locked_rule_check",
						"id":           "dec-locked",
						"considered":   42,
						"eligible":     []string{"constitutional-invariant-guardian"},
						"exclusions":   map[string]int{"pinned": 41},
						"suggested_id": "constitutional-invariant-guardian",
						"reason_code":  "locked_rules",
						"reason":       "A locked-rule audit requires an independent reviewer.",
					},
					{
						"task":         "draft_vote",
						"id":           "dec-cand",
						"considered":   42,
						"eligible":     []string{"accord-stage-architect"},
						"exclusions":   map[string]int{"manual_only": 35, "insufficient_evidence": 6},
						"suggested_id": "accord-stage-architect",
						"reason_code":  "formal_vote",
						"reason":       "A formal vote plan benefits from an accord stage architect.",
						"declined":     candDeclined,
					},
					{
						"task":        "fix_typo",
						"id":          "dec-ord",
						"considered":  42,
						"eligible":    []string{},
						"exclusions":  map[string]int{"manual_only": 35, "insufficient_evidence": 7},
						"reason_code": "ordinary",
						"reason":      "Keep the ordinary assignment.",
					},
					{
						"task":         "plan_release",
						"id":           "dec-decl",
						"considered":   42,
						"eligible":     []string{"cross-repo-conductor"},
						"exclusions":   map[string]int{"manual_only": 35, "insufficient_evidence": 6},
						"suggested_id": "cross-repo-conductor",
						"reason_code":  "multi_repo",
						"reason":       "Multiple repositories benefit from a cross-repo conductor.",
						"declined":     true,
					},
				},
				"observations": []map[string]any{
					{
						"id":             "obs-1",
						"run":            "runhash00001111",
						"task":           "9f8e7d6c5b4a3210",
						"generation":     1,
						"version":        "v1-abcdef0123456789",
						"mode":           "suggest",
						"considered":     42,
						"eligible":       []string{"accord-stage-architect"},
						"recommendation": "accord-stage-architect",
						"reason":         "formal_vote",
						"selected":       "accord-stage-architect",
						"source":         "assigned",
						"model":          "gemini-pro",
						"state":          "accepted",
						"claimed":        true,
						"reported":       true,
						"reviewed":       true,
						"work_ms":        workMS,
						"first_seen":     now,
						"updated":        now,
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer ts.Close()
	setTestRuntimeForServer(t, ts, sidecarToken)

	// 1) Read-only default inspection via cmdSwarmRouting AND cmdSwarm wiring.
	var out bytes.Buffer
	if err := cmdSwarmRouting([]string{"swm-demo"}, &out); err != nil {
		t.Fatalf("cmdSwarmRouting read-only failed: %v", err)
	}
	if getCalls.Load() != 1 || postCalls.Load() != 0 {
		t.Fatalf("expected 1 GET and 0 POST on default call, got GET=%d POST=%d", getCalls.Load(), postCalls.Load())
	}
	text := out.String()
	for _, want := range []string{
		"Swarm routing: swm-demo | mode=suggest | inventory=v1-abcdef0123456789 | decisions=6/6 | observations=1 | dropped=2",
		"Summary: blockers=1 explicit_requirements=2 candidates=2 declined=1 observed=1",
		"Blockers (1):",
		"task=audit_locked | id=dec-block | reason=missing",
		"blocker: The named profile is ineligible (missing).",
		"candidates: 42 considered | eligible: none",
		"exclusions: missing=1, pinned=41",
		"Explicit requirements (2):",
		"task=ci_triage | profile=external-ci-incident-responder | id=dec-req | reason=required",
		"task=locked_rule_check | profile=constitutional-invariant-guardian | id=dec-locked | reason=locked_rules",
		"Candidates (2):",
		"task=draft_vote | candidate=accord-stage-architect | id=dec-cand | reason=formal_vote",
		"candidates: 42 considered | eligible: accord-stage-architect",
		"decline: dag-ctl swarm routing swm-demo --decline dec-cand",
		"task=fix_typo | candidate=none (ordinary) | id=dec-ord | reason=ordinary",
		"Declined (1):",
		"task=plan_release | declined_candidate=cross-repo-conductor | id=dec-decl | reason=multi_repo",
		"Observed (1):",
		"id=obs-1 | task_hash=9f8e7d6c5b4a | gen=1 | state=accepted | reason=formal_vote",
		"recommended: accord-stage-architect | selected: accord-stage-architect (assigned) | model: gemini-pro | work_ms: 1450 | flags: claimed, reported, reviewed",
		"Note: Observed records are local history",
		"Dropped or evicted observations: 2",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("routing output missing %q:\n%s", want, text)
		}
	}
	for _, forbidden := range []string{sidecarToken, leakedBodySecret} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("routing text output leaked %q:\n%s", forbidden, text)
		}
	}

	// Verify cmdSwarm("routing", ...) dispatch works and stays read-only.
	roViaCmdSwarm := captureStdout(t, func() {
		cmdSwarm([]string{"routing", "--json", "swm-demo"})
	})
	if postCalls.Load() != 0 || getCalls.Load() != 2 {
		t.Fatalf("cmdSwarm routing --json should be read-only, got GET=%d POST=%d", getCalls.Load(), postCalls.Load())
	}
	for _, forbidden := range []string{sidecarToken, leakedBodySecret, `"secret_extra"`, `"raw_body"`} {
		if strings.Contains(roViaCmdSwarm, forbidden) {
			t.Fatalf("routing --json leaked %q:\n%s", forbidden, roViaCmdSwarm)
		}
	}
	var env routingEnvelopeCLI
	if err := json.Unmarshal([]byte(roViaCmdSwarm), &env); err != nil || env.Routing == nil || len(env.Routing.Decisions) != 6 {
		t.Fatalf("bad routing JSON: err=%v out=%s", err, roViaCmdSwarm)
	}

	// 2) Explicit --decline sends POST .../routing/decline and renders confirmation + Declined section.
	out.Reset()
	if err := cmdSwarmRouting([]string{"--decline", "dec-cand", "swm-demo"}, &out); err != nil {
		t.Fatalf("cmdSwarmRouting --decline failed: %v", err)
	}
	if postCalls.Load() != 1 || lastDeclineID.Load() != "dec-cand" {
		t.Fatalf("expected 1 POST with id=dec-cand, got POST=%d id=%v", postCalls.Load(), lastDeclineID.Load())
	}
	declineText := out.String()
	for _, want := range []string{
		"Declined routing decision dec-cand for swarm swm-demo.",
		"Summary: blockers=1 explicit_requirements=2 candidates=1 declined=2 observed=1",
		"Declined (2):",
		"task=draft_vote | declined_candidate=accord-stage-architect | id=dec-cand | reason=formal_vote",
	} {
		if !strings.Contains(declineText, want) {
			t.Fatalf("decline output missing %q:\n%s", want, declineText)
		}
	}
	if strings.Contains(declineText, "--decline dec-cand") {
		t.Fatalf("already-declined decision should not show decline hint:\n%s", declineText)
	}

	// 3) --decline with --json supports flags after swarm ID as well.
	out.Reset()
	if err := cmdSwarmRouting([]string{"swm-demo", "--decline=dec-cand", "--json"}, &out); err != nil {
		t.Fatalf("cmdSwarmRouting --decline --json failed: %v", err)
	}
	if postCalls.Load() != 2 {
		t.Fatalf("expected 2nd POST call, got %d", postCalls.Load())
	}
	var declEnv routingEnvelopeCLI
	if err := json.Unmarshal(out.Bytes(), &declEnv); err != nil || declEnv.Routing == nil {
		t.Fatalf("decode decline --json: %v\n%s", err, out.String())
	}
	foundDeclined := false
	for _, d := range declEnv.Routing.Decisions {
		if d.ID == "dec-cand" && d.Declined {
			foundDeclined = true
		}
	}
	if !foundDeclined {
		t.Fatalf("expected dec-cand declined=true in JSON: %+v", declEnv.Routing.Decisions)
	}
}

func TestSwarmRoutingObserveModeExplicitRequirementAndEmpty(t *testing.T) {
	const sidecarToken = "routing-observe-secret-5500"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/swarms/swm-observe/routing":
			_, _ = io.WriteString(w, `{
				"routing": {
					"mode": "observe",
					"version": "v1-obs",
					"total": 2,
					"decisions": [
						{
							"task": "named_review",
							"id": "dec-exp",
							"considered": 42,
							"eligible": ["nexum-verifier"],
							"suggested_id": "nexum-verifier",
							"reason_code": "explicit",
							"reason": "The coordinator named this profile."
						},
						{
							"task": "vote_plan",
							"id": "dec-obs-cand",
							"considered": 42,
							"eligible": ["accord-stage-architect"],
							"suggested_id": "accord-stage-architect",
							"reason_code": "formal_vote",
							"reason": "Formal vote stage candidate."
						}
					]
				}
			}`)
		case "/api/swarms/swm-empty/routing":
			_, _ = io.WriteString(w, `{"routing":{"mode":"observe","version":"v1-obs","total":0,"decisions":[]}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()
	setTestRuntimeForServer(t, ts, sidecarToken)

	var out bytes.Buffer
	if err := cmdSwarmRouting([]string{"swm-observe"}, &out); err != nil {
		t.Fatalf("observe routing failed: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"Summary: blockers=0 explicit_requirements=1 candidates=1 declined=0 observed=0",
		"Explicit requirements (1):",
		"task=named_review | profile=nexum-verifier | id=dec-exp | reason=explicit",
		"Candidates (1):",
		"task=vote_plan | candidate=accord-stage-architect | id=dec-obs-cand | reason=formal_vote",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("observe output missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "--decline dec-obs-cand") {
		t.Fatalf("observe mode should not advertise --decline hint:\n%s", text)
	}

	out.Reset()
	if err := cmdSwarmRouting([]string{"swm-empty"}, &out); err != nil {
		t.Fatalf("empty routing failed: %v", err)
	}
	if !strings.Contains(out.String(), "No open routing decisions or observed records for this swarm.") {
		t.Fatalf("unexpected empty output:\n%s", out.String())
	}
}

func TestSwarmRoutingModeOffParsingAndLegacyErrors(t *testing.T) {
	const sidecarToken = "routing-off-secret-3311"
	const rawSensitiveBody = "Bearer SENSITIVE-SERVER-ERROR-BODY"

	// Parsing validation errors must happen before any HTTP call.
	var requests atomic.Int32
	tsGuard := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer tsGuard.Close()
	setTestRuntimeForServer(t, tsGuard, sidecarToken)

	parseErrCases := []struct {
		args       []string
		wantSubstr string
	}{
		{args: nil, wantSubstr: "usage: dag-ctl swarm routing"},
		{args: []string{"--json"}, wantSubstr: "usage: dag-ctl swarm routing"},
		{args: []string{"--decline", "dec-1"}, wantSubstr: "usage: dag-ctl swarm routing"},
		{args: []string{"swm-1", "extra-arg"}, wantSubstr: "usage: dag-ctl swarm routing"},
		{args: []string{"swm-1", "--unknown"}, wantSubstr: "usage: dag-ctl swarm routing"},
		{args: []string{"swm-1", "--decline"}, wantSubstr: "usage: dag-ctl swarm routing"},
		{args: []string{"swm-1", "--decline", ""}, wantSubstr: "--decline requires a non-empty decision ID"},
		{args: []string{"swm-1", "--decline=   "}, wantSubstr: "--decline requires a non-empty decision ID"},
	}
	for _, tc := range parseErrCases {
		var buf bytes.Buffer
		err := cmdSwarmRouting(tc.args, &buf)
		if err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
			t.Fatalf("args %v: got err=%v, want substr %q", tc.args, err, tc.wantSubstr)
		}
	}
	if requests.Load() != 0 {
		t.Fatalf("parse validation should not hit sidecar, got %d requests", requests.Load())
	}

	// --help prints usage and returns flag.ErrHelp without HTTP calls.
	var helpBuf bytes.Buffer
	if err := cmdSwarmRouting([]string{"--help"}, &helpBuf); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	if !strings.Contains(helpBuf.String(), "usage: dag-ctl swarm routing") || requests.Load() != 0 {
		t.Fatalf("unexpected --help behavior: out=%q requests=%d", helpBuf.String(), requests.Load())
	}

	// Mode off returns {"routing": null} cleanly in both text and JSON.
	tsOff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/swarms/swm-off/routing" {
			t.Errorf("unexpected off request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"routing": null}`)
	}))
	defer tsOff.Close()
	setTestRuntimeForServer(t, tsOff, sidecarToken)

	var offBuf bytes.Buffer
	if err := cmdSwarmRouting([]string{"swm-off"}, &offBuf); err != nil {
		t.Fatalf("mode=off text failed: %v", err)
	}
	if !strings.Contains(offBuf.String(), "Swarm routing: swm-off | mode=off") {
		t.Fatalf("unexpected mode=off output: %q", offBuf.String())
	}
	offBuf.Reset()
	if err := cmdSwarmRouting([]string{"swm-off", "--json"}, &offBuf); err != nil {
		t.Fatalf("mode=off json failed: %v", err)
	}
	if strings.TrimSpace(offBuf.String()) != "{\n  \"routing\": null\n}" {
		t.Fatalf("unexpected mode=off json: %q", offBuf.String())
	}

	// Legacy, conflict, forbidden, and unavailable responses never leak raw bodies or tokens.
	errCases := []struct {
		name       string
		args       []string
		status     int
		body       string
		wantSubstr string
	}{
		{name: "legacy_404", args: []string{"swm-1"}, status: http.StatusNotFound, body: rawSensitiveBody, wantSubstr: "HTTP 404"},
		{name: "legacy_405", args: []string{"swm-1"}, status: http.StatusMethodNotAllowed, body: rawSensitiveBody, wantSubstr: "not supported on this sidecar (HTTP 405)"},
		{name: "forbidden_403", args: []string{"swm-1"}, status: http.StatusForbidden, body: rawSensitiveBody, wantSubstr: "requires operator access (HTTP 403)"},
		{name: "unavailable_503", args: []string{"swm-1"}, status: http.StatusServiceUnavailable, body: rawSensitiveBody, wantSubstr: "unavailable on this sidecar (HTTP 503)"},
		{name: "decline_conflict_409", args: []string{"swm-1", "--decline", "dec-stale"}, status: http.StatusConflict, body: rawSensitiveBody, wantSubstr: "could not be declined (HTTP 409)"},
		{name: "decline_bad_request_400", args: []string{"swm-1", "--decline", "dec-bad"}, status: http.StatusBadRequest, body: rawSensitiveBody, wantSubstr: "invalid routing decline request"},
		{name: "legacy_empty_object", args: []string{"swm-1"}, status: http.StatusOK, body: `{"status":"ok","raw":"` + rawSensitiveBody + `"}`, wantSubstr: "legacy or unsupported response"},
		{name: "invalid_json", args: []string{"swm-1"}, status: http.StatusOK, body: `not-json ` + rawSensitiveBody, wantSubstr: "invalid swarm routing response"},
		{name: "invalid_routing_payload", args: []string{"swm-1"}, status: http.StatusOK, body: `{"routing":"` + rawSensitiveBody + `"}`, wantSubstr: "invalid swarm routing payload"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ts.Close()
			setTestRuntimeForServer(t, ts, sidecarToken)

			var buf bytes.Buffer
			err := cmdSwarmRouting(tc.args, &buf)
			if err == nil {
				t.Fatalf("expected error for %s, got output %q", tc.name, buf.String())
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("%s: error %q missing %q", tc.name, err.Error(), tc.wantSubstr)
			}
			combined := err.Error() + "\n" + buf.String()
			for _, forbidden := range []string{sidecarToken, rawSensitiveBody, "SENSITIVE-SERVER-ERROR-BODY"} {
				if strings.Contains(combined, forbidden) {
					t.Fatalf("%s leaked %q in %q", tc.name, forbidden, combined)
				}
			}
		})
	}
}
