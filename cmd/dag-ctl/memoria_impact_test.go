package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func loopbackPortFromServer(t *testing.T, ts *httptest.Server) int {
	t.Helper()
	_, portStr, err := net.SplitHostPort(ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("split listener addr %q: %v", ts.Listener.Addr().String(), err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port %q: %v", portStr, err)
	}
	return port
}

func TestMemoriaImpactCLI_FlagsArgsAndHelp(t *testing.T) {
	var out bytes.Buffer
	err := runMemoriaWithDeps([]string{"help"}, &out, defaultMemoriaDeps())
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help err = %v, want flag.ErrHelp", err)
	}
	if !strings.Contains(out.String(), "memoria metrics") || !strings.Contains(out.String(), "memoria impact") {
		t.Fatalf("help output missing metrics/impact: %q", out.String())
	}

	out.Reset()
	if err := runMemoriaWithDeps([]string{"bogus"}, &out, defaultMemoriaDeps()); err == nil || !strings.Contains(err.Error(), "impact") {
		t.Fatalf("bogus subcommand err = %v", err)
	}

	mainRaw, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(mainRaw), "memoria impact [--json]") {
		t.Fatal("main.go usage missing memoria impact [--json]")
	}

	loadCalled := false
	deps := memoriaDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			loadCalled = true
			return nil, errors.New("should not run")
		},
		newHTTPClient: defaultMemoriaDeps().newHTTPClient,
	}

	for _, args := range [][]string{
		{"impact", "--since", "24h"},
		{"impact", "--unknown-flag"},
		{"impact", "extra-arg"},
	} {
		out.Reset()
		err := runMemoriaWithDeps(args, &out, deps)
		if err == nil {
			t.Fatalf("args %v unexpectedly succeeded", args)
		}
		if loadCalled {
			t.Fatalf("args %v called loadRuntime before failing", args)
		}
	}

	out.Reset()
	err = runMemoriaWithDeps([]string{"impact", "--help"}, &out, deps)
	if !errors.Is(err, flag.ErrHelp) || loadCalled {
		t.Fatalf("impact --help err=%v loadCalled=%v", err, loadCalled)
	}
	if !strings.Contains(out.String(), "usage: dag-ctl memoria impact [--json]") {
		t.Fatalf("impact --help output = %q", out.String())
	}
}

func TestMemoriaImpactCLI_OfflineOldDaemonAuthAndRedirects(t *testing.T) {
	depsMissing := memoriaDeps{
		loadRuntime:   func() (*mcp.RuntimeInfo, error) { return nil, errors.New("no runtime.json") },
		newHTTPClient: defaultMemoriaDeps().newHTTPClient,
	}
	if err := runMemoriaWithDeps([]string{"impact"}, new(bytes.Buffer), depsMissing); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("offline err = %v, want unavailable", err)
	}

	redirectTargetHit := false
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectTargetHit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectTarget.Close()

	var statusToReturn int
	var bodyToReturn string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/memoria/impact" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		if statusToReturn == http.StatusFound {
			http.Redirect(w, r, redirectTarget.URL, http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusToReturn)
		_, _ = w.Write([]byte(bodyToReturn))
	}))
	defer ts.Close()
	port := loopbackPortFromServer(t, ts)
	deps := memoriaDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			return &mcp.RuntimeInfo{Port: port, Token: "tok"}, nil
		},
		newHTTPClient: defaultMemoriaDeps().newHTTPClient,
	}

	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "unwired 503", status: http.StatusServiceUnavailable, body: `{"error":"memoria impact unavailable"}`, want: "unavailable"},
		{name: "old daemon 404", status: http.StatusNotFound, body: `{"error":"not found"}`, want: "404"},
		{name: "unauthorized 401", status: http.StatusUnauthorized, body: `{"error":"unauthorized"}`, want: "unauthorized"},
		{name: "forbidden 403", status: http.StatusForbidden, body: `{"error":"forbidden"}`, want: "unauthorized"},
		{name: "redirect refused", status: http.StatusFound, body: "", want: "redirect"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			statusToReturn = tc.status
			bodyToReturn = tc.body
			redirectTargetHit = false
			err := runMemoriaWithDeps([]string{"impact"}, new(bytes.Buffer), deps)
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
			if redirectTargetHit {
				t.Fatal("HTTP client followed redirect when no-redirect policy was required")
			}
		})
	}
}

func TestMemoriaImpactCLI_MalformedPayloads(t *testing.T) {
	var payload string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	}))
	defer ts.Close()
	port := loopbackPortFromServer(t, ts)
	deps := memoriaDeps{
		loadRuntime:   func() (*mcp.RuntimeInfo, error) { return &mcp.RuntimeInfo{Port: port, Token: "tok"}, nil },
		newHTTPClient: defaultMemoriaDeps().newHTTPClient,
	}

	badPayloads := []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"html", "<!doctype html><html></html>"},
		{"array", "[]"},
		{"truncated", `{"schema":"memoria-impact-v1"`},
		{"wrong schema", `{"schema":"old-v0","coverage":"current_process","surfaces":[{"surface":"dispatch"}]}`},
		{"missing coverage", `{"schema":"memoria-impact-v1","surfaces":[{"surface":"dispatch"}]}`},
		{"empty surfaces", `{"schema":"memoria-impact-v1","coverage":"current_process","surfaces":[]}`},
		{"trailing json", `{"schema":"memoria-impact-v1","coverage":"current_process","surfaces":[{"surface":"dispatch"}]}{}`},
		{"bad changed_share >1", `{"schema":"memoria-impact-v1","coverage":"current_process","surfaces":[{"surface":"dispatch","changed_share":1.5}]}`},
		{"bad changed_share <0", `{"schema":"memoria-impact-v1","coverage":"current_process","surfaces":[{"surface":"dispatch","changed_share":-0.1}]}`},
	}

	for _, tc := range badPayloads {
		t.Run(tc.name, func(t *testing.T) {
			payload = tc.body
			if err := runMemoriaWithDeps([]string{"impact"}, new(bytes.Buffer), deps); err == nil {
				t.Fatalf("expected error for %s payload %q", tc.name, tc.body)
			}
		})
	}
}

func TestMemoriaImpactCLI_EmptyPartialPopulatedAndServerParity(t *testing.T) {
	const token = "cli-e2e-token"
	start := time.Unix(1700000000, 0).UTC()
	now := time.Unix(1700000300, 0).UTC()

	var imp *impact.Recorder
	var seenAuthHdr string
	var seenBearer string
	var seenQuery string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuthHdr = r.Header.Get("X-Sidecar-Token")
		seenBearer = r.Header.Get("Authorization")
		seenQuery = r.URL.RawQuery
		if r.URL.Path != "/api/memoria/impact" || r.Method != http.MethodGet {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if seenAuthHdr != token {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if imp == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"memoria impact unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(imp.Snapshot(now))
	}))
	defer ts.Close()
	port := loopbackPortFromServer(t, ts)
	deps := memoriaDeps{
		loadRuntime:   func() (*mcp.RuntimeInfo, error) { return &mcp.RuntimeInfo{Port: port, Token: token}, nil },
		newHTTPClient: defaultMemoriaDeps().newHTTPClient,
	}

	// 1. Unwired daemon returns 503.
	if err := runMemoriaWithDeps([]string{"impact"}, new(bytes.Buffer), deps); err == nil || !strings.Contains(err.Error(), "memoria impact unavailable") {
		t.Fatalf("unwired server err = %v", err)
	}
	if seenAuthHdr != token || seenBearer != "" || seenQuery != "" {
		t.Fatalf("unexpected request headers/query: token=%q bearer=%q query=%q", seenAuthHdr, seenBearer, seenQuery)
	}

	// 2. Empty recorder: changed_share must render as unavailable (never 0%), unknown distinct from same.
	imp = impact.New(start)

	var emptyText, emptyJSON bytes.Buffer
	if err := runMemoriaWithDeps([]string{"impact"}, &emptyText, deps); err != nil {
		t.Fatalf("empty text err: %v", err)
	}
	if err := runMemoriaWithDeps([]string{"impact", "--json"}, &emptyJSON, deps); err != nil {
		t.Fatalf("empty json err: %v", err)
	}
	if !strings.Contains(emptyText.String(), "since daemon start; not a success rate") {
		t.Fatalf("missing disclaimer in empty output:\n%s", emptyText.String())
	}
	if !strings.Contains(emptyText.String(), "changed_share=unavailable") {
		t.Fatalf("expected changed_share=unavailable on empty report:\n%s", emptyText.String())
	}
	if strings.Contains(emptyText.String(), "0.00%") {
		t.Fatalf("empty report must not render changed_share as 0%%:\n%s", emptyText.String())
	}

	// 3. Populated + partial (via invalid enum triggering Diagnostics & Complete=false): verify parity.
	imp.Record(impact.SurfaceDispatch, impact.DispositionChanged, impact.ReasonDifferent)
	imp.Record(impact.SurfaceDispatch, impact.DispositionSame, impact.ReasonNoEffect)
	imp.Record(impact.SurfaceDispatch, impact.DispositionSame, impact.ReasonNoEffect)
	imp.Record(impact.SurfaceDispatch, impact.DispositionUnknown, impact.ReasonUnavailable)
	imp.Record(impact.SurfaceDuration, impact.DispositionAbstained, impact.ReasonMissingPin)
	imp.Record(impact.SurfaceStartTaper, impact.DispositionSkipped, impact.ReasonOff)
	imp.Record(impact.SurfacePartner, impact.DispositionGuarded, impact.ReasonGuard)
	imp.Record(impact.Surface(99), impact.DispositionChanged, impact.ReasonDifferent)

	// Freeze report timestamps indirectly via JSON decode parity.
	var popText, popJSON bytes.Buffer
	if err := runMemoriaWithDeps([]string{"impact"}, &popText, deps); err != nil {
		t.Fatalf("populated text err: %v", err)
	}
	if err := runMemoriaWithDeps([]string{"impact", "--json"}, &popJSON, deps); err != nil {
		t.Fatalf("populated json err: %v", err)
	}

	var rep impact.Report
	if err := json.Unmarshal(popJSON.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal --json output: %v\n%s", err, popJSON.String())
	}
	_ = now
	if rep.Complete || rep.Diagnostics == nil || rep.Diagnostics.InvalidEnums != 1 {
		t.Fatalf("expected incomplete report with InvalidEnums=1, got %+v", rep)
	}
	txt := popText.String()
	for _, wantSubstr := range []string{
		"since daemon start; not a success rate",
		"complete=false",
		"invalid_enums=1",
		"[dispatch]",
		"[duration]",
		"[start_taper]",
		"[partner]",
		"same=2 changed=1 unknown=1 changed_share=33.33%",
		impact.ReasonDifferent.String() + "=1",
		impact.ReasonNoEffect.String() + "=2",
		impact.ReasonUnavailable.String() + "=1",
		impact.ReasonMissingPin.String() + "=1",
		impact.ReasonOff.String() + "=1",
		impact.ReasonGuard.String() + "=1",
	} {
		if !strings.Contains(txt, wantSubstr) {
			t.Fatalf("human output missing %q:\n%s", wantSubstr, txt)
		}
	}

	// Verify exact parity between parsed JSON totals/shares/reasons and human text.
	for _, s := range rep.Surfaces {
		wantCounts := fmt.Sprintf("evaluated=%d consulted=%d skipped=%d abstained=%d guarded=%d advice_only=%d",
			s.Evaluated, s.Consulted, s.Skipped, s.Abstained, s.Guarded, s.AdviceOnly)
		if !strings.Contains(txt, wantCounts) {
			t.Fatalf("parity mismatch for %s counts %q:\n%s", s.Surface, wantCounts, txt)
		}
		shareStr := "unavailable"
		if s.ChangedShare != nil {
			shareStr = fmt.Sprintf("%.2f%%", *s.ChangedShare*100)
		}
		wantOutcomes := fmt.Sprintf("outcomes: same=%d changed=%d unknown=%d changed_share=%s",
			s.Same, s.Changed, s.Unknown, shareStr)
		if !strings.Contains(txt, wantOutcomes) {
			t.Fatalf("parity mismatch for %s outcomes %q:\n%s", s.Surface, wantOutcomes, txt)
		}
	}
}
