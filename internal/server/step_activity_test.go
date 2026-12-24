package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestFormatToolStepSummary_SanitizedAndCompact(t *testing.T) {
	cases := []struct {
		name string
		tool string
		args map[string]any
		err  string
		want string
	}{
		{
			name: "edit strips home path",
			tool: "edit_file",
			args: map[string]any{"Path": "/Users/alice/secret-repo/internal/server/04_graph_nodes.js"},
			want: "Editing 04_graph_nodes.js…",
		},
		{
			name: "read uses target basename",
			tool: "read_file",
			args: map[string]any{"file_path": "/tmp/work/prefs.go"},
			want: "Reading prefs.go…",
		},
		{
			name: "search uses directory basename",
			tool: "grep_search",
			args: map[string]any{"SearchPath": "/repo/internal/server/styles/"},
			want: "Searching styles…",
		},
		{
			name: "command extracts tool and subcommand without secrets",
			tool: "run_command",
			args: map[string]any{"CommandLine": "cd /home/alice/repo && API_KEY=shh go test -v ./internal/server"},
			want: "Running go test…",
		},
		{
			name: "command skips flag values",
			tool: "bash",
			args: map[string]any{"command": "git -C /secret/dir status --short"},
			want: "Running git status…",
		},
		{
			name: "command falls back when only paths given",
			tool: "run_command",
			args: map[string]any{"CommandLine": "/usr/local/bin/mytool --token=abc123"},
			want: "Running mytool…",
		},
		{
			name: "mcp prefixed nexum work report",
			tool: "mcp_nectere_nex_work_report",
			args: map[string]any{"task_name": "t1"},
			want: "Submitting report…",
		},
		{
			name: "nex_wait returns empty to clear",
			tool: "nex_wait",
			args: map[string]any{},
			want: "",
		},
		{
			name: "error does not leak stderr",
			tool: "run_command",
			args: map[string]any{"CommandLine": "go test ./..."},
			err:  "secret-token-xyz failed at /Users/alice/foo.go:12",
			want: "Retrying step…",
		},
		{
			name: "long filename is truncated safely",
			tool: "write_file",
			args: map[string]any{"Path": "/tmp/" + strings.Repeat("a", 60) + ".go"},
			want: "Editing " + strings.Repeat("a", 29) + "……",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := formatToolStepSummary(tc.tool, tc.args, tc.err)
			if tc.name == "long filename is truncated safely" {
				if utf8.RuneCountInString(got) > maxStepActivityRunes {
					t.Fatalf("expected <= %d runes, got %d (%q)", maxStepActivityRunes, utf8.RuneCountInString(got), got)
				}
				if strings.Contains(got, "/tmp/") {
					t.Fatalf("leaked directory path: %q", got)
				}
				return
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestStepActivityCache_BoundsTTLAndUnchanged(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	c := newStepActivityCache()
	c.maxEntries = 2
	c.ttl = 5 * time.Minute
	c.now = func() time.Time { return now }

	if !c.set("c1", "Reading  a.go…\n") {
		t.Fatal("expected initial set to report changed")
	}
	if got := c.get("c1"); got != "Reading a.go…" {
		t.Fatalf("got %q, want sanitized single line", got)
	}
	if c.set("c1", "Reading a.go…") {
		t.Fatal("expected identical summary set to report unchanged")
	}
	if c.setIfEmpty("c1", "Thinking…") {
		t.Fatal("expected setIfEmpty not to overwrite fresh entry")
	}

	c.set("c2", "Editing b.go…")
	c.set("c3", "Running go test…")
	if got := c.get("c1"); got != "" {
		t.Fatalf("expected LRU entry c1 evicted, got %q", got)
	}
	if got := c.get("c2"); got != "Editing b.go…" {
		t.Fatalf("expected c2 retained, got %q", got)
	}

	now = now.Add(6 * time.Minute)
	if got := c.get("c2"); got != "" {
		t.Fatalf("expected expired c2 cleared, got %q", got)
	}
	if !c.setIfEmpty("c2", "Thinking…") {
		t.Fatal("expected setIfEmpty to populate after expiry")
	}
	if !c.clear("c2") || c.clear("c2") {
		t.Fatal("expected clear true once then false")
	}
}

func TestStepActivity_DeltaAndETagViaHooks(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "step-tok"
		c.LS = &attentionStubLS{}
	})
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Live pulse",
		GoalPurpose:       "Verify step activity propagation",
		CoordinatorConvID: "conv-coord",
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord",
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "Build live pulse",
	})
	w1Conv := w1.ConversationID
	if w1Conv == "" {
		t.Fatal("expected worker conversation ID")
	}

	getUI := func(query, ifNoneMatch string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"?view=ui"+query, nil)
		req.Header.Set("X-Sidecar-Token", h.Token)
		if ifNoneMatch != "" {
			req.Header.Set("If-None-Match", ifNoneMatch)
		}
		rr := httptest.NewRecorder()
		h.Handler.ServeHTTP(rr, req)
		return rr
	}

	r1 := getUI("", "")
	if r1.Code != http.StatusOK {
		t.Fatalf("initial GET status=%d body=%s", r1.Code, r1.Body.String())
	}
	etag1 := r1.Header().Get("ETag")
	var full struct {
		Swarm struct {
			BoardSeq uint64 `json:"board_seq"`
			Members  map[string]struct {
				State           string `json:"state"`
				LastStepSummary string `json:"last_step_summary"`
			} `json:"members"`
		} `json:"swarm"`
	}
	if err := json.Unmarshal(r1.Body.Bytes(), &full); err != nil {
		t.Fatalf("decode full: %v", err)
	}
	if full.Swarm.Members["w1"].LastStepSummary != "" {
		t.Fatalf("expected empty initial step summary, got %q", full.Swarm.Members["w1"].LastStepSummary)
	}

	// PostToolUse records sanitized summary without advancing board_seq.
	postHook := func(path string, payload any) {
		body, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("X-Sidecar-Token", h.Token)
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		h.Handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("POST %s status=%d body=%s", path, rr.Code, rr.Body.String())
		}
	}
	postHook("/api/hooks/post-tool-use", map[string]any{
		"conversationId": w1Conv,
		"toolCall": map[string]any{
			"name": "edit_file",
			"args": map[string]any{"Path": "/home/alice/repo/prefs.go"},
		},
	})

	// ETag must change and UI snapshot must surface last_step_summary.
	r2 := getUI("", etag1)
	if r2.Code != http.StatusOK {
		t.Fatalf("expected 200 after step activity, got %d", r2.Code)
	}
	if r2.Header().Get("ETag") == etag1 {
		t.Fatal("expected ETag to advance after step activity")
	}
	if err := json.Unmarshal(r2.Body.Bytes(), &full); err != nil {
		t.Fatalf("decode full2: %v", err)
	}
	if full.Swarm.Members["w1"].LastStepSummary != "Editing prefs.go…" {
		t.Fatalf("got %q (state=%q), want Editing prefs.go…", full.Swarm.Members["w1"].LastStepSummary, full.Swarm.Members["w1"].State)
	}

	// Record a second tool step and verify since_seq delta carries the updated member.
	postHook("/api/hooks/post-tool-use", map[string]any{
		"conversationId": w1Conv,
		"toolCall": map[string]any{
			"name": "run_command",
			"args": map[string]any{"CommandLine": "go test ./internal/server"},
		},
	})
	if full.Swarm.BoardSeq > 0 {
		rDelta := getUI("&since_seq="+jsonNumber(full.Swarm.BoardSeq), "")
		if rDelta.Code != http.StatusOK {
			t.Fatalf("delta GET status=%d body=%s", rDelta.Code, rDelta.Body.String())
		}
		var delta struct {
			Delta         bool `json:"delta"`
			MembersUpsert map[string]struct {
				LastStepSummary string `json:"last_step_summary"`
			} `json:"members_upsert"`
		}
		if err := json.Unmarshal(rDelta.Body.Bytes(), &delta); err != nil {
			t.Fatalf("decode delta: %v", err)
		}
		if !delta.Delta {
			t.Fatalf("expected delta response, got: %s", rDelta.Body.String())
		}
		if delta.MembersUpsert["w1"].LastStepSummary != "Running go test…" {
			t.Fatalf("delta w1=%q, want Running go test…", delta.MembersUpsert["w1"].LastStepSummary)
		}
	}

	// Stop hook clears live step summary.
	postHook("/api/hooks/stop", map[string]any{"conversationId": w1Conv})
	r3 := getUI("", "")
	if err := json.Unmarshal(r3.Body.Bytes(), &full); err != nil {
		t.Fatalf("decode full3: %v", err)
	}
	if full.Swarm.Members["w1"].LastStepSummary != "" {
		t.Fatalf("expected cleared step summary after stop, got %q", full.Swarm.Members["w1"].LastStepSummary)
	}
}

func jsonNumber(v uint64) string {
	b, _ := json.Marshal(v)
	return string(b)
}
