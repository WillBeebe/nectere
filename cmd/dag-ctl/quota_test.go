package main

import (
	"bytes"
	"encoding/json"
	"fmt"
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

func TestSwarmQuotaCLI(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			var calls atomic.Int32
			reset := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("X-Sidecar-Token") != "test-token" {
					t.Error("missing sidecar auth")
				}
				if legacy && r.Method == "GET" && r.URL.Path == "/api/swarms/s1/usage" {
					fmt.Fprint(w, `{"total":{"input_tokens":14,"model_calls":2},"conversations":1,"partial":true}`)
					return
				}
				var req struct {
					Name      string
					Arguments map[string]any
				}
				if r.Method != "POST" || r.URL.Path != "/api/mcp/call" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Arguments["swarm_id"] != "s1" {
					t.Error("bad status request")
					return
				}
				if legacy && req.Name == "nex_worker_manage" && req.Arguments["action"] == "models" {
					fmt.Fprintf(w, `{"structuredContent":{"models":[{"model_enum":"m1","label":"First","bucket_id":"shared","quota_known":true,"reset_time":%q}]}}`, reset)
					return
				}
				if req.Name != "nex_swarm_status" || req.Arguments["include_quota"] != true {
					t.Error("bad tool")
					return
				}
				if legacy {
					fmt.Fprint(w, `{"structuredContent":{"swarm":{"swarm_id":"s1","members":{"dev":{"model_enum":"m1","conversation_id":"private-conversation"}}}}}`)
					return
				}
				fmt.Fprintf(w, `{"structuredContent":{"swarm":{"swarm_id":"s1"},"quota":{"swarm_id":"s1","harness":"test","observed_at":%q,"pools":[{"bucket_id":"shared","remaining_pct":0,"reset_at":%q}]}}}`, time.Now().UTC().Format(time.RFC3339Nano), reset)
			}))
			defer ts.Close()
			rt := runtimeForTestServer(t, ts, "test-token")
			rt.Host = "test"
			runtimeFile := filepath.Join(t.TempDir(), "runtime.json")
			raw, err := json.Marshal(rt)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(runtimeFile, raw, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("NECTERE_RUNTIME_FILE", runtimeFile)
			var buf bytes.Buffer
			if err := cmdSwarmQuota([]string{"s1", "--json"}, &buf); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(buf.String(), "private-conversation") || strings.Contains(buf.String(), "test-token") {
				t.Fatal("private fields leaked")
			}
			var q swarm.QuotaReport
			if err = json.Unmarshal(buf.Bytes(), &q); err != nil || len(q.Pools) != 1 || q.Pools[0].RemainingPct == nil || *q.Pools[0].RemainingPct != 0 {
				t.Fatalf("lost known zero: %s", buf.String())
			}
			if legacy && (calls.Load() != 3 || q.LocalUsage == nil || !q.LocalUsage.Partial || q.LocalUsage.Total.ModelCalls != 2) {
				t.Fatal("missing old sidecar usage")
			}
			if !legacy && calls.Load() != 1 {
				t.Fatal("redundant requests")
			}
			q.ObservedAt = q.ObservedAt.Add(-time.Minute)
			*q.Pools[0].RemainingPct = 3
			prev := filepath.Join(t.TempDir(), "before.json")
			raw, err = json.Marshal(q)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(prev, raw, 0600); err != nil {
				t.Fatal(err)
			}
			buf.Reset()
			if err := cmdSwarmQuota([]string{"s1", "--since", prev}, &buf); err != nil || !strings.Contains(buf.String(), "down 3.00 percentage points") {
				t.Fatalf("comparison %v: %s", err, buf.String())
			}
		})
	}
}

func TestSwarmQuotaFailsClosedOnForeignSwarm(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"structuredContent":{"swarm":{"swarm_id":"wrong"}}}`)
	}))
	defer ts.Close()
	if _, err := readSwarmQuota(runtimeForTestServer(t, ts, "test-token"), "s1"); err == nil || calls.Load() != 1 {
		t.Fatal("queried catalog for a different swarm")
	}
}
