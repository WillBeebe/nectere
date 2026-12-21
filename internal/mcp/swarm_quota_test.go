package mcp

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type quotaCatalog struct {
	tkMCPStubLS
	reads atomic.Int32
	fail  atomic.Bool
}

func (c *quotaCatalog) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	c.reads.Add(1)
	if c.fail.Load() {
		return nil, errors.New("private provider diagnostics")
	}
	return []lsclient.ModelInfo{{ModelEnum: "m1", Label: "Test worker", QuotaKnown: true, QuotaPct: 65.75, BucketID: "shared"}}, nil
}

func TestSwarmStatusQuotaOptIn(t *testing.T) {
	ls := new(quotaCatalog)
	h := newMCPTestHarnessWithLS(t, ls, false)
	h.Exec.Host = "example"
	snap := h.init(t, "coord", "Quota check", "Check shared quota", nil)
	reads := ls.reads.Load()
	out := h.sc(t, "coord", "nex_swarm_status", nil)
	if _, ok := out["quota"]; ok || ls.reads.Load() != reads {
		t.Fatal("plain status should not query quota")
	}
	h.Mgr.UsageTracker().RecordExternalUsage("coord", lsclient.TokenUsage{InputTokens: 11, OutputTokens: 7})
	args := map[string]any{"swarm_id": snap.SwarmID, "include_quota": true}
	res := h.mustCall(t, "coord", "nex_swarm_status", args)
	report := res.StructuredContent.(map[string]any)["quota"].(swarm.QuotaReport)
	if report.SwarmID != snap.SwarmID || report.Harness != "example" || len(report.Pools) != 1 || report.ObservedTokens == nil || *report.ObservedTokens != 18 || !strings.Contains(res.Content[0].Text, "65.75% remaining") {
		t.Fatalf("quota report %+v", report)
	}
	ls.fail.Store(true)
	res = h.mustCall(t, "coord", "nex_swarm_status", args)
	if !res.StructuredContent.(map[string]any)["quota"].(swarm.QuotaReport).CatalogUnavailable || strings.Contains(res.Content[0].Text, "private provider") {
		t.Fatal("unavailable catalog broke status")
	}
}
