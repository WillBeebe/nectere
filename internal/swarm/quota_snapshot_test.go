package swarm

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestQuotaReportSharedAndUnknown(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour).Format(time.RFC3339)
	models := []lsclient.ModelInfo{
		{ModelEnum: "m2", Label: "Second", QuotaKnown: true, QuotaPct: 0, BucketID: "shared", ResetTime: reset},
		{ModelEnum: "m1", Label: "First", QuotaKnown: true, QuotaPct: 0, BucketID: "shared", ResetTime: reset},
		{ModelEnum: "m3", Label: "No reading", BucketID: "unreported"},
	}
	s := &SwarmSnapshot{SwarmID: "test", Members: map[string]*MemberRecord{
		"builder":     {ModelEnum: "m1", Transport: TransportLocal, BucketID: "old-bucket"},
		"reviewer":    {ModelEnum: "m2"},
		"other":       {ModelEnum: "m2", Transport: TransportComlink},
		"moved":       {ModelEnum: "m2", HostKind: "another-host"},
		"missing":     {ModelEnum: "not-in-catalog"},
		"helper":      {Transport: TransportExec},
		"coordinator": {Role: RoleCoordinator},
	}}
	q := BuildQuotaReport(s, "local", models, 987, now)
	if len(q.Pools) != 2 || q.ObservedTokens == nil || *q.ObservedTokens != 987 || !slices.Equal(q.Unresolved, []string{"missing", "moved", "other"}) {
		t.Fatalf("snapshot %+v", q)
	}
	p := q.Pools[0]
	if p.BucketID != "shared" || p.Inferred || p.RemainingPct == nil || *p.RemainingPct != 0 || !p.ResetAt.Equal(now.Add(time.Hour)) || !slices.Equal(p.Members, []string{"builder", "reviewer"}) || len(p.Models) != 2 || p.Models[0].ID != "m1" || !slices.Equal(p.Models[0].Members, []string{"builder"}) || !slices.Equal(p.Models[1].Members, []string{"reviewer"}) {
		t.Fatalf("bad pool %+v", p)
	}
	b, err := json.Marshal(q)
	if err != nil || !strings.Contains(string(b), `"remaining_pct":0`) || !strings.Contains(string(b), `"remaining_pct":null`) {
		t.Fatalf("wire reading %s: %v", b, err)
	}
	models[1].QuotaPct = 99
	if p := BuildQuotaReport(s, "local", models, 0, now).Pools[0]; p.RemainingPct != nil {
		t.Fatal("ambiguous pool must not be scored")
	}
	q = BuildQuotaReport(s, "local", nil, 0, now)
	if !q.CatalogUnavailable || q.ObservedTokens != nil || len(q.Pools) != 0 {
		t.Fatalf("invented measurement %+v", q)
	}
}

func TestQuotaReportInferredPool(t *testing.T) {
	now := time.Now().UTC()
	m := lsclient.ModelInfo{ModelEnum: "test-a", Label: "Example A", QuotaKnown: true, QuotaPct: 78.4321, ResetTime: now.Add(time.Hour).Format(time.RFC3339)}
	second := m
	second.ModelEnum, second.Label = "test-b", "Example B"
	q := BuildQuotaReport(&SwarmSnapshot{SwarmID: "id"}, "host", []lsclient.ModelInfo{m, second}, 0, now)
	if len(q.Pools) != 1 || !q.Pools[0].Inferred || q.Pools[0].RemainingPct == nil || *q.Pools[0].RemainingPct != m.QuotaPct || !strings.Contains(q.Summary(), "inferred") {
		t.Fatalf("unexpected pool: %+v", q)
	}
}
