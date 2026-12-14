package recheck

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/vestigium"
)

func testDigest(label string) string {
	return vestigium.DigestString(label)
}

func saveTestGraph(t *testing.T, g *vestigium.Graph) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "graph.json")
	if err := vestigium.Save(path, g); err != nil {
		t.Fatalf("save graph: %v", err)
	}
	return path
}

func addClaim(t *testing.T, g *vestigium.Graph, now time.Time, id string, deps []string, expiry time.Time) vestigium.Claim {
	t.Helper()
	c, err := g.Add(vestigium.ClaimInput{
		ID:             id,
		Statement:      "statement for " + id,
		EvidenceSHA256: testDigest("initial:" + id),
		Author:         "tester",
		Dependencies:   deps,
		Confidence:     0.9,
		Expiry:         expiry,
	}, now)
	if err != nil {
		t.Fatalf("add claim %s: %v", id, err)
	}
	return c
}

func findItem(t *testing.T, report Report, claimID string) Item {
	t.Helper()
	for _, it := range report.Items {
		if it.ClaimID == claimID {
			return it
		}
	}
	t.Fatalf("claim %q not found in report items: %+v", claimID, report.Items)
	return Item{}
}

func TestRunNoOp(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	g := vestigium.New()
	addClaim(t, g, base, "a", nil, base.Add(2*time.Hour))
	addClaim(t, g, base, "b", []string{"a"}, base.Add(2*time.Hour))
	path := saveTestGraph(t, g)

	beforeBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read graph: %v", err)
	}

	now := func() time.Time { return base.Add(30 * time.Minute) }

	// Dry plan no-op.
	dryReport, err := Run(context.Background(), path, nil, nil, now)
	if err != nil {
		t.Fatalf("dry Run error: %v", err)
	}
	if len(dryReport.Items) != 0 {
		t.Fatalf("expected 0 items in dry no-op, got %+v", dryReport.Items)
	}
	rawJSON, err := json.Marshal(dryReport)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	if string(rawJSON) != `{"items":[]}` {
		t.Fatalf("expected empty JSON array, got %s", rawJSON)
	}

	// Real run no-op.
	calls := 0
	exec := func(context.Context, string, Binding) (Receipt, error) {
		calls++
		return Receipt{RunID: "unexpected", Digest: testDigest("x")}, nil
	}
	realReport, err := Run(context.Background(), path, map[string]Binding{
		"a": {PipelineID: "p1", Node: "n1", TTL: "1h"},
	}, exec, now)
	if err != nil {
		t.Fatalf("real Run error: %v", err)
	}
	if calls != 0 {
		t.Fatalf("expected 0 execute calls, got %d", calls)
	}
	if len(realReport.Items) != 0 {
		t.Fatalf("expected 0 items in real no-op, got %+v", realReport.Items)
	}

	afterBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read graph after: %v", err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Fatalf("no-op modified graph on disk")
	}
}

func TestRunDryPlan(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	evalAt := base.Add(1 * time.Hour)

	g := vestigium.New()
	// Fresh unrelated claim must be excluded.
	addClaim(t, g, base, "fresh", nil, evalAt.Add(3*time.Hour))
	// Bound stale chain a -> b.
	addClaim(t, g, base, "a", nil, base.Add(10*time.Minute))
	addClaim(t, g, base, "b", []string{"a"}, evalAt.Add(3*time.Hour))
	// Unbound stale root u -> c -> d (d also depends on planned a).
	addClaim(t, g, base, "u", nil, base.Add(20*time.Minute))
	addClaim(t, g, base, "c", []string{"u"}, evalAt.Add(3*time.Hour))
	addClaim(t, g, base, "d", []string{"a", "c"}, evalAt.Add(3*time.Hour))
	// Independent bound stale root z.
	addClaim(t, g, base, "z", nil, base.Add(30*time.Minute))

	path := saveTestGraph(t, g)
	beforeBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read graph: %v", err)
	}

	bindings := map[string]Binding{
		"a": {PipelineID: "p-a", Node: "n-a", TTL: "2h"},
		"b": {PipelineID: "p-b", Node: "n-b", TTL: "2h"},
		"c": {PipelineID: "p-c", Node: "n-c", TTL: "2h"},
		"d": {PipelineID: "p-d", Node: "n-d", TTL: "2h"},
		"z": {PipelineID: "p-z", Node: "n-z", TTL: "2h"},
	}

	report, err := Run(context.Background(), path, bindings, nil, func() time.Time { return evalAt })
	if err != nil {
		t.Fatalf("dry plan returned unexpected error: %v", err)
	}

	// Verify exact deterministic topological order:
	// depth 0: a (10m), u (20m), z (30m)
	// depth 1: b, c (same expiry -> ID asc)
	// depth 2: d
	wantOrder := []string{"a", "u", "z", "b", "c", "d"}
	gotOrder := make([]string, 0, len(report.Items))
	for _, it := range report.Items {
		gotOrder = append(gotOrder, it.ClaimID)
	}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("order = %v, want %v", gotOrder, wantOrder)
	}

	if got := findItem(t, report, "a"); got.Status != StatusPlanned || got.Reason != "" {
		t.Fatalf("unexpected a item: %+v", got)
	}
	if got := findItem(t, report, "u"); got.Status != StatusUnbound || got.Reason == "" {
		t.Fatalf("unexpected u item: %+v", got)
	}
	if got := findItem(t, report, "z"); got.Status != StatusPlanned {
		t.Fatalf("unexpected z item: %+v", got)
	}
	if got := findItem(t, report, "b"); got.Status != StatusPlanned || len(got.BlockedBy) != 0 {
		t.Fatalf("unexpected b item: %+v", got)
	}
	if got := findItem(t, report, "c"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"u"}) {
		t.Fatalf("unexpected c item: %+v", got)
	}
	// d depends on planned a and blocked c -> only c blocks d.
	if got := findItem(t, report, "d"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"c"}) {
		t.Fatalf("unexpected d item: %+v", got)
	}

	afterBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read graph after: %v", err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Fatalf("dry plan mutated graph file on disk")
	}
}

func TestRunSelectiveFanoutAndDependencyOrder(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	runAt := base.Add(2 * time.Hour)

	g := vestigium.New()
	// Unrelated fresh branch (must remain untouched).
	addClaim(t, g, base, "fresh_root", nil, runAt.Add(5*time.Hour))
	addClaim(t, g, base, "fresh_child", []string{"fresh_root"}, runAt.Add(5*time.Hour))
	// Affected diamond: root (expired) -> mid_a, mid_b -> leaf.
	addClaim(t, g, base, "root", nil, base.Add(30*time.Minute))
	addClaim(t, g, base, "mid_b", []string{"root"}, runAt.Add(4*time.Hour))
	addClaim(t, g, base, "mid_a", []string{"root"}, runAt.Add(4*time.Hour))
	addClaim(t, g, base, "leaf", []string{"mid_a", "mid_b"}, runAt.Add(4*time.Hour))
	path := saveTestGraph(t, g)

	bindings := map[string]Binding{
		"fresh_root":  {PipelineID: "p-fr", Node: "n", TTL: "1h"},
		"fresh_child": {PipelineID: "p-fc", Node: "n", TTL: "1h"},
		"root":        {PipelineID: "p-root", Node: "n-root", TTL: "1h", Inputs: map[string]string{"k": "v"}, WorkspaceURIs: []string{"file:///ws"}},
		"mid_a":       {PipelineID: "p-ma", Node: "n-ma", TTL: "2h"},
		"mid_b":       {PipelineID: "p-mb", Node: "n-mb", TTL: "3h"},
		"leaf":        {PipelineID: "p-leaf", Node: "n-leaf", TTL: "4h"},
	}

	var executed []string
	exec := func(_ context.Context, id string, b Binding) (Receipt, error) {
		executed = append(executed, id)
		// Mutate binding copy to confirm caller map is protected.
		if b.Inputs != nil {
			b.Inputs["k"] = "mutated"
		}
		if len(b.WorkspaceURIs) > 0 {
			b.WorkspaceURIs[0] = "mutated"
		}
		d := testDigest("refreshed:" + id)
		if id == "root" {
			// Uppercase hex with whitespace should be normalized.
			d = "  " + strings.ToUpper(d) + "  "
		}
		return Receipt{RunID: "run-" + id, Digest: d}, nil
	}

	report, err := Run(context.Background(), path, bindings, exec, func() time.Time { return runAt })
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}

	if bindings["root"].Inputs["k"] != "v" || bindings["root"].WorkspaceURIs[0] != "file:///ws" {
		t.Fatalf("Run allowed execute to mutate caller binding: %+v", bindings["root"])
	}

	wantOrder := []string{"root", "mid_a", "mid_b", "leaf"}
	if !slices.Equal(executed, wantOrder) {
		t.Fatalf("executed order = %v, want %v", executed, wantOrder)
	}
	if len(report.Items) != len(wantOrder) {
		t.Fatalf("report items len = %d, want %d: %+v", len(report.Items), len(wantOrder), report.Items)
	}
	for i, id := range wantOrder {
		it := report.Items[i]
		if it.ClaimID != id || it.Status != StatusRefreshed || it.RunID != "run-"+id || it.Digest != testDigest("refreshed:"+id) {
			t.Fatalf("item[%d] = %+v, unexpected", i, it)
		}
	}

	loaded, err := vestigium.Load(path)
	if err != nil {
		t.Fatalf("load updated graph: %v", err)
	}
	q, err := loaded.RevalidationQueue(runAt)
	if err != nil {
		t.Fatalf("RevalidationQueue: %v", err)
	}
	if len(q) != 0 {
		t.Fatalf("expected 0 stale claims after full refresh, got %+v", q)
	}

	// Verify fresh claims were never revised.
	for _, id := range []string{"fresh_root", "fresh_child"} {
		c, ok := loaded.Get(id)
		if !ok || c.Revision != 1 || c.EvidenceSHA256 != testDigest("initial:"+id) {
			t.Fatalf("fresh claim %s was unexpectedly modified: %+v", id, c)
		}
	}

	// Verify revised evidence, expiry, revision, and preserved metadata.
	expectedTTLs := map[string]time.Duration{
		"root":  1 * time.Hour,
		"mid_a": 2 * time.Hour,
		"mid_b": 3 * time.Hour,
		"leaf":  4 * time.Hour,
	}
	for id, ttl := range expectedTTLs {
		c, ok := loaded.Get(id)
		if !ok {
			t.Fatalf("missing claim %s", id)
		}
		if c.Revision != 2 {
			t.Fatalf("claim %s revision = %d, want 2", id, c.Revision)
		}
		if c.EvidenceSHA256 != testDigest("refreshed:"+id) {
			t.Fatalf("claim %s digest = %s, want %s", id, c.EvidenceSHA256, testDigest("refreshed:"+id))
		}
		if !c.Expiry.Equal(runAt.Add(ttl)) {
			t.Fatalf("claim %s expiry = %s, want %s", id, c.Expiry, runAt.Add(ttl))
		}
		if c.Statement != "statement for "+id || c.Author != "tester" || c.Confidence != 0.9 {
			t.Fatalf("claim %s metadata was altered: %+v", id, c)
		}
	}
}

func TestRunIndependentSuccessOnFailureAndUnbound(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	runAt := base.Add(2 * time.Hour)

	g := vestigium.New()
	// Failing root -> child -> grandchild.
	addClaim(t, g, base, "fail_root", nil, base.Add(10*time.Minute))
	addClaim(t, g, base, "fail_child", []string{"fail_root"}, runAt.Add(4*time.Hour))
	addClaim(t, g, base, "fail_grandchild", []string{"fail_child"}, runAt.Add(4*time.Hour))
	// Bad digest root -> child.
	addClaim(t, g, base, "bad_digest", nil, base.Add(15*time.Minute))
	addClaim(t, g, base, "bad_digest_child", []string{"bad_digest"}, runAt.Add(4*time.Hour))
	// Unbound root -> child.
	addClaim(t, g, base, "unbound_root", nil, base.Add(20*time.Minute))
	addClaim(t, g, base, "unbound_child", []string{"unbound_root"}, runAt.Add(4*time.Hour))
	// Independent healthy branch ok_root -> ok_child.
	addClaim(t, g, base, "ok_root", nil, base.Add(25*time.Minute))
	addClaim(t, g, base, "ok_child", []string{"ok_root"}, runAt.Add(4*time.Hour))
	path := saveTestGraph(t, g)

	bindings := map[string]Binding{
		"fail_root":        {PipelineID: "p", Node: "n", TTL: "1h"},
		"fail_child":       {PipelineID: "p", Node: "n", TTL: "1h"},
		"fail_grandchild":  {PipelineID: "p", Node: "n", TTL: "1h"},
		"bad_digest":       {PipelineID: "p", Node: "n", TTL: "1h"},
		"bad_digest_child": {PipelineID: "p", Node: "n", TTL: "1h"},
		"unbound_child":    {PipelineID: "p", Node: "n", TTL: "1h"},
		"ok_root":          {PipelineID: "p", Node: "n", TTL: "1h"},
		"ok_child":         {PipelineID: "p", Node: "n", TTL: "1h"},
	}

	const sensitiveLeak = "SUPER_SECRET_TOKEN_XYZ"
	var executed []string
	exec := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		executed = append(executed, id)
		switch id {
		case "fail_root":
			return Receipt{RunID: "run-fail-root"}, errors.New("upstream failed: " + sensitiveLeak)
		case "bad_digest":
			return Receipt{RunID: "run-bad-digest", Digest: "not-a-valid-sha256"}, nil
		default:
			return Receipt{RunID: "run-" + id, Digest: testDigest("ok:" + id)}, nil
		}
	}

	report, err := Run(context.Background(), path, bindings, exec, func() time.Time { return runAt })
	if err == nil {
		t.Fatalf("expected aggregate error on unresolved work")
	}
	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("expected ErrUnresolvedWork, got %v", err)
	}
	if strings.Contains(err.Error(), sensitiveLeak) {
		t.Fatalf("aggregate error leaked raw error text: %v", err)
	}

	// Only eligible roots + ok_child should have executed.
	wantExec := []string{"fail_root", "bad_digest", "ok_root", "ok_child"}
	if !slices.Equal(executed, wantExec) {
		t.Fatalf("executed = %v, want %v", executed, wantExec)
	}

	// Ensure no item leaks raw error text.
	for _, it := range report.Items {
		if strings.Contains(it.Reason, sensitiveLeak) {
			t.Fatalf("item %s leaked raw error in Reason: %q", it.ClaimID, it.Reason)
		}
	}

	if got := findItem(t, report, "fail_root"); got.Status != StatusFailed || got.RunID != "run-fail-root" || got.Digest != "" || got.Reason != reasonExecutionFailed {
		t.Fatalf("unexpected fail_root: %+v", got)
	}
	if got := findItem(t, report, "fail_child"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"fail_root"}) {
		t.Fatalf("unexpected fail_child: %+v", got)
	}
	if got := findItem(t, report, "fail_grandchild"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"fail_child"}) {
		t.Fatalf("unexpected fail_grandchild: %+v", got)
	}
	if got := findItem(t, report, "bad_digest"); got.Status != StatusFailed || got.RunID != "run-bad-digest" || got.Digest != "" || got.Reason != reasonInvalidDigest {
		t.Fatalf("unexpected bad_digest: %+v", got)
	}
	if got := findItem(t, report, "bad_digest_child"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"bad_digest"}) {
		t.Fatalf("unexpected bad_digest_child: %+v", got)
	}
	if got := findItem(t, report, "unbound_root"); got.Status != StatusUnbound || got.Reason != reasonUnbound {
		t.Fatalf("unexpected unbound_root: %+v", got)
	}
	if got := findItem(t, report, "unbound_child"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"unbound_root"}) {
		t.Fatalf("unexpected unbound_child: %+v", got)
	}
	if got := findItem(t, report, "ok_root"); got.Status != StatusRefreshed || got.RunID != "run-ok_root" || got.Digest != testDigest("ok:ok_root") {
		t.Fatalf("unexpected ok_root: %+v", got)
	}
	if got := findItem(t, report, "ok_child"); got.Status != StatusRefreshed || got.RunID != "run-ok_child" || got.Digest != testDigest("ok:ok_child") {
		t.Fatalf("unexpected ok_child: %+v", got)
	}

	loaded, err := vestigium.Load(path)
	if err != nil {
		t.Fatalf("load graph: %v", err)
	}
	for _, id := range []string{"ok_root", "ok_child"} {
		c, _ := loaded.Get(id)
		if c.Revision != 2 || c.EvidenceSHA256 != testDigest("ok:"+id) {
			t.Fatalf("expected %s refreshed on disk, got %+v", id, c)
		}
	}
	for _, id := range []string{"fail_root", "bad_digest", "unbound_root"} {
		c, _ := loaded.Get(id)
		if c.Revision != 1 || c.EvidenceSHA256 != testDigest("initial:"+id) {
			t.Fatalf("expected %s unchanged on disk, got %+v", id, c)
		}
	}
}

func TestRunSupersessionTargetChangedWhileRunning(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	runAt := base.Add(2 * time.Hour)

	g := vestigium.New()
	addClaim(t, g, base, "a", nil, base.Add(30*time.Minute))
	path := saveTestGraph(t, g)

	concurrentDigest := testDigest("concurrent-writer-a")
	concurrentExpiry := runAt.Add(5 * time.Hour)

	exec := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		// Acquiring Update inside execute also proves no lock is held across execution.
		err := vestigium.Update(path, func(latest *vestigium.Graph) error {
			_, err := latest.Revise(vestigium.ClaimRevision{
				ID:             id,
				EvidenceSHA256: &concurrentDigest,
				Expiry:         &concurrentExpiry,
			}, runAt.Add(1*time.Minute))
			return err
		})
		if err != nil {
			t.Fatalf("concurrent update inside execute failed: %v", err)
		}
		return Receipt{RunID: "run-late-a", Digest: testDigest("late-result-a")}, nil
	}

	report, err := Run(context.Background(), path, map[string]Binding{
		"a": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, exec, func() time.Time { return runAt.Add(2 * time.Minute) })

	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("expected ErrUnresolvedWork, got %v", err)
	}
	got := findItem(t, report, "a")
	if got.Status != StatusSuperseded || got.RunID != "run-late-a" || got.Digest != "" || got.Reason != reasonTargetSuperseded {
		t.Fatalf("unexpected superseded item: %+v", got)
	}

	loaded, err := vestigium.Load(path)
	if err != nil {
		t.Fatalf("load graph: %v", err)
	}
	c, _ := loaded.Get("a")
	if c.Revision != 2 || c.EvidenceSHA256 != concurrentDigest || !c.Expiry.Equal(concurrentExpiry) {
		t.Fatalf("concurrent revision was clobbered: %+v", c)
	}
}

func TestRunSupersessionChangedAncestorWhileRunning(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	runAt := base.Add(2 * time.Hour)

	g := vestigium.New()
	// grandparent (fresh) -> parent (fresh) -> child (expired/stale) -> leaf (stale via child).
	addClaim(t, g, base, "grandparent", nil, runAt.Add(5*time.Hour))
	addClaim(t, g, base, "parent", []string{"grandparent"}, runAt.Add(5*time.Hour))
	addClaim(t, g, base, "child", []string{"parent"}, base.Add(30*time.Minute))
	addClaim(t, g, base, "leaf", []string{"child"}, runAt.Add(5*time.Hour))
	path := saveTestGraph(t, g)

	gpNewDigest := testDigest("grandparent-v2")
	gpNewExpiry := runAt.Add(6 * time.Hour)

	execCounts := make(map[string]int)
	exec := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		execCounts[id]++
		if id == "child" {
			// Concurrent mutation of transitive ancestor grandparent while child runs.
			err := vestigium.Update(path, func(latest *vestigium.Graph) error {
				_, err := latest.Revise(vestigium.ClaimRevision{
					ID:             "grandparent",
					EvidenceSHA256: &gpNewDigest,
					Expiry:         &gpNewExpiry,
				}, runAt.Add(1*time.Minute))
				return err
			})
			if err != nil {
				t.Fatalf("concurrent grandparent update failed: %v", err)
			}
		}
		return Receipt{RunID: "run-" + id, Digest: testDigest("res:" + id)}, nil
	}

	bindings := map[string]Binding{
		"parent": {PipelineID: "p", Node: "n", TTL: "2h"},
		"child":  {PipelineID: "p", Node: "n", TTL: "2h"},
		"leaf":   {PipelineID: "p", Node: "n", TTL: "2h"},
	}

	report, err := Run(context.Background(), path, bindings, exec, func() time.Time { return runAt.Add(2 * time.Minute) })
	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("expected ErrUnresolvedWork, got %v", err)
	}

	// child must be rejected as superseded and executed only once even after parent refreshes.
	if execCounts["child"] != 1 {
		t.Fatalf("child executed %d times, want 1", execCounts["child"])
	}
	if execCounts["leaf"] != 0 {
		t.Fatalf("leaf should not have executed, got %d", execCounts["leaf"])
	}
	if got := findItem(t, report, "child"); got.Status != StatusSuperseded || got.RunID != "run-child" || got.Reason != reasonUpstreamChanged {
		t.Fatalf("unexpected child item: %+v", got)
	}
	if got := findItem(t, report, "parent"); got.Status != StatusRefreshed {
		t.Fatalf("expected newly stale parent to refresh cleanly, got %+v", got)
	}
	if got := findItem(t, report, "leaf"); got.Status != StatusBlocked || !slices.Equal(got.BlockedBy, []string{"child"}) {
		t.Fatalf("expected leaf blocked by child, got %+v", got)
	}

	loaded, err := vestigium.Load(path)
	if err != nil {
		t.Fatalf("load graph: %v", err)
	}
	childClaim, _ := loaded.Get("child")
	if childClaim.Revision != 1 || childClaim.EvidenceSHA256 != testDigest("initial:child") {
		t.Fatalf("superseded child was wrongly persisted: %+v", childClaim)
	}
}

func TestRunSupersessionDependencyExpiryWhileRunning(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	dispatchAt := base.Add(1 * time.Hour)
	gpExpiry := dispatchAt.Add(5 * time.Minute)

	g := vestigium.New()
	// grandparent is fresh at dispatchAt (expires in 5m), parent is fresh (expires in 2h),
	// child is stale at dispatchAt.
	addClaim(t, g, base, "grandparent", nil, gpExpiry)
	addClaim(t, g, base, "parent", []string{"grandparent"}, dispatchAt.Add(2*time.Hour))
	addClaim(t, g, base, "child", []string{"parent"}, base.Add(30*time.Minute))
	path := saveTestGraph(t, g)

	var mu sync.Mutex
	nowTime := dispatchAt
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return nowTime
	}

	exec := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		if id == "child" {
			// Advance clock to exact grandparent expiry boundary while child runs.
			mu.Lock()
			nowTime = gpExpiry
			mu.Unlock()
		}
		return Receipt{RunID: "run-" + id, Digest: testDigest("fresh:" + id)}, nil
	}

	report, err := Run(context.Background(), path, map[string]Binding{
		"child": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, exec, clock)

	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("expected ErrUnresolvedWork, got %v", err)
	}
	got := findItem(t, report, "child")
	if got.Status != StatusSuperseded || got.RunID != "run-child" || got.Digest != "" || got.Reason != reasonUpstreamExpired {
		t.Fatalf("unexpected child item on ancestor expiry: %+v", got)
	}

	loaded, err := vestigium.Load(path)
	if err != nil {
		t.Fatalf("load graph: %v", err)
	}
	childClaim, _ := loaded.Get("child")
	if childClaim.Revision != 1 || childClaim.EvidenceSHA256 != testDigest("initial:child") {
		t.Fatalf("child should not have been persisted after ancestor expired: %+v", childClaim)
	}
}

func TestRunReReadBeforeEachDispatchSkipsConcurrentlyRefreshed(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	runAt := base.Add(2 * time.Hour)

	g := vestigium.New()
	addClaim(t, g, base, "a", nil, base.Add(10*time.Minute))
	addClaim(t, g, base, "b", nil, base.Add(20*time.Minute))
	path := saveTestGraph(t, g)

	bExternalDigest := testDigest("external-b")
	bExternalExpiry := runAt.Add(3 * time.Hour)

	var executed []string
	exec := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		executed = append(executed, id)
		if id == "a" {
			// While a executes, an external actor refreshes b.
			err := vestigium.Update(path, func(latest *vestigium.Graph) error {
				_, err := latest.Revise(vestigium.ClaimRevision{
					ID:             "b",
					EvidenceSHA256: &bExternalDigest,
					Expiry:         &bExternalExpiry,
				}, runAt)
				return err
			})
			if err != nil {
				t.Fatalf("concurrent b refresh failed: %v", err)
			}
		}
		return Receipt{RunID: "run-" + id, Digest: testDigest("run:" + id)}, nil
	}

	report, err := Run(context.Background(), path, map[string]Binding{
		"a": {PipelineID: "p", Node: "n", TTL: "1h"},
		"b": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, exec, func() time.Time { return runAt })
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if !slices.Equal(executed, []string{"a"}) {
		t.Fatalf("expected only a to execute after re-read saw b refreshed, got %v", executed)
	}
	if len(report.Items) != 1 || report.Items[0].ClaimID != "a" || report.Items[0].Status != StatusRefreshed {
		t.Fatalf("unexpected report: %+v", report.Items)
	}
}

func TestRunInvalidTTLAndContextAndZeroClock(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	runAt := base.Add(1 * time.Hour)
	g := vestigium.New()
	addClaim(t, g, base, "a", nil, base.Add(10*time.Minute))
	path := saveTestGraph(t, g)

	// Invalid / non-positive TTLs fail without executing.
	for _, badTTL := range []string{"", "0s", "-5m", "not-a-duration"} {
		called := false
		exec := func(context.Context, string, Binding) (Receipt, error) {
			called = true
			return Receipt{}, nil
		}
		_, err := Run(context.Background(), path, map[string]Binding{
			"a": {PipelineID: "p", Node: "n", TTL: badTTL},
		}, exec, func() time.Time { return runAt })
		if err == nil {
			t.Fatalf("expected error for bad TTL %q", badTTL)
		}
		if called {
			t.Fatalf("execute should not be called for bad TTL %q", badTTL)
		}
		_, dryErr := Run(context.Background(), path, map[string]Binding{
			"a": {PipelineID: "p", Node: "n", TTL: badTTL},
		}, nil, func() time.Time { return runAt })
		if dryErr == nil {
			t.Fatalf("expected dry plan error for bad TTL %q", badTTL)
		}
	}

	// Zero clock returns vestigium.ErrInvalidTime.
	_, err := Run(context.Background(), path, nil, nil, func() time.Time { return time.Time{} })
	if !errors.Is(err, vestigium.ErrInvalidTime) {
		t.Fatalf("expected vestigium.ErrInvalidTime, got %v", err)
	}

	// Canceled context before Run returns context.Canceled without executing.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	_, err = Run(ctx, path, map[string]Binding{
		"a": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, func(context.Context, string, Binding) (Receipt, error) {
		called = true
		return Receipt{}, nil
	}, func() time.Time { return runAt })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if called {
		t.Fatalf("execute should not run on canceled context")
	}

	// Nil clock defaults to current UTC time.
	pastNow := time.Now().UTC().Add(-2 * time.Hour)
	gPast := vestigium.New()
	addClaim(t, gPast, pastNow, "expired_now", nil, pastNow.Add(1*time.Hour))
	pastPath := saveTestGraph(t, gPast)
	dryReport, err := Run(context.Background(), pastPath, map[string]Binding{
		"expired_now": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("Run with nil clock error: %v", err)
	}
	if len(dryReport.Items) != 1 || dryReport.Items[0].ClaimID != "expired_now" || dryReport.Items[0].Status != StatusPlanned {
		t.Fatalf("unexpected dry report with nil clock: %+v", dryReport.Items)
	}
}

func TestRunSelectiveFanoutFromRevisedUpstreamOnly(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	revAt := base.Add(10 * time.Minute)
	runAt := base.Add(20 * time.Minute)

	g := vestigium.New()
	addClaim(t, g, base, "root", nil, base.Add(5*time.Hour))
	addClaim(t, g, base, "child", []string{"root"}, base.Add(5*time.Hour))
	addClaim(t, g, base, "unrelated", nil, base.Add(5*time.Hour))
	// Revise root before Run so root is fresh (rev 2) and only child is stale via ReasonUpstreamRevised.
	rootV2 := testDigest("root-v2")
	rootExp := base.Add(6 * time.Hour)
	if _, err := g.Revise(vestigium.ClaimRevision{
		ID:             "root",
		EvidenceSHA256: &rootV2,
		Expiry:         &rootExp,
	}, revAt); err != nil {
		t.Fatalf("revise root: %v", err)
	}
	path := saveTestGraph(t, g)

	var executed []string
	exec := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		executed = append(executed, id)
		return Receipt{RunID: "run-" + id, Digest: testDigest("new:" + id)}, nil
	}

	bindings := map[string]Binding{
		"root":      {PipelineID: "p", Node: "n", TTL: "2h"},
		"child":     {PipelineID: "p", Node: "n", TTL: "2h"},
		"unrelated": {PipelineID: "p", Node: "n", TTL: "2h"},
	}

	report, err := Run(context.Background(), path, bindings, exec, func() time.Time { return runAt })
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if !slices.Equal(executed, []string{"child"}) {
		t.Fatalf("executed = %v, want [child]", executed)
	}
	if len(report.Items) != 1 || report.Items[0].ClaimID != "child" || report.Items[0].Status != StatusRefreshed {
		t.Fatalf("unexpected report: %+v", report.Items)
	}

	loaded, err := vestigium.Load(path)
	if err != nil {
		t.Fatalf("load graph: %v", err)
	}
	child, _ := loaded.Get("child")
	if child.Revision != 2 || child.DependencySnapshots["root"].Revision != 2 || !child.Expiry.Equal(runAt.Add(2*time.Hour)) {
		t.Fatalf("unexpected child state: %+v", child)
	}
	q, err := loaded.RevalidationQueue(runAt)
	if err != nil || len(q) != 0 {
		t.Fatalf("expected empty queue after refresh, got q=%+v err=%v", q, err)
	}
}

func TestRunSupersessionDirectDependencyExpiryAndMidRunCancel(t *testing.T) {
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	dispatchAt := base.Add(1 * time.Hour)
	parentExpiry := dispatchAt.Add(2 * time.Minute)

	// Direct dependency expiry while running.
	g := vestigium.New()
	addClaim(t, g, base, "parent", nil, parentExpiry)
	addClaim(t, g, base, "child", []string{"parent"}, base.Add(30*time.Minute))
	path := saveTestGraph(t, g)

	var mu sync.Mutex
	nowTime := dispatchAt
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return nowTime
	}

	report, err := Run(context.Background(), path, map[string]Binding{
		"child": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, func(_ context.Context, id string, _ Binding) (Receipt, error) {
		mu.Lock()
		nowTime = parentExpiry.Add(30 * time.Second)
		mu.Unlock()
		return Receipt{RunID: "run-direct-exp", Digest: testDigest("child-v2")}, nil
	}, clock)
	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("expected ErrUnresolvedWork, got %v", err)
	}
	if got := findItem(t, report, "child"); got.Status != StatusSuperseded || got.RunID != "run-direct-exp" || got.Reason != reasonUpstreamExpired {
		t.Fatalf("unexpected child item on direct dependency expiry: %+v", got)
	}

	// Mid-run context cancellation stops subsequent dispatches.
	g2 := vestigium.New()
	addClaim(t, g2, base, "first", nil, base.Add(10*time.Minute))
	addClaim(t, g2, base, "second", nil, base.Add(20*time.Minute))
	path2 := saveTestGraph(t, g2)

	ctx, cancel := context.WithCancel(context.Background())
	var ran []string
	cancelReport, err := Run(ctx, path2, map[string]Binding{
		"first":  {PipelineID: "p", Node: "n", TTL: "1h"},
		"second": {PipelineID: "p", Node: "n", TTL: "1h"},
	}, func(_ context.Context, id string, _ Binding) (Receipt, error) {
		ran = append(ran, id)
		cancel()
		return Receipt{RunID: "run-" + id}, context.Canceled
	}, func() time.Time { return dispatchAt })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !slices.Equal(ran, []string{"first"}) {
		t.Fatalf("expected only first to execute before cancellation, got %v", ran)
	}
	if len(cancelReport.Items) != 1 || cancelReport.Items[0].ClaimID != "first" || cancelReport.Items[0].Status != StatusFailed || cancelReport.Items[0].RunID != "run-first" || cancelReport.Items[0].Reason != reasonExecutionCanceled {
		t.Fatalf("unexpected cancel report: %+v", cancelReport.Items)
	}
}
