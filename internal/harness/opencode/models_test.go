package opencode

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestTransientListModelsErrorNotCachedFor60s(t *testing.T) {
	ctx := context.Background()
	live := []lsclient.ModelInfo{
		{ModelEnum: "google/gemini-3.5-flash", Label: "Gemini 3.5 Flash", IsDefault: true},
		{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4"},
	}
	tr := &mockTransport{
		listErr: errors.New("temporary backend error"),
		models:  live,
	}
	drv := New(tr)
	defer func() { _ = drv.Close() }()

	// Call 1: transient ListModels error falls back to static catalog without seeding cache.
	models1, err := drv.GetModels(ctx)
	if err != nil {
		t.Fatalf("GetModels call 1 unexpected err = %v", err)
	}
	if len(models1) == 0 {
		t.Fatal("GetModels call 1 returned empty fallback catalog")
	}
	if got := tr.listCalls.Load(); got != 1 {
		t.Fatalf("after call 1 listCalls = %d, want 1", got)
	}
	if cnt, conn := drv.CachedModelStatus(); cnt != 0 || conn {
		t.Fatalf("after transient error CachedModelStatus = (%d, %v), want (0, false)", cnt, conn)
	}

	// Resolving auto:complex while live ListModels fails emits a static-fallback warning.
	rmFallback, err := drv.ResolveModel(ctx, "auto:complex")
	if err != nil {
		t.Fatalf("ResolveModel(auto:complex) fallback err = %v", err)
	}
	if !strings.Contains(rmFallback.Warning, "static fallback") {
		t.Fatalf("ResolveModel(auto:complex) fallback warning = %q, want static fallback notice", rmFallback.Warning)
	}
	if got := tr.listCalls.Load(); got != 2 {
		t.Fatalf("ResolveModel after transient error did not retry immediately: listCalls = %d, want 2", got)
	}

	// Call 2 (immediately, well within 60s TTL): transport recovers and live catalog is returned + cached.
	tr.mu.Lock()
	tr.listErr = nil
	tr.mu.Unlock()

	models2, err := drv.GetModels(ctx)
	if err != nil {
		t.Fatalf("GetModels call 2 err = %v", err)
	}
	if len(models2) != len(live) || models2[0].ModelEnum != live[0].ModelEnum {
		t.Fatalf("GetModels call 2 = %+v, want live %+v", models2, live)
	}
	if got := tr.listCalls.Load(); got != 3 {
		t.Fatalf("after recovery listCalls = %d, want 3", got)
	}
	if cnt, conn := drv.CachedModelStatus(); cnt != len(live) || !conn {
		t.Fatalf("after recovery CachedModelStatus = (%d, %v), want (%d, true)", cnt, conn, len(live))
	}

	// Call 3: successful live catalog IS cached for the TTL window.
	models3, err := drv.GetModels(ctx)
	if err != nil || len(models3) != len(live) {
		t.Fatalf("GetModels call 3 = %+v err=%v", models3, err)
	}
	if got := tr.listCalls.Load(); got != 3 {
		t.Fatalf("cached call hit transport again: listCalls = %d, want 3", got)
	}

	// After invalidation, a transient error must keep the cache stale so the next call retries immediately.
	drv.InvalidateModelsCache()
	tr.mu.Lock()
	tr.listErr = errors.New("refresh failed")
	tr.mu.Unlock()
	if _, err := drv.GetModels(ctx); err != nil {
		t.Fatalf("GetModels after invalidation + transient error err = %v", err)
	}
	if got := tr.listCalls.Load(); got != 4 {
		t.Fatalf("after invalidation transient error listCalls = %d, want 4", got)
	}
	tr.mu.Lock()
	tr.listErr = nil
	tr.mu.Unlock()
	if _, err := drv.GetModels(ctx); err != nil {
		t.Fatalf("GetModels second recovery err = %v", err)
	}
	if got := tr.listCalls.Load(); got != 5 {
		t.Fatalf("stale cache was wrongly pinned after failed refresh: listCalls = %d, want 5", got)
	}
}

func TestDisabledNewerModelSkippedByAutoButReturnedOnExactLookup(t *testing.T) {
	catalog := []lsclient.ModelInfo{
		{ModelEnum: "google/gemini-3.5-flash", Label: "Gemini 3.5 Flash", Disabled: true},
		{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", IsDefault: true},
		{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4"},
	}

	autoRes, err := resolveOpenCodeModelFromCatalog("auto:standard", catalog)
	if err != nil {
		t.Fatalf("auto:standard err = %v", err)
	}
	if autoRes.Enum != "google/gemini-3-flash" {
		t.Fatalf("auto:standard = %q, want enabled older google/gemini-3-flash", autoRes.Enum)
	}
	if autoRes.Warning != "" {
		t.Fatalf("auto:standard unexpected warning = %q", autoRes.Warning)
	}

	exactRes, err := resolveOpenCodeModelFromCatalog("google/gemini-3.5-flash", catalog)
	if err != nil {
		t.Fatalf("exact disabled lookup err = %v", err)
	}
	if exactRes.Enum != "google/gemini-3.5-flash" {
		t.Fatalf("exact disabled lookup = %q, want google/gemini-3.5-flash", exactRes.Enum)
	}
	if !strings.Contains(strings.ToLower(exactRes.Warning), "disabled") {
		t.Fatalf("exact disabled lookup warning = %q, want disabled warning", exactRes.Warning)
	}
}

func TestUncatalogedExplicitSlugPassesThroughWithWarning(t *testing.T) {
	ctx := context.Background()
	tr := &mockTransport{
		models: []lsclient.ModelInfo{
			{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", IsDefault: true},
			{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4"},
		},
	}
	drv := New(tr, WithConfig(harness.Config{Host: hostOpenCode}))
	defer func() { _ = drv.Close() }()

	const slug = "openai/gpt-9.9-experimental"
	rm, err := drv.ResolveModel(ctx, slug)
	if err != nil {
		t.Fatalf("ResolveModel(%q) err = %v", slug, err)
	}
	if rm.Enum != slug || rm.Label != slug {
		t.Fatalf("ResolveModel(%q) = %+v, want passthrough Enum/Label=%q", slug, rm, slug)
	}
	if rm.Warning == "" {
		t.Fatalf("ResolveModel(%q) expected non-empty catalog warning", slug)
	}
}

func TestEmptySuccessStaticCatalogCachesAndWarns(t *testing.T) {
	ctx := context.Background()
	tr := &mockTransport{} // returns empty slice, nil error
	drv := New(tr, WithConfig(harness.Config{Host: hostOpenCode}))
	defer func() { _ = drv.Close() }()

	for _, tier := range []string{"auto:complex", "auto:critical"} {
		rm, err := drv.ResolveModel(ctx, tier)
		if err != nil {
			t.Fatalf("ResolveModel(%q) err = %v", tier, err)
		}
		if !strings.Contains(rm.Warning, "static fallback") {
			t.Fatalf("ResolveModel(%q) warning = %q, want static fallback notice", tier, rm.Warning)
		}
	}
	if got := tr.listCalls.Load(); got != 1 {
		t.Fatalf("empty success static fallback was not cached: listCalls = %d, want 1", got)
	}

	// Live catalog results must not carry a static-fallback warning.
	tr.mu.Lock()
	tr.models = []lsclient.ModelInfo{
		{ModelEnum: "google/gemini-3.5-flash", Label: "Gemini 3.5 Flash", IsDefault: true},
		{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4"},
	}
	tr.mu.Unlock()
	drv.InvalidateModelsCache()

	for _, tier := range []string{"auto:complex", "auto:critical"} {
		rm, err := drv.ResolveModel(ctx, tier)
		if err != nil {
			t.Fatalf("live ResolveModel(%q) err = %v", tier, err)
		}
		if rm.Warning != "" {
			t.Fatalf("live ResolveModel(%q) unexpected warning = %q", tier, rm.Warning)
		}
	}
	if got := tr.listCalls.Load(); got != 2 {
		t.Fatalf("live catalog after invalidation listCalls = %d, want 2", got)
	}
}

type invalidatingListTransport struct {
	mockTransport
	onList func()
}

func (m *invalidatingListTransport) ListModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	if m.onList != nil {
		m.onList()
	}
	return m.mockTransport.ListModels(ctx)
}

func TestConcurrentInvalidationDoesNotMislabelLiveCatalog(t *testing.T) {
	ctx := context.Background()
	tr := &invalidatingListTransport{
		mockTransport: mockTransport{
			models: []lsclient.ModelInfo{
				{ModelEnum: "google/gemini-3.5-flash", Label: "Gemini 3.5 Flash", IsDefault: true},
				{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4"},
			},
		},
	}
	drv := New(tr, WithConfig(harness.Config{Host: hostOpenCode}))
	defer func() { _ = drv.Close() }()

	// Simulate cache invalidation while the live ListModels call is in flight so
	// fetchModels skips seeding cachedModels yet still returns live provenance.
	tr.onList = func() { drv.InvalidateModelsCache() }

	rm, err := drv.ResolveModel(ctx, "auto:complex")
	if err != nil {
		t.Fatalf("ResolveModel(auto:complex) err = %v", err)
	}
	if rm.Warning != "" {
		t.Fatalf("live result was mislabeled after concurrent invalidation: warning = %q", rm.Warning)
	}
	if cnt, conn := drv.CachedModelStatus(); cnt != 0 || conn {
		t.Fatalf("invalidated live fetch should not have seeded cache, got (%d, %v)", cnt, conn)
	}
}
