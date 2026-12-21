package swarm

import (
	"context"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type recoveryHookLS struct {
	*testFakeLS
	hookMu sync.Mutex
	hook   func()
}

func (h *recoveryHookLS) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	models, err := h.testFakeLS.GetModels(ctx)
	h.hookMu.Lock()
	fn := h.hook
	h.hook = nil
	h.hookMu.Unlock()
	if fn != nil {
		fn()
	}
	return models, err
}

// recoveryHookLS invokes the hook after capturing its response, so a second
// request can complete before the first one returns without timing races.
func TestCatalogObservationSupersededDuringFetch(t *testing.T) {
	for _, path := range []string{"recovery", "dashboard", "cascade", "taper"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			ls := &recoveryHookLS{testFakeLS: newTestFakeLS()}
			m := &Manager{ls: ls, bucketCtrl: NewBucketQuotaController(32), quotaCtrl: NewFamilyQuotaController(32)}
			ls.models = []lsclient.ModelInfo{{ModelEnum: "MODEL_GEMINI_OLD", Label: "Gemini Old", QuotaKnown: true, QuotaPct: 0}}
			fresh := lsclient.ModelInfo{ModelEnum: "MODEL_GEMINI_FRESH", Label: "Gemini Fresh", QuotaKnown: true, QuotaPct: 90}
			ls.hook = func() {
				ls.models = []lsclient.ModelInfo{fresh}
				if _, err := m.EnrichedModels(ctx); err != nil {
					t.Fatal(err)
				}
			}
			var got string
			switch path {
			case "recovery":
				if models := m.refreshRecoveryModels(ctx, false); len(models) == 1 {
					got = models[0].ModelEnum
				}
			case "dashboard":
				models, err := m.EnrichedModels(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if len(models) == 1 {
					got = models[0].ModelEnum
				}
			case "cascade":
				dec, err := ResolveModelWithCascade(ctx, ls, CascadeRequest{Requested: fresh.ModelEnum, StrictPin: true, Buckets: m.bucketCtrl})
				if err != nil {
					t.Fatal(err)
				}
				got = dec.Resolved.Enum
			case "taper":
				if models, _ := fetchBucketCatalog(ctx, ls, m.bucketCtrl, ""); len(models) == 1 {
					got = models[0].ModelEnum
				}
			}
			if got != fresh.ModelEnum {
				t.Fatalf("routed using %q, want %q", got, fresh.ModelEnum)
			}
			if models := m.bucketCtrl.ModelsSnapshot(); len(models) != 1 || models[0].ModelEnum != fresh.ModelEnum || m.quotaCtrl.IsFrozen("google") {
				t.Fatalf("stale fetch changed admission, models=%+v", models)
			}
		})
	}
}

func TestCatalogObservationDuplicateAndInvalidated(t *testing.T) {
	m := &Manager{bucketCtrl: NewBucketQuotaController(32), quotaCtrl: NewFamilyQuotaController(32)}
	fresh := []lsclient.ModelInfo{{ModelEnum: "MODEL_GEMINI_FRESH", Label: "Gemini Fresh", QuotaKnown: true, QuotaPct: 90}}
	stale := []lsclient.ModelInfo{{ModelEnum: "MODEL_GEMINI_OLD", Label: "Gemini Old", QuotaKnown: true, QuotaPct: 0}}
	obs := m.beginCatalogObservation()
	obs.apply(fresh)
	if m.bucketCtrl.UpdateFromModelsSeq(obs.bucketSeq, stale) || m.quotaCtrl.UpdateFromModelsSeq(obs.familySeq, stale) || m.bucketCtrl.ForgetModelsSnapshotSeq(obs.bucketSeq) {
		t.Fatal("accepted a replayed observation")
	}
	if models := obs.apply(stale); len(models) != 1 || models[0].ModelEnum != fresh[0].ModelEnum {
		t.Fatalf("duplicate observation replaced accepted snapshot: %+v", models)
	}
	ls := &recoveryHookLS{testFakeLS: newTestFakeLS()}
	ls.models = stale
	ls.hook = func() { m.bucketCtrl.ForgetModelsSnapshot() }
	if _, err := ResolveModelWithCascade(context.Background(), ls, CascadeRequest{Requested: stale[0].ModelEnum, StrictPin: true, Buckets: m.bucketCtrl}); err == nil {
		t.Fatal("routed a response after its catalog was invalidated")
	}
	if models := m.bucketCtrl.ModelsSnapshot(); len(models) > 0 {
		t.Fatalf("invalidated catalog repopulated by a stale response: %+v", models)
	}
}
