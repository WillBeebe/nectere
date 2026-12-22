package policyopt

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	guidepolicy "github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nexum/v3/nex"
)

type testSigner struct{ id nex.Identity }

func (s testSigner) SignDomain(domain string, v any) ([]byte, error) {
	return nex.Sign(s.id, domain, v), nil
}

func TestOptimizerAutoApplyTaperAndGuideAndRejectUntrustedRemote(t *testing.T) {
	dir := t.TempDir()
	swarmsDir := filepath.Join(dir, "swarms", "s1")
	taperOv := filepath.Join(dir, "model-tapers", "bundle.json")
	guideOv := filepath.Join(dir, "model-guides", "bundle.json")

	evStore, err := codevents.OpenStore(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	// 3 local warm KV-cache preserve events for codex->codex-alias should be auto-applied.
	for i := 0; i < 3; i++ {
		if _, err := evStore.Append(codevents.Record{
			Attrs:        map[string]string{"pair": "codex->codex-alias", "profile": "codex"},
			Component:    "taper",
			Kind:         "kv_cache",
			Action:       "kv_cache_observed",
			Outcome:      "preserve",
			CodifyTarget: codevents.TargetModelTaper,
			Count:        1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 5 untrusted remote KV-cache events for sonnet->sonnet-evil MUST be ignored.
	remoteID, _ := nex.NewIdentity()
	for i := 0; i < 5; i++ {
		env, err := codevents.Sign(remoteID, codevents.Record{
			Attrs:            map[string]string{"pair": "sonnet->sonnet-evil", "profile": "sonnet"},
			Component:        "taper",
			Kind:             "kv_cache",
			Action:           "kv_cache_observed",
			Outcome:          "preserve",
			CodifyTarget:     codevents.TargetModelTaper,
			ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
			Count:            1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := evStore.AppendRemote(env); err != nil {
			t.Fatal(err)
		}
	}

	// 12 accepted guide observations for "pro" should bump score +5 (50 -> 55).
	coordID, _ := nex.NewIdentity()
	coordPub, _ := coordID.Public()
	gBase, err := modelguide.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	work := guidepolicy.Work{Role: "implement", Tier: "standard", ReadOnly: false}
	adv := gBase.Evaluate("pro", work)
	for i := 0; i < modelguide.MinimumSamples; i++ {
		if err := modelguide.Record(swarmsDir, modelguide.Observation{
			Head:        fmt.Sprintf("ghead-%d", i),
			Generation:  1,
			Guide:       "pro",
			Revision:    adv.Digest,
			Work:        work,
			Score:       adv.Score,
			BriefDigest: guidepolicy.Digest(adv.Brief),
			Outcome:     "accept",
			Completed:   true,
		}, coordPub, testSigner{id: coordID}); err != nil {
			t.Fatal(err)
		}
	}

	opt := New(Config{
		DataDir:             dir,
		SwarmsDir:           filepath.Join(dir, "swarms"),
		TaperOverlayPath:    taperOv,
		GuideOverlayPath:    guideOv,
		Events:              evStore,
		AutoApply:           true,
		ActivateLive:        false, // keep process-wide active catalog untouched in unit test
		MinLLMTriggerEvents: 100,
	})
	res, err := opt.RunOnce(context.Background(), "unit_test")
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !res.TaperApplied || res.TaperSnapshotSeq != 1 {
		t.Fatalf("expected taper auto-apply seq 1, got %+v", res)
	}
	if !res.GuideApplied || res.GuideSnapshotSeq != 1 {
		t.Fatalf("expected guide auto-apply seq 1, got %+v", res)
	}
	if res.EventsFariPath == "" || len(res.EventsFariSHA256) != 64 {
		t.Fatalf("expected events Fari snapshot, got %+v", res)
	}

	tCat, _, err := loadTaperCatalog(taperOv)
	if err != nil {
		t.Fatal(err)
	}
	if st, _, ok := tCat.PairKV("codex", "codex-alias"); !ok || st != policy.KVPreserve {
		t.Fatalf("expected codex->codex-alias preserve, got (%q, %v)", st, ok)
	}
	if _, _, ok := tCat.PairKV("sonnet", "sonnet-evil"); ok {
		t.Fatal("untrusted remote peer event leaked into local taper overlay")
	}
	gCat, _, err := loadGuideCatalog(guideOv)
	if err != nil {
		t.Fatal(err)
	}
	if got := gCat.Evaluate("pro", work).Score; got != adv.Score+5 {
		t.Fatalf("expected pro guide score %d, got %d", adv.Score+5, got)
	}
}

func TestLoopbackHTTPTriggerAndSafetyClamp(t *testing.T) {
	if _, err := NewLoopbackHTTPTrigger("https://example.com/api/chat", "m"); err == nil {
		t.Fatal("expected non-loopback URL rejection")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"message": map[string]string{
				"content": `{"summary":"tighten flash","params":[{"profile":"flash","key":"min_conf_model","value":99,"reason":"test clamp"},{"profile":"default","key":"min_conf_model","value":99,"reason":"must ignore default"}],"rules":[{"profile":"flash","state":{"direction":"up","category":"model_tier","ctx_bin":"small","cache_state":"warm","remaining_bin":"short"},"action":"keep","reason":"must ignore up"}]}`,
			},
		})
	}))
	defer srv.Close()

	tr, err := NewLoopbackHTTPTrigger(srv.URL, "local-test-model")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	evStore, _ := codevents.OpenStore(dir, nil)
	for i := 0; i < 6; i++ {
		_, _ = evStore.Append(codevents.Record{
			Component: "quota",
			Kind:      "overshoot",
			Action:    "bucket_overshoot",
			Outcome:   "error",
			Count:     1,
		})
	}
	taperOv := filepath.Join(dir, "model-tapers", "bundle.json")
	opt := New(Config{
		DataDir:             dir,
		TaperOverlayPath:    taperOv,
		GuideOverlayPath:    filepath.Join(dir, "model-guides", "bundle.json"),
		Events:              evStore,
		Trigger:             tr,
		AutoApply:           true,
		ActivateLive:        false,
		MinLLMTriggerEvents: 5,
	})
	base, _ := modeltaper.BuiltinCatalog()
	before := base.ParamsFor("flash").MinConfModel
	res, err := opt.RunOnce(context.Background(), "trigger_test")
	if err != nil {
		t.Fatal(err)
	}
	if !res.LLMTriggered || !res.TaperApplied {
		t.Fatalf("expected LLMTriggered & TaperApplied, got %+v", res)
	}
	afterCat, _, err := loadTaperCatalog(taperOv)
	if err != nil {
		t.Fatal(err)
	}
	after := afterCat.ParamsFor("flash").MinConfModel
	if after != before+modeltaper.MaxParamDeltaPerCycle {
		t.Fatalf("expected clamp to %d (+%d), got %d", before+modeltaper.MaxParamDeltaPerCycle, modeltaper.MaxParamDeltaPerCycle, after)
	}
	upAdv := afterCat.Evaluate("flash", policy.State{Direction: "up", Category: "model_tier", ContextBin: "small", CacheState: "warm", RemainingBin: "short"})
	if upAdv.Action != policy.ActionEscalate {
		t.Fatalf("LLM suggestion mutated upward escalation rule: %+v", upAdv)
	}
}
