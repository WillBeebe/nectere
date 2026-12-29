package swarm

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

type failingQueryBoardStore struct {
	SwarmStateStore
	err error
}

func (s *failingQueryBoardStore) QueryBoard(BoardPageQuery) ([]BoardEntry, error) {
	return nil, s.err
}

type customMetaHost struct {
	*testFakeLS
	meta harness.Meta
}

func (h *customMetaHost) DriverMeta() harness.Meta {
	return h.meta
}

type fixedCostMeter struct {
	reading TrialCostReading
}

func (m fixedCostMeter) RootCost(*SwarmSnapshot) TrialCostReading {
	return m.reading
}

// validStarterClock stays inside the embedded starter bundle window [2026-12-20, 2027-03-20].
func validStarterClock() time.Time {
	return time.Unix(1798000000, 0).UTC()
}

func slowEventsFor(a, b, outcome, n int) []memoria.Event {
	out := make([]memoria.Event, n)
	for i := range out {
		out[i] = memoria.Event{A: a, B: b, Outcome: outcome}
	}
	return out
}

func newD1Harness(t *testing.T, now time.Time) *testHarness {
	t.Helper()
	t.Setenv(EnvStarterMemoria, "")
	t.Setenv(EnvMemoriaTrialRevision, "")
	withSyntheticMultiBucketProfile(t)
	h := newTestHarness(t)
	h.mgr.SetImpactRecorder(impact.New(now))
	h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })
	return h
}

func installD1SignedOverlay(t *testing.T, createdAt, expiresAt time.Time, row6 [3]float64, mode taperpolicy.ModelMode, priorWeight int) string {
	t.Helper()
	origOverlay := overlay.Active()
	t.Cleanup(func() {
		_, _ = overlay.Reload("", overlay.WithForceBuiltin(false))
		if origOverlay != nil {
			overlay.SetActive(origOverlay)
		}
	})
	seed := sha256.Sum256([]byte("d1-swarm-overlay-key"))
	priv := ed25519.NewKeyFromSeed(seed[:])
	pub := priv.Public().(ed25519.PublicKey)
	pubHex := hex.EncodeToString(pub)

	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	noErr(t, err)
	sb := *emb
	sb.Source = startermemoria.SourceSignedLocal
	sb.BundleVersion = "2026.12.26-d1"
	sb.CreatedAtUnix = createdAt.UTC().Unix()
	sb.ExpiresAtUnix = expiresAt.UTC().Unix()
	sb.Duration[6] = row6
	sb.BundleSHA256 = ""
	sb.Signature = ""
	sb.SignerKeyID = ""
	noErr(t, sb.Sign(priv, "d1-k1"))

	rw := rework.DefaultModelV2()
	cr := critic.DefaultPanelWeights()
	b := overlay.Bundle{
		Payload: overlay.Payload{
			SchemaVersion:  overlay.SchemaVersion,
			BundleVersion:  "test-d1-overlay-v1",
			Source:         overlay.SourceSignedLocalOverlay,
			KeyID:          "d1-k1",
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			CreatedAtUnix:  sb.CreatedAtUnix,
			ExpiresAtUnix:  sb.ExpiresAtUnix,
			StarterMemoria: &sb,
			ReworkV2:       &rw,
			EvidenceCritic: &cr,
		},
	}
	noErr(t, overlay.SignBundle(&b, priv, "d1-k1"))
	anchor := overlay.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{"d1-k1": pub},
		Env:         startermemoria.DefaultCompatEnv(),
	}
	cat, err := overlay.CatalogFromBundle(&b, anchor, 1)
	noErr(t, err)
	overlay.SetActive(cat)
	installTestModelTaperParams(t, func(p *taperpolicy.Params) {
		p.StarterMemoriaMode = mode
		p.StarterPriorWeight = priorWeight
		p.CogitoTrustPubkeyHex = pubHex
		p.CogitoTrustKeyID = "d1-k1"
	})
	return pubHex
}

func borderlineRow6Events() []memoria.Event {
	// a=2, b=0 (ctx 6): [2, 7, 15] -> local p[2]=0.625 (<0.65), low TV/KL vs [0.05, 0.15, 0.80].
	// Blended with w=12 -> 0.683 (>=0.65), w=24 -> 0.7125 (>=0.65), w=1 -> 0.632 (<0.65).
	ev := make([]memoria.Event, 0, 24)
	ev = append(ev, slowEventsFor(2, 0, 0, 2)...)
	ev = append(ev, slowEventsFor(2, 0, 1, 7)...)
	ev = append(ev, slowEventsFor(2, 0, 2, 15)...)
	return ev
}

func TestD1_DisabledDefaultAndLegacyUntouched(t *testing.T) {
	now := validStarterClock()
	for _, mode := range []string{"", "forecast"} {
		t.Run("mode_"+mode, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_MEMORIA", mode)
			t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
			h := newD1Harness(t, now)
			if h.mgr.memory.durationUpTrial || h.mgr.memory.trial {
				t.Fatalf("unexpected trial flags for mode %q: %+v", mode, h.mgr.memory)
			}

			a, b := experience.Context(false, 1, 0)
			noErr(t, h.mgr.memory.store.Learn("seed-24", slowEventsFor(a, b, 2, 24)))

			f := h.initSwarm("coord", "Normal run", "Verify disabled mode leaves trials off", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
			})
			w := spawnTaperable(f, "worker", "pro-next")
			spawnParked(f, "witness", RoleVerifier, "opus-high")
			f.task("edit", "Modify one file", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"a.go"}
			})
			f.claim("edit", w.Name)
			st := f.state()
			if st.Tasks["edit"].GraphDifficultyPrior != 0 {
				t.Fatalf("disabled mode altered prior to %d", st.Tasks["edit"].GraphDifficultyPrior)
			}
			f.complete("edit", w.Name, "witness", "done")
			f.finish(SwarmStatusCompleted, false)

			if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.DurationUpTrialID+".json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected no %s ledger, stat err=%v", experience.DurationUpTrialID, err)
			}
			if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.DurationUpTrialID+".protocol.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected no protocol state file, stat err=%v", err)
			}
			dur := surfaceRow(t, h.mgr.Impact(), impact.SurfaceDuration)
			if dur.Evaluated == 0 || dur.Skipped == 0 || dur.Changed != 0 {
				t.Fatalf("expected A3 skipped/off counter without changes, got %+v", dur)
			}
		})
	}
}

func TestD1_LegacyTrialParityAndIsolation(t *testing.T) {
	t.Run("legacy_trial_does_not_touch_duration_up", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		h := newD1Harness(t, validStarterClock())
		a, b := experience.Context(false, 1, 0)
		noErr(t, h.mgr.memory.store.Learn("seed-24", slowEventsFor(a, b, 2, 24)))
		f := h.initSwarm("legacy-0", "Legacy run", "Keep legacy separate", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		f.finish(SwarmStatusCompleted, false)
		if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.TrialID+".json")); err != nil {
			t.Fatalf("expected legacy %s ledger, stat err=%v", experience.TrialID, err)
		}
		if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.DurationUpTrialID+".json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("legacy trial touched %s ledger: err=%v", experience.DurationUpTrialID, err)
		}
	})

	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	now := validStarterClock()
	h := newD1Harness(t, now)

	a, b := experience.Context(false, 1, 0)
	noErr(t, h.mgr.memory.store.Learn("seed-24", slowEventsFor(a, b, 2, 24)))

	for i := range 2 {
		f := h.initSwarm(fmt.Sprintf("d1-%d", i), "D1 run", "Exercise isolated ledger", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		w := spawnTaperable(f, "worker", "pro-next")
		spawnParked(f, "witness", RoleVerifier, "opus-high")
		f.task("edit", "Modify one file", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"a.go"}
		})
		f.claim("edit", w.Name)
		f.complete("edit", w.Name, "witness", "done")
		f.finish(SwarmStatusCompleted, false)
	}

	if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.TrialID+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("duration-up-trial touched legacy %s ledger: err=%v", experience.TrialID, err)
	}
	rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, now.Add(time.Hour))
	noErr(t, err)
	if rep.Protocol == nil || rep.Protocol.Protocol.ProtocolID != experience.DurationUpTrialID {
		t.Fatalf("missing protocol header in report: %+v", rep.Protocol)
	}
	if rep.Overall.Forecast.Assigned != 1 || rep.Overall.Assist.Assigned != 1 {
		t.Fatalf("expected 1 forecast + 1 assist swarm, got forecast=%d assist=%d", rep.Overall.Forecast.Assigned, rep.Overall.Assist.Assigned)
	}
	if got := rep.Overall.Forecast.WouldRaise + rep.Overall.Assist.WouldRaise; got != 2 {
		t.Fatalf("expected would_raise on both arms (total 2), got forecast=%d assist=%d", rep.Overall.Forecast.WouldRaise, rep.Overall.Assist.WouldRaise)
	}
	if rep.Overall.Forecast.Raised != 0 || rep.Overall.Assist.Raised != 1 {
		t.Fatalf("expected raised forecast=0 assist=1, got forecast=%d assist=%d", rep.Overall.Forecast.Raised, rep.Overall.Assist.Raised)
	}
	dur := surfaceRow(t, h.mgr.Impact(), impact.SurfaceDuration)
	if dur.Evaluated != 2 || dur.Skipped != 1 || dur.Changed != 1 {
		t.Fatalf("expected A3 duration evaluated=2 skipped=1 changed=1 across paired arms, got %+v", dur)
	}
}

func TestD1_OddPairRestartAndPreTrialExclusion(t *testing.T) {
	now := validStarterClock()
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	h := newD1Harness(t, now)

	pre := h.initSwarm("pre-trial", "Pre-trial swarm", "Started before duration-up-trial", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})

	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
	h.mgr = h.reopen()
	h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })

	reloadedPre := h.mgr.swarms[pre.id]
	if reloadedPre == nil || reloadedPre.memoryArm != "" {
		t.Fatalf("pre-trial root retroactively enrolled: %v", reloadedPre)
	}

	initAndFinish := func(title string) string {
		f := h.initSwarm(title, "Paired root", "Check deterministic odd pair + restart", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		arm := f.live().memoryArm
		f.finish(SwarmStatusCompleted, false)
		return arm
	}

	a1 := initAndFinish("r1")
	a2 := initAndFinish("r2")
	if a1 == "" || a2 == "" || a1 == a2 {
		t.Fatalf("expected opposite pair arms for r1/r2, got %q / %q", a1, a2)
	}

	h.mgr = h.reopen()
	h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })
	a3 := initAndFinish("r3-odd")

	h.mgr = h.reopen()
	h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })
	a4 := initAndFinish("r4-even")
	if a3 == "" || a4 == "" || a3 == a4 {
		t.Fatalf("expected opposite pair arms across restarts for r3/r4, got %q / %q", a3, a4)
	}

	rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, now.Add(time.Hour))
	noErr(t, err)
	if rep.Overall.Forecast.Assigned != 2 || rep.Overall.Assist.Assigned != 2 {
		t.Fatalf("expected 2 forecast + 2 assist after odd pair + restart, got %+v / %+v", rep.Overall.Forecast, rep.Overall.Assist)
	}
}

func TestD1_ChildInheritanceAndDuplicateTerminal(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	now := validStarterClock()
	h := newD1Harness(t, now)

	parent := h.initSwarm("parent", "Parent swarm", "Check child arm inheritance", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	w := spawnTaperable(parent, "w1", "pro-next")
	spawnParked(parent, "v1", RoleVerifier, "opus-high")
	parent.task("sub", "Delegate subtask", roTask)
	parent.claim("sub", w.Name)

	child := parent.sprout(w.Name, "sub", "child-work", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	if child.live().memoryArm == "" || child.live().memoryArm != parent.live().memoryArm {
		t.Fatalf("child arm %q != parent arm %q", child.live().memoryArm, parent.live().memoryArm)
	}
	cw := spawnTaperable(child, "cw1", "pro-next")
	spawnParked(child, "cv1", RoleVerifier, "opus-high")
	child.task("child-leaf", "Execute child leaf", roTask)
	child.claim("child-leaf", cw.Name)
	child.complete("child-leaf", cw.Name, "cv1", "child ok")

	childSnap := child.finish(SwarmStatusCompleted, false)
	parent.complete("sub", w.Name, "v1", "ok")
	snap := parent.finish(SwarmStatusCompleted, false)
	// Duplicate terminal finish events on both child and parent must be idempotent.
	h.mgr.finishMemoryTrial(child.live(), childSnap)
	h.mgr.finishMemoryTrial(parent.live(), snap)
	h.mgr.finishMemoryTrial(parent.live(), snap)

	rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, now.Add(time.Hour))
	noErr(t, err)
	total := rep.Overall.Forecast.Assigned + rep.Overall.Assist.Assigned
	tasks := rep.Overall.Forecast.Tasks + rep.Overall.Assist.Tasks
	if total != 1 || tasks != 2 {
		t.Fatalf("expected 1 distinct root and 2 recorded tasks (parent+child), got roots=%d tasks=%d", total, tasks)
	}
}

func TestD1_UnsupportedHostAndDriftStopsWithoutRepin(t *testing.T) {
	now := validStarterClock()

	t.Run("unsupported_claude_and_disconnected_codex", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		for _, meta := range []harness.Meta{
			{Name: harness.HostClaude, Connected: true},
			{Name: harness.HostCodex, Connected: false},
		} {
			fake := newTestFakeLS()
			h := &testHarness{t: t, ctx: context.Background(), dir: t.TempDir(), ls: fake}
			h.mgr = h.initManager(&customMetaHost{testFakeLS: fake, meta: meta}, harnessConfig{poll: time.Hour, wake: time.Hour})
			h.mgr.promptSupervisor.Stop()
			h.mgr.waker.Stop()
			h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })

			f := h.initSwarm("unsupported", "Unsupported host", "Must not enroll", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
			})
			if f.live().memoryArm != "" {
				t.Fatalf("host %+v unexpectedly enrolled root with arm %q", meta, f.live().memoryArm)
			}
			f.finish(SwarmStatusCompleted, false)
		}
	})

	t.Run("catalog_drift_stops_enrollment_preserve_existing", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		clock := now
		h := newD1Harness(t, clock)
		h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return clock })

		f1 := h.initSwarm("enrolled-before-drift", "Before drift", "Should enroll", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		arm1 := f1.live().memoryArm
		if arm1 == "" {
			t.Fatal("expected initial supported host root to enroll")
		}

		// Publish an ordinary Learn batch; D1 frozen protocol version must stay untouched while s.Learn advances.
		beforeVer, err := h.mgr.memory.store.CurrentVersion()
		noErr(t, err)
		noErr(t, h.mgr.memory.store.Learn("post-freeze-noise", slowEventsFor(0, 0, 2, 24)))
		afterVer, err := h.mgr.memory.store.CurrentVersion()
		noErr(t, err)
		if beforeVer == afterVer {
			t.Fatal("expected ordinary Learn to advance local CurrentVersion")
		}
		if _, fm := f1.mgr.loadDurationUpFrozenModelLocked(f1.live()); fm == nil {
			t.Fatal("expected frozen D1 model to stay valid after unrelated Learn batch")
		}

		// Model catalog drift must stop new enrollment and record explicit reason without altering enrolled arm.
		h.ls.setModels([]lsclient.ModelInfo{
			{ModelEnum: "MODEL_GEMINI_PRO", IsDefault: true},
			{ModelEnum: "extra-model-drift"},
		})
		f2 := h.initSwarm("after-catalog-drift", "After drift", "Must stop cleanly", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f2.live().memoryArm != "" {
			t.Fatalf("expected drifted root to skip enrollment, got %q", f2.live().memoryArm)
		}
		rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, clock)
		noErr(t, err)
		if rep.Protocol == nil || !rep.Protocol.Stopped || rep.Protocol.StopReason != "model_catalog_changed" {
			t.Fatalf("expected model_catalog_changed stop reason, got %+v", rep.Protocol)
		}
		// Restart still lets already-enrolled root rejoin its arm for clean finish analysis.
		h.mgr = h.reopen()
		h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return clock })
		reloaded := h.mgr.swarms[f1.id]
		if reloaded == nil || reloaded.memoryArm != arm1 {
			t.Fatalf("expected enrolled root to preserve arm %q across stop+restart, got %+v", arm1, reloaded)
		}
	})

	t.Run("starter_expiry_exact_second_stops_enrollment", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		emb, err := startermemoria.LoadEmbeddedStarterBundle()
		noErr(t, err)
		clock := time.Unix(emb.ExpiresAtUnix-1, 0).UTC()
		h := newD1Harness(t, clock)
		h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return clock })

		f1 := h.initSwarm("before-expiry", "1s before expiry", "Enroll", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f1.live().memoryArm == "" {
			t.Fatal("expected enrollment 1s before starter expiry")
		}
		// Exact expiry second must stop enrollment.
		clock = time.Unix(emb.ExpiresAtUnix, 0).UTC()
		f2 := h.initSwarm("at-expiry", "Exact expiry second", "Must stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f2.live().memoryArm != "" {
			t.Fatalf("expected exact expiry second to stop enrollment, got %q", f2.live().memoryArm)
		}
		rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, clock)
		noErr(t, err)
		if rep.Protocol == nil || !rep.Protocol.Stopped || rep.Protocol.StopReason != "starter_expired" {
			t.Fatalf("expected starter_expired stop, got %+v", rep.Protocol)
		}
	})

	t.Run("stale_overlay_past_90d_stops_enrollment", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		created := now
		installD1SignedOverlay(t, created, created.Add(365*24*time.Hour), [3]float64{0.05, 0.15, 0.80}, taperpolicy.ModelModeActive, 12)
		clock := created.Add(time.Hour)
		h := newD1Harness(t, clock)
		h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return clock })

		f1 := h.initSwarm("fresh-overlay", "Fresh", "Enroll", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f1.live().memoryArm == "" {
			t.Fatal("expected enrollment for fresh overlay")
		}
		// 90d+1s old: still 275d before expires_at, must stop as starter_stale.
		clock = created.Add(startermemoria.DefaultMaxAge + time.Second)
		f2 := h.initSwarm("stale-overlay", "Stale", "Must stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f2.live().memoryArm != "" {
			t.Fatalf("expected stale overlay to stop enrollment, got %q", f2.live().memoryArm)
		}
		rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, clock)
		noErr(t, err)
		if rep.Protocol == nil || !rep.Protocol.Stopped || rep.Protocol.StopReason != "starter_stale" {
			t.Fatalf("expected starter_stale stop, got %+v", rep.Protocol)
		}
	})
}

func TestD1_FrozenForecastInputsResistLiveModeAndWeightChanges(t *testing.T) {
	created := validStarterClock()
	now := created.Add(time.Hour)
	row6 := [3]float64{0.05, 0.15, 0.80}
	evalPrior := func(h *testHarness, f *swarmFixture) (int, bool, bool) {
		live := f.live()
		live.mu.Lock()
		defer live.mu.Unlock()
		live.memoryArm = experience.AssistArm
		tk := &TaskRecord{Name: "t", OwnedPaths: []string{"a.go"}, Generation: 0}
		p := h.mgr.durationPriorLocked(live, tk, 0)
		wr, known := h.mgr.durationUpWouldRaiseLocked(live, tk)
		return p, wr, known
	}

	t.Run("active_to_shadow_and_off_keeps_enrolled_frozen_and_stops_new", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		installD1SignedOverlay(t, created, created.Add(30*24*time.Hour), row6, taperpolicy.ModelModeActive, 12)

		// Control precondition: a protocol frozen in shadow mode does not blend starter and stays at 0.
		hShadow := newD1Harness(t, now)
		t.Setenv(EnvStarterMemoria, "shadow")
		noErr(t, hShadow.mgr.memory.store.Learn("b24", borderlineRow6Events()))
		fShadow := hShadow.initSwarm("shadow-base", "Shadow", "Check local-only baseline", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if p, wr, known := evalPrior(hShadow, fShadow); p != 0 || wr || !known {
			t.Fatalf("shadow baseline precondition failed: prior=%d wr=%v known=%v", p, wr, known)
		}

		// Freeze active protocol with w=12.
		h := newD1Harness(t, now)
		t.Setenv(EnvStarterMemoria, "active")
		noErr(t, h.mgr.memory.store.Learn("b24", borderlineRow6Events()))
		f1 := h.initSwarm("active-r1", "Active r1", "Frozen active", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("active frozen prior expected (1, true, true), got (%d, %v, %v)", p, wr, known)
		}

		// Flip live starter mode to shadow, then off: enrolled root MUST keep frozen active forecast.
		t.Setenv(EnvStarterMemoria, "shadow")
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("live shadow altered enrolled root: (%d, %v, %v)", p, wr, known)
		}
		t.Setenv(EnvStarterMemoria, "off")
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("live off altered enrolled root: (%d, %v, %v)", p, wr, known)
		}

		// New enrollment under shadow must stop with starter_mode_changed while f1 remains frozen on active.
		t.Setenv(EnvStarterMemoria, "shadow")
		f2 := h.initSwarm("after-shadow", "After shadow", "Must stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f2.live().memoryArm != "" {
			t.Fatalf("expected f2 rejected after active->shadow, got %q", f2.live().memoryArm)
		}
		st, err := h.mgr.memory.store.ReadProtocol(experience.DurationUpTrialID)
		noErr(t, err)
		if !st.Stopped || st.StopReason != "starter_mode_changed" || st.Protocol.StarterMode != "active" {
			t.Fatalf("expected starter_mode_changed stop with frozen active mode, got %+v", st)
		}
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("post-stop enrolled root lost frozen active forecast: (%d, %v, %v)", p, wr, known)
		}
	})

	t.Run("prior_weight_24_to_1_keeps_enrolled_frozen_and_stops_new", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		pubHex := installD1SignedOverlay(t, created, created.Add(30*24*time.Hour), row6, taperpolicy.ModelModeActive, 1)

		// Control precondition: w=1 yields 0.632 < 0.65 -> prior 0.
		hLow := newD1Harness(t, now)
		noErr(t, hLow.mgr.memory.store.Learn("b24", borderlineRow6Events()))
		fLow := hLow.initSwarm("low-w", "Weight 1", "Check w=1 baseline", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if p, wr, known := evalPrior(hLow, fLow); p != 0 || wr || !known {
			t.Fatalf("w=1 precondition failed: prior=%d wr=%v known=%v", p, wr, known)
		}

		// Freeze with w=24 -> 0.7125 >= 0.65 -> prior 1.
		installTestModelTaperParams(t, func(p *taperpolicy.Params) {
			p.StarterMemoriaMode = taperpolicy.ModelModeActive
			p.StarterPriorWeight = 24
			p.CogitoTrustPubkeyHex = pubHex
			p.CogitoTrustKeyID = "d1-k1"
		})
		h := newD1Harness(t, now)
		noErr(t, h.mgr.memory.store.Learn("b24", borderlineRow6Events()))
		f1 := h.initSwarm("high-w-r1", "Weight 24", "Frozen w=24", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("w=24 frozen prior expected (1, true, true), got (%d, %v, %v)", p, wr, known)
		}

		// Change live StarterPriorWeight to 1: enrolled root MUST keep frozen w=24.
		installTestModelTaperParams(t, func(p *taperpolicy.Params) {
			p.StarterMemoriaMode = taperpolicy.ModelModeActive
			p.StarterPriorWeight = 1
			p.CogitoTrustPubkeyHex = pubHex
			p.CogitoTrustKeyID = "d1-k1"
		})
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("live weight=1 altered enrolled root: (%d, %v, %v)", p, wr, known)
		}

		// New enrollment under w=1 stops with starter_blend_changed.
		f2 := h.initSwarm("after-weight-change", "After weight change", "Must stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f2.live().memoryArm != "" {
			t.Fatalf("expected f2 rejected after weight change, got %q", f2.live().memoryArm)
		}
		st, err := h.mgr.memory.store.ReadProtocol(experience.DurationUpTrialID)
		noErr(t, err)
		if !st.Stopped || st.StopReason != "starter_blend_changed" || st.Protocol.StarterBlend == nil || st.Protocol.StarterBlend.PriorWeight != 24 {
			t.Fatalf("expected starter_blend_changed stop with frozen PriorWeight=24, got %+v", st)
		}
		if p, wr, known := evalPrior(h, f1); p != 1 || !wr || !known {
			t.Fatalf("post-stop enrolled root lost frozen w=24 forecast: (%d, %v, %v)", p, wr, known)
		}
	})
}

func TestD1_Threshold23vs24AndZeroDownwardWakeRework(t *testing.T) {
	now := validStarterClock()

	t.Run("23_vs_24_evidence_and_gen0_only", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		h := newD1Harness(t, now)

		a, b := experience.Context(false, 1, 0)
		noErr(t, h.mgr.memory.store.Learn("seed-23", slowEventsFor(a, b, 2, 23)))

		f23 := h.initSwarm("root-23", "Boundary 23", "Must stay unraised", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		live23 := f23.live()
		live23.mu.Lock()
		live23.memoryArm = experience.AssistArm
		t0 := &TaskRecord{Name: "t0", OwnedPaths: []string{"a.go"}, Generation: 0}
		got23 := h.mgr.durationPriorLocked(live23, t0, 0)
		live23.mu.Unlock()
		if got23 != 0 {
			t.Fatalf("23 observations unexpectedly raised prior to %d", got23)
		}

		// Reset directory with >=24 observations and test gen 0 raise vs gen 1 ineligible.
		h2 := newD1Harness(t, now)
		noErr(t, h2.mgr.memory.store.Learn("seed-24", slowEventsFor(a, b, 2, 24)))
		f24 := h2.initSwarm("root-24", "Boundary 24", "Gen 0 raises in assist arm", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		live24 := f24.live()
		live24.mu.Lock()
		live24.memoryArm = experience.ForecastArm
		ctrlPrior := h2.mgr.durationPriorLocked(live24, &TaskRecord{Name: "ctrl", OwnedPaths: []string{"a.go"}}, 0)
		live24.memoryArm = experience.AssistArm
		treatGen0 := h2.mgr.durationPriorLocked(live24, &TaskRecord{Name: "g0", OwnedPaths: []string{"a.go"}, Generation: 0}, 0)
		treatGen1 := h2.mgr.durationPriorLocked(live24, &TaskRecord{Name: "g1", OwnedPaths: []string{"a.go"}, Generation: 1}, 0)
		live24.mu.Unlock()
		if ctrlPrior != 0 || treatGen0 != 1 || treatGen1 != 0 {
			t.Fatalf("unexpected priors ctrl=%d treatGen0=%d treatGen1=%d", ctrlPrior, treatGen0, treatGen1)
		}
	})

	t.Run("zero_downward_wake_or_rework_on_fast_readonly_codex", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		models := []lsclient.ModelInfo{{ModelEnum: "gpt-test", IsDefault: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}}}
		ls := newTestFakeLS()
		ls.setModels(models)
		h := &testHarness{t: t, ctx: context.Background(), dir: t.TempDir(), ls: ls}
		h.mgr = h.initManager(&codexRecoveryHost{ls}, harnessConfig{poll: time.Hour, wake: time.Hour})
		h.mgr.promptSupervisor.Stop()
		h.mgr.waker.Stop()
		h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })

		// Seed 24 fast observations BEFORE first initSwarm so the frozen protocol actually contains them.
		a, b := experience.Context(true, 0, 0)
		noErr(t, h.mgr.memory.store.Learn("fast-24", slowEventsFor(a, b, 0, 24)))
		f2 := h.initSwarm("fast-root", "Fast read-only", "Verify zero downward/wake", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if h.mgr.memory.trial || h.mgr.memory.rework {
			t.Fatalf("expected trial=false rework=false in duration-up-trial, got %+v", h.mgr.memory)
		}
		live := f2.live()
		live.mu.Lock()
		live.memoryArm = experience.AssistArm
		_, fm := h.mgr.loadDurationUpFrozenModelLocked(live)
		if fm == nil || fm.Forecast(a, b).Evidence != 24 || fm.Forecast(a, b).Probabilities[0] < 0.65 {
			t.Fatalf("frozen model missing fast-24 precondition: fm=%v", fm)
		}
		ro := TaskRecord{Name: "ro", ReadOnly: true, CostTier: "trivial", Generation: 0}
		gotPrior := h.mgr.durationPriorLocked(live, &ro, 0)
		member := MemberRecord{Name: "analyst", Role: RoleWorker, ModelEnum: "gpt-test:medium"}
		meta := map[string]string{}
		gotWake := h.mgr.memoryWakeModelLocked(live, &ro, &member, member.ModelEnum, meta)
		live.mu.Unlock()
		if gotPrior != 0 || gotWake != "gpt-test:medium" || meta["duration_effort_requested"] != "" {
			t.Fatalf("duration-up-trial caused downward/wake adjustment: prior=%d wake=%q meta=%v", gotPrior, gotWake, meta)
		}
	})
}

func TestD1_StrictPinMissingBoardCostMeterAndTrafficExclusion(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	now := validStarterClock()
	h := newD1Harness(t, now)

	a, b := experience.Context(false, 1, 0)
	noErr(t, h.mgr.memory.store.Learn("seed-24", slowEventsFor(a, b, 2, 24)))

	// Benchmark soak traffic must be excluded cleanly.
	soak := h.initSwarm("soak", "[BENCHMARK-SOAK] noise", "Ignore soak", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	if soak.live().memoryArm != "" {
		t.Fatalf("expected [BENCHMARK-SOAK] exclusion, got arm %q", soak.live().memoryArm)
	}
	soak.finish(SwarmStatusCompleted, false)

	// Root 1: strict pin + absent cost meter + simulated missing board on finish.
	f1 := h.initSwarm("strict-missing-board", "Strict + missing board", "Verify strict pin and missing board accounting", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	wStrict := spawnParked(f1, "strict-w", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	spawnParked(f1, "v1", RoleVerifier, "opus-high")
	f1.task("t1", "Slow write", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
	claim := f1.claim("t1", wStrict.Name)
	afterStrict := f1.state().Members[wStrict.Name]
	if claim.ClaimModelSHA256 == "" || !afterStrict.ExplicitModelPin || afterStrict.ModelEnum != wStrict.ModelEnum {
		t.Fatalf("strict pin was not preserved: before=%+v after=%+v", wStrict, afterStrict)
	}
	f1.complete("t1", wStrict.Name, "v1", "ok")
	live1 := f1.live()
	live1.mu.Lock()
	live1.stateStore = &failingQueryBoardStore{SwarmStateStore: live1.stateStore, err: errors.New("simulated board missing")}
	live1.mu.Unlock()
	f1.finish(SwarmStatusCompleted, false)

	// Root 2: injected valid cost meter.
	h.mgr.SetDurationUpCostMeter(fixedCostMeter{reading: TrialCostReading{Known: true, Unit: "usd", Value: 0.42}})
	f2 := h.initSwarm("cost-known", "Cost meter known", "Verify cost propagation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	w2 := spawnTaperable(f2, "w2", "pro-next")
	spawnParked(f2, "v2", RoleVerifier, "opus-high")
	f2.task("t2", "Slow write", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
	f2.claim("t2", w2.Name)
	f2.complete("t2", w2.Name, "v2", "ok")
	f2.finish(SwarmStatusCompleted, false)

	// Root 3: invalid NaN meter output must normalize to cost_known=false.
	h.mgr.SetDurationUpCostMeter(fixedCostMeter{reading: TrialCostReading{Known: true, Unit: "usd", Value: math.NaN()}})
	f3 := h.initSwarm("cost-nan", "Invalid cost", "Reject NaN meter output", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	f3.finish(SwarmStatusCompleted, false)

	rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, now.Add(time.Hour))
	noErr(t, err)
	totalSwarms := rep.Overall.Forecast.Assigned + rep.Overall.Assist.Assigned
	totalMissing := rep.Overall.Forecast.MissingBoard + rep.Overall.Assist.MissingBoard
	totalUnknown := rep.Overall.Forecast.Unknown + rep.Overall.Assist.Unknown
	totalSwitched := rep.Overall.Forecast.Switched + rep.Overall.Assist.Switched
	totalCostKnown := rep.Overall.Forecast.CostKnownRoots + rep.Overall.Assist.CostKnownRoots
	totalCostUnknown := rep.Overall.Forecast.CostUnknownRoots + rep.Overall.Assist.CostUnknownRoots
	costVal := rep.Overall.Forecast.CostValueTotal + rep.Overall.Assist.CostValueTotal
	if totalSwarms != 3 || totalMissing != 1 || totalUnknown < 1 || totalSwitched != 0 {
		t.Fatalf("unexpected totals swarms=%d missing=%d unknown=%d switched=%d (rep=%+v)", totalSwarms, totalMissing, totalUnknown, totalSwitched, rep)
	}
	if totalCostKnown != 1 || totalCostUnknown != 2 || math.Abs(costVal-0.42) > 1e-6 {
		t.Fatalf("unexpected cost rollup known=%d unknown=%d val=%v", totalCostKnown, totalCostUnknown, costVal)
	}
}

func TestD1_BinaryCohortUnknownAndDrift(t *testing.T) {
	now := validStarterClock()

	t.Run("unknown_binary_refuses_to_freeze", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		for _, bad := range []string{"", "unknown", "dev", "(devel)", "none"} {
			h := newD1Harness(t, now)
			h.mgr.SetDurationUpBinaryCohortForTests(func() string { return bad })
			f := h.initSwarm("bad-bin", "Unknown binary", "Must not freeze", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
			})
			if f.live().memoryArm != "" || h.mgr.LastDurationUpSkipReason() != "binary_cohort_unknown" {
				t.Fatalf("binary=%q: arm=%q skip=%q", bad, f.live().memoryArm, h.mgr.LastDurationUpSkipReason())
			}
			if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.DurationUpTrialID+".protocol.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("binary=%q: expected no protocol file frozen, err=%v", bad, err)
			}
		}
	})

	t.Run("binary_upgrade_and_post_freeze_unknown_stop_enrollment", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		bin := "2.6.2+aaa111222333"
		h := newD1Harness(t, now)
		h.mgr.SetDurationUpBinaryCohortForTests(func() string { return bin })
		f1 := h.initSwarm("v1-bin", "Old binary", "Enroll", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f1.live().memoryArm == "" {
			t.Fatal("expected initial enrollment")
		}
		bin = "2.6.3+bbb222333444"
		f2 := h.initSwarm("v2-bin", "Upgraded binary", "Must stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if f2.live().memoryArm != "" {
			t.Fatalf("expected upgraded binary not to enroll, got %q", f2.live().memoryArm)
		}
		rep, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, now)
		noErr(t, err)
		if rep.Protocol == nil || !rep.Protocol.Stopped || rep.Protocol.StopReason != "binary_cohort_changed" || rep.Protocol.Protocol.BinaryCohort != "2.6.2+aaa111222333" {
			t.Fatalf("unexpected protocol state after binary upgrade: %+v", rep.Protocol)
		}

		// Transition from known to unknown after freeze stops with binary_cohort_unknown.
		bin2 := "2.6.2+aaa111222333"
		h2 := newD1Harness(t, now)
		h2.mgr.SetDurationUpBinaryCohortForTests(func() string { return bin2 })
		_ = h2.initSwarm("ok-bin", "Known binary", "Enroll", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		bin2 = "unknown"
		fUnk := h2.initSwarm("unk-bin", "Unknown binary", "Stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if fUnk.live().memoryArm != "" {
			t.Fatalf("expected unknown binary not to enroll, got %q", fUnk.live().memoryArm)
		}
		stUnk, err := h2.mgr.memory.store.ReadProtocol(experience.DurationUpTrialID)
		noErr(t, err)
		if !stUnk.Stopped || stUnk.StopReason != "binary_cohort_unknown" {
			t.Fatalf("expected binary_cohort_unknown stop, got %+v", stUnk)
		}
	})
}

func TestD1_CatalogUnavailableAndEmptySkipsWithoutFreezeOrDrift(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	now := validStarterClock()
	h := newD1Harness(t, now)
	initRoot := func(id string) string {
		f := h.initSwarm(id, "Catalog probe", "Test catalog unavailability", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		return f.live().memoryArm
	}

	// Before freeze: timeout/error and empty catalog skip without writing protocol file.
	h.ls.mu.Lock()
	h.ls.modelsErr = context.DeadlineExceeded
	h.ls.mu.Unlock()
	if arm := initRoot("pre-timeout"); arm != "" || h.mgr.LastDurationUpSkipReason() != "model_catalog_unavailable" {
		t.Fatalf("pre-timeout: arm=%q skip=%q", arm, h.mgr.LastDurationUpSkipReason())
	}
	h.ls.mu.Lock()
	h.ls.modelsErr = nil
	h.ls.models = []lsclient.ModelInfo{}
	h.ls.mu.Unlock()
	if arm := initRoot("pre-empty"); arm != "" || h.mgr.LastDurationUpSkipReason() != "model_catalog_unavailable" {
		t.Fatalf("pre-empty: arm=%q skip=%q", arm, h.mgr.LastDurationUpSkipReason())
	}
	if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, experience.DurationUpTrialID+".protocol.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no protocol file frozen on unavailable/empty catalog, err=%v", err)
	}

	// Recover with real catalog: first root freezes and enrolls.
	goodModels := []lsclient.ModelInfo{{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}}
	h.ls.setModels(goodModels)
	arm1 := initRoot("r1-good")
	if arm1 == "" {
		t.Fatal("expected enrollment once catalog recovered")
	}

	// After freeze: transient error/timeout and empty slice skip without stopping protocol as drift.
	h.ls.mu.Lock()
	h.ls.modelsErr = context.DeadlineExceeded
	h.ls.mu.Unlock()
	if arm := initRoot("mid-timeout"); arm != "" || h.mgr.LastDurationUpSkipReason() != "model_catalog_unavailable" {
		t.Fatalf("mid-timeout: arm=%q skip=%q", arm, h.mgr.LastDurationUpSkipReason())
	}
	h.ls.mu.Lock()
	h.ls.modelsErr = nil
	h.ls.models = []lsclient.ModelInfo{}
	h.ls.mu.Unlock()
	if arm := initRoot("mid-empty"); arm != "" || h.mgr.LastDurationUpSkipReason() != "model_catalog_unavailable" {
		t.Fatalf("mid-empty: arm=%q skip=%q", arm, h.mgr.LastDurationUpSkipReason())
	}
	st, err := h.mgr.memory.store.ReadProtocol(experience.DurationUpTrialID)
	noErr(t, err)
	if st.Stopped {
		t.Fatalf("transient catalog unavailability must not stop trial: %+v", st)
	}
	if got := h.mgr.DurationUpSkipCounts()["model_catalog_unavailable"]; got != 4 {
		t.Fatalf("expected 4 model_catalog_unavailable skips, got %d", got)
	}

	// Recover same catalog: next root enrolls and completes the pair.
	h.ls.setModels(goodModels)
	arm2 := initRoot("r2-good")
	if arm2 == "" || arm2 == arm1 {
		t.Fatalf("expected complementary arm after transient catalog recovery, got arm1=%q arm2=%q", arm1, arm2)
	}
}

func TestD1_ExperimentSeedAndExplicitRevisionRejoin(t *testing.T) {
	now := validStarterClock()

	t.Run("experiment_seed_drives_first_pair_assignment", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		const customSeed = "custom-experiment-seed-42"
		sawDisagreement := false
		for i := range 64 {
			h := newD1Harness(t, now)
			h.mgr.SetDurationUpProtocolForTests(&experience.ProtocolSpec{
				ProtocolID:     experience.DurationUpTrialID,
				ExperimentSeed: customSeed,
			}, func() time.Time { return now })
			f := h.initSwarm(fmt.Sprintf("seed-%d", i), "Seed test", "Verify seed hash", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
			})
			seedArm, _ := AssignExperimentArmForExperiment(customSeed, f.id, 50)
			protoArm, _ := AssignExperimentArmForExperiment(experience.DurationUpTrialID, f.id, 50)
			want := experience.ForecastArm
			if seedArm == TaperArmTreatment {
				want = experience.AssistArm
			}
			if f.live().memoryArm != want {
				t.Fatalf("iter %d: got arm %q, want %q (seedArm=%s protoArm=%s)", i, f.live().memoryArm, want, seedArm, protoArm)
			}
			if seedArm != protoArm {
				sawDisagreement = true
				break
			}
		}
		if !sawDisagreement {
			t.Fatal("did not observe a swarm ID where ExperimentSeed and ProtocolID disagreed")
		}
	})

	t.Run("explicit_opt_in_revision_and_old_root_rejoin", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_MEMORIA", "duration-up-trial")
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
		h := newD1Harness(t, now)

		r1 := h.initSwarm("r1", "Rev 1 root", "Remains active across revision bump", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		arm1 := r1.live().memoryArm
		if arm1 == "" {
			t.Fatal("expected r1 enrolled in v1")
		}
		w1 := spawnTaperable(r1, "w1", "pro-next")
		spawnParked(r1, "v1", RoleVerifier, "opus-high")
		r1.task("p-task", "Parent work", roTask)
		r1.claim("p-task", w1.Name)

		// While v1 is active, requesting v1-r2 must fail closed without creating v1-r2.
		const rev2 = experience.DurationUpTrialID + "-r2"
		t.Setenv(EnvMemoriaTrialRevision, rev2)
		overlap := h.initSwarm("overlap", "Overlap root", "Rejected while v1 active", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if overlap.live().memoryArm != "" {
			t.Fatalf("expected overlapping r2 enrollment rejected, got %q", overlap.live().memoryArm)
		}
		if _, err := os.Stat(filepath.Join(h.mgr.memory.dir, rev2+".protocol.json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("overlapping r2 created protocol file: err=%v", err)
		}

		// Stop v1 explicitly; reject invalid revision overrides cleanly.
		noErr(t, h.mgr.memory.store.StopProtocol(experience.DurationUpTrialID, "operator_stop", now))
		for i, badRev := range []string{experience.TrialID, "../escape", "bad-prefix"} {
			t.Setenv(EnvMemoriaTrialRevision, badRev)
			bad := h.initSwarm(fmt.Sprintf("bad-rev-%d", i), "Bad rev", "Fail closed", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
			})
			if bad.live().memoryArm != "" || h.mgr.LastDurationUpSkipReason() != "invalid_protocol_revision" || h.mgr.DurationUpSkipCounts()["invalid_protocol_revision"] != i+1 {
				t.Fatalf("badRev=%q: arm=%q skip=%q count=%d", badRev, bad.live().memoryArm, h.mgr.LastDurationUpSkipReason(), h.mgr.DurationUpSkipCounts()["invalid_protocol_revision"])
			}
		}

		// Switch to explicit opt-in revision r2 and restart.
		t.Setenv(EnvMemoriaTrialRevision, rev2)
		h.mgr = h.reopen()
		h.mgr.SetDurationUpProtocolForTests(nil, func() time.Time { return now })
		r1.mgr = h.mgr

		reloadedR1 := h.mgr.swarms[r1.id]
		if reloadedR1 == nil || reloadedR1.memoryArm != arm1 {
			t.Fatalf("r1 failed to rejoin v1 across restart+revision bump: got %+v want arm %q", reloadedR1, arm1)
		}

		// Child of r1 inherits v1 arm and records into v1 ledger.
		c1 := r1.sprout(w1.Name, "p-task", "r1-child", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if c1.live().memoryArm != arm1 {
			t.Fatalf("c1 arm %q != r1 arm %q", c1.live().memoryArm, arm1)
		}
		cw := spawnTaperable(c1, "cw", "pro-next")
		spawnParked(c1, "cv", RoleVerifier, "opus-high")
		c1.task("c-task", "Child work", roTask)
		c1.claim("c-task", cw.Name)
		c1.complete("c-task", cw.Name, "cv", "done")
		c1.finish(SwarmStatusCompleted, false)

		// New root r2 enrolls into r2 (not v1).
		r2 := h.initSwarm("r2", "Rev 2 root", "Enrolls in r2", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		if r2.live().memoryArm == "" {
			t.Fatal("expected r2 enrolled in r2 after v1 stopped")
		}
		w2 := spawnTaperable(r2, "w2", "pro-next")
		spawnParked(r2, "v2", RoleVerifier, "opus-high")
		r2.task("r2-task", "Rev 2 work", roTask)
		r2.claim("r2-task", w2.Name)
		r2.complete("r2-task", w2.Name, "v2", "done")
		r2.finish(SwarmStatusCompleted, false)

		// Finish r1 after r2 is already active; r1 + c1 must land strictly in v1.
		r1.complete("p-task", w1.Name, "v1", "done")
		r1.finish(SwarmStatusCompleted, false)

		rep1, err := h.mgr.memory.store.ReportForTrial(experience.DurationUpTrialID, now.Add(2*time.Hour))
		noErr(t, err)
		if gotA, gotT := rep1.Overall.Forecast.Assigned+rep1.Overall.Assist.Assigned, rep1.Overall.Forecast.Tasks+rep1.Overall.Assist.Tasks; gotA != 1 || gotT != 2 {
			t.Fatalf("v1 report mismatch: assigned=%d tasks=%d (rep=%+v)", gotA, gotT, rep1)
		}
		rep2, err := h.mgr.memory.store.ReportForTrial(rev2, now.Add(2*time.Hour))
		noErr(t, err)
		if rep2.Protocol == nil || rep2.Protocol.Stopped {
			t.Fatalf("r2 protocol should remain active: %+v", rep2.Protocol)
		}
		if gotA, gotT := rep2.Overall.Forecast.Assigned+rep2.Overall.Assist.Assigned, rep2.Overall.Forecast.Tasks+rep2.Overall.Assist.Tasks; gotA != 1 || gotT != 1 {
			t.Fatalf("r2 report mismatch: assigned=%d tasks=%d (rep=%+v)", gotA, gotT, rep2)
		}
	})
}
