package lineage

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const pruningOraclePath = "testdata/pruning_oracle.json"

type pruningOracleFixture struct {
	Version  int                       `json:"version"`
	Queued   []pruningQueuedOracleCase `json:"queued"`
	WakeMode []pruningWakeOracleCase   `json:"wake_mode"`
}

type pruningQueuedOracleCase struct {
	State AdmissionQueueState `json:"state"`
	Want  bool                `json:"want"`
}

type pruningWakeOracleCase struct {
	Role          string `json:"role"`
	Depth         int    `json:"depth"`
	HasChildCoord bool   `json:"has_child_coord"`
	ModeOverride  string `json:"mode_override"`
	Want          string `json:"want"`
}

func origIsPurelyAdmissionQueued(s AdmissionQueueState) bool {
	if s.HasActiveTask {
		return false
	}
	if s.HasQueuedTask {
		return true
	}
	if !s.HasReadyUnclaimed {
		return false
	}
	if s.TreeAtConcurrentCap {
		return true
	}
	if s.HasIdleComlinkWorker {
		return false
	}
	return s.LocalAtActiveCap || s.QuotaConstrained || s.BucketHasWaiters
}

func origResolveMultiSwarmWakeMode(cm model.ConvMembership, hasChildCoord bool, modeOverride string) string {
	if hasChildCoord {
		if cm.Depth > 0 && cm.Role == model.RoleCoordinator {
			return model.WakeModeEvents
		}
		return model.WakeModeMentions
	}
	if modeOverride != "" {
		return modeOverride
	}
	if cm.Role == model.RoleCoordinator {
		return model.WakeModeEvents
	}
	return model.WakeModeMentions
}

func TestPruningDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := pruningOracleFixture{Version: 1}
		for mask := 0; mask < 256; mask++ {
			st := AdmissionQueueState{
				HasActiveTask:        mask&(1<<0) != 0,
				HasQueuedTask:        mask&(1<<1) != 0,
				HasReadyUnclaimed:    mask&(1<<2) != 0,
				HasIdleComlinkWorker: mask&(1<<3) != 0,
				TreeAtConcurrentCap:  mask&(1<<4) != 0,
				LocalAtActiveCap:     mask&(1<<5) != 0,
				QuotaConstrained:     mask&(1<<6) != 0,
				BucketHasWaiters:     mask&(1<<7) != 0,
			}
			fix.Queued = append(fix.Queued, pruningQueuedOracleCase{State: st, Want: IsPurelyAdmissionQueued(st)})
		}
		roles := []string{"coordinator", "worker", "verifier", "", "\xff"}
		depths := []int{-1, 0, 1, 2, math.MaxInt}
		overrides := []string{"", "any", "mentions", "events", "\xff", strings.Repeat("m", 2049)}
		for _, r := range roles {
			for _, d := range depths {
				for _, hc := range []bool{false, true} {
					for _, ov := range overrides {
						cm := model.ConvMembership{Role: r, Depth: d}
						fix.WakeMode = append(fix.WakeMode, pruningWakeOracleCase{
							Role: r, Depth: d, HasChildCoord: hc, ModeOverride: ov,
							Want: ResolveMultiSwarmWakeMode(cm, hc, ov),
						})
					}
				}
			}
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(pruningOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pruningOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(pruningOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", pruningOraclePath, err)
	}
	var fix pruningOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", pruningOraclePath, err)
	}
	if len(fix.Queued) != 256 || len(fix.WakeMode) == 0 {
		t.Fatalf("unexpected oracle counts in %s", pruningOraclePath)
	}
	for i, tc := range fix.Queued {
		if got := IsPurelyAdmissionQueued(tc.State); got != tc.Want {
			t.Errorf("queued[%d] %+v: got %v, want %v", i, tc.State, got, tc.Want)
		}
	}
	for i, tc := range fix.WakeMode {
		cm := model.ConvMembership{Role: tc.Role, Depth: tc.Depth}
		if got := ResolveMultiSwarmWakeMode(cm, tc.HasChildCoord, tc.ModeOverride); got != tc.Want {
			t.Errorf("wake[%d] %+v: got %q, want %q", i, tc, got, tc.Want)
		}
	}
}

func TestPruningDecisionParity(t *testing.T) {
	// Exhaustive 256 boolean combinations for IsPurelyAdmissionQueued.
	for mask := 0; mask < 256; mask++ {
		st := AdmissionQueueState{
			HasActiveTask:        mask&(1<<0) != 0,
			HasQueuedTask:        mask&(1<<1) != 0,
			HasReadyUnclaimed:    mask&(1<<2) != 0,
			HasIdleComlinkWorker: mask&(1<<3) != 0,
			TreeAtConcurrentCap:  mask&(1<<4) != 0,
			LocalAtActiveCap:     mask&(1<<5) != 0,
			QuotaConstrained:     mask&(1<<6) != 0,
			BucketHasWaiters:     mask&(1<<7) != 0,
		}
		if got, want := IsPurelyAdmissionQueued(st), origIsPurelyAdmissionQueued(st); got != want {
			t.Fatalf("IsPurelyAdmissionQueued(%+v): got %v, orig %v", st, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x70727531, 0x70727532))
	roles := []string{"coordinator", "worker", "verifier", "", "coordinator "}
	overrides := []string{"", "any", "mentions", "events", "\xff", strings.Repeat("x", 2050)}
	for i := 0; i < 2200; i++ {
		role := roles[rng.IntN(len(roles))]
		if i%9 == 0 {
			buf := make([]byte, rng.IntN(16)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			role = string(buf)
		}
		cm := model.ConvMembership{Role: role, Depth: rng.IntN(7) - 2}
		ov := overrides[rng.IntN(len(overrides))]
		hc := i%2 == 0
		if got, want := ResolveMultiSwarmWakeMode(cm, hc, ov), origResolveMultiSwarmWakeMode(cm, hc, ov); got != want {
			t.Fatalf("ResolveMultiSwarmWakeMode(%+v,%v,%q): got %q, orig %q", cm, hc, ov, got, want)
		}
	}
}

func BenchmarkIsPurelyAdmissionQueued(b *testing.B) {
	st := AdmissionQueueState{HasReadyUnclaimed: true, LocalAtActiveCap: true}
	for i := 0; i < b.N; i++ {
		_ = IsPurelyAdmissionQueued(st)
	}
}

func BenchmarkOrigIsPurelyAdmissionQueued(b *testing.B) {
	st := AdmissionQueueState{HasReadyUnclaimed: true, LocalAtActiveCap: true}
	for i := 0; i < b.N; i++ {
		_ = origIsPurelyAdmissionQueued(st)
	}
}

func BenchmarkResolveMultiSwarmWakeMode(b *testing.B) {
	cm := model.ConvMembership{Role: model.RoleCoordinator, Depth: 1}
	for i := 0; i < b.N; i++ {
		_ = ResolveMultiSwarmWakeMode(cm, i%2 == 0, "")
	}
}

func BenchmarkOrigResolveMultiSwarmWakeMode(b *testing.B) {
	cm := model.ConvMembership{Role: model.RoleCoordinator, Depth: 1}
	for i := 0; i < b.N; i++ {
		_ = origResolveMultiSwarmWakeMode(cm, i%2 == 0, "")
	}
}
