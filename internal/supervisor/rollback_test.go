package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func stageFakeVersion(t *testing.T, rm *RollbackManager, ver, marker string) {
	t.Helper()
	_, err := rm.StageVersion(ver, func(stageDir string) error {
		binDir := filepath.Join(stageDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			return err
		}
		script := "#!/bin/sh\necho " + marker + "\n"
		if err := os.WriteFile(filepath.Join(binDir, "dag-runner"), []byte(script), 0o555); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StageVersion %s: %v", ver, err)
	}
}

func TestRollbackManager_AtomicSwaps_ProbationPass_And_LKG_Rollback(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	releasesDir := filepath.Join(dataDir, "releases") // deliberately nested inside dataDir
	if err := os.MkdirAll(filepath.Join(dataDir, "active_convs"), 0o700); err != nil {
		t.Fatal(err)
	}

	rm, err := NewRollbackManager(RollbackConfig{
		ReleasesDir: releasesDir,
		DataDir:     dataDir,
	})
	if err != nil {
		t.Fatalf("NewRollbackManager: %v", err)
	}

	// 1. Stage and promote v1.0.0 as LKG.
	stageFakeVersion(t, rm, "v1.0.0", "one")
	if err := rm.Activate("v1.0.0", 30*time.Millisecond); err != nil {
		t.Fatalf("Activate v1.0.0: %v", err)
	}
	gateOK := NewHealthGate(HealthGateConfig{
		StartupTimeout:  time.Second,
		MinStableWindow: 40 * time.Millisecond,
		ProbeInterval:   10 * time.Millisecond,
		Probe:           func(context.Context) error { return nil },
	})
	res1, ver1, err := rm.EvaluateAndCommitProbation(context.Background(), "v1.0.0", gateOK, nil)
	if err != nil || !res1.Passed || ver1 != "v1.0.0" {
		t.Fatalf("expected v1.0.0 promoted, got res=%+v ver=%q err=%v", res1, ver1, err)
	}
	if cur, _ := rm.CurrentVersion(); cur != "v1.0.0" {
		t.Fatalf("current = %q, want v1.0.0", cur)
	}
	if lkg, _ := rm.LKGVersion(); lkg != "v1.0.0" {
		t.Fatalf("lkg = %q, want v1.0.0", lkg)
	}
	if err := rm.VerifyHygiene(); err != nil {
		t.Fatalf("VerifyHygiene failed after v1.0.0 promotion: %v", err)
	}

	// 2. Stage and activate v1.1.0 (in probation), then fail probation via crash -> auto-rollback to v1.0.0!
	stageFakeVersion(t, rm, "v1.1.0", "bad-one")
	if err := rm.Activate("v1.1.0", 30*time.Second); err != nil {
		t.Fatalf("Activate v1.1.0: %v", err)
	}
	if cur, _ := rm.CurrentVersion(); cur != "v1.1.0" {
		t.Fatalf("current = %q, want v1.1.0 during probation", cur)
	}
	if lkg, _ := rm.LKGVersion(); lkg != "v1.0.0" {
		t.Fatalf("lkg = %q, want v1.0.0 preserved", lkg)
	}
	if prob, ok := rm.PendingProbation(); !ok || prob.Version != "v1.1.0" {
		t.Fatalf("expected pending probation for v1.1.0, got (%+v, %v)", prob, ok)
	}

	exitCh := make(chan error, 1)
	exitCh <- errors.New("crash on boot")
	gateCrash := NewHealthGate(HealthGateConfig{
		StartupTimeout:  time.Second,
		MinStableWindow: 5 * time.Second,
		ProbeInterval:   15 * time.Millisecond,
		Probe:           func(context.Context) error { return nil },
	})
	res2, rolledTo, err := rm.EvaluateAndCommitProbation(context.Background(), "v1.1.0", gateCrash, exitCh)
	if err != nil || res2.Passed || rolledTo != "v1.0.0" {
		t.Fatalf("expected rollback to v1.0.0, got res=%+v rolledTo=%q err=%v", res2, rolledTo, err)
	}
	if cur, _ := rm.CurrentVersion(); cur != "v1.0.0" {
		t.Fatalf("current after rollback = %q, want v1.0.0", cur)
	}
	if !rm.IsBadVersion("v1.1.0") {
		t.Fatal("expected v1.1.0 quarantined in bad_versions")
	}

	st := rm.State()
	if st.RollbackCount != 1 || st.Probation != nil {
		t.Fatalf("unexpected state after rollback: %+v", st)
	}

	// Verify state.json on disk matches expected fields.
	rawState, err := os.ReadFile(rm.StatePath())
	if err != nil {
		t.Fatalf("read state.json: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(rawState, &decoded); err != nil {
		t.Fatalf("parse state.json: %v", err)
	}
	if decoded["current"] != "v1.0.0" || decoded["lkg"] != "v1.0.0" {
		t.Fatalf("unexpected state.json current/lkg: %v", decoded)
	}

	// Re-activating quarantined v1.1.0 must fail closed.
	if err := rm.Activate("v1.1.0", time.Second); !errors.Is(err, ErrVersionQuarantined) {
		t.Fatalf("expected ErrVersionQuarantined, got %v", err)
	}

	// Re-open RollbackManager from disk and check persisted quarantine + rollback_count.
	rm2, err := NewRollbackManager(RollbackConfig{ReleasesDir: releasesDir, DataDir: dataDir})
	if err != nil {
		t.Fatalf("reload RollbackManager: %v", err)
	}
	if !rm2.IsBadVersion("v1.1.0") || rm2.State().RollbackCount != 1 {
		t.Fatalf("persisted state lost across reload: %+v", rm2.State())
	}

	// ResolveBinary resolves current -> lkg -> fallback.
	binPath, err := rm2.ResolveBinary("bin/dag-runner", "")
	if err != nil || filepath.Base(filepath.Dir(filepath.Dir(binPath))) != "v1.0.0" {
		t.Fatalf("ResolveBinary = (%q, %v), want v1.0.0 binary", binPath, err)
	}
}

func TestRollbackManager_ZeroSymlinksInDataDir_And_StagingGuards(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	releasesDir := filepath.Join(dataDir, "releases")
	if err := os.MkdirAll(filepath.Join(dataDir, "active_convs"), 0o700); err != nil {
		t.Fatal(err)
	}

	rm, err := NewRollbackManager(RollbackConfig{ReleasesDir: releasesDir, DataDir: dataDir})
	if err != nil {
		t.Fatalf("NewRollbackManager: %v", err)
	}

	// Staging rejects symlinks inside staged bundles and cleans up staging dir.
	_, err = rm.StageVersion("v2.0.0", func(stageDir string) error {
		return os.Symlink("/tmp/nope", filepath.Join(stageDir, "badlink"))
	})
	if err == nil {
		t.Fatal("expected StageVersion to reject symlink inside staged release")
	}
	if entries, rerr := os.ReadDir(rm.StagingDir()); rerr != nil || len(entries) != 0 {
		t.Fatalf("expected failed staging dir cleaned up, entries=%v err=%v", entries, rerr)
	}

	// Any symlink inside dataDir outside releasesDir must fail VerifyNoDataDirSymlinks.
	badLink := filepath.Join(dataDir, "active_convs", "leak-link")
	if err := os.Symlink("/tmp/somewhere", badLink); err != nil {
		t.Fatal(err)
	}
	if err := rm.VerifyHygiene(); err == nil {
		t.Fatal("expected VerifyHygiene to reject symlink inside dataDir/active_convs")
	}
	_ = os.Remove(badLink)
	if err := rm.VerifyHygiene(); err != nil {
		t.Fatalf("expected clean hygiene after removing symlink: %v", err)
	}

	// Invalid/traversal version rejected.
	if err := ValidateVersion("../escape"); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("expected ErrInvalidVersion, got %v", err)
	}
}

func TestRollbackManager_NoLKG_FallbackBinary(t *testing.T) {
	base := t.TempDir()
	releasesDir := filepath.Join(base, "releases")
	rm, err := NewRollbackManager(RollbackConfig{ReleasesDir: releasesDir})
	if err != nil {
		t.Fatal(err)
	}
	stageFakeVersion(t, rm, "v0.1.0", "first")
	if err := rm.Activate("v0.1.0", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := rm.Rollback("failed initial release"); !errors.Is(err, ErrNoLKG) {
		t.Fatalf("expected ErrNoLKG on initial release rollback, got %v", err)
	}
	if !rm.IsBadVersion("v0.1.0") || rm.State().RollbackCount != 1 {
		t.Fatalf("expected v0.1.0 quarantined and rollback_count=1, got %+v", rm.State())
	}

	fallback := filepath.Join(base, "fallback-runner")
	if err := os.WriteFile(fallback, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	resolved, err := rm.ResolveBinary("bin/dag-runner", fallback)
	if err != nil || resolved != fallback {
		t.Fatalf("ResolveBinary fallback = (%q, %v), want %q", resolved, err, fallback)
	}
}
