package buildbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testExecOutput(msg string) ExecOutput {
	sum := sha256.Sum256([]byte(msg))
	return ExecOutput{
		ExitCode:     0,
		StdoutSHA256: hex.EncodeToString(sum[:]),
		StdoutTail:   msg,
		StdoutBytes:  int64(len(msg)),
		DurationMs:   5,
	}
}

func TestP2CRunClassPoliciesAndFailClosedDefaults(t *testing.T) {
	wsDir := makeTempGoModule(t, `t.Log("p2c-policy")`)

	t.Run("unclassified_fails_closed_no_automatic_reuse", func(t *testing.T) {
		var execs atomic.Int32
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				return testExecOutput(fmt.Sprintf("unclassified-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		// Sequential unclassified requests (RunClass == "" and "unclassified") never cache-hit.
		for i, rc := range []RunClass{RunClassUnclassified, RunClass("unclassified"), RunClassUnclassified} {
			res, rErr := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     rc,
			})
			if rErr != nil {
				t.Fatalf("call %d failed: %v", i, rErr)
			}
			if res.CacheHit || res.Coalesced || res.Reusable {
				t.Fatalf("unclassified call %d unexpectedly reused/reusable: %+v", i, res)
			}
		}
		if execs.Load() != 3 {
			t.Fatalf("unclassified sequential execs = %d, want 3", execs.Load())
		}

		// Concurrent unclassified requests never coalesce.
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, rErr := b.Run(context.Background(), RunRequest{
					WorkspaceDir: wsDir,
					Argv:         []string{"go", "test", "./..."},
				})
				if rErr != nil {
					t.Errorf("concurrent unclassified run error: %v", rErr)
					return
				}
				if res.Coalesced || res.Shared || res.CacheHit {
					t.Errorf("concurrent unclassified run unexpectedly shared: %+v", res)
				}
			}()
		}
		wg.Wait()
		if execs.Load() != 7 {
			t.Fatalf("total unclassified execs = %d, want 7", execs.Load())
		}

		// Invalid non-empty RunClass fails closed with ErrInvalidRunClass.
		if _, invErr := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClass("pure-pinned"),
		}); !errors.Is(invErr, ErrInvalidRunClass) {
			t.Fatalf("invalid RunClass err = %v, want ErrInvalidRunClass", invErr)
		}
	})

	t.Run("ten_pure_pinned_requests_launch_once", func(t *testing.T) {
		var execs atomic.Int32
		started := make(chan struct{})
		release := make(chan struct{})
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 16}, nil
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				if execs.Add(1) == 1 {
					close(started)
				}
				<-release
				return testExecOutput("pure-pinned-ok\n"), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		const n = 10
		results := make([]RunResult, n)
		errs := make([]error, n)
		var wg sync.WaitGroup

		wg.Add(1)
		go func() {
			defer wg.Done()
			results[0], errs[0] = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "swarm-p2c",
			})
		}()
		<-started

		for i := 1; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = b.Run(context.Background(), RunRequest{
					WorkspaceDir: wsDir,
					Argv:         []string{"go", "test", "./..."},
					RunClass:     RunClassPurePinned,
					Scope:        "swarm-p2c",
				})
			}(i)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && b.Stats().CoalescedHits < n-1 {
			time.Sleep(time.Millisecond)
		}
		close(release)
		wg.Wait()

		if execs.Load() != 1 {
			t.Fatalf("10 equivalent authorized RunClassPurePinned requests executed %d times, want 1", execs.Load())
		}
		for i := 0; i < n; i++ {
			if errs[i] != nil {
				t.Fatalf("caller %d error: %v", i, errs[i])
			}
			if !results[i].Shared || results[i].SharedCount != n || !results[i].Reusable {
				t.Fatalf("caller %d unexpected sharing metadata: %+v", i, results[i])
			}
			if err := VerifyExecutionReceipt(results[i].Receipt, b.PublicKey()); err != nil {
				t.Fatalf("caller %d receipt verify failed: %v", i, err)
			}
			if results[i].Receipt.InputManifest == nil || !results[i].Receipt.InputManifest.Reusable() {
				t.Fatalf("caller %d missing reusable InputManifest: %+v", i, results[i].Receipt.InputManifest)
			}
		}
	})

	t.Run("three_fresh_independent_and_bypass_never_coalesce", func(t *testing.T) {
		var execs atomic.Int32
		pureStarted := make(chan struct{})
		pureRelease := make(chan struct{})

		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 32}, nil
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				if n == 2 {
					close(pureStarted)
					<-pureRelease
				}
				return testExecOutput(fmt.Sprintf("exec-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		// 1. Warm PurePinned cache first.
		warmRes, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "swarm-indep",
		})
		if err != nil || warmRes.CacheHit {
			t.Fatalf("warm run unexpected: res=%+v err=%v", warmRes, err)
		}

		// 2. Start an in-flight PurePinned run (different argv so it misses cache & holds flight open).
		var pureWG sync.WaitGroup
		pureWG.Add(1)
		var pureRes RunResult
		var pureErr error
		go func() {
			defer pureWG.Done()
			pureRes, pureErr = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "-v", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "swarm-indep",
			})
		}()
		<-pureStarted

		// 3. Launch 3 concurrent RunClassFreshIndependent repetitions (matching both warmed & in-flight PurePinned),
		// PLUS a BypassCache: true call and explicit RepetitionID call while PurePinned is in-flight.
		const reps = 3
		repResults := make([]RunResult, reps)
		repErrs := make([]error, reps)
		var repWG sync.WaitGroup
		for i := 0; i < reps; i++ {
			repWG.Add(1)
			go func(idx int) {
				defer repWG.Done()
				repResults[idx], repErrs[idx] = b.Run(context.Background(), RunRequest{
					WorkspaceDir: wsDir,
					Argv:         []string{"go", "test", "-v", "./..."},
					RunClass:     RunClassFreshIndependent,
					Scope:        "swarm-indep",
				})
			}(i)
		}

		bypassRes, bypassErr := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "-v", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "swarm-indep",
			BypassCache:  true,
		})
		if bypassErr != nil {
			t.Fatalf("bypass run failed: %v", bypassErr)
		}
		if bypassRes.CacheHit || bypassRes.Coalesced || bypassRes.Shared {
			t.Fatalf("BypassCache must not hit cache or coalesce into active flight: %+v", bypassRes)
		}

		explicitRepRes, explicitRepErr := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "-v", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "swarm-indep",
			RepetitionID: "explicit-rep-1",
		})
		if explicitRepErr != nil {
			t.Fatalf("explicit RepetitionID run failed: %v", explicitRepErr)
		}
		if explicitRepRes.CacheHit || explicitRepRes.Coalesced || explicitRepRes.Shared {
			t.Fatalf("explicit RepetitionID must not hit cache or coalesce into active flight: %+v", explicitRepRes)
		}

		repWG.Wait()
		close(pureRelease)
		pureWG.Wait()
		if pureErr != nil {
			t.Fatalf("in-flight pure run failed: %v", pureErr)
		}
		if pureRes.Coalesced || pureRes.Shared {
			t.Fatalf("in-flight pure run should not have shared with independent/bypass callers: %+v", pureRes)
		}

		// Verify all 3 RunClassFreshIndependent calls launched separately with distinct flight & repetition IDs.
		seenFlight := make(map[string]struct{})
		seenRep := make(map[string]struct{})
		for i := 0; i < reps; i++ {
			if repErrs[i] != nil {
				t.Fatalf("rep %d error: %v", i, repErrs[i])
			}
			r := repResults[i]
			if r.CacheHit || r.Coalesced || r.Shared || r.Reusable {
				t.Fatalf("rep %d must not cache/coalesce/reuse: %+v", i, r)
			}
			if r.RepetitionID == "" {
				t.Fatalf("rep %d expected auto-allocated RepetitionID", i)
			}
			if _, dup := seenFlight[r.FlightKey]; dup {
				t.Fatalf("duplicate FlightKey %q across FreshIndependent repetitions", r.FlightKey)
			}
			if _, dup := seenRep[r.RepetitionID]; dup {
				t.Fatalf("duplicate RepetitionID %q across FreshIndependent repetitions", r.RepetitionID)
			}
			seenFlight[r.FlightKey] = struct{}{}
			seenRep[r.RepetitionID] = struct{}{}
		}
		// 1 warm + 1 pure in-flight + 3 FreshIndependent + 1 BypassCache + 1 explicit RepetitionID = 7.
		if execs.Load() != 7 {
			t.Fatalf("total executions = %d, want 7", execs.Load())
		}
	})

	t.Run("mutable_bounded_and_external_effect_policies", func(t *testing.T) {
		curTime, clockMu, nowFn := testClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC))
		advance := func(d time.Duration) {
			clockMu.Lock()
			*curTime = curTime.Add(d)
			clockMu.Unlock()
		}

		var execs atomic.Int32
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			NowFn:   nowFn,
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				return testExecOutput(fmt.Sprintf("run-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		// RunClassExternalEffect never caches.
		for i := 0; i < 2; i++ {
			res, err := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassExternalEffect,
				Scope:        "ext",
			})
			if err != nil || res.CacheHit {
				t.Fatalf("external_effect %d unexpected hit=%v err=%v", i, res.CacheHit, err)
			}
		}
		if execs.Load() != 2 {
			t.Fatalf("external_effect execs = %d, want 2", execs.Load())
		}

		// RunClassMutableBounded without AllowBoundedReuse performs no automatic reuse.
		for i := 0; i < 2; i++ {
			res, err := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassMutableBounded,
				Scope:        "mut",
			})
			if err != nil || res.CacheHit {
				t.Fatalf("default mutable_bounded %d unexpected hit=%v err=%v", i, res.CacheHit, err)
			}
		}
		if execs.Load() != 4 {
			t.Fatalf("default mutable_bounded execs = %d, want 4", execs.Load())
		}

		// With explicit AllowBoundedReuse + BoundedValidity, reuse holds strictly < BoundedValidity and expires at equality.
		r1, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir:      wsDir,
			Argv:              []string{"go", "test", "./..."},
			RunClass:          RunClassMutableBounded,
			Scope:             "mut",
			AllowBoundedReuse: true,
			BoundedValidity:   10 * time.Second,
		})
		if err != nil || r1.CacheHit {
			t.Fatalf("bounded run 1 unexpected: hit=%v err=%v", r1.CacheHit, err)
		}
		advance(9 * time.Second)
		r2, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir:      wsDir,
			Argv:              []string{"go", "test", "./..."},
			RunClass:          RunClassMutableBounded,
			Scope:             "mut",
			AllowBoundedReuse: true,
			BoundedValidity:   10 * time.Second,
		})
		if err != nil || !r2.CacheHit {
			t.Fatalf("bounded run 2 before expiry expected cache hit, got hit=%v err=%v", r2.CacheHit, err)
		}
		// Advance 1s -> exact equality (elapsed == 10s == BoundedValidity) must expire fail-closed!
		advance(1 * time.Second)
		r3, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir:      wsDir,
			Argv:              []string{"go", "test", "./..."},
			RunClass:          RunClassMutableBounded,
			Scope:             "mut",
			AllowBoundedReuse: true,
			BoundedValidity:   10 * time.Second,
		})
		if err != nil || r3.CacheHit {
			t.Fatalf("bounded run 3 at exact expiry equality expected miss, got hit=%v err=%v", r3.CacheHit, err)
		}
	})
}

func TestP2CInputManifestInvalidationAndSigning(t *testing.T) {
	t.Run("sibling_module_via_go_mod_replace_and_go_work", func(t *testing.T) {
		t.Setenv("GOWORK", "")
		root := t.TempDir()
		sibDir := filepath.Join(root, "sib")
		appDir := filepath.Join(root, "app")
		if err := os.MkdirAll(sibDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(appDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sibDir, "go.mod"), []byte("module example.com/sib\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		sibSrc := filepath.Join(sibDir, "sib.go")
		if err := os.WriteFile(sibSrc, []byte("package sib\nfunc V() string { return \"v1\" }\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		appMod := "module example.com/app\n\ngo 1.22\n\nrequire example.com/sib v0.0.0\nreplace example.com/sib => ../sib\n"
		if err := os.WriteFile(filepath.Join(appDir, "go.mod"), []byte(appMod), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(appDir, "app_test.go"), []byte("package app\nimport \"testing\"\nfunc TestApp(t *testing.T) {}\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		var execs atomic.Int32
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				return testExecOutput(fmt.Sprintf("sib-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		req := RunRequest{
			WorkspaceDir: appDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "sib-scope",
		}
		r1, err := b.Run(context.Background(), req)
		if err != nil || r1.CacheHit {
			t.Fatalf("r1 expected miss, hit=%v err=%v", r1.CacheHit, err)
		}
		if len(r1.Receipt.InputManifest.SiblingModuleRoots) == 0 {
			t.Fatalf("expected discovered sibling module root in InputManifest")
		}
		r2, err := b.Run(context.Background(), req)
		if err != nil || !r2.CacheHit {
			t.Fatalf("r2 expected cache hit, hit=%v err=%v", r2.CacheHit, err)
		}

		// Modify ONLY sibling module source (appDir untouched): must invalidate reuse!
		if err := os.WriteFile(sibSrc, []byte("package sib\nfunc V() string { return \"v2\" }\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		r3, err := b.Run(context.Background(), req)
		if err != nil || r3.CacheHit {
			t.Fatalf("r3 expected cache invalidation on sibling module edit, hit=%v err=%v", r3.CacheHit, err)
		}
		if r3.InputManifestSHA256 == r1.InputManifestSHA256 {
			t.Fatal("InputManifestSHA256 must change when sibling module changes")
		}

		// Adding go.work + toggling GOWORK=off must produce a distinct key / invalidate reuse.
		if err := os.WriteFile(filepath.Join(root, "go.work"), []byte("go 1.22\n\nuse (\n\t./app\n\t./sib\n)\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		r4, err := b.Run(context.Background(), req)
		if err != nil || r4.CacheHit {
			t.Fatalf("r4 expected miss with go.work present, hit=%v err=%v", r4.CacheHit, err)
		}
		reqNoWork := req
		reqNoWork.Env = map[string]string{"GOWORK": "off"}
		r5, err := b.Run(context.Background(), reqNoWork)
		if err != nil || r5.CacheHit {
			t.Fatalf("r5 expected miss with GOWORK=off, hit=%v err=%v", r5.CacheHit, err)
		}
	})

	t.Run("gitignored_generated_embedded_toolchain_and_mode_flags", func(t *testing.T) {
		wsDir := t.TempDir()
		runGit := func(args ...string) {
			t.Helper()
			cmd := exec.Command("git", append([]string{"-C", wsDir}, args...)...)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v (%s)", args, err, out)
			}
		}
		runGit("init")
		runGit("config", "user.email", "p2c@example.com")
		runGit("config", "user.name", "P2C")

		if err := os.WriteFile(filepath.Join(wsDir, ".gitignore"), []byte("gen/\nassets/gen.bin\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(wsDir, "gen"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(wsDir, "assets"), 0o755); err != nil {
			t.Fatal(err)
		}
		genFile := filepath.Join(wsDir, "gen", "code.gen.txt")
		embFile := filepath.Join(wsDir, "assets", "gen.bin")
		if err := os.WriteFile(genFile, []byte("gen-v1"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(embFile, []byte("emb-v1"), 0o644); err != nil {
			t.Fatal(err)
		}
		goSrc := "package main\n\nimport _ \"embed\"\n\n//go:embed assets/gen.bin\nvar embData []byte\n"
		if err := os.WriteFile(filepath.Join(wsDir, "go.mod"), []byte("module example.com/embtest\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wsDir, "main.go"), []byte(goSrc), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit("add", ".gitignore", "go.mod", "main.go")
		runGit("commit", "-m", "init")

		var tcMu sync.Mutex
		toolchainVer := "go1.26.0 linux/amd64"
		var execs atomic.Int32
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			GoToolchainProvider: func(context.Context, []string) (string, error) {
				tcMu.Lock()
				defer tcMu.Unlock()
				return toolchainVer, nil
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				return testExecOutput(fmt.Sprintf("run-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		baseReq := RunRequest{
			WorkspaceDir:    wsDir,
			Argv:            []string{"go", "test", "./..."},
			RunClass:        RunClassPurePinned,
			Scope:           "emb-scope",
			GeneratedInputs: []string{"gen/*.txt"},
		}
		r1, err := b.Run(context.Background(), baseReq)
		if err != nil || r1.CacheHit {
			t.Fatalf("r1 expected miss, hit=%v err=%v", r1.CacheHit, err)
		}
		r2, err := b.Run(context.Background(), baseReq)
		if err != nil || !r2.CacheHit {
			t.Fatalf("r2 expected hit, hit=%v err=%v", r2.CacheHit, err)
		}

		// 1. Change gitignored generated input -> invalidates reuse even though git TreeSHA256 is unchanged.
		if err := os.WriteFile(genFile, []byte("gen-v2"), 0o644); err != nil {
			t.Fatal(err)
		}
		rGen, err := b.Run(context.Background(), baseReq)
		if err != nil || rGen.CacheHit {
			t.Fatalf("gitignored generated input change must invalidate cache: hit=%v err=%v", rGen.CacheHit, err)
		}

		// 2. Change gitignored //go:embed file -> invalidates reuse.
		if err := os.WriteFile(embFile, []byte("emb-v2"), 0o644); err != nil {
			t.Fatal(err)
		}
		rEmb, err := b.Run(context.Background(), baseReq)
		if err != nil || rEmb.CacheHit {
			t.Fatalf("gitignored go:embed input change must invalidate cache: hit=%v err=%v", rEmb.CacheHit, err)
		}

		// 3. Change Go toolchain version -> invalidates reuse.
		tcMu.Lock()
		toolchainVer = "go1.26.1 linux/amd64"
		tcMu.Unlock()
		rTC, err := b.Run(context.Background(), baseReq)
		if err != nil || rTC.CacheHit {
			t.Fatalf("Go toolchain change must invalidate cache: hit=%v err=%v", rTC.CacheHit, err)
		}

		// 4. Mode changes: -race, GOFLAGS=-race, -short, partial suite (-run), -tags must NOT hit regular run.
		modeVariants := []struct {
			name string
			argv []string
			env  map[string]string
		}{
			{"race_flag", []string{"go", "test", "-race", "./..."}, nil},
			{"goflags_race", []string{"go", "test", "./..."}, map[string]string{"GOFLAGS": "-race"}},
			{"short_flag", []string{"go", "test", "-short", "./..."}, nil},
			{"partial_run", []string{"go", "test", "-run", "TestFoo", "./..."}, nil},
			{"tags_flag", []string{"go", "test", "-tags=integration", "./..."}, nil},
		}
		for _, mv := range modeVariants {
			vReq := baseReq
			vReq.Argv = mv.argv
			vReq.Env = mv.env
			vRes, vErr := b.Run(context.Background(), vReq)
			if vErr != nil || vRes.CacheHit {
				t.Fatalf("mode variant %s unexpectedly hit regular cache: hit=%v err=%v", mv.name, vRes.CacheHit, vErr)
			}
			if mv.name == "race_flag" && !vRes.Receipt.InputManifest.ModeFlags.Race {
				t.Fatalf("expected ModeFlags.Race=true for -race")
			}
			if mv.name == "goflags_race" && !vRes.Receipt.InputManifest.ModeFlags.Race {
				t.Fatalf("expected ModeFlags.Race=true for GOFLAGS=-race")
			}
			if mv.name == "short_flag" && !vRes.Receipt.InputManifest.ModeFlags.Short {
				t.Fatalf("expected ModeFlags.Short=true for -short")
			}
			if mv.name == "partial_run" && !vRes.Receipt.InputManifest.ModeFlags.PartialSuite {
				t.Fatalf("expected ModeFlags.PartialSuite=true for -run")
			}
		}

		// Tampering InputManifest inside signed receipt must fail VerifyExecutionReceipt!
		tampered := rTC.Receipt.Clone()
		tampered.InputManifest.GoToolchainVersion = "go1.99.0 linux/amd64"
		if err := VerifyExecutionReceipt(tampered, b.PublicKey()); err == nil {
			t.Fatal("tampered InputManifest unexpectedly passed verification")
		}
		tamperedMode := rTC.Receipt.Clone()
		tamperedMode.InputManifest.ModeFlags.Race = true
		if err := VerifyExecutionReceipt(tamperedMode, b.PublicKey()); err == nil {
			t.Fatal("tampered InputManifest.ModeFlags unexpectedly passed verification")
		}
	})

	t.Run("mid_execution_mutation_withholds_cache_evidence", func(t *testing.T) {
		wsDir := makeTempGoModule(t, `t.Log("mut")`)
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			Runner: func(_ context.Context, spec ExecSpec) (ExecOutput, error) {
				// Simulate a workspace file mutating while the command executes.
				_ = os.WriteFile(filepath.Join(spec.Dir, "mutated.txt"), []byte("changed-mid-run"), 0o644)
				return testExecOutput("mut-ok"), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		req := RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "mut-detect",
		}
		r1, err := b.Run(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if r1.Reusable || !r1.Receipt.InputManifest.Mutable || r1.Receipt.InputManifest.Complete {
			t.Fatalf("expected mid-run mutation to withhold reusability, got reusable=%v manifest=%+v", r1.Reusable, r1.Receipt.InputManifest)
		}
		if err := VerifyExecutionReceipt(r1.Receipt, b.PublicKey()); err != nil {
			t.Fatalf("mutated receipt should still be validly signed: %v", err)
		}
		if st := b.Stats(); st.Cache.Writes != 0 {
			t.Fatalf("expected 0 cache writes on mutated run, got %d", st.Cache.Writes)
		}

		// Subsequent run must miss because nothing was cached.
		r2, err := b.Run(context.Background(), req)
		if err != nil || r2.CacheHit {
			t.Fatalf("subsequent run after withheld cache must miss, hit=%v err=%v", r2.CacheHit, err)
		}
	})
}

func TestP2CUnreadableAndMissingInputsNeverYieldHit(t *testing.T) {
	t.Run("missing_sibling_module_and_missing_embed_never_hit", func(t *testing.T) {
		wsDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(wsDir, "go.mod"), []byte("module example.com/app\n\ngo 1.22\nreplace example.com/sib => ../does-not-exist\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wsDir, "main.go"), []byte("package main\nimport _ \"embed\"\n//go:embed missing.bin\nvar b []byte\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		var execs atomic.Int32
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				return testExecOutput(fmt.Sprintf("miss-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		req := RunRequest{
			WorkspaceDir:    wsDir,
			Argv:            []string{"go", "test", "./..."},
			RunClass:        RunClassPurePinned,
			Scope:           "missing-inputs",
			GeneratedInputs: []string{"gen/missing.txt"},
		}
		for i := 0; i < 2; i++ {
			res, rErr := b.Run(context.Background(), req)
			if rErr != nil {
				t.Fatalf("run %d failed: %v", i, rErr)
			}
			if res.CacheHit || res.Reusable || res.Receipt.InputManifest.Complete {
				t.Fatalf("missing input run %d unexpectedly reusable/hit: res=%+v manifest=%+v", i, res, res.Receipt.InputManifest)
			}
		}
		if execs.Load() != 2 {
			t.Fatalf("execs = %d, want 2 (no cache hit on missing inputs)", execs.Load())
		}
	})

	t.Run("unreadable_workspace_file_never_yields_hit_git_and_nongit", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0000 remains readable when running as uid 0")
		}
		for _, useGit := range []bool{false, true} {
			name := "nongit"
			if useGit {
				name = "git"
			}
			t.Run(name, func(t *testing.T) {
				wsDir := makeTempGoModule(t, `t.Log("readable")`)
				secretPath := filepath.Join(wsDir, "secret.txt")
				if err := os.WriteFile(secretPath, []byte("initial-secret"), 0o644); err != nil {
					t.Fatal(err)
				}
				if useGit {
					for _, args := range [][]string{
						{"init"},
						{"config", "user.email", "p2c@example.com"},
						{"config", "user.name", "P2C"},
						{"add", "go.mod", "sample_test.go", "secret.txt"},
						{"commit", "-m", "init"},
					} {
						cmd := exec.Command("git", append([]string{"-C", wsDir}, args...)...)
						if out, gErr := cmd.CombinedOutput(); gErr != nil {
							t.Fatalf("git %v: %v (%s)", args, gErr, out)
						}
					}
				}

				var execs atomic.Int32
				b, err := NewBroker(Config{
					HomeDir: t.TempDir(),
					Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
						n := execs.Add(1)
						return testExecOutput(fmt.Sprintf("run-%d", n)), nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer b.Close()

				req := RunRequest{
					WorkspaceDir: wsDir,
					Argv:         []string{"go", "test", "./..."},
					RunClass:     RunClassPurePinned,
					Scope:        "unreadable-check",
				}
				// Warm cache while readable.
				r1, err := b.Run(context.Background(), req)
				if err != nil || r1.CacheHit {
					t.Fatalf("r1 expected miss, hit=%v err=%v", r1.CacheHit, err)
				}
				r2, err := b.Run(context.Background(), req)
				if err != nil || !r2.CacheHit {
					t.Fatalf("r2 expected hit while readable, hit=%v err=%v", r2.CacheHit, err)
				}

				// Make input file unreadable: neither first nor second call may yield a cache hit!
				if err := os.Chmod(secretPath, 0o000); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(secretPath, 0o644) })

				r3, err := b.Run(context.Background(), req)
				if err != nil {
					t.Fatalf("r3 failed: %v", err)
				}
				if r3.CacheHit || r3.Reusable || r3.Receipt.InputManifest.Complete {
					t.Fatalf("r3 with unreadable file unexpectedly hit/reusable: hit=%v reusable=%v manifest=%+v", r3.CacheHit, r3.Reusable, r3.Receipt.InputManifest)
				}
				r4, err := b.Run(context.Background(), req)
				if err != nil {
					t.Fatalf("r4 failed: %v", err)
				}
				if r4.CacheHit || r4.Reusable {
					t.Fatalf("r4 with unreadable file unexpectedly hit/reusable: hit=%v reusable=%v", r4.CacheHit, r4.Reusable)
				}
				if execs.Load() != 3 {
					t.Fatalf("execs = %d, want 3 (1 warm + 2 unreadable)", execs.Load())
				}
			})
		}
	})

	t.Run("toolchain_error_and_path_traversal_rejected", func(t *testing.T) {
		wsDir := makeTempGoModule(t, `t.Log("tc")`)
		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			GoToolchainProvider: func(context.Context, []string) (string, error) {
				return "", errors.New("go binary unreadable")
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				return testExecOutput("ok"), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		for i := 0; i < 2; i++ {
			res, rErr := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "tc-err",
			})
			if rErr != nil || res.CacheHit || res.Reusable {
				t.Fatalf("toolchain error run %d should execute without reuse: res=%+v err=%v", i, res, rErr)
			}
		}

		if _, pErr := b.Run(context.Background(), RunRequest{
			WorkspaceDir:    wsDir,
			Argv:            []string{"go", "test", "./..."},
			RunClass:        RunClassPurePinned,
			GeneratedInputs: []string{"../etc/passwd"},
		}); !errors.Is(pErr, ErrPathTraversal) {
			t.Fatalf("escaping GeneratedInputs expected ErrPathTraversal, got %v", pErr)
		}
	})
}

func TestP2CCrossScopeIsolationAuthRecheckAndWaiterLifecycle(t *testing.T) {
	wsDir := makeTempGoModule(t, `t.Log("scope")`)

	t.Run("cross_scope_blocks_cache_and_flight_leakage", func(t *testing.T) {
		var execs atomic.Int32
		scopeAStarted := make(chan struct{})
		scopeARelease := make(chan struct{})

		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 16}, nil
			},
			Runner: func(ctx context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				if n == 1 {
					close(scopeAStarted)
					<-scopeARelease
					return testExecOutput("secret-scope-a"), nil
				}
				return testExecOutput(fmt.Sprintf("scope-other-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		var wg sync.WaitGroup
		var resA RunResult
		var errA error
		wg.Add(1)
		go func() {
			defer wg.Done()
			resA, errA = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "scope-a",
			})
		}()
		<-scopeAStarted

		// Concurrent scope-b request MUST NOT coalesce into scope-a's flight or see secret-scope-a!
		resB, errB := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "scope-b",
		})
		if errB != nil {
			t.Fatalf("scope-b concurrent run error: %v", errB)
		}
		if resB.Coalesced || resB.Shared || resB.CacheHit || strings.Contains(resB.Receipt.StdoutTail, "secret-scope-a") {
			t.Fatalf("cross-scope flight leakage to scope-b: %+v", resB)
		}

		// Concurrent empty-scope request MUST NOT coalesce into scope-a!
		resEmpty, errEmpty := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
		})
		if errEmpty != nil {
			t.Fatalf("empty scope concurrent run error: %v", errEmpty)
		}
		if resEmpty.Coalesced || resEmpty.Shared || resEmpty.CacheHit || strings.Contains(resEmpty.Receipt.StdoutTail, "secret-scope-a") {
			t.Fatalf("cross-scope flight leakage to empty scope: %+v", resEmpty)
		}

		close(scopeARelease)
		wg.Wait()
		if errA != nil {
			t.Fatalf("scope-a run failed: %v", errA)
		}

		// Sequential scope-b MUST NOT hit scope-a's warmed cache!
		resB2, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "scope-b",
		})
		if err != nil || !resB2.CacheHit || resB2.Receipt.Scope != "scope-b" {
			t.Fatalf("scope-b second run should hit only scope-b cache, got hit=%v scope=%q err=%v", resB2.CacheHit, resB2.Receipt.Scope, err)
		}
		if strings.Contains(resB2.Receipt.StdoutTail, "secret-scope-a") {
			t.Fatalf("cross-scope cache leakage from scope-a to scope-b: %q", resB2.Receipt.StdoutTail)
		}
		_ = resA
	})

	t.Run("authorization_rechecked_on_every_read_and_mid_flight", func(t *testing.T) {
		var authMu sync.Mutex
		allowed := map[string]bool{
			"scope-auth:alice": true,
			"scope-auth:bob":   true,
		}
		var cacheReadChecks atomic.Int32

		started := make(chan struct{})
		release := make(chan struct{})
		var execs atomic.Int32

		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 16}, nil
			},
			Authorizer: func(_ context.Context, req AuthCheckRequest) error {
				if req.Action == AuthActionCacheRead {
					cacheReadChecks.Add(1)
				}
				authMu.Lock()
				ok := allowed[req.Scope+":"+req.Principal]
				authMu.Unlock()
				if !ok {
					return fmt.Errorf("principal %q not authorized for %q", req.Principal, req.Scope)
				}
				return nil
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				if n == 2 {
					close(started)
					<-release
				}
				return testExecOutput(fmt.Sprintf("auth-secret-%d", n)), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		// 1. Authorized cache write + authorized cache read.
		r1, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "scope-auth",
			Principal:    "alice",
		})
		if err != nil || r1.CacheHit {
			t.Fatalf("r1 unexpected: hit=%v err=%v", r1.CacheHit, err)
		}
		r2, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "scope-auth",
			Principal:    "alice",
		})
		if err != nil || !r2.CacheHit {
			t.Fatalf("r2 expected authorized cache hit: hit=%v err=%v", r2.CacheHit, err)
		}
		if cacheReadChecks.Load() < 1 {
			t.Fatalf("expected Authorizer to recheck AuthActionCacheRead on read")
		}

		// 2. Revoke alice -> next read MUST fail closed with ErrUnauthorized and leak zero output/hit!
		authMu.Lock()
		allowed["scope-auth:alice"] = false
		authMu.Unlock()

		revokedRes, revokedErr := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
			Scope:        "scope-auth",
			Principal:    "alice",
		})
		if !errors.Is(revokedErr, ErrUnauthorized) {
			t.Fatalf("revoked caller expected ErrUnauthorized, got %v", revokedErr)
		}
		if revokedRes.CacheHit || revokedRes.Receipt.StdoutTail != "" {
			t.Fatalf("revoked caller leaked cache hit or output: %+v", revokedRes)
		}

		// 3. Re-grant alice temporarily, start a flight with alice + bob, then revoke alice mid-flight:
		// alice must be rejected on completion while bob still receives the valid receipt!
		authMu.Lock()
		allowed["scope-auth:alice"] = true
		authMu.Unlock()

		var wg sync.WaitGroup
		var aliceRes, bobRes RunResult
		var aliceErr, bobErr error

		wg.Add(1)
		go func() {
			defer wg.Done()
			aliceRes, aliceErr = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "-v", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "scope-auth",
				Principal:    "alice",
			})
		}()
		<-started

		wg.Add(1)
		go func() {
			defer wg.Done()
			bobRes, bobErr = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "-v", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "scope-auth",
				Principal:    "bob",
			})
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && b.Stats().CoalescedHits < 1 {
			time.Sleep(time.Millisecond)
		}

		// Revoke alice while flight is still running!
		authMu.Lock()
		allowed["scope-auth:alice"] = false
		authMu.Unlock()
		close(release)
		wg.Wait()

		if !errors.Is(aliceErr, ErrUnauthorized) || aliceRes.Receipt.StdoutTail != "" {
			t.Fatalf("mid-flight revoked alice expected ErrUnauthorized without receipt, got res=%+v err=%v", aliceRes, aliceErr)
		}
		if bobErr != nil || !bobRes.Coalesced || bobRes.Receipt.StdoutTail != "auth-secret-2" {
			t.Fatalf("authorized bob expected coalesced receipt, got res=%+v err=%v", bobRes, bobErr)
		}
	})

	t.Run("one_waiter_leaving_never_cancels_flight_until_all_waiters_leave", func(t *testing.T) {
		started := make(chan struct{})
		cancelled := make(chan struct{})
		release := make(chan struct{})
		var execs atomic.Int32

		b, err := NewBroker(Config{
			HomeDir: t.TempDir(),
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 16}, nil
			},
			Runner: func(ctx context.Context, _ ExecSpec) (ExecOutput, error) {
				n := execs.Add(1)
				if n == 1 {
					close(started)
					select {
					case <-release:
						return testExecOutput("flight-1-survived"), nil
					case <-ctx.Done():
						return ExecOutput{}, ctx.Err()
					}
				}
				close(cancelled)
				<-ctx.Done()
				return ExecOutput{}, ctx.Err()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		ctx1, cancel1 := context.WithCancel(context.Background())
		ctx2, cancel2 := context.WithCancel(context.Background())
		err1Ch := make(chan error, 1)
		err2Ch := make(chan error, 1)
		res3Ch := make(chan RunResult, 1)
		err3Ch := make(chan error, 1)

		go func() {
			_, e := b.Run(ctx1, RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "waiter-test",
			})
			err1Ch <- e
		}()
		<-started

		go func() {
			_, e := b.Run(ctx2, RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "waiter-test",
			})
			err2Ch <- e
		}()
		go func() {
			r, e := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "test", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "waiter-test",
			})
			res3Ch <- r
			err3Ch <- e
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && b.Stats().CoalescedHits < 2 {
			time.Sleep(time.Millisecond)
		}

		// Cancel 2 of 3 waiters: flight must continue for waiter 3!
		cancel1()
		cancel2()
		if e1 := <-err1Ch; !errors.Is(e1, context.Canceled) {
			t.Fatalf("waiter 1 expected Canceled, got %v", e1)
		}
		if e2 := <-err2Ch; !errors.Is(e2, context.Canceled) {
			t.Fatalf("waiter 2 expected Canceled, got %v", e2)
		}
		close(release)
		if e3 := <-err3Ch; e3 != nil {
			t.Fatalf("waiter 3 should succeed after 2 waiters cancelled, got %v", e3)
		}
		if r3 := <-res3Ch; r3.Receipt.StdoutTail != "flight-1-survived" {
			t.Fatalf("unexpected waiter 3 receipt: %+v", r3.Receipt)
		}

		// Now verify that when ALL waiters cancel on an uncached flight, the flight cancels cleanly.
		ctxOnly, cancelOnly := context.WithCancel(context.Background())
		onlyErr := make(chan error, 1)
		go func() {
			_, e := b.Run(ctxOnly, RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "build", "./..."},
				RunClass:     RunClassPurePinned,
				Scope:        "waiter-test",
			})
			onlyErr <- e
		}()
		<-cancelled
		cancelOnly()
		if e := <-onlyErr; !errors.Is(e, context.Canceled) {
			t.Fatalf("sole waiter cancel expected Canceled, got %v", e)
		}
		deadline = time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && b.Stats().ActiveFlights > 0 {
			time.Sleep(time.Millisecond)
		}
		if b.Stats().ActiveFlights != 0 {
			t.Fatalf("expected 0 active flights after all waiters cancelled, got %d", b.Stats().ActiveFlights)
		}
	})

	t.Run("trusted_runners_enforced", func(t *testing.T) {
		b, err := NewBroker(Config{
			RunnerID:       "runner-a",
			HomeDir:        t.TempDir(),
			TrustedRunners: []string{"runner-a"},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				return testExecOutput("trusted-ok"), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		// Request requiring runner-b only must fail closed with ErrUntrustedRunner.
		if _, rErr := b.Run(context.Background(), RunRequest{
			WorkspaceDir:   wsDir,
			Argv:           []string{"go", "test", "./..."},
			RunClass:       RunClassPurePinned,
			Scope:          "trust",
			TrustedRunners: []string{"runner-b"},
		}); !errors.Is(rErr, ErrUntrustedRunner) {
			t.Fatalf("expected ErrUntrustedRunner, got %v", rErr)
		}

		// Request trusting runner-a succeeds.
		rOK, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir:   wsDir,
			Argv:           []string{"go", "test", "./..."},
			RunClass:       RunClassPurePinned,
			Scope:          "trust",
			TrustedRunners: []string{"runner-a"},
		})
		if err != nil || !reflect.DeepEqual(rOK.Receipt.RunnerID, "runner-a") {
			t.Fatalf("trusted runner run failed: res=%+v err=%v", rOK, err)
		}
	})
}

func TestP2CServerSideTreeHashIgnoresCallerSpoofAndDetectsMutation(t *testing.T) {
	wsDir := makeTempGoModule(t, `t.Log("spoof-guard")`)
	spoofTree := strings.Repeat("f", 64)
	spoofClosure := strings.Repeat("e", 64)

	var mutateMidRun atomic.Bool
	b, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		Runner: func(_ context.Context, spec ExecSpec) (ExecOutput, error) {
			if mutateMidRun.Load() {
				_ = os.WriteFile(filepath.Join(spec.Dir, "mid_run_edit.txt"), []byte("mutated"), 0o644)
			}
			return testExecOutput("ok"), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	_, realTree, _, err := ComputeWorkspaceTreeDigest(context.Background(), wsDir)
	if err != nil {
		t.Fatal(err)
	}
	norm, err := b.ValidateCommand(wsDir, []string{"go", "test", "./..."}, nil)
	if err != nil {
		t.Fatal(err)
	}
	realClosure, err := ComputePkgClosureHash(context.Background(), wsDir, norm.Argv)
	if err != nil {
		t.Fatal(err)
	}

	r1, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir:   wsDir,
		TreeSHA256:     spoofTree,
		PkgClosureHash: spoofClosure,
		Argv:           []string{"go", "test", "./..."},
		RunClass:       RunClassPurePinned,
		Scope:          "spoof-scope",
	})
	if err != nil {
		t.Fatalf("r1 failed: %v", err)
	}
	if r1.Receipt.TreeSHA256 != realTree || r1.Receipt.TreeSHA256 == spoofTree {
		t.Fatalf("expected server-computed TreeSHA256 %q, got %q (spoof=%q)", realTree, r1.Receipt.TreeSHA256, spoofTree)
	}
	if r1.Receipt.PkgClosureHash != realClosure || r1.Receipt.PkgClosureHash == spoofClosure {
		t.Fatalf("expected server-computed PkgClosureHash %q, got %q (spoof=%q)", realClosure, r1.Receipt.PkgClosureHash, spoofClosure)
	}

	// Mutating workspace mid-run must still be caught even when caller sends a static spoofed TreeSHA256.
	mutateMidRun.Store(true)
	rMut, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir:   wsDir,
		TreeSHA256:     spoofTree,
		PkgClosureHash: spoofClosure,
		Argv:           []string{"go", "test", "-v", "./..."},
		RunClass:       RunClassPurePinned,
		Scope:          "spoof-scope",
	})
	if err != nil {
		t.Fatalf("rMut failed: %v", err)
	}
	if rMut.Reusable || !rMut.Receipt.InputManifest.Mutable || rMut.Receipt.InputManifest.Complete {
		t.Fatalf("expected mid-run mutation detection despite spoofed TreeSHA256: reusable=%v manifest=%+v", rMut.Reusable, rMut.Receipt.InputManifest)
	}
}
