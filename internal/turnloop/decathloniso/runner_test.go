package decathloniso

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

const testValidUnit = "nectere-lease-0123456789abcdef0123456789abcdef.service"

type fakeExitError int

func (e fakeExitError) Error() string { return "exit error" }
func (e fakeExitError) ExitCode() int { return int(e) }

func newTestRunner(t *testing.T, ops Ops) *Runner {
	t.Helper()
	if runtime.GOOS == "linux" {
		r, err := NewRunner(&ops)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		return r
	}
	if ops.Now == nil {
		ops.Now = time.Now
	}
	if ops.IdentityFunc == nil {
		ops.IdentityFunc = defaultIdentitySnapshot
	}
	if ops.StopTimeout <= 0 {
		ops.StopTimeout = DefaultStopTimeout
	}
	return &Runner{ops: ops}
}

func makeIsolatedRoots(t *testing.T) (base, cand, rev, join string) {
	t.Helper()
	rawBase := t.TempDir()
	var err error
	base, err = filepath.EvalSymlinks(rawBase)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", rawBase, err)
	}
	cand = filepath.Join(base, "candidate")
	rev = filepath.Join(base, "reviewer")
	join = filepath.Join(base, "join")
	for _, d := range []string{cand, rev, join} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatalf("Mkdir(%q): %v", d, err)
		}
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatalf("Chmod(%q): %v", d, err)
		}
	}
	return base, cand, rev, join
}

func baseConfig(t *testing.T) Config {
	t.Helper()
	_, cand, rev, join := makeIsolatedRoots(t)
	return Config{
		RunID:         "run-001",
		CandidateRoot: cand,
		ReviewerRoot:  rev,
		JoinRoot:      join,
		Allowlist:     []string{"/usr/bin/echo", "/workspace/probe"},
		Command:       []string{"/workspace/probe", "--mode", "check"},
		Timeout:       5 * time.Second,
	}
}

func baseOps() Ops {
	return Ops{
		Probe: func(context.Context, leaseworker.Spec) error { return nil },
		RunWithGrant: func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
			return "host-stdout\n", nil
		},
		StopUnit:    func(context.Context, string) error { return nil },
		NewUnitName: func() (string, error) { return testValidUnit, nil },
		IdentityFunc: func(context.Context) (string, error) {
			return "uid=1000;euid=1000", nil
		},
	}
}

func mustSHA256(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestCanonicalDigestsGolden(t *testing.T) {
	// Golden allowlist digest: sorted unique entries joined by "\n" + trailing "\n".
	wantAllow := mustSHA256("/usr/bin/go\n/workspace/probe\n")
	gotAllow, err := ComputeAllowlistDigest([]string{"/workspace/probe", "/usr/bin/go", "/usr/bin/go"})
	if err != nil {
		t.Fatalf("ComputeAllowlistDigest: %v", err)
	}
	if gotAllow != wantAllow {
		t.Fatalf("allowlist digest = %s, want %s", gotAllow, wantAllow)
	}
	if _, err := ComputeAllowlistDigest(nil); !errors.Is(err, ErrInvalidAllowlist) {
		t.Fatalf("empty allowlist err = %v, want ErrInvalidAllowlist", err)
	}
	for _, badPath := range []string{
		"",
		"relative/bin",
		"/workspace/probe\n/usr/bin/true",
		"/workspace/probe\r",
		"/workspace/probe\r\n",
		"/workspace/probe\x00",
		"/workspace/../workspace/probe",
		"/bin/env",
		"/usr/bin/env",
	} {
		if _, err := ComputeAllowlistDigest([]string{badPath}); !errors.Is(err, ErrInvalidAllowlist) {
			t.Fatalf("ComputeAllowlistDigest(%q) err = %v, want ErrInvalidAllowlist", badPath, err)
		}
	}

	// Golden command digest: argv joined by "\x00" with no trailing NUL.
	wantCmd := mustSHA256("/workspace/probe\x00--flag\x00val")
	gotCmd, err := ComputeCommandDigest([]string{"/workspace/probe", "--flag", "val"})
	if err != nil {
		t.Fatalf("ComputeCommandDigest: %v", err)
	}
	if gotCmd != wantCmd {
		t.Fatalf("command digest = %s, want %s", gotCmd, wantCmd)
	}
	for _, badArgv := range [][]string{
		nil,
		{""},
		{"/usr/bin/true", ""},
		{"/usr/bin/true", "--flag", ""},
		{"/workspace/probe", "bad\x00arg"},
	} {
		if _, err := ComputeCommandDigest(badArgv); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("ComputeCommandDigest(%q) err = %v, want ErrInvalidCommand", badArgv, err)
		}
	}
}

func TestRunnerPositiveAndRoundTrip(t *testing.T) {
	cfg := baseConfig(t)
	cfg.WriteDirs = []string{"out"}
	// Write a decoy self-asserted receipt inside CandidateRoot; runner must ignore it.
	if err := os.WriteFile(filepath.Join(cfg.CandidateRoot, "stdout.txt"), []byte("forged"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Passing exact matching fixed sandbox env keys is allowed without duplicating into Spec.Env.
	fixed := brokeradapter.LinuxSandboxEnvSubset()
	cfg.Env = map[string]string{
		"PATH":        fixed["PATH"],
		"HOME":        fixed["HOME"],
		"GOPROXY":     "off",
		"GOENV":       "off",
		"GOTOOLCHAIN": "local",
		"GOWORK":      "off",
		"GOMAXPROCS":  "2",
	}

	var (
		gotSpec      leaseworker.Spec
		gotWorkspace string
		gotGrant     leaseworker.RuntimeGrant
		probeCalls   atomic.Int32
		runCalls     atomic.Int32
		stopCalls    atomic.Int32
	)
	nowCalls := 0
	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	ops := baseOps()
	ops.Now = func() time.Time {
		nowCalls++
		if nowCalls == 1 {
			return t0
		}
		return t0.Add(125 * time.Millisecond)
	}
	ops.Probe = func(_ context.Context, spec leaseworker.Spec) error {
		probeCalls.Add(1)
		return spec.Validate()
	}
	ops.RunWithGrant = func(_ context.Context, spec leaseworker.Spec, ws string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
		runCalls.Add(1)
		gotSpec = spec
		gotWorkspace = ws
		gotGrant = grant
		return "verified-host-output\n", nil
	}
	ops.StopUnit = func(context.Context, string) error {
		stopCalls.Add(1)
		return nil
	}

	runner := newTestRunner(t, ops)
	receipt, err := runner.Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if probeCalls.Load() != 1 || runCalls.Load() != 1 || stopCalls.Load() != 0 {
		t.Fatalf("call counts probe=%d run=%d stop=%d, want 1/1/0", probeCalls.Load(), runCalls.Load(), stopCalls.Load())
	}
	if gotWorkspace != cfg.CandidateRoot || gotGrant.Unit != testValidUnit || len(gotGrant.VisibleDevices) != 0 {
		t.Fatalf("unexpected launch grant workspace=%q unit=%q devices=%v", gotWorkspace, gotGrant.Unit, gotGrant.VisibleDevices)
	}
	if gotSpec.Env["GOPROXY"] != "off" || gotSpec.Env["GOENV"] != "off" || gotSpec.Env["GOTOOLCHAIN"] != "local" || gotSpec.Env["GOWORK"] != "off" {
		t.Fatalf("missing mandatory offline env: %v", gotSpec.Env)
	}
	if _, leaked := gotSpec.Env["PATH"]; leaked {
		t.Fatalf("fixed PATH must not be duplicated into leaseworker Spec.Env")
	}
	if gotSpec.Env["GOMAXPROCS"] != "2" {
		t.Fatalf("GOMAXPROCS = %q, want 2", gotSpec.Env["GOMAXPROCS"])
	}

	if receipt.Schema != ReceiptSchema || receipt.VerificationMethod != "cgroup_v2_systemd_bwrap" {
		t.Fatalf("unexpected schema/method: %+v", receipt)
	}
	if receipt.SelfAsserted || receipt.LiveTrafficEnabled || receipt.ProviderCalls != 0 {
		t.Fatalf("unexpected activation flags: %+v", receipt)
	}
	if !receipt.UnshareNet || !receipt.SeccompSocketFilter || !receipt.Clearenv || !receipt.GoProxyOff || !receipt.NetworkProbeBlocked {
		t.Fatalf("unexpected sandbox flags: %+v", receipt)
	}
	if !receipt.RootsMode0700 || !receipt.RootsDistinct {
		t.Fatalf("unexpected root flags: %+v", receipt)
	}
	if receipt.CandidateRootSHA256 != mustSHA256(cfg.CandidateRoot) ||
		receipt.ReviewerRootSHA256 != mustSHA256(cfg.ReviewerRoot) ||
		receipt.JoinRootSHA256 != mustSHA256(cfg.JoinRoot) {
		t.Fatalf("root digests mismatch")
	}
	if receipt.AllowlistDigest != mustSHA256("/usr/bin/echo\n/workspace/probe\n") {
		t.Fatalf("allowlist_digest = %s", receipt.AllowlistDigest)
	}
	if receipt.CommandSHA256 != mustSHA256("/workspace/probe\x00--mode\x00check") {
		t.Fatalf("command_sha256 = %s", receipt.CommandSHA256)
	}
	if receipt.StdoutSHA256 != mustSHA256("verified-host-output\n") {
		t.Fatalf("stdout_sha256 = %s", receipt.StdoutSHA256)
	}
	if receipt.ExitCode != 0 || receipt.TimedOut || receipt.DurationMS != 125 {
		t.Fatalf("unexpected exit/timing: %+v", receipt)
	}
	if !receipt.IdentityStable || receipt.IdentityBeforeSHA256 != receipt.IdentityAfterSHA256 {
		t.Fatalf("unexpected identity: %+v", receipt)
	}
	if receipt.ExternalEffectsObserved != 0 || receipt.ScopeUnit != testValidUnit {
		t.Fatalf("unexpected effects/scope: %+v", receipt)
	}

	raw, err := MarshalReceipt(receipt)
	if err != nil {
		t.Fatalf("MarshalReceipt: %v", err)
	}
	// Ensure no raw root paths leak into the serialized receipt.
	for _, secret := range []string{cfg.CandidateRoot, cfg.ReviewerRoot, cfg.JoinRoot} {
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("raw root path leaked into receipt JSON")
		}
	}
	digest := ReceiptDigest(raw)
	parsed, err := ParseAndVerifyReceipt(raw, digest)
	if err != nil {
		t.Fatalf("ParseAndVerifyReceipt: %v", err)
	}
	if *parsed != *receipt {
		t.Fatalf("round-trip mismatch:\ngot  %+v\nwant %+v", *parsed, *receipt)
	}
	if _, err := ParseAndVerifyReceipt(raw, strings.Repeat("0", 64)); !errors.Is(err, ErrInvalidReceipt) {
		t.Fatalf("digest mismatch err = %v, want ErrInvalidReceipt", err)
	}
	if _, err := ParseAndVerifyReceipt(raw, strings.ToUpper(digest)); !errors.Is(err, ErrInvalidReceipt) {
		t.Fatalf("uppercase digest err = %v, want ErrInvalidReceipt", err)
	}
}

func TestRunnerNegativeControls(t *testing.T) {
	cases := []struct {
		name    string
		wantErr error
		mutate  func(t *testing.T, base string, cfg *Config)
	}{
		{
			name:    "empty run id",
			wantErr: ErrInvalidConfig,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.RunID = "   " },
		},
		{
			name:    "overlapping roots equal",
			wantErr: ErrInvalidRoot,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.ReviewerRoot = cfg.CandidateRoot },
		},
		{
			name:    "overlapping roots nested",
			wantErr: ErrInvalidRoot,
			mutate: func(t *testing.T, _ string, cfg *Config) {
				nested := filepath.Join(cfg.CandidateRoot, "sub")
				if err := os.Mkdir(nested, 0o700); err != nil {
					t.Fatal(err)
				}
				cfg.JoinRoot = nested
			},
		},
		{
			name:    "symlink leaf root",
			wantErr: ErrInvalidRoot,
			mutate: func(t *testing.T, base string, cfg *Config) {
				target := filepath.Join(base, "real-join")
				if err := os.Mkdir(target, 0o700); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(base, "link-join")
				if err := os.Symlink(target, link); err != nil {
					t.Fatal(err)
				}
				cfg.JoinRoot = link
			},
		},
		{
			name:    "symlink intermediate component",
			wantErr: ErrInvalidRoot,
			mutate: func(t *testing.T, base string, cfg *Config) {
				realParent := filepath.Join(base, "real-parent")
				child := filepath.Join(realParent, "rev")
				if err := os.MkdirAll(child, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(child, 0o700); err != nil {
					t.Fatal(err)
				}
				linkParent := filepath.Join(base, "link-parent")
				if err := os.Symlink(realParent, linkParent); err != nil {
					t.Fatal(err)
				}
				cfg.ReviewerRoot = filepath.Join(linkParent, "rev")
			},
		},
		{
			name:    "root mode 0755",
			wantErr: ErrInvalidRoot,
			mutate: func(t *testing.T, _ string, cfg *Config) {
				if err := os.Chmod(cfg.CandidateRoot, 0o755); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name:    "root mode 0750",
			wantErr: ErrInvalidRoot,
			mutate: func(t *testing.T, _ string, cfg *Config) {
				if err := os.Chmod(cfg.ReviewerRoot, 0o750); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name:    "relative root",
			wantErr: ErrInvalidRoot,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.CandidateRoot = "candidate" },
		},
		{
			name:    "empty allowlist",
			wantErr: ErrInvalidAllowlist,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Allowlist = nil },
		},
		{
			name:    "unsorted allowlist",
			wantErr: ErrInvalidAllowlist,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.Allowlist = []string{"/workspace/probe", "/usr/bin/echo"}
			},
		},
		{
			name:    "duplicate allowlist",
			wantErr: ErrInvalidAllowlist,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.Allowlist = []string{"/workspace/probe", "/workspace/probe"}
			},
		},
		{
			name:    "unlisted argv0",
			wantErr: ErrInvalidAllowlist,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Command = []string{"/usr/bin/true"} },
		},
		{
			name:    "allowlist inside writable dir",
			wantErr: ErrInvalidAllowlist,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.WriteDirs = []string{"bin"}
				cfg.Allowlist = []string{"/workspace/bin/probe"}
				cfg.Command = []string{"/workspace/bin/probe"}
			},
		},
		{
			name:    "allowlist inside /tmp",
			wantErr: ErrInvalidAllowlist,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.Allowlist = []string{"/tmp/probe"}
				cfg.Command = []string{"/tmp/probe"}
			},
		},
		{
			name:    "empty command",
			wantErr: ErrInvalidCommand,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Command = nil },
		},
		{
			name:    "empty non-first command arg",
			wantErr: ErrInvalidCommand,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Command = []string{"/workspace/probe", ""} },
		},
		{
			name:    "NUL byte in command",
			wantErr: ErrInvalidCommand,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Command = []string{"/workspace/probe", "a\x00b"} },
		},
		{
			name:    "live traffic enabled",
			wantErr: ErrLiveTrafficForbidden,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.LiveTrafficEnabled = true },
		},
		{
			name:    "GOPROXY override",
			wantErr: ErrForbiddenEnv,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.Env = map[string]string{"GOPROXY": "https://proxy.example"}
			},
		},
		{
			name:    "lowercase goproxy override",
			wantErr: ErrForbiddenEnv,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Env = map[string]string{"goproxy": "off"} },
		},
		{
			name:    "GOENV override",
			wantErr: ErrForbiddenEnv,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Env = map[string]string{"GOENV": "/tmp/env"} },
		},
		{
			name:    "GOTOOLCHAIN override",
			wantErr: ErrForbiddenEnv,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Env = map[string]string{"GOTOOLCHAIN": "auto"} },
		},
		{
			name:    "GOWORK override",
			wantErr: ErrForbiddenEnv,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Env = map[string]string{"GOWORK": "auto"} },
		},
		{
			name:    "fixed PATH override",
			wantErr: ErrForbiddenEnv,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Env = map[string]string{"PATH": "/tmp:/usr/bin"} },
		},
		{
			name:    "HTTP_PROXY forbidden by leaseworker",
			wantErr: ErrInvalidConfig,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.Env = map[string]string{"HTTP_PROXY": "http://127.0.0.1:8080"}
			},
		},
		{
			name:    "zero timeout",
			wantErr: ErrInvalidConfig,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Timeout = 0 },
		},
		{
			name:    "negative timeout",
			wantErr: ErrInvalidConfig,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Timeout = -time.Second },
		},
		{
			name:    "timeout exceeds 30m",
			wantErr: ErrInvalidConfig,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.Timeout = MaxTimeout + time.Nanosecond },
		},
		{
			name:    "cache dir overlaps join root",
			wantErr: ErrInvalidConfig,
			mutate:  func(_ *testing.T, _ string, cfg *Config) { cfg.GoBuildCacheDir = cfg.JoinRoot },
		},
	}

	for _, shell := range []string{
		"/bin/sh", "/bin/bash", "/bin/dash", "/bin/zsh", "/bin/env",
		"/usr/bin/sh", "/usr/bin/bash", "/usr/bin/dash", "/usr/bin/zsh", "/usr/bin/env",
	} {
		cases = append(cases, struct {
			name    string
			wantErr error
			mutate  func(t *testing.T, base string, cfg *Config)
		}{
			name:    "forbidden shell " + shell,
			wantErr: ErrInvalidAllowlist,
			mutate: func(_ *testing.T, _ string, cfg *Config) {
				cfg.Allowlist = []string{shell}
				cfg.Command = []string{shell}
			},
		})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base, cand, rev, join := makeIsolatedRoots(t)
			cfg := Config{
				RunID:         "run-neg",
				CandidateRoot: cand,
				ReviewerRoot:  rev,
				JoinRoot:      join,
				Allowlist:     []string{"/workspace/probe"},
				Command:       []string{"/workspace/probe"},
				Timeout:       5 * time.Second,
			}
			tc.mutate(t, base, &cfg)

			var called atomic.Int32
			ops := baseOps()
			ops.Probe = func(context.Context, leaseworker.Spec) error {
				called.Add(1)
				return nil
			}
			ops.RunWithGrant = func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
				called.Add(1)
				return "", nil
			}
			ops.StopUnit = func(context.Context, string) error {
				called.Add(1)
				return nil
			}

			r := newTestRunner(t, ops)
			rec, err := r.Run(context.Background(), cfg)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Run err = %v, want %v", err, tc.wantErr)
			}
			if rec != nil {
				t.Fatalf("expected nil receipt on pre-launch rejection, got %+v", rec)
			}
			if called.Load() != 0 {
				t.Fatalf("expected 0 backend calls on validation rejection, got %d", called.Load())
			}
		})
	}
}

func TestRunnerTimeoutAndCancelStopOnceNoRetry(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			cfg := baseConfig(t)
			cfg.Timeout = 50 * time.Millisecond

			var (
				runCalls    atomic.Int32
				stopCalls   atomic.Int32
				stoppedUnit string
				stopCtxOK   bool
			)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			ops := baseOps()
			ops.RunWithGrant = func(rctx context.Context, _ leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
				runCalls.Add(1)
				if mode == "cancel" {
					cancel()
				}
				<-rctx.Done()
				return "partial", rctx.Err()
			}
			ops.StopUnit = func(sctx context.Context, unit string) error {
				stopCalls.Add(1)
				stoppedUnit = unit
				_, hasDeadline := sctx.Deadline()
				stopCtxOK = sctx.Err() == nil && hasDeadline
				return nil
			}

			r := newTestRunner(t, ops)
			rec, err := r.Run(ctx, cfg)
			if !errors.Is(err, ErrTimedOut) {
				t.Fatalf("err = %v, want ErrTimedOut", err)
			}
			if mode == "deadline" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err = %v, want context.DeadlineExceeded", err)
			}
			if mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", err)
			}
			if runCalls.Load() != 1 {
				t.Fatalf("runCalls = %d, want 1 (zero retries)", runCalls.Load())
			}
			if stopCalls.Load() != 1 || stoppedUnit != testValidUnit || !stopCtxOK {
				t.Fatalf("stopCalls=%d unit=%q stopCtxOK=%v", stopCalls.Load(), stoppedUnit, stopCtxOK)
			}
			if rec == nil || !rec.TimedOut || rec.ExitCode == 0 || rec.StdoutSHA256 != mustSHA256("partial") {
				t.Fatalf("unexpected timeout receipt: %+v", rec)
			}
			// Timeout receipt itself remains structurally valid and verifiable.
			raw, mErr := MarshalReceipt(rec)
			if mErr != nil {
				t.Fatalf("MarshalReceipt: %v", mErr)
			}
			if _, pErr := ParseAndVerifyReceipt(raw, ReceiptDigest(raw)); pErr != nil {
				t.Fatalf("ParseAndVerifyReceipt(timeout): %v", pErr)
			}
		})
	}
}

func TestRunnerStopUnitFailureSurfaced(t *testing.T) {
	cfg := baseConfig(t)
	cfg.Timeout = 20 * time.Millisecond
	stopBoom := errors.New("cgroup still populated")

	ops := baseOps()
	ops.RunWithGrant = func(rctx context.Context, _ leaseworker.Spec, _ string, _ time.Time, _ leaseworker.RuntimeGrant) (string, error) {
		<-rctx.Done()
		return "", rctx.Err()
	}
	ops.StopUnit = func(context.Context, string) error { return stopBoom }

	rec, err := newTestRunner(t, ops).Run(context.Background(), cfg)
	if !errors.Is(err, ErrTimedOut) || !errors.Is(err, stopBoom) {
		t.Fatalf("err = %v, want ErrTimedOut + stopBoom", err)
	}
	if rec == nil || !rec.TimedOut {
		t.Fatalf("expected timed-out receipt, got %+v", rec)
	}
}

func TestRunnerInterruptionBeforeLaunchBoundary(t *testing.T) {
	t.Run("cancelled before Run", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var calls atomic.Int32
		ops := baseOps()
		ops.Probe = func(context.Context, leaseworker.Spec) error { calls.Add(1); return nil }
		ops.RunWithGrant = func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
			calls.Add(1)
			return "", nil
		}
		ops.StopUnit = func(context.Context, string) error { calls.Add(1); return nil }

		rec, err := newTestRunner(t, ops).Run(ctx, baseConfig(t))
		if !errors.Is(err, context.Canceled) || rec != nil || calls.Load() != 0 {
			t.Fatalf("rec=%+v err=%v calls=%d", rec, err, calls.Load())
		}
	})

	t.Run("cancelled during Probe never starts or stops unit", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var runCalls, stopCalls atomic.Int32
		ops := baseOps()
		ops.Probe = func(context.Context, leaseworker.Spec) error {
			cancel()
			return nil
		}
		ops.RunWithGrant = func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
			runCalls.Add(1)
			return "", nil
		}
		ops.StopUnit = func(context.Context, string) error {
			stopCalls.Add(1)
			return nil
		}

		rec, err := newTestRunner(t, ops).Run(ctx, baseConfig(t))
		if !errors.Is(err, context.Canceled) || rec != nil || runCalls.Load() != 0 || stopCalls.Load() != 0 {
			t.Fatalf("rec=%+v err=%v run=%d stop=%d", rec, err, runCalls.Load(), stopCalls.Load())
		}
	})

	t.Run("probe failure never starts or stops unit", func(t *testing.T) {
		probeBoom := errors.New("no cgroup v2")
		var runCalls, stopCalls atomic.Int32
		ops := baseOps()
		ops.Probe = func(context.Context, leaseworker.Spec) error { return probeBoom }
		ops.RunWithGrant = func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
			runCalls.Add(1)
			return "", nil
		}
		ops.StopUnit = func(context.Context, string) error {
			stopCalls.Add(1)
			return nil
		}

		rec, err := newTestRunner(t, ops).Run(context.Background(), baseConfig(t))
		if !errors.Is(err, ErrProbeFailed) || !errors.Is(err, probeBoom) || rec != nil || runCalls.Load() != 0 || stopCalls.Load() != 0 {
			t.Fatalf("rec=%+v err=%v run=%d stop=%d", rec, err, runCalls.Load(), stopCalls.Load())
		}
	})
}

func TestRunnerIdentityDriftAndNonZeroExit(t *testing.T) {
	t.Run("identity drift", func(t *testing.T) {
		var seq atomic.Int32
		ops := baseOps()
		ops.IdentityFunc = func(context.Context) (string, error) {
			if seq.Add(1) == 1 {
				return "identity-before", nil
			}
			return "identity-after", nil
		}
		rec, err := newTestRunner(t, ops).Run(context.Background(), baseConfig(t))
		if !errors.Is(err, ErrIdentityDrift) {
			t.Fatalf("err = %v, want ErrIdentityDrift", err)
		}
		if rec == nil || rec.IdentityStable {
			t.Fatalf("expected unstable receipt, got %+v", rec)
		}
		if rec.IdentityBeforeSHA256 != mustSHA256("identity-before") || rec.IdentityAfterSHA256 != mustSHA256("identity-after") {
			t.Fatalf("identity hashes mismatch: %+v", rec)
		}
		raw, mErr := MarshalReceipt(rec)
		if mErr != nil {
			t.Fatal(mErr)
		}
		if _, pErr := ParseAndVerifyReceipt(raw, ReceiptDigest(raw)); !errors.Is(pErr, ErrInvalidReceipt) {
			t.Fatalf("expected ParseAndVerifyReceipt to reject drifted receipt, got %v", pErr)
		}
	})

	t.Run("non-zero exit recorded without StopUnit", func(t *testing.T) {
		var stopCalls atomic.Int32
		ops := baseOps()
		ops.RunWithGrant = func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
			return "err-out", fakeExitError(7)
		}
		ops.StopUnit = func(context.Context, string) error {
			stopCalls.Add(1)
			return nil
		}
		rec, err := newTestRunner(t, ops).Run(context.Background(), baseConfig(t))
		if err == nil || rec == nil || rec.ExitCode != 7 || rec.TimedOut || stopCalls.Load() != 0 {
			t.Fatalf("rec=%+v err=%v stopCalls=%d", rec, err, stopCalls.Load())
		}
		if rec.StdoutSHA256 != mustSHA256("err-out") {
			t.Fatalf("stdout_sha256 mismatch")
		}
	})

	t.Run("empty fake scope unit rejected by default", func(t *testing.T) {
		ops := baseOps()
		ops.NewUnitName = func() (string, error) { return "", nil }
		rec, err := newTestRunner(t, ops).Run(context.Background(), baseConfig(t))
		if err != nil || rec.ScopeUnit != "" {
			t.Fatalf("rec=%+v err=%v", rec, err)
		}
		raw, err := MarshalReceipt(rec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseAndVerifyReceipt(raw, ReceiptDigest(raw)); !errors.Is(err, ErrInvalidReceipt) {
			t.Fatalf("default ParseAndVerifyReceipt err = %v, want ErrInvalidReceipt", err)
		}
		if _, err := ParseAndVerifyReceiptWithOptions(raw, ReceiptDigest(raw), VerifyOptions{AllowEmptyScopeUnit: true}); err != nil {
			t.Fatalf("opt-in AllowEmptyScopeUnit err = %v, want nil", err)
		}
		wsRec := *rec
		wsRec.ScopeUnit = "   "
		if err := wsRec.VerifyWithOptions(VerifyOptions{AllowEmptyScopeUnit: true}); !errors.Is(err, ErrInvalidReceipt) {
			t.Fatalf("whitespace scope_unit with AllowEmptyScopeUnit err = %v, want ErrInvalidReceipt", err)
		}
	})

	t.Run("zero-value runner fails closed with wrapped supervisor sentinel", func(t *testing.T) {
		var r Runner
		_, err := r.Run(context.Background(), baseConfig(t))
		if !errors.Is(err, ErrUnsupportedEnforcement) || !errors.Is(err, supervisor.ErrUnsupportedEnforcement) {
			t.Fatalf("err = %v, want wrapped ErrUnsupportedEnforcement", err)
		}
	})
}

func validReceiptJSON(t *testing.T) string {
	t.Helper()
	r := &Receipt{
		Schema:                  ReceiptSchema,
		RunID:                   "golden-run",
		VerificationMethod:      VerificationMethod,
		CandidateRootSHA256:     strings.Repeat("a", 64),
		ReviewerRootSHA256:      strings.Repeat("b", 64),
		JoinRootSHA256:          strings.Repeat("c", 64),
		AllowlistDigest:         mustSHA256("/workspace/probe\n"),
		CommandSHA256:           mustSHA256("/workspace/probe"),
		StdoutSHA256:            emptySHA256,
		IdentityBeforeSHA256:    strings.Repeat("d", 64),
		IdentityAfterSHA256:     strings.Repeat("d", 64),
		ScopeUnit:               testValidUnit,
		ProviderCalls:           0,
		ExitCode:                0,
		DurationMS:              42,
		ExternalEffectsObserved: 0,
		UnshareNet:              true,
		SeccompSocketFilter:     true,
		Clearenv:                true,
		GoProxyOff:              true,
		LiveTrafficEnabled:      false,
		SelfAsserted:            false,
		RootsMode0700:           true,
		RootsDistinct:           true,
		TimedOut:                false,
		IdentityStable:          true,
		NetworkProbeBlocked:     true,
	}
	raw, err := MarshalReceipt(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestParseAndVerifyReceiptNegativeMatrix(t *testing.T) {
	good := validReceiptJSON(t)
	if _, err := ParseAndVerifyReceipt([]byte(good), ""); err != nil {
		t.Fatalf("valid baseline failed: %v", err)
	}

	replace := func(old, repl string) string {
		if !strings.Contains(good, old) {
			t.Fatalf("baseline missing %q", old)
		}
		return strings.Replace(good, old, repl, 1)
	}

	bad := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"non-object", "[]"},
		{"null", "null"},
		{"trailing token", good + " {}"},
		{"unknown field", good[:len(good)-1] + `,"extra":1}`},
		{"duplicate key", good[:len(good)-1] + `,"run_id":"dup"}`},
		{"case-colliding duplicate key", good[:len(good)-1] + `,"RUN_ID":"dup"}`},
		{"wrong key casing", replace(`"schema":`, `"SCHEMA":`)},
		{"missing field", replace(`"scope_unit":"`+testValidUnit+`",`, "")},
		{"null string field", replace(`"scope_unit":"`+testValidUnit+`"`, `"scope_unit":null`)},
		{"float provider_calls", replace(`"provider_calls":0`, `"provider_calls":0.0`)},
		{"exponent duration_ms", replace(`"duration_ms":42`, `"duration_ms":4e1`)},
		{"negative zero", replace(`"provider_calls":0`, `"provider_calls":-0`)},
		{"negative duration", replace(`"duration_ms":42`, `"duration_ms":-1`)},
		{"wrong schema", replace(ReceiptSchema, "decathlon/isolation-receipt/v2")},
		{"wrong verification_method", replace(VerificationMethod, "process_group_bounded")},
		{"empty run_id", replace(`"golden-run"`, `""`)},
		{"self_asserted true", replace(`"self_asserted":false`, `"self_asserted":true`)},
		{"live_traffic_enabled true", replace(`"live_traffic_enabled":false`, `"live_traffic_enabled":true`)},
		{"provider_calls 1", replace(`"provider_calls":0`, `"provider_calls":1`)},
		{"unshare_net false", replace(`"unshare_net":true`, `"unshare_net":false`)},
		{"seccomp_socket_filter false", replace(`"seccomp_socket_filter":true`, `"seccomp_socket_filter":false`)},
		{"clearenv false", replace(`"clearenv":true`, `"clearenv":false`)},
		{"goproxy_off false", replace(`"goproxy_off":true`, `"goproxy_off":false`)},
		{"roots_mode_0700 false", replace(`"roots_mode_0700":true`, `"roots_mode_0700":false`)},
		{"roots_distinct false", replace(`"roots_distinct":true`, `"roots_distinct":false`)},
		{"identity_stable false", replace(`"identity_stable":true`, `"identity_stable":false`)},
		{"identity mismatch", replace(`"identity_after_sha256":"`+strings.Repeat("d", 64)+`"`, `"identity_after_sha256":"`+strings.Repeat("e", 64)+`"`)},
		{"external_effects_observed 1", replace(`"external_effects_observed":0`, `"external_effects_observed":1`)},
		{"network_probe_blocked false", replace(`"network_probe_blocked":true`, `"network_probe_blocked":false`)},
		{"non-distinct root hashes", replace(`"reviewer_root_sha256":"`+strings.Repeat("b", 64)+`"`, `"reviewer_root_sha256":"`+strings.Repeat("a", 64)+`"`)},
		{"short hex digest", replace(strings.Repeat("a", 64), strings.Repeat("a", 63))},
		{"uppercase hex digest", replace(strings.Repeat("a", 64), strings.Repeat("A", 64))},
		{"non-hex digest", replace(strings.Repeat("a", 64), strings.Repeat("g", 64))},
		{"empty allowlist digest", replace(mustSHA256("/workspace/probe\n"), emptySHA256)},
		{"empty command digest", replace(mustSHA256("/workspace/probe"), emptySHA256)},
		{"empty scope_unit", replace(`"scope_unit":"`+testValidUnit+`"`, `"scope_unit":""`)},
		{"whitespace scope_unit", replace(`"scope_unit":"`+testValidUnit+`"`, `"scope_unit":"   "`)},
		{"tab scope_unit", replace(`"scope_unit":"`+testValidUnit+`"`, `"scope_unit":"\t"`)},
		{"newline scope_unit", replace(`"scope_unit":"`+testValidUnit+`"`, `"scope_unit":"bad\nunit"`)},
		{"NUL scope_unit", replace(`"scope_unit":"`+testValidUnit+`"`, `"scope_unit":"bad\u0000unit"`)},
		{"nested object", replace(`"run_id":"golden-run"`, `"run_id":{"a":1}`)},
		{"array value", replace(`"run_id":"golden-run"`, `"run_id":["x"]`)},
	}

	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseAndVerifyReceipt([]byte(tc.raw), ""); !errors.Is(err, ErrInvalidReceipt) {
				t.Fatalf("expected ErrInvalidReceipt, got %v", err)
			}
		})
	}
}
