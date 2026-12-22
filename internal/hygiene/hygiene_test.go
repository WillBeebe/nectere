package hygiene

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func writeSized(t *testing.T, p string, n int, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, make([]byte, n), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func TestTrimGoCacheBudgetFloorAndDryRun(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	// 10 old entries of 100 bytes and 5 fresh ones.
	for i := 0; i < 10; i++ {
		writeSized(t, filepath.Join(dir, hex2(i), "old"+hex2(i)+"-d"), 100, now.Add(-time.Duration(48-i)*time.Hour))
	}
	for i := 0; i < 5; i++ {
		writeSized(t, filepath.Join(dir, hex2(100+i), "new"+hex2(i)+"-a"), 100, now.Add(-time.Minute))
	}
	writeSized(t, filepath.Join(dir, "trim.txt"), 10, now.Add(-100*time.Hour))
	writeSized(t, filepath.Join(dir, "fuzz", "x-d"), 10, now.Add(-100*time.Hour))

	o := TrimOptions{MaxBytes: 1000, MinAge: 3 * time.Hour, Now: now, DryRun: true}
	dry, err := TrimGoCache(context.Background(), dir, o)
	if err != nil {
		t.Fatal(err)
	}
	if dry.TotalBefore != 1500 || dry.Files != 6 || dry.TotalAfter != 900 {
		t.Fatalf("dry run = %+v", dry)
	}
	if _, err := os.Stat(filepath.Join(dir, "00", "old00-d")); err != nil {
		t.Fatalf("dry run removed a file: %v", err)
	}
	o.DryRun = false
	res, err := TrimGoCache(context.Background(), dir, o)
	if err != nil || res.Files != 6 {
		t.Fatalf("trim = %+v, %v", res, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "00", "old00-d")); !os.IsNotExist(err) {
		t.Fatal("oldest entry survived")
	}
	for _, keep := range []string{filepath.Join("64", "new00-a"), "trim.txt", filepath.Join("fuzz", "x-d")} {
		if _, err := os.Stat(filepath.Join(dir, keep)); err != nil {
			t.Fatalf("%s removed: %v", keep, err)
		}
	}
	// Floor: a tiny budget never removes entries newer than MinAge.
	res, _ = TrimGoCache(context.Background(), dir, TrimOptions{MaxBytes: 1, MinAge: 3 * time.Hour, Now: now})
	if _, err := os.Stat(filepath.Join(dir, "64", "new00-a")); err != nil {
		t.Fatalf("fresh entry removed: %+v", res)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if res, _ := TrimGoCache(ctx, dir, TrimOptions{MaxBytes: 1, Now: now}); res.Files != 0 || !res.Partial {
		t.Fatalf("cancelled trim = %+v", res)
	}
}

func TestReapGoTempSkipsRecentSymlinksAndNonMatching(t *testing.T) {
	tmp := t.TempDir()
	old := time.Now().Add(-5 * time.Hour)
	mk := func(rel string, mtime time.Time) string {
		p := filepath.Join(tmp, rel)
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		writeSized(t, filepath.Join(p, "f"), 10, mtime)
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		return p
	}
	dead := mk("go-build12345", old)
	testDir := filepath.Join(tmp, "TestFoo987")
	mk(filepath.Join("TestFoo987", "001"), old)
	_ = os.Chtimes(testDir, old, old)
	mk("go-build999", time.Now())                                              // recent
	mk("TestBar1/notnumeric", old)                                             // non 001-style child
	mk("other-dir", old)                                                       // non-matching
	if err := os.Symlink(dead, filepath.Join(tmp, "go-build77")); err != nil { // symlink
		t.Fatal(err)
	}
	res, err := ReapGoTemp(context.Background(), tmp, ReapOptions{MinAge: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if res.Dirs != 2 {
		t.Fatalf("reaped %d dirs (%v), want 2", res.Dirs, res.Paths)
	}
	for _, gone := range []string{dead, testDir} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Fatalf("%s survived", gone)
		}
	}
	for _, keep := range []string{"go-build999", "TestBar1", "other-dir", "go-build77"} {
		if _, err := os.Lstat(filepath.Join(tmp, keep)); err != nil {
			t.Fatalf("%s removed", keep)
		}
	}
}

func TestCheckDeletableRules(t *testing.T) {
	root := t.TempDir()
	env := SafetyEnv{Home: "/nonexistent-home", UID: os.Getuid(), AllowedRoots: []string{root}, ProcRoot: t.TempDir()}
	ok := filepath.Join(root, "a")
	if err := os.Mkdir(ok, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := CheckDeletable(ok, env); err != nil {
		t.Fatalf("plain dir rejected: %v", err)
	}
	outside := t.TempDir()
	link := filepath.Join(root, "link")
	_ = os.Symlink(outside, link)
	for name, p := range map[string]string{
		"root itself": root,
		"relative":    "a",
		"dotdot":      root + "/a/../a",
		"symlink":     link,
		"through":     filepath.Join(link, "x"),
		"outside":     outside,
	} {
		if err := CheckDeletable(p, env); !errors.Is(err, ErrUnsafePath) {
			t.Errorf("%s: err = %v, want ErrUnsafePath", name, err)
		}
	}
	other := env
	other.UID = env.UID + 1
	if err := CheckDeletable(ok, other); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("other uid accepted: %v", err)
	}
	// A fake /proc entry whose cwd is inside the target marks it in use.
	proc := t.TempDir()
	if err := os.MkdirAll(filepath.Join(proc, "4242"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.Symlink(filepath.Join(ok, "sub"), filepath.Join(proc, "4242", "cwd"))
	inUse := env
	inUse.ProcRoot = proc
	if err := CheckDeletable(ok, inUse); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("in-use dir accepted: %v", err)
	}
	home := t.TempDir()
	prot := SafetyEnv{Home: home, UID: env.UID, AllowedRoots: []string{home}, ProcRoot: env.ProcRoot}
	repos := filepath.Join(home, "repos")
	_ = os.Mkdir(repos, 0o755)
	if err := CheckDeletable(repos, prot); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("protected ~/repos accepted: %v", err)
	}
}

func TestCheckDeletableProtectsEveryHost(t *testing.T) {
	home := t.TempDir()
	env := SafetyEnv{Home: home, UID: os.Getuid(), AllowedRoots: []string{home}, ProcRoot: t.TempDir()}
	for _, host := range []string{"current", "older-install"} {
		base := filepath.Join(home, ".gemini", host)
		for _, name := range []string{".", "brain/work", "conversations/one", "memory", "sidecar_data", "conversation_summaries.db", "plugin_data", "memory/plugin_data/work"} {
			path := filepath.Join(base, name)
			if err := os.MkdirAll(path, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := CheckDeletable(path, env); !errors.Is(err, ErrUnsafePath) {
				t.Errorf("protected host path %q accepted: %v", path, err)
			}
		}
		scratch := filepath.Join(base, "plugin_data", "scratch", "run")
		if err := os.MkdirAll(scratch, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := CheckDeletable(scratch, env); err != nil {
			t.Errorf("allow-listed plugin scratch rejected: %v", err)
		}
	}
}

func TestRunWritesShardAndAuditsReclaim(t *testing.T) {
	base := t.TempDir()
	cache := t.TempDir()
	now := time.Now()
	for i := 0; i < 4; i++ {
		writeSized(t, filepath.Join(cache, hex2(i), "e"+hex2(i)+"-d"), 1000, now.Add(-24*time.Hour))
	}
	pol := Policy{GoCacheMode: activeconv.AdvisoryShadow, GoCacheMaxBytes: 2000, GoCacheMinAge: time.Hour}
	env := Env{Home: t.TempDir(), TempDir: t.TempDir(), GoCache: cache, ScratchRoot: filepath.Join(t.TempDir(), "nx"), PluginDataDir: base, ProcRoot: t.TempDir()}
	rep, err := Run(context.Background(), RunOptions{Env: env, Policy: &pol, Classes: []string{activeconv.HygieneClassGoCache}, Reclaim: true, Actor: "test", Surface: "cli_reclaim"})
	if err != nil {
		t.Fatal(err)
	}
	c, ok := rep.Shard.Class(activeconv.HygieneClassGoCache)
	if !ok || c.Bytes != 4000 || c.ReclaimableBytes != 3000 || c.Mode != activeconv.AdvisoryShadow {
		t.Fatalf("class = %+v (ok=%v)", c, ok)
	}
	if len(rep.Reclaimed) != 1 || !rep.Reclaimed[0].DryRun {
		t.Fatalf("shadow reclaim records = %+v", rep.Reclaimed)
	}
	if n, _ := dirBytes(context.Background(), cache); n != 4000 {
		t.Fatalf("shadow mode deleted files: %d bytes left", n)
	}
	// Force on an explicit class runs it as auto.
	rep, err = Run(context.Background(), RunOptions{Env: env, Policy: &pol, Classes: []string{activeconv.HygieneClassGoCache}, Reclaim: true, Force: true, Actor: "test"})
	if err != nil || len(rep.Reclaimed) != 1 || rep.Reclaimed[0].DryRun || rep.Reclaimed[0].Items != 3 {
		t.Fatalf("forced reclaim = %+v, %v", rep.Reclaimed, err)
	}
	shard, ok, err := activeconv.ReadHostHygieneShard(base)
	if err != nil || !ok || len(shard.Classes) != 1 {
		t.Fatalf("shard = %+v ok=%v err=%v", shard, ok, err)
	}
	recs, err := activeconv.ReadReclaimRecords(base, 10)
	if err != nil || len(recs) != 2 {
		t.Fatalf("records = %d, %v", len(recs), err)
	}
}

func TestDefaultGoCacheDir(t *testing.T) {
	home := t.TempDir()

	// Darwin resolves ~/Library/Caches/go-build via UserCacheDir and fallback,
	// while respecting GOCACHE and XDG_CACHE_HOME.
	darwinCache := filepath.Join(home, "Library", "Caches")
	if got := defaultGoCacheDirWith("darwin", home, func(string) string { return "" }, func() (string, error) { return home, nil }, func() (string, error) { return darwinCache, nil }); got != filepath.Join(darwinCache, "go-build") {
		t.Fatalf("darwin default = %q, want %q", got, filepath.Join(darwinCache, "go-build"))
	}
	if got := defaultGoCacheDirWith("darwin", home, func(string) string { return "" }, func() (string, error) { return home, nil }, func() (string, error) { return "", errors.New("boom") }); got != filepath.Join(home, "Library", "Caches", "go-build") {
		t.Fatalf("darwin fallback = %q, want %q", got, filepath.Join(home, "Library", "Caches", "go-build"))
	}
	if got := defaultGoCacheDirWith("darwin", home, func(k string) string {
		if k == "XDG_CACHE_HOME" {
			return filepath.Join(home, "xdg")
		}
		return ""
	}, func() (string, error) { return home, nil }, func() (string, error) { return darwinCache, nil }); got != filepath.Join(home, "xdg", "go-build") {
		t.Fatalf("darwin XDG_CACHE_HOME = %q", got)
	}
	if got := defaultGoCacheDirWith("darwin", home, func(k string) string {
		if k == "GOCACHE" {
			return "/custom/gocache"
		}
		if k == "XDG_CACHE_HOME" {
			return filepath.Join(home, "xdg")
		}
		return ""
	}, func() (string, error) { return home, nil }, func() (string, error) { return darwinCache, nil }); got != "/custom/gocache" {
		t.Fatalf("darwin GOCACHE override = %q", got)
	}

	// ResolveEnv respects GOCACHE, XDG_CACHE_HOME, and os.UserCacheDir().
	isoHome := t.TempDir()
	t.Setenv("HOME", isoHome)
	t.Setenv("GOCACHE", "")
	t.Setenv("XDG_CACHE_HOME", "")
	ucDir, err := os.UserCacheDir()
	if err != nil {
		t.Fatalf("os.UserCacheDir: %v", err)
	}
	if got := ResolveEnv(Env{}).GoCache; got != filepath.Join(ucDir, "go-build") {
		t.Fatalf("ResolveEnv default GoCache = %q, want %q", got, filepath.Join(ucDir, "go-build"))
	}
	t.Setenv("XDG_CACHE_HOME", filepath.Join(isoHome, "xdg"))
	if got := ResolveEnv(Env{}).GoCache; got != filepath.Join(isoHome, "xdg", "go-build") {
		t.Fatalf("ResolveEnv XDG_CACHE_HOME GoCache = %q", got)
	}
	t.Setenv("GOCACHE", "off")
	if got := ResolveEnv(Env{}).GoCache; got != filepath.Join(isoHome, "xdg", "go-build") {
		t.Fatalf("ResolveEnv GOCACHE=off fell back wrong = %q", got)
	}
	t.Setenv("GOCACHE", filepath.Join(isoHome, "gc"))
	if got := ResolveEnv(Env{}).GoCache; got != filepath.Join(isoHome, "gc") {
		t.Fatalf("ResolveEnv GOCACHE override = %q", got)
	}
}

func TestProcessesUsingMissingProcAndOpenDirGuard(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "go-build55")
	sub := filepath.Join(target, "b001")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}

	// Missing procRoot fails closed (never returns nil, nil).
	missingProc := filepath.Join(t.TempDir(), "missing-proc")
	if pids, err := ProcessesUsing(missingProc, target); !errors.Is(err, fs.ErrNotExist) || len(pids) != 0 {
		t.Fatalf("ProcessesUsing(missing) = (%v, %v), want fs.ErrNotExist", pids, err)
	}
	missingEnv := SafetyEnv{Home: "/nonexistent-home", UID: os.Getuid(), AllowedRoots: []string{root}, ProcRoot: missingProc}
	if err := CheckDeletable(target, missingEnv); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("CheckDeletable(missing /proc) = %v, want ErrUnsafePath", err)
	}

	// ReapGoTemp skips directories instead of deleting when /proc is missing.
	old := time.Now().Add(-5 * time.Hour)
	_ = os.Chtimes(sub, old, old)
	_ = os.Chtimes(target, old, old)
	res, err := ReapGoTemp(context.Background(), root, ReapOptions{MinAge: 2 * time.Hour, ProcRoot: missingProc})
	if err != nil {
		t.Fatalf("ReapGoTemp(missing proc): %v", err)
	}
	if res.Dirs != 0 || res.Skipped != 1 {
		t.Fatalf("ReapGoTemp(missing proc) = %+v, want Dirs=0 Skipped=1", res)
	}
	if _, statErr := os.Stat(target); statErr != nil {
		t.Fatalf("target deleted despite missing /proc: %v", statErr)
	}

	// Open-dir guard via /proc/<pid>/fd/* blocks deletion.
	proc := t.TempDir()
	if err := os.MkdirAll(filepath.Join(proc, "9001", "fd"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sub, filepath.Join(proc, "9001", "fd", "3")); err != nil {
		t.Fatal(err)
	}
	openEnv := SafetyEnv{Home: "/nonexistent-home", UID: os.Getuid(), AllowedRoots: []string{root}, ProcRoot: proc}
	if err := CheckDeletable(target, openEnv); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("CheckDeletable(open fd) = %v, want ErrUnsafePath", err)
	}

	// Darwin missing-/proc fallback invokes lsof scanner when procRoot is default ("/proc" or ""),
	// fails closed on scanner error, and still fails closed on explicit custom missing procRoot.
	if _, err := processesUsingWith("missing-custom-proc", target, "darwin", func(string, bool) ([]int, error) {
		t.Fatal("darwin scanner should not run for explicit non-/proc path")
		return nil, nil
	}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("darwin explicit missing procRoot = %v, want fs.ErrNotExist", err)
	}
	if pids, err := processesUsingWith(missingProc, target, "darwin", func(string, bool) ([]int, error) {
		t.Fatal("darwin scanner should not run for custom path")
		return nil, nil
	}); !errors.Is(err, fs.ErrNotExist) || len(pids) != 0 {
		t.Fatalf("darwin custom missing procRoot = (%v, %v)", pids, err)
	}
	if pids, err := processesUsingWith(filepath.Join(t.TempDir(), "absent"), target, "linux", nil); !errors.Is(err, fs.ErrNotExist) || len(pids) != 0 {
		t.Fatalf("linux missing procRoot = (%v, %v)", pids, err)
	}

	self := os.Getpid()
	lsofOut := []byte(fmt.Sprintf("p%d\nf3\np4242\nf3\np4243\nfcwd\np4242\nf4\n", self))
	if got, err := darwinProcessesUsingWith(target, false, func(context.Context, string) ([]byte, []byte, int, error) {
		return lsofOut, nil, 0, nil
	}); err != nil || len(got) != 2 || got[0] != 4242 || got[1] != 4243 {
		t.Fatalf("darwin lsof all = (%v, %v), want [4242 4243]", got, err)
	}
	if got, err := darwinProcessesUsingWith(target, true, func(context.Context, string) ([]byte, []byte, int, error) {
		return lsofOut, nil, 0, nil
	}); err != nil || len(got) != 1 || got[0] != 4243 {
		t.Fatalf("darwin lsof cwd = (%v, %v), want [4243]", got, err)
	}
	if got, err := darwinProcessesUsingWith(target, false, func(context.Context, string) ([]byte, []byte, int, error) {
		return nil, nil, 1, errors.New("exit status 1")
	}); err != nil || len(got) != 0 {
		t.Fatalf("darwin lsof empty exit 1 = (%v, %v), want (nil, nil)", got, err)
	}
	if _, err := darwinProcessesUsingWith(target, false, func(context.Context, string) ([]byte, []byte, int, error) {
		return nil, []byte("lsof: status error"), 1, errors.New("exit status 1")
	}); err == nil {
		t.Fatal("darwin lsof stderr exit 1 should fail closed")
	}
	if _, err := darwinProcessesUsingWith(target, false, func(context.Context, string) ([]byte, []byte, int, error) {
		return nil, nil, -1, errors.New("exec: lsof not found")
	}); err == nil {
		t.Fatal("darwin lsof missing binary should fail closed")
	}
}

func TestReapGoTempAndScratchPreserveFreshNestedMTime(t *testing.T) {
	now := time.Now()
	old := now.Add(-12 * time.Hour)
	fresh := now.Add(-5 * time.Minute)
	proc := t.TempDir()

	// 1. ReapGoTemp: top-level and intermediate dirs are old, nested leaf is fresh.
	tmp := t.TempDir()
	goBuildFresh := filepath.Join(tmp, "go-build777")
	goBuildSub := filepath.Join(goBuildFresh, "b001")
	writeSized(t, filepath.Join(goBuildSub, "nested.o"), 16, fresh)
	_ = os.Chtimes(goBuildSub, old, old)
	_ = os.Chtimes(goBuildFresh, old, old)

	testFresh := filepath.Join(tmp, "TestNested99")
	testChild := filepath.Join(testFresh, "001")
	testLeafDir := filepath.Join(testChild, "sub")
	writeSized(t, filepath.Join(testLeafDir, "active.log"), 16, fresh)
	_ = os.Chtimes(testLeafDir, old, old)
	_ = os.Chtimes(testChild, old, old)
	_ = os.Chtimes(testFresh, old, old)

	goBuildStale := filepath.Join(tmp, "go-build111")
	writeSized(t, filepath.Join(goBuildStale, "old.o"), 16, old)
	_ = os.Chtimes(goBuildStale, old, old)

	res, err := ReapGoTemp(context.Background(), tmp, ReapOptions{MinAge: 2 * time.Hour, Now: now, ProcRoot: proc})
	if err != nil {
		t.Fatalf("ReapGoTemp: %v", err)
	}
	if res.Dirs != 1 || len(res.Paths) != 1 || res.Paths[0] != goBuildStale {
		t.Fatalf("ReapGoTemp = %+v, want only %s reaped", res, goBuildStale)
	}
	for _, keep := range []string{goBuildFresh, testFresh} {
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("fresh nested dir %s was reaped: %v", keep, err)
		}
	}

	// 2. reapScratch: preserves fresh nested files and fresh linked-worktree HEAD mtime.
	scratchRoot := t.TempDir()
	scratchFresh := filepath.Join(scratchRoot, "run-fresh-nested")
	scratchSub := filepath.Join(scratchFresh, "work")
	writeSized(t, filepath.Join(scratchSub, "artifact"), 16, fresh)
	_ = os.Chtimes(scratchSub, old, old)
	_ = os.Chtimes(scratchFresh, old, old)

	// Linked worktree with old directory mtime but fresh gitdir/HEAD mtime.
	adminGitFresh := filepath.Join(t.TempDir(), "worktrees", "wt-fresh")
	writeSized(t, filepath.Join(adminGitFresh, "HEAD"), 16, fresh)
	wtFresh := filepath.Join(scratchRoot, "wt-linked-fresh")
	if err := os.MkdirAll(wtFresh, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtFresh, ".git"), []byte("gitdir: "+adminGitFresh+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(filepath.Join(wtFresh, ".git"), old, old)
	_ = os.Chtimes(wtFresh, old, old)

	// Linked worktree whose HEAD and contents are all stale.
	adminGitStale := filepath.Join(t.TempDir(), "worktrees", "wt-stale")
	writeSized(t, filepath.Join(adminGitStale, "HEAD"), 16, old)
	wtStale := filepath.Join(scratchRoot, "wt-linked-stale")
	if err := os.MkdirAll(wtStale, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtStale, ".git"), []byte("gitdir: "+adminGitStale+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(filepath.Join(wtStale, ".git"), old, old)
	_ = os.Chtimes(wtStale, old, old)

	rc := &RuleContext{
		Env: Env{
			Home:        "/nonexistent-home",
			ScratchRoot: scratchRoot,
			ProcRoot:    proc,
			UID:         os.Getuid(),
			Now:         func() time.Time { return now },
		},
	}
	sres := reapScratch(context.Background(), rc, false)
	if sres.Items != 1 || sres.Skipped != 0 {
		t.Fatalf("reapScratch = %+v, want Items=1 Skipped=0", sres)
	}
	for _, keep := range []string{scratchFresh, wtFresh} {
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("fresh scratch/worktree %s was reaped: %v", keep, err)
		}
	}
	if _, err := os.Stat(wtStale); !os.IsNotExist(err) {
		t.Fatalf("stale linked worktree %s survived: %v", wtStale, err)
	}
}

func TestWave2RulesRegisteredAndFunctional(t *testing.T) {
	rules := DefaultRules()
	names := make(map[string]Rule, len(rules))
	for _, r := range rules {
		names[r.Name] = r
	}
	for _, want := range []string{
		activeconv.HygieneClassGoCache,
		activeconv.HygieneClassGoTmp,
		activeconv.HygieneClassMemberTmp,
		activeconv.HygieneClassRemoteGoCache,
		activeconv.HygieneClassGitObjects,
		activeconv.HygieneClassSwarmState,
		activeconv.HygieneClassDetectors,
	} {
		if _, ok := names[want]; !ok {
			t.Fatalf("missing registered hygiene rule %q (have %v)", want, rules)
		}
	}
	if names[activeconv.HygieneClassGitObjects].Ceiling != activeconv.AdvisoryWarn {
		t.Fatalf("git_objects ceiling = %q, want advisory", names[activeconv.HygieneClassGitObjects].Ceiling)
	}
	if names[activeconv.HygieneClassDetectors].Ceiling != activeconv.AdvisoryShadow {
		t.Fatalf("detectors ceiling = %q, want shadow", names[activeconv.HygieneClassDetectors].Ceiling)
	}

	now := time.Now()
	old := now.Add(-20 * 24 * time.Hour)
	fresh := now.Add(-10 * time.Minute)
	home := t.TempDir()
	proc := t.TempDir()
	pluginData := t.TempDir()

	// 1. remote_go_cache: one stale unused repo cache (removed) + one active over-budget cache (trimmed).
	remoteRoot := filepath.Join(home, ".cache", "nectere-go-build")
	staleRepo := filepath.Join(remoteRoot, "0123456789abcdef")
	writeSized(t, filepath.Join(staleRepo, "00", "old00-d"), 500, old)
	_ = os.Chtimes(filepath.Join(staleRepo, "00"), old, old)
	_ = os.Chtimes(staleRepo, old, old)

	activeRepo := filepath.Join(remoteRoot, "fedcba9876543210")
	writeSized(t, filepath.Join(activeRepo, "00", "old01-d"), 600, now.Add(-10*time.Hour))
	writeSized(t, filepath.Join(activeRepo, "01", "new01-a"), 400, fresh)

	// 2. git_objects: bloated repo under ~/repos/demo with stale tmp pack.
	repoObj := filepath.Join(home, "repos", "demo", ".git", "objects")
	writeSized(t, filepath.Join(repoObj, "pack", "tmp_pack_old"), 2048, now.Add(-48*time.Hour))
	writeSized(t, filepath.Join(repoObj, "ab", "1234"), 128, old)

	// 3. swarm_state + detectors: one active swarm, one old completed swarm, one orphan swarm dir, one stale held path.
	dataDir := t.TempDir()
	activeSwarmDir := filepath.Join(dataDir, "swarms", "swm-active")
	writeSized(t, filepath.Join(activeSwarmDir, "state.json"), 256, old)
	_ = os.Chtimes(activeSwarmDir, old, old)

	oldDoneDir := filepath.Join(dataDir, "swarms", "swm-done")
	writeSized(t, filepath.Join(oldDoneDir, "state.json"), 512, old)
	_ = os.Chtimes(oldDoneDir, old, old)

	orphanDir := filepath.Join(dataDir, "swarms", "swm-orphan")
	writeSized(t, filepath.Join(orphanDir, "state.json"), 300, now.Add(-48*time.Hour))
	_ = os.Chtimes(orphanDir, now.Add(-48*time.Hour), now.Add(-48*time.Hour))

	pol := Policy{
		RemoteGoCacheMode:     activeconv.AdvisoryAuto,
		RemoteGoCacheMaxBytes: 500,
		RemoteGoCacheUnused:   14 * 24 * time.Hour,
		GoCacheMinAge:         time.Hour,
		GitObjectsMode:        activeconv.AdvisoryAuto, // capped to advisory by rule ceiling
		SwarmStateMode:        activeconv.AdvisoryAuto,
		DetectorsMode:         activeconv.AdvisoryAuto, // capped to shadow by rule ceiling
	}
	env := Env{
		Home:          home,
		TempDir:       t.TempDir(),
		GoCache:       t.TempDir(),
		RemoteGoCache: remoteRoot,
		ScratchRoot:   t.TempDir(),
		PluginDataDir: pluginData,
		ProcRoot:      proc,
		UID:           os.Getuid(),
		Now:           func() time.Time { return now },
	}
	rep, err := Run(context.Background(), RunOptions{
		Env:     env,
		Policy:  &pol,
		Classes: []string{activeconv.HygieneClassRemoteGoCache, activeconv.HygieneClassGitObjects, activeconv.HygieneClassSwarmState, activeconv.HygieneClassDetectors},
		Reclaim: true,
		Actor:   "test",
		Surface: "cli_reclaim",
		DataDir: dataDir,
		Held:    []activeconv.HeldPath{{Path: filepath.Join(t.TempDir(), "missing-held"), Kind: "worktree"}},
		Swarms: []SwarmActivity{
			{SwarmID: "swm-active", Status: "active", UpdatedAt: old, StateDir: activeSwarmDir},
			{SwarmID: "swm-done", Status: "completed", UpdatedAt: old, StateDir: oldDoneDir},
		},
	})
	if err != nil {
		t.Fatalf("Run wave2: %v", err)
	}
	if _, err := os.Stat(staleRepo); !os.IsNotExist(err) {
		t.Fatalf("stale remote_go_cache repo survived: %v", err)
	}
	if _, err := os.Stat(filepath.Join(activeRepo, "00", "old01-d")); !os.IsNotExist(err) {
		t.Fatalf("over-budget old entry in active remote_go_cache survived: %v", err)
	}
	if _, err := os.Stat(filepath.Join(activeRepo, "01", "new01-a")); err != nil {
		t.Fatalf("fresh entry in active remote_go_cache removed: %v", err)
	}
	if gitCls, ok := rep.Shard.Class(activeconv.HygieneClassGitObjects); !ok || gitCls.Mode != activeconv.AdvisoryWarn || gitCls.ReclaimableItems != 1 {
		t.Fatalf("git_objects class = %+v (ok=%v)", gitCls, ok)
	}
	if _, err := os.Stat(filepath.Join(repoObj, "pack", "tmp_pack_old")); err != nil {
		t.Fatalf("git_objects advisory rule must never delete repo files: %v", err)
	}
	if _, err := os.Stat(oldDoneDir); !os.IsNotExist(err) {
		t.Fatalf("expired terminal swarm_state survived: %v", err)
	}
	if _, err := os.Stat(activeSwarmDir); err != nil {
		t.Fatalf("active swarm_state was deleted: %v", err)
	}
	if _, err := os.Stat(orphanDir); err != nil {
		t.Fatalf("untracked orphan swarm dir should only be flagged by shadow detectors, not deleted by swarm_state: %v", err)
	}
	if detCls, ok := rep.Shard.Class(activeconv.HygieneClassDetectors); !ok || detCls.Mode != activeconv.AdvisoryShadow || detCls.ReclaimableItems != 1 || detCls.Items < 2 {
		t.Fatalf("detectors class = %+v (ok=%v)", detCls, ok)
	}
}
