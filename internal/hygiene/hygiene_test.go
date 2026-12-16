package hygiene

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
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
