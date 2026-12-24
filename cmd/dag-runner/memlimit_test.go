package main

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestResolveMemoryLimit(t *testing.T) {
	dir := t.TempDir()
	cg64 := filepath.Join(dir, "cg64")
	if err := os.WriteFile(cg64, []byte("67108864\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cg512 := filepath.Join(dir, "cg512")
	if err := os.WriteFile(cg512, []byte("536870912\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cgMax := filepath.Join(dir, "cgmax")
	if err := os.WriteFile(cgMax, []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if DefaultSoftMemLimitBytes != 1<<30 {
		t.Fatalf("DefaultSoftMemLimitBytes = %d, want 1 GiB (%d)", DefaultSoftMemLimitBytes, int64(1<<30))
	}
	if _, _, set := resolveMemoryLimit("96MiB", "", cg64); set {
		t.Fatal("expected explicit GOMEMLIMIT to take precedence")
	}
	if lim, _, set := resolveMemoryLimit("", "off", cg64); !set || lim != math.MaxInt64 {
		t.Fatalf("NECTERE_MEM_LIMIT=off got (%d, %v)", lim, set)
	}
	if lim, _, set := resolveMemoryLimit("", "96MiB", cg64); !set || lim != 96<<20 {
		t.Fatalf("NECTERE_MEM_LIMIT=96MiB got (%d, %v)", lim, set)
	}
	// Tight 64 MiB cgroup leaves 24 MiB headroom for static RssFile + SQLite -> 40 MiB soft Go limit.
	if lim, _, set := resolveMemoryLimit("", "", cg64); !set || lim != 40<<20 {
		t.Fatalf("cgroup 64M got (%d, %v), want %d", lim, set, 40<<20)
	}
	// Moderate 512 MiB cgroup clamps at 80% (~409.6 MiB) below the 1 GiB default.
	cg512Bytes := int64(512 << 20)
	want512 := int64(float64(cg512Bytes) * 0.80)
	if lim, _, set := resolveMemoryLimit("", "", cg512); !set || lim != want512 {
		t.Fatalf("cgroup 512M got (%d, %v), want %d", lim, set, want512)
	}
	if lim, _, set := resolveMemoryLimit("", "", cgMax); !set || lim != DefaultSoftMemLimitBytes {
		t.Fatalf("cgroup max got (%d, %v), want %d", lim, set, DefaultSoftMemLimitBytes)
	}
}

func TestRegisterProfileHostAliases(t *testing.T) {
	p := modelprofile.PublicDefault()
	p.HostAliases["custom-agy-alias"] = harness.HostAntigravity
	// Include invalid entries to confirm startup registration skips them without panicking.
	p.HostAliases["auto"] = harness.HostAntigravity
	p.HostAliases[harness.HostAntigravity] = harness.HostCodex
	restore := modelprofile.SetActiveForTest(p)
	defer restore()

	registerProfileHostAliases()

	if got := harness.NormalizeHost("custom-agy-alias"); got != harness.HostAntigravity {
		t.Fatalf("NormalizeHost(custom-agy-alias) = %q, want %q", got, harness.HostAntigravity)
	}
	opts, showVer, err := parseRunnerFlags([]string{"--host", "custom-agy-alias"})
	if err != nil || showVer || opts.Host != harness.HostAntigravity {
		t.Fatalf("parseRunnerFlags(--host custom-agy-alias) = (%+v, %v, %v)", opts, showVer, err)
	}
}
