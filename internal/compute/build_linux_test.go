//go:build linux

package compute

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

// Exercise the probe, a real compiler, and proof of exit of a collected unit.
// Requires a delegated systemd user session, bubblewrap and clang.
func TestIsolatedBuild(t *testing.T) {
	if os.Getenv("NECTERE_TEST_LEASE_WORKER") != "1" {
		t.Skip("set NECTERE_TEST_LEASE_WORKER=1 on a Linux worker")
	}
	ws := t.TempDir()
	if err := os.Mkdir(filepath.Join(ws, "out"), 0700); err != nil {
		t.Fatal(err)
	}
	spec := leaseworker.Spec{
		Workspace: ws, WriteDirs: []string{"out"},
		Command:    []string{"/bin/sh", "-ec", "printf '%s\\n' 'int exchange(void) { return 42; }' | /usr/bin/clang -x c -c -o out/exchange.o -"},
		CPUPercent: 100, MemoryBytes: 1 << 30, TimeoutSeconds: 120,
	}
	r, err := NewRunner(spec, Isolated, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	d := testDecision(spec, Isolated, "nectere-lease-"+hex.EncodeToString(id[:])+".service", time.Now().Add(time.Minute))
	d.Request.Job.Outputs = []string{"out/exchange.o"}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	out, err := r.Run(ctx, d)
	if err != nil {
		t.Fatalf("compile: %v %s", err, out)
	}
	if err := r.Stop(ctx, d.Unit); err != nil {
		t.Fatal(err)
	}
	if s, err := os.Stat(filepath.Join(ws, "out/exchange.o")); err != nil || s.Size() == 0 {
		t.Fatalf("missing or empty object: %v", err)
	}
}
