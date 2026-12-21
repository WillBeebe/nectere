package compute

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

// Run the deployed recipe with the actual no-fork provider and tracking gate.
func TestCooperativeBuild(t *testing.T) {
	if os.Getenv("NECTERE_TEST_LEASE_WORKER") != "1" || runtime.GOARCH != "arm64" {
		t.Skip("set NECTERE_TEST_LEASE_WORKER=1 on an Apple silicon Mac with Xcode")
	}
	path, err := exec.Command("/usr/bin/xcrun", "--find", "clang").Output()
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	if err := os.Mkdir(filepath.Join(ws, "out"), 0700); err != nil {
		t.Fatal(err)
	}
	spec := leaseworker.Spec{
		Workspace: ws, WriteDirs: []string{"out"}, CPUPercent: 100, MemoryBytes: 1 << 30, TimeoutSeconds: 120,
		Command: []string{"/bin/sh", "-ec", `printf '%s\n' 'int exchange(void) { return 42; }' >out/input.c && exec "$1" -cc1 -emit-obj -triple arm64-apple-macosx14.0 -o out/exchange.o out/input.c`, "compile", strings.TrimSpace(string(path))},
	}
	r, err := NewProviderRunner(spec, Cooperative, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(time.Minute))
	d.Request.Job.Outputs = []string{"out/exchange.o"}
	if _, err := r.Run(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(t.Context(), d.Unit); err != nil {
		t.Fatal(err)
	}
	if s, err := os.Stat(filepath.Join(ws, "out/exchange.o")); err != nil || s.Size() == 0 {
		t.Fatalf("missing or empty object: %v", err)
	}
}
