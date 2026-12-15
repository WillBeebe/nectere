package buildbroker

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestWithTrimpath(t *testing.T) {
	t.Setenv(EnvBrokerTrimpath, "")
	if got, ok := withTrimpath("-mod=mod"); !ok || got != "-mod=mod -trimpath" {
		t.Fatalf("withTrimpath = %q %v", got, ok)
	}
	if got, ok := withTrimpath("-trimpath -mod=mod"); ok || got != "-trimpath -mod=mod" {
		t.Fatalf("duplicate trimpath: %q %v", got, ok)
	}
	t.Setenv(EnvBrokerTrimpath, "0")
	if _, ok := withTrimpath(""); ok {
		t.Fatal("NECTERE_BROKER_TRIMPATH=0 ignored")
	}
}

func TestSplitSingleTokenArgv(t *testing.T) {
	cases := map[string][]string{
		"go test -race ./internal/...": {"go", "test", "-race", "./internal/..."},
		"go test ./... | tee x":        {"go test ./... | tee x"},
		"go test -run 'X'":             {"go test -run 'X'"},
	}
	for in, want := range cases {
		if got := splitSingleTokenArgv([]string{in}); !reflect.DeepEqual(got, want) {
			t.Errorf("%q -> %q, want %q", in, got, want)
		}
	}
	if got := splitSingleTokenArgv([]string{"go", "test"}); len(got) != 2 {
		t.Errorf("multi-token argv changed: %q", got)
	}
}

func TestRunScratchCleanup(t *testing.T) {
	root := filepath.Join(t.TempDir(), "nx")
	t.Setenv("NECTERE_SCRATCH_ROOT", root)
	dir, cleanup, err := newRunScratch()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(dir, root+"/run-") {
		t.Fatalf("scratch %q not under %q", dir, root)
	}
	ro := filepath.Join(dir, "go-build1", "b001")
	if err := os.MkdirAll(ro, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ro, "x"), []byte("x"), 0o444); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(ro, 0o555)
	cleanup()
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		t.Fatalf("scratch survived cleanup: %v", err)
	}
	if fi, err := os.Stat(root); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("root perms: %v %v", fi, err)
	}
	t.Setenv(EnvBrokerScratch, "0")
	if _, _, err := newRunScratch(); err == nil {
		t.Fatal("NECTERE_BROKER_SCRATCH=0 ignored")
	}
}
