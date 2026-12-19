package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Compile only the hash-pinned reference functions, never model output.
// Use a single package with per-file import sets for this offline smoke test.
func TestReferenceProbes(t *testing.T) {
	raw, err := os.ReadFile("../cases.json")
	if err != nil {
		t.Fatal(err)
	}
	cases, err := appendTests(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = appendTests(append(bytes.Clone(raw), ' ')); err == nil {
		t.Fatal("accepted changed fixtures")
	}
	var original []fixture
	if err = json.Unmarshal(raw, &original); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	args := []string{"test", "-count=1", "-vet=off", "-timeout=5s"}
	for i, c := range cases {
		old := original[i]
		if !strings.HasPrefix(c.Tests, old.Tests+"\n\nfunc TestSupplementC") {
			t.Fatal("original tests lost", c.ID)
		}
		curr := c
		curr.Tests = old.Tests
		if !reflect.DeepEqual(old, curr) {
			t.Fatal("case changed", c.ID)
		}
		var src bytes.Buffer
		src.WriteString("package repair\nimport (\n\"testing\"\n")
		for _, pkg := range c.Imports {
			fmt.Fprintf(&src, "%q\n", pkg)
		}
		src.WriteString(")\n" + c.Correct + "\n" + strings.Replace(c.Tests, "func TestRepair(", "func TestRepair"+c.ID+"(", 1) + "\n")
		file := c.ID + "_test.go"
		if err = os.WriteFile(filepath.Join(dir, file), src.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		args = append(args, file)
	}
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOPROXY=off", "GOWORK=off", "GOMAXPROCS=1", "CGO_ENABLED=0", "GOTOOLCHAIN=local")
	if b, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("pinned references failed %v\n%s", e, b)
	}
}
