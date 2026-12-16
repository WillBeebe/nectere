//go:build !google3

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// run starts the current executable as a node. In a go test binary, dispatch
// the same worker entrypoint before the testing package parses its flags.
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == "-worker" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestProcessTrial(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ring-trial-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	probe, err := net.Listen("unix", filepath.Join(dir, "test.sock"))
	if errors.Is(err, syscall.EPERM) {
		t.Skip("local socket unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}
	probe.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	// Uneven writer allocation, with enough hosts to require nonlocal reads.
	if err = run(ctx, 5, 17, dir); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "proof.json"))
	if err != nil {
		t.Fatal(err)
	}
	var r report
	if err = json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	if err = check(dir, r.Proof.Revision); err != nil {
		t.Fatal(err)
	}
	if err = check(dir, ""); err == nil {
		t.Fatal("unpinned artifact accepted")
	}
	if err = os.WriteFile(filepath.Join(dir, "tokens.diff"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = check(dir, r.Proof.Revision); err == nil {
		t.Fatal("changed patch accepted")
	}
}
