package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/extension"
)

// buildIsolatedMulticallPlugin compiles cmd/nectere-exec with an ephemeral
// extension trust root and two minimal signed fake helper binaries so host tests
// verify external binary signing and delegation without requiring nectere-extensions.
func buildIsolatedMulticallPlugin(t *testing.T) string {
	t.Helper()
	root, scratch := t.TempDir(), t.TempDir()
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	write := func(path string, b []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0644); err != nil {
			t.Fatal(err)
		}
	}
	original, replacement := filepath.Join(repo, "internal/extension/key.go"), filepath.Join(scratch, "key.go")
	write(replacement, fmt.Appendf(nil, "package extension\nconst PublicKey = \"%x\"\n", pub))
	overlay := filepath.Join(scratch, "overlay.json")
	write(overlay, extension.Format(map[string]any{"Replace": map[string]string{original: replacement}}))

	buildCmd := func(dir, dest, pkg string, useOverlay bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		args := []string{"build"}
		if useOverlay {
			args = append(args, "-overlay", overlay)
		}
		args = append(args, "-o", dest, pkg)
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", pkg, err, out)
		}
		if err := os.Chmod(dest, 0755); err != nil {
			t.Fatalf("chmod %s: %v", dest, err)
		}
	}
	buildCmd(repo, filepath.Join(root, "bin", "nectere-exec"), "./cmd/nectere-exec", true)

	var dirs []string
	for _, helper := range []struct{ name, cmd, agentName string }{
		{"zero-token-gate-witness", "nectere-gate-witness", "zero-token-gate-witness"},
		{"throughput-pacer-daemon", "nectere-pacer", "throughput-pacer-daemon"},
	} {
		dir := filepath.Join(scratch, helper.name)
		entry := "agents/" + helper.name + "/agent.json"
		desc, err := os.ReadFile(filepath.Join(repo, entry))
		if err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(dir, entry), desc)
		write(filepath.Join(root, "sidecars/dag_runner/executable-agents", helper.name, "agent.json"), desc)

		srcDir := filepath.Join(scratch, "fake-"+helper.cmd)
		write(filepath.Join(srcDir, "main.go"), []byte(fmt.Sprintf(`package main

import (
	"context"
	"os"

	"github.com/WillBeebe/nectere/v2/exthelper"
)

type fakeEngine struct{}

func (fakeEngine) Name() string           { return %q }
func (fakeEngine) Capabilities() []string { return []string{"helper/fake"} }
func (fakeEngine) HelperVersion() string  { return "0.1.0-fake" }
func (fakeEngine) HandleTurn(_ context.Context, _ exthelper.SidecarClient, _ exthelper.ExecAuthEnvelope, _ exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	return exthelper.TurnResponse{Action: "ok", Summary: "fake helper"}, nil
}

func main() {
	os.Exit(exthelper.RunCLI(%q, fakeEngine{}, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
`, helper.agentName, helper.cmd)))
		bin := extension.File{Path: "bin/" + helper.cmd, Target: extension.Target()}
		buildCmd(repo, filepath.Join(dir, bin.Source()), filepath.Join(srcDir, "main.go"), false)
		compat := extension.Range{Min: "0.0.0", Max: "999.0.0"}
		m := extension.Manifest{
			Schema: 1, Name: helper.name, Version: "1.0.0", Revision: strings.Repeat("1", 40),
			Nectere: compat, Nexum: compat, Capabilities: []string{extension.Helper},
			Entry: entry, Protocol: 1, Files: []extension.File{{Path: entry}, bin},
		}
		if helper.cmd == "nectere-gate-witness" {
			m.Capabilities = append(m.Capabilities, extension.Witness)
		}
		write(filepath.Join(dir, extension.ManifestName), extension.Format(m))
		dirs = append(dirs, dir)
	}
	registry := filepath.Join(scratch, "registry")
	lock, err := extension.Publish(registry, dirs, 1, key)
	if err != nil {
		t.Fatal(err)
	}
	pinned := filepath.Join(scratch, "pinned")
	if err := extension.Pin(registry, pinned, lock, pub); err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(registry, "v1", "objects")
	if err := extension.Stage(pinned, root, extension.Target(), cache, true, pub); err != nil {
		t.Fatal(err)
	}
	return root
}
