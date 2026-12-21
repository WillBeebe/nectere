// Package exttest builds disposable signed plugins for integration tests.
package exttest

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

// Plugin builds the requested host command and its companion helpers. The
// overlay pins a fresh public key in this test binary only. No runtime option
// can substitute trust roots in a distributed installation.
func Plugin(t *testing.T, host string) string {
	t.Helper()
	return PluginWithOverlay(t, host, nil)
}

// PluginWithOverlay compiles additional or replacement Go sources into the
// disposable plugin. Keys are repository-relative paths, values are Go source.
func PluginWithOverlay(t *testing.T, host string, sources map[string]string) string {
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
	files := map[string]string{original: replacement}
	for path, source := range sources {
		target := filepath.Join(repo, path)
		if !filepath.IsLocal(path) || files[target] != "" {
			t.Fatalf("invalid plugin overlay path %q", path)
		}
		files[target] = filepath.Join(scratch, "src", path)
		write(files[target], []byte(source))
	}
	overlay := filepath.Join(scratch, "overlay.json")
	write(overlay, extension.Format(map[string]any{"Replace": files}))
	build := func(dest, pkg string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "go", "build", "-overlay", overlay, "-o", dest, pkg)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", pkg, err, out)
		}
		if err := os.Chmod(dest, 0755); err != nil {
			t.Fatalf("chmod %s: %v", dest, err)
		}
	}
	hostPath := filepath.Join(root, "bin", host)
	if host == "dag-runner" {
		hostPath = filepath.Join(root, "sidecars/dag_runner", host)
	}
	build(hostPath, "./cmd/"+host)

	var dirs []string
	for _, helper := range []struct{ name, cmd string }{
		{"zero-token-gate-witness", "nectere-gate-witness"},
		{"throughput-pacer-daemon", "nectere-pacer"},
	} {
		if host == "dag-runner" && helper.cmd == "nectere-pacer" {
			continue
		}
		dir := filepath.Join(scratch, helper.name)
		entry := "agents/" + helper.name + "/agent.json"
		desc, err := os.ReadFile(filepath.Join(repo, entry))
		if err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(dir, entry), desc)
		write(filepath.Join(root, "sidecars/dag_runner/executable-agents", helper.name, "agent.json"), desc)
		bin := extension.File{Path: "bin/" + helper.cmd, Target: extension.Target()}
		build(filepath.Join(dir, bin.Source()), "github.com/WillBeebe/nectere-extensions/cmd/"+helper.cmd)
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
