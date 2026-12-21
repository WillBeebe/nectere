package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/extension"
)

func TestCheckCurrentPackage(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	ms, err := extension.Load(root, extension.Trust())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	t.Chdir(dir)
	for _, m := range ms {
		if !m.Has(extension.Agent) {
			continue
		}
		if err := extension.Materialize(root, dir, m); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(extension.ManifestName, extension.Format(m), 0644); err != nil {
			t.Fatal(err)
		}
		if code := run([]string{"check", "--json"}); code != 0 {
			t.Fatalf("check returned %d", code)
		}
		if err := os.WriteFile(m.Entry, []byte("modified"), 0644); err != nil {
			t.Fatal(err)
		}
		if code := run([]string{"check"}); code != 1 {
			t.Fatalf("modified package returned %d", code)
		}
		return
	}
	t.Fatal("no pinned agent")
}

func TestUsage(t *testing.T) {
	for _, args := range [][]string{
		nil, {"invalid"}, {"check", "--plugin", ".", "."}, {"stage"}, {"verify"}, {"publish"},
		{"pin"}, {"pin", "--root", ".", "--registry", ".", "--sequence", "3"},
		{"pin", "--pub", "test"}, {"pin", "--key", "test"},
	} {
		if code := run(args); code != 2 {
			t.Errorf("%v returned %d", args, code)
		}
	}
	for _, opt := range []string{"--help", "--version"} {
		if code := run([]string{opt}); code != 0 {
			t.Errorf("%s returned %d", opt, code)
		}
	}
}

func TestPublishMergeExistingCLI(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "priv.key")
	pubPath := filepath.Join(tmp, "pub.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(priv.Seed())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pubPath, []byte(hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mkPkg := func(name, entry, body string) string {
		t.Helper()
		dir := t.TempDir()
		m := extension.Manifest{
			Schema:       1,
			Name:         name,
			Version:      "1.0.0",
			Revision:     strings.Repeat("a", 40),
			Nectere:      extension.Range{Min: "0.0.0", Max: "999.0.0"},
			Nexum:        extension.Range{Min: "0.0.0", Max: "999.0.0"},
			Capabilities: []string{extension.Agent},
			Entry:        entry,
			Files:        []extension.File{{Path: entry}},
		}
		if err := os.MkdirAll(filepath.Join(dir, filepath.Dir(entry)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, entry), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, extension.ManifestName), extension.Format(m), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	reg := filepath.Join(tmp, "registry")
	pkg1 := mkPkg("ext-one", "agents/ext-one/agent.md", "one")
	pkg2 := mkPkg("ext-two", "agents/ext-two/agent.md", "two")

	if code := run([]string{"publish", "--registry", reg, "--key", keyPath, "--sequence", "1", pkg1}); code != 0 {
		t.Fatalf("publish 1 returned %d", code)
	}
	if code := run([]string{"publish", "--registry", reg, "--key", keyPath, "--sequence", "2", pkg2}); code == 0 {
		t.Fatal("publish without --merge-existing should fail on existing registry")
	}
	if code := run([]string{"publish", "--registry", reg, "--key", keyPath, "--sequence", "2", "--merge-existing", pkg2}); code != 0 {
		t.Fatalf("publish --merge-existing returned %d", code)
	}
	if code := run([]string{"verify", "--pub", pubPath, "--registry", reg}); code != 0 {
		t.Fatalf("verify merged registry returned %d", code)
	}
	idx, err := extension.VerifyRegistry(reg, pub)
	if err != nil || idx.Sequence != 2 || len(idx.Packages) != 2 {
		t.Fatalf("merged registry idx=%+v err=%v", idx, err)
	}
}
