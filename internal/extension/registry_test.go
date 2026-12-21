package extension

import (
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOfflineSnapshot(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(err)
	dir, registry, checkout, plugin := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	m := testManifest()
	m.Files[1].Target = Target()
	m.Capabilities = append(m.Capabilities, Witness)
	for i, f := range m.Files {
		m.Files[i].SHA256 = ""
		must(put(dir, f.Source(), []byte("test "+f.Path), 0644))
	}
	must(put(dir, ManifestName, Format(m), 0644))
	lock, err := Publish(registry, []string{dir}, 1, key)
	must(err)
	signed, err := VerifyDirectory(dir, pub)
	must(err)
	must(Pin(registry, checkout, lock, pub))
	cache := filepath.Join(registry, "v1", "objects")
	if err := Stage(checkout, plugin, Target(), t.TempDir(), true, pub); err == nil {
		t.Fatal("accepted cache miss")
	}
	must(Stage(checkout, plugin, Target(), cache, true, pub))
	_, err = VerifyPlugin(plugin, Target(), pub)
	must(err)
	override := filepath.Join(filepath.Dir(signed.Entry), "config.yaml")
	must(put(plugin, override, []byte("model: local"), 0644))
	if _, err := VerifyPlugin(plugin, Target(), pub); err == nil {
		t.Fatal("accepted an unsigned descriptor override")
	}
	must(os.Remove(filepath.Join(plugin, override)))
	// A different manifest, grant, payload, target, or signing authority must be rejected.
	if _, err = VerifyPlugin(plugin, "unavailable/target", pub); err == nil {
		t.Fatal("accepted unknown target")
	}
	if _, err = VerifyPlugin(plugin, Target(), Trust()); err == nil {
		t.Fatal("accepted test key in production")
	}
	for _, path := range []string{"extensions.lock.json", "extensions/index.json", "extensions/objects/" + lock.Packages[0].Manifest, signed.Entry, signed.Binary(Target()).Path} {
		t.Run(path, func(t *testing.T) {
			data, err := read(plugin, path)
			must(err)
			mode := os.FileMode(0644)
			if strings.HasPrefix(path, "bin/") {
				mode = 0755
			}
			defer func() { must(put(plugin, path, data, mode)) }()
			must(put(plugin, path, append(data, '!'), mode))
			if _, err := VerifyPlugin(plugin, Target(), pub); err == nil {
				t.Fatal("accepted altered file")
			}
		})
	}
	lock.Packages[0].Witness = false
	if err := Pin(registry, t.TempDir(), lock, pub); err == nil {
		t.Fatal("pinned the wrong witness approval")
	}
	must(put(plugin, "extensions.lock.json", Format(lock), 0644))
	if _, err = Load(plugin, pub); err == nil {
		t.Fatal("lock and registry witness approval differed")
	}
	must(put(cache, Digest(nil), nil, 0644))
	if _, err = VerifyRegistry(registry, pub); err == nil {
		t.Fatal("accepted undeclared object")
	}
	must(put(dir, "extra", nil, 0644))
	if _, err = VerifyDirectory(dir, pub); err == nil {
		t.Fatal("accepted undeclared file")
	}
}

func TestPilotMirrors(t *testing.T) {
	root := filepath.Join("..", "..")
	ms, err := Load(root, Trust())
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, m := range ms {
		for _, cap := range m.Capabilities {
			counts[cap]++
		}
		for _, f := range m.Files {
			if f.Target == "" {
				if _, err := checked(root, f.Path, f.SHA256); err != nil {
					t.Fatal(err)
				}
			}
		}
		if m.Has(Helper) {
			for _, platform := range []string{"darwin/amd64", "darwin/arm64", "linux/amd64", "linux/arm64"} {
				if m.Binary(platform).SHA256 == "" {
					t.Errorf("%s missing %s", m.Name, platform)
				}
			}
		}
	}
	if counts[Agent] != 3 || counts[Helper] != 2 || counts[Witness] != 2 {
		t.Fatalf("pilot capabilities %v", counts)
	}
}

func TestRefreshPin(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const entry = "agents/pkg-alpha/agent.md"
	snapshot := func(sequence uint64, body string, witness bool, signer ed25519.PrivateKey) (string, Lock) {
		t.Helper()
		dir := makeExtensionPkgDir(t, "pkg-alpha", "1.2.0", entry, body)
		if witness {
			raw, err := read(dir, ManifestName)
			if err != nil {
				t.Fatal(err)
			}
			var m Manifest
			if err := decode(raw, &m); err != nil {
				t.Fatal(err)
			}
			m.Capabilities = append(m.Capabilities, Witness)
			if err := put(dir, ManifestName, Format(m), 0644); err != nil {
				t.Fatal(err)
			}
		}
		registry := t.TempDir()
		lock, err := Publish(registry, []string{dir}, sequence, signer)
		if err != nil {
			t.Fatal(err)
		}
		return registry, lock
	}
	prev, old := snapshot(2, "old", false, key)
	next, fresh := snapshot(3, "new", false, key)
	changed, witness := snapshot(3, "new", true, key)
	_, other, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	foreign, untrusted := snapshot(3, "new", false, other)
	damaged, bad := snapshot(3, "missing", false, key)
	if err := os.Remove(filepath.Join(damaged, "v1/objects", Digest([]byte("missing")))); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := Pin(prev, root, old, pub); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, registry, digest string
		sequence               uint64
	}{
		{"replay", prev, old.Index, 2},
		{"wrong sequence", next, fresh.Index, 4},
		{"wrong digest", next, old.Index, 3},
		{"witness change", changed, witness.Index, 3},
		{"untrusted signer", foreign, untrusted.Index, 3},
		{"missing object", damaged, bad.Index, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := RefreshPin(tc.registry, root, tc.sequence, tc.digest, pub); err == nil {
				t.Fatal("accepted invalid refresh")
			}
			if _, err := checked(root, "extensions/index.json", old.Index); err != nil {
				t.Fatal(err)
			}
			if _, err := checked(root, entry, Digest([]byte("old"))); err != nil {
				t.Fatal(err)
			}
		})
	}
	if err := put(root, entry, []byte("local edit"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := RefreshPin(next, root, 3, fresh.Index, pub); err == nil {
		t.Fatal("accepted modified mirror")
	}
	if _, err := checked(root, entry, Digest([]byte("local edit"))); err != nil {
		t.Fatal(err)
	}
	if err := put(root, entry, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := RefreshPin(next, root, 3, fresh.Index, pub); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(root, pub); err != nil {
		t.Fatal(err)
	}
	if _, err := checked(root, entry, Digest([]byte("new"))); err != nil {
		t.Fatal(err)
	}
	if _, err := checked(root, "extensions/objects/"+old.Packages[0].Manifest, old.Packages[0].Manifest); err != nil {
		t.Fatal("refresh discarded the old manifest", err)
	}
}

func makeExtensionPkgDir(t *testing.T, name, version, entryRel, content string) string {
	t.Helper()
	dir := t.TempDir()
	m := Manifest{
		Schema:       1,
		Name:         name,
		Version:      version,
		Revision:     strings.Repeat("a", 40),
		Nectere:      Range{"0.0.0", "999.0.0"},
		Nexum:        Range{"0.0.0", "999.0.0"},
		Capabilities: []string{Agent},
		Entry:        entryRel,
		Files:        []File{{Path: entryRel}},
	}
	if err := put(dir, entryRel, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	if err := put(dir, ManifestName, Format(m), 0644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestPublishMergeExisting(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, wrongKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	registry := t.TempDir()
	pkgA := makeExtensionPkgDir(t, "pkg-alpha", "1.0.0", "agents/pkg-alpha/agent.md", "alpha v1")
	pkgB := makeExtensionPkgDir(t, "pkg-beta", "1.0.0", "agents/pkg-beta/agent.md", "beta v1")

	// 1. Fresh publish succeeds with MergeExisting=true too.
	lock1, err := PublishWithOptions(registry, []string{pkgA}, 1, key, PublishOptions{MergeExisting: true})
	if err != nil {
		t.Fatalf("initial PublishWithOptions: %v", err)
	}
	if len(lock1.Packages) != 1 || lock1.Packages[0].Name != "pkg-alpha" {
		t.Fatalf("lock1 = %+v", lock1)
	}

	// 2. Non-merge Publish still refuses an existing registry.
	if _, err := Publish(registry, []string{pkgB}, 2, key); err == nil {
		t.Fatal("Publish without MergeExisting unexpectedly overwrote existing registry")
	}

	// 3. Non-monotonic sequence (<= 1) and wrong signing key fail closed without corrupting registry.
	if _, err := PublishWithOptions(registry, []string{pkgB}, 1, key, PublishOptions{MergeExisting: true}); err == nil {
		t.Fatal("expected non-monotonic sequence error")
	}
	if _, err := PublishWithOptions(registry, []string{pkgB}, 2, wrongKey, PublishOptions{MergeExisting: true}); err == nil {
		t.Fatal("expected wrong-key verification error")
	}
	if idx, err := VerifyRegistry(registry, pub); err != nil || idx.Sequence != 1 {
		t.Fatalf("registry corrupted after failed merge: idx=%+v err=%v", idx, err)
	}

	// 4. Destination conflict with existing package fails before mutating registry (zero orphan objects).
	pkgConflict := makeExtensionPkgDir(t, "pkg-conflict", "1.0.0", "agents/pkg-alpha/agent.md", "conflict")
	if _, err := PublishWithOptions(registry, []string{pkgConflict}, 2, key, PublishOptions{MergeExisting: true}); err == nil {
		t.Fatal("expected destination conflict error")
	}
	if idx, err := VerifyRegistry(registry, pub); err != nil || idx.Sequence != 1 || len(idx.Packages) != 1 {
		t.Fatalf("registry corrupted after conflict merge: idx=%+v err=%v", idx, err)
	}

	// 5. Merge pkg-beta at sequence 2 -> both pkg-alpha and pkg-beta present and verified.
	lock2, err := PublishWithOptions(registry, []string{pkgB}, 2, key, PublishOptions{MergeExisting: true})
	if err != nil {
		t.Fatalf("merge pkg-beta: %v", err)
	}
	if len(lock2.Packages) != 2 || lock2.Packages[0].Name != "pkg-alpha" || lock2.Packages[1].Name != "pkg-beta" {
		t.Fatalf("lock2 = %+v", lock2)
	}
	if idx, err := VerifyRegistry(registry, pub); err != nil || idx.Sequence != 2 || len(idx.Packages) != 2 {
		t.Fatalf("VerifyRegistry after merge: idx=%+v err=%v", idx, err)
	}

	// 6. Upgrade pkg-alpha to 1.1.0 at sequence 3 -> supersedes old alpha objects and prunes them cleanly.
	oldAlphaManifest := lock2.Packages[0].Manifest
	pkgA2 := makeExtensionPkgDir(t, "pkg-alpha", "1.1.0", "agents/pkg-alpha/agent.md", "alpha v2 updated")
	lock3, err := PublishWithOptions(registry, []string{pkgA2}, 3, key, PublishOptions{MergeExisting: true})
	if err != nil {
		t.Fatalf("upgrade pkg-alpha: %v", err)
	}
	if len(lock3.Packages) != 2 || lock3.Packages[0].Version != "1.1.0" || lock3.Packages[1].Name != "pkg-beta" {
		t.Fatalf("lock3 = %+v", lock3)
	}
	if _, err := os.Stat(filepath.Join(registry, "v1", "objects", oldAlphaManifest)); !os.IsNotExist(err) {
		t.Fatalf("superseded manifest object %s was not pruned", oldAlphaManifest)
	}
	if idx, err := VerifyRegistry(registry, pub); err != nil || idx.Sequence != 3 || len(idx.Packages) != 2 {
		t.Fatalf("VerifyRegistry after upgrade: idx=%+v err=%v", idx, err)
	}
}
