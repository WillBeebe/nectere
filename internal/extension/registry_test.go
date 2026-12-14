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
