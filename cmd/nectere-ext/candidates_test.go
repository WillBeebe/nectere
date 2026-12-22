package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/extension"
)

// Keep the reviewed selection in this opt-in release rehearsal. Normal
// registry clients accept other releases within their declared ranges.
func reviewedV2Candidate(m extension.Manifest) bool {
	return m.Version == "1.2.0" && m.Revision == "c03d2f938b61fc55e1fb21789489b3be2d3a11ff" &&
		m.Nectere == (extension.Range{Min: "1.29.0", Max: "3.0.0"}) &&
		m.Nexum == (extension.Range{Min: "3.7.0", Max: "4.0.0"})
}

func TestReviewedV2Candidate(t *testing.T) {
	reviewed := extension.Manifest{
		Version: "1.2.0", Revision: "c03d2f938b61fc55e1fb21789489b3be2d3a11ff",
		Nectere: extension.Range{Min: "1.29.0", Max: "3.0.0"},
		Nexum:   extension.Range{Min: "3.7.0", Max: "4.0.0"},
	}
	if !reviewedV2Candidate(reviewed) {
		t.Fatal("rejected reviewed release")
	}
	for name, edit := range map[string]func(*extension.Manifest){
		"version":  func(m *extension.Manifest) { m.Version = "1.2.1" },
		"revision": func(m *extension.Manifest) { m.Revision = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" },
		"nectere":  func(m *extension.Manifest) { m.Nectere.Min = "1.30.0" },
		"nexum":    func(m *extension.Manifest) { m.Nexum.Max = "4.1.0" },
	} {
		t.Run(name, func(t *testing.T) {
			m := reviewed
			edit(&m)
			if reviewedV2Candidate(m) {
				t.Error("accepted a different companion selection")
			}
		})
	}
}

// Run only for a reviewed companion build. The host conformance checks execute
// both native helpers. All signing, pinning and staging happen in t.TempDir.
func TestV2ExtensionCandidates(t *testing.T) {
	source := os.Getenv("NECTERE_V2_CANDIDATES")
	if source == "" {
		t.Skip("set NECTERE_V2_CANDIDATES to a trusted --nectere-v2 build")
	}
	tmp := t.TempDir()
	packages := filepath.Join(tmp, "packages")
	if err := os.CopyFS(packages, os.DirFS(source)); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(packages)
	if err != nil {
		t.Fatal(err)
	}
	current, err := extension.Load("../..", extension.Trust())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(current) || len(entries) != 5 {
		t.Fatal("expected exactly the five installed packages")
	}
	var dirs []string
	for i, entry := range entries {
		if !entry.IsDir() || current[i].Name != entry.Name() {
			t.Fatalf("unexpected package %q", entry.Name())
		}
		dirs = append(dirs, filepath.Join(packages, entry.Name()))
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	registry, root := filepath.Join(tmp, "registry"), filepath.Join(tmp, "root")
	lock, err := extension.Publish(registry, dirs, 3, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := extension.VerifyRegistry(registry, extension.Trust()); err == nil {
		t.Fatal("production trust accepted test signatures")
	}
	// Re-sign only disposable fixtures under the same ephemeral key so the
	// import sees the real source layout without changing the trust anchor.
	var baseline []string
	for _, m := range current {
		dir := filepath.Join(tmp, "previous", m.Name)
		if err := extension.Materialize("../..", dir, m); err != nil {
			t.Fatal(err)
		}
		m.Files = slices.Clone(m.Files)
		for i, file := range m.Files {
			if file.Target != "" {
				m.Files[i].SHA256 = ""
				path := filepath.Join(dir, file.Source())
				if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("previous fixture "+file.Source()), 0644); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := os.WriteFile(filepath.Join(dir, extension.ManifestName), extension.Format(m), 0644); err != nil {
			t.Fatal(err)
		}
		baseline = append(baseline, dir)
	}
	previous := filepath.Join(tmp, "previous-registry")
	oldLock, err := extension.Publish(previous, baseline, 2, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := extension.Pin(previous, root, oldLock, pub); err != nil {
		t.Fatal(err)
	}
	if err := extension.RefreshPin(registry, root, 3, lock.Index, pub); err != nil {
		t.Fatal(err)
	}
	candidates, err := extension.Load(root, pub)
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range candidates {
		old := current[i]
		if m.Name != old.Name || m.Entry != old.Entry || m.Protocol != old.Protocol ||
			!slices.Equal(m.Capabilities, old.Capabilities) {
			t.Fatalf("unexpected approval change for %s", m.Name)
		}
		if !reviewedV2Candidate(m) {
			t.Fatalf("%s: version, revision or compatibility differs from reviewed v1.2.0", m.Name)
		}
	}
	for _, target := range []string{"darwin/amd64", "darwin/arm64", "linux/amd64", "linux/arm64"} {
		t.Run(target, func(t *testing.T) {
			out := t.TempDir()
			if err := extension.Stage(root, out, target, filepath.Join(registry, "v1/objects"), true, pub); err != nil {
				t.Fatal(err)
			}
			if target == extension.Target() {
				for _, m := range candidates {
					if err := conform(t.Context(), out, "", m); err != nil {
						t.Fatalf("%s: %v", m.Name, err)
					}
					t.Log("passed", m.Name)
				}
			}
		})
	}
}
