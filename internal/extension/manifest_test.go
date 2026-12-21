package extension

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2"
)

func testManifest() Manifest {
	return Manifest{Schema: 1, Name: "example", Version: "1.0.0", Revision: strings.Repeat("a", 40), Nectere: Range{"0.0.0", "999.0.0"}, Nexum: Range{"0.0.0", "999.0.0"}, Capabilities: []string{Helper}, Entry: "agents/example/agent.json", Protocol: 1, Files: []File{{Path: "agents/example/agent.json", SHA256: strings.Repeat("a", 64)}, {Path: "bin/nectere-example", Target: "linux/amd64", SHA256: strings.Repeat("b", 64)}}}
}
func TestManifestSignatures(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	m := testManifest()
	m.Signature = sign(manifestDomain, m, priv)
	valid := Format(m)
	if err := verify(manifestDomain, testManifest(), m.Signature, pub); err != nil {
		t.Fatalf("valid signature: %v", err)
	}
	cases := []struct {
		name string
		data []byte
		key  ed25519.PublicKey
		want bool
	}{
		{"valid", valid, pub, true}, {"missing key", valid, nil, false}, {"wrong key", valid, other, false},
	}
	m.Signature = sign(indexDomain, testManifest(), priv)
	cases = append(cases, struct {
		name string
		data []byte
		key  ed25519.PublicKey
		want bool
	}{"wrong domain", Format(m), pub, false})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseManifest(tc.data, tc.key)
			if (err == nil) != tc.want {
				t.Fatalf("error = %v", err)
			}
		})
	}
	// Canonical decoding must reject duplicate keys before signature validation.
	dup := strings.Replace(string(valid), `"schema": 1`, `"schema": 1, "schema": 1`, 1)
	if _, err := ParseManifest([]byte(dup), pub); err == nil || err.Error() != "noncanonical JSON: check fields, duplicates and key order" {
		t.Errorf("duplicate key error = %v", err)
	}
}
func TestManifestValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Manifest)
	}{
		{"duplicate capability", func(m *Manifest) { m.Capabilities = append(m.Capabilities, Helper) }},
		{"duplicate file", func(m *Manifest) { m.Files = append(m.Files, m.Files[0]) }},
		{"invalid target", func(m *Manifest) { m.Files[1].Target = "linux/386" }},
		{"target traversal", func(m *Manifest) { m.Files[1].Target = "linux/../amd64" }},
		{"path traversal", func(m *Manifest) { m.Files[1].Path = "bin/../nectere-example" }},
		{"absolute path", func(m *Manifest) { m.Files[1].Path = "/bin/nectere-example" }},
		{"backslash path", func(m *Manifest) { m.Files[1].Path = `bin\nectere-example` }},
	}
	if err := testManifest().Validate(); err != nil {
		t.Fatalf("baseline manifest: %v (Nexum %q)", err, nectere.NexumVersion())
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := testManifest()
			tc.mutate(&m)
			if err := m.Validate(); err == nil {
				t.Fatal("accepted invalid manifest")
			}
		})
	}
}
func TestCompatibilityRange(t *testing.T) {
	r := Range{"1.2.3", "2.0.0"}
	for _, tc := range []struct {
		version string
		ok      bool
	}{{"1.2.2", false}, {"1.2.3-rc.1", false}, {"1.2.3", true}, {"1.9.9", true}, {"2.0.0-rc.1", true}, {"2.0.0", false}} {
		t.Run(tc.version, func(t *testing.T) {
			err := r.check(tc.version)
			if (err == nil) != tc.ok {
				t.Fatalf("error = %v", err)
			}
		})
	}
}
func TestIndexSignatureAndDuplicates(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	i := Index{Schema: 1, Sequence: 1, Packages: []Entry{{Name: "example", Version: "1.0.0", Manifest: strings.Repeat("a", 64)}}}
	i.Signature = sign(indexDomain, i, priv)
	if _, err := parseIndex(Format(i), pub); err != nil {
		t.Fatal(err)
	}
	i.Signature = ""
	i.Packages = append(i.Packages, i.Packages[0])
	i.Signature = sign(indexDomain, i, priv)
	if _, err := parseIndex(Format(i), pub); err == nil {
		t.Error("accepted duplicate package")
	}
	// Exercise malformed signature handling without relying on persistent keys.
	i.Signature = "not-hex"
	b, _ := json.Marshal(i)
	if _, err := parseIndex(b, pub); err == nil {
		t.Error("accepted malformed signature")
	}
}
