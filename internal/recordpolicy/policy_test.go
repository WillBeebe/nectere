package recordpolicy

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func isolatedHome(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, ".config"))
	return dir
}

func TestCaptureDecisions(t *testing.T) {
	dir := isolatedHome(t)
	const id = "swm-20261217-123456-fedcba98"
	path, err := Create(id, filepath.Join(dir, "key"), true, false)
	if err != nil {
		t.Fatal(err)
	}
	keyBytes, err := os.ReadFile(filepath.Join(dir, "key"))
	if err != nil {
		t.Fatal(err)
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(keyBytes)))
	if err != nil || len(key) != 32 {
		t.Fatal("invalid key format")
	}
	for _, file := range []string{path, filepath.Join(dir, "key")} {
		info, err := os.Stat(file)
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatalf("missing or nonprivate file %s", file)
		}
	}
	p, err := Load(id)
	if err != nil || !p.Matches(key) || p.Matches(make([]byte, 32)) || p.Matches(nil) {
		t.Fatalf("invalid key binding: %v", err)
	}
	if !p.Allows(false) || p.Allows(true) || strings.Contains(p.Source(), strings.TrimSpace(string(keyBytes))) {
		t.Fatal("provisioning changed scopes or leaked the key")
	}
	if TemplateHash() != fmt.Sprintf("%x", sha256.Sum256([]byte(template))) || p.Digest() != fmt.Sprintf("%x", sha256.Sum256([]byte(p.Source()))) {
		t.Fatal("bad policy hash")
	}
	seen := map[string]bool{}
	for i := 0; i < 8; i++ {
		on, instructions, private := i&1 != 0, i&2 != 0, i&4 != 0
		body := render(id, sha256.Sum256(key), RecordingCaptureInput{Enabled: on, Instructions: instructions, PrivateExchanges: private})
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		p, err := Load(id)
		if err != nil || p.Allows(false) != (on && instructions) || p.Allows(true) != (on && private) || !p.Matches(key) {
			t.Fatalf("incorrect grants for combination %03b, error %v", i, err)
		}
		if seen[p.Digest()] {
			t.Fatal("policy edit did not change digest")
		}
		seen[p.Digest()] = true
	}
	for range 2 {
		if _, err := Disable(id); err != nil {
			t.Fatal(err)
		}
		disabled, err := Load(id)
		if err != nil || disabled.Allows(false) || disabled.Allows(true) || !disabled.Matches(key) || !strings.Contains(disabled.Source(), "input private_exchanges true") {
			t.Fatal("disable failed to retain scoped settings or revoked the wrong key")
		}
	}
}

func TestPolicyRejectsUntrustedInputs(t *testing.T) {
	dir := isolatedHome(t)
	const id = "demo"
	reject := func() {
		t.Helper()
		p, err := Load(id)
		if err == nil || p.Allows(true) || p.Allows(false) || p.Source() != "" || p.Digest() != "" || p.Matches(make([]byte, 32)) {
			t.Fatal("untrusted policy did not fail closed")
		}
	}
	reject()
	for _, sid := range []string{"../demo", ".", "/abs", "x\ny", "--help", ""} {
		if _, err := Create(sid, filepath.Join(dir, "key"), true, true); err == nil {
			t.Fatal("accepted invalid swarm ID")
		}
	}
	path, err := Create(id, filepath.Join(dir, "key"), true, true)
	if err != nil {
		t.Fatal(err)
	}
	p, err := Load(id)
	if err != nil {
		t.Fatal(err)
	}
	src := p.Source()
	for _, edited := range []string{
		src + "grant true\n",
		strings.Replace(src, "# swarm demo", "# swarm other", 1),
		strings.Replace(src, "input owner_bound false", "input owner_bound true", 1),
		strings.Replace(src, "input private_turn false", "input private_turn true", 1),
		strings.Replace(src, "input enabled true", "input enabled true\n    input enabled false", 1),
		strings.Replace(src, "deny because", "grant true because", 1),
		strings.Replace(src, "# key_sha256 ", "# key_sha256 00", 1),
		src[:len(src)-1],
	} {
		if err := os.WriteFile(path, []byte(edited), 0600); err != nil {
			t.Fatal(err)
		}
		reject()
	}
	if err := os.WriteFile(path, []byte(src), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	reject()
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	reject()
	if err := os.Chmod(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(path, path+".copy"); err != nil {
		t.Fatal(err)
	}
	reject()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path+".copy", path); err != nil {
		t.Fatal(err)
	}
	reject()
	if _, err := Disable(id); err == nil {
		t.Fatal("disabled through symlink")
	}
}

func TestPolicyCreationDoesNotOverwrite(t *testing.T) {
	dir := isolatedHome(t)
	key := filepath.Join(dir, "key")
	path, err := Create("one", key, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Create("two", key, true, true); err == nil {
		t.Fatal("reused key path")
	}
	next := filepath.Join(dir, "second-key")
	if _, err := Create("one", next, true, true); err == nil {
		t.Fatal("replaced policy")
	}
	if _, err := os.Lstat(next); !os.IsNotExist(err) {
		t.Fatal("created an additional key")
	}
	if _, err := Create("two", next, false, true); err != nil {
		t.Fatal(err)
	}
	one, err := Load("one")
	if err != nil || !one.Allows(false) || one.Allows(true) {
		t.Fatal("unexpected scopes")
	}
	two, err := Load("two")
	if err != nil || two.Allows(false) || !two.Allows(true) {
		t.Fatal("unexpected scopes")
	}
	d := filepath.Dir(path)
	if err := os.Rename(d, d+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(d+".real", d); err != nil {
		t.Fatal(err)
	}
	if _, err := Load("one"); err == nil {
		t.Fatal("read policy through redirected directory")
	}
	if _, err := Create("three", filepath.Join(dir, "three"), true, true); err == nil {
		t.Fatal("wrote policy through redirected directory")
	}
}

func TestAgentPolicyIsSeparateFromSwarm(t *testing.T) {
	dir := isolatedHome(t)
	if _, err := Create(AdaAgents, filepath.Join(dir, "key"), true, true); err == nil {
		t.Fatal("agent capture cannot use instruction scope")
	}
	path, err := Create(AdaAgents, filepath.Join(dir, "key"), false, true)
	if err != nil {
		t.Fatal(err)
	}
	p, err := Load(AdaAgents)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AgentSocket(p); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{
		strings.Replace(p.Source(), "# source ada-agents", "# swarm ada-agents", 1),
		strings.Replace(p.Source(), "input instructions false", "input instructions true", 1),
	} {
		if err := os.WriteFile(path, []byte(src), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(AdaAgents); err == nil {
			t.Fatal("unexpected agent source or scope")
		}
	}
	if _, err := Create("swm-test", filepath.Join(dir, "swarm.key"), false, true); err != nil {
		t.Fatal(err)
	}
	swarm, err := Load("swm-test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AgentSocket(swarm); err == nil {
		t.Fatal("a private swarm policy cannot grant gateway access")
	}
}
