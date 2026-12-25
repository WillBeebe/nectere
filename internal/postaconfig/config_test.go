package postaconfig

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	libposta "github.com/WillBeebe/posta"
)

func write(t *testing.T, dataDir string, v any, mode os.FileMode) {
	t.Helper()
	path := Path(dataDir)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	raw, ok := v.(string)
	if !ok {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		raw = string(b)
	}
	_ = os.Remove(path)
	if err := os.WriteFile(path, []byte(raw), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func valid(dir string) Config {
	return Config{Schema: Schema, Enabled: true, CheckpointDir: filepath.Join(dir, "cp"), PublicIdentityFile: filepath.Join(dir, "me.pub.json")}
}

func TestLoadIsOffByDefault(t *testing.T) {
	dir := t.TempDir()
	for _, d := range []string{"", dir} {
		if c, err := Load(d); err != nil || c.Enabled {
			t.Fatalf("Load(%q) = %+v, %v", d, c, err)
		}
	}
	// Filled-in settings stay off until enabled is set.
	c := valid(dir)
	c.Enabled = false
	write(t, dir, c, 0o600)
	if got, err := Load(dir); err != nil || got.Enabled || got.SpoolDir != "" {
		t.Fatalf("disabled = %+v, %v", got, err)
	}
	write(t, dir, valid(dir), 0o600)
	got, err := Load(dir)
	if err != nil || !got.Enabled || got.PauseWatcher || got.SpoolDir != filepath.Join(dir, "posta", "spool") {
		t.Fatalf("enabled = %+v, %v", got, err)
	}
}

func TestLoadRefusesUnsafeSettings(t *testing.T) {
	dir := t.TempDir()
	edit := func(f func(*Config)) Config { c := valid(dir); f(&c); return c }
	exp := time.Now().Add(time.Hour)
	for name, v := range map[string]any{
		"unknown field":       `{"schema":"` + Schema + `","enabled":true,"auto_open":true}`,
		"trailing data":       `{"schema":"` + Schema + `","enabled":false} {}`,
		"schema":              edit(func(c *Config) { c.Schema = "v0" }),
		"no checkpoint":       edit(func(c *Config) { c.CheckpointDir = "" }),
		"no identity":         edit(func(c *Config) { c.PublicIdentityFile = "" }),
		"relative ssh":        edit(func(c *Config) { c.SSH.Binary = "ssh" }),
		"relative drop":       edit(func(c *Config) { c.DropHosts = map[string]string{"drop": "x"} }),
		"delegation scope":    edit(func(c *Config) { c.MCPDelegations = []Delegation{{"c", "open", []string{"a"}, exp}} }),
		"delegation contacts": edit(func(c *Config) { c.MCPDelegations = []Delegation{{"c", ScopeCounts, nil, exp}} }),
		"delegation expiry":   edit(func(c *Config) { c.MCPDelegations = []Delegation{{"c", ScopeCounts, []string{"a"}, time.Time{}}} }),
		"delegation caller":   edit(func(c *Config) { c.MCPDelegations = []Delegation{{"", ScopeCounts, []string{"a"}, exp}} }),
	} {
		write(t, dir, v, 0o600)
		if _, err := Load(dir); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	write(t, dir, valid(dir), 0o644)
	if _, err := Load(dir); !errors.Is(err, ErrInvalid) {
		t.Errorf("group-readable file: err = %v", err)
	}
	real := filepath.Join(dir, "real.json")
	write(t, dir, valid(dir), 0o600)
	if err := os.Rename(Path(dir), real); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, Path(dir)); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); !errors.Is(err, ErrInvalid) {
		t.Errorf("symlink: err = %v", err)
	}
}

func TestIdentitiesMustMatchAndBePrivate(t *testing.T) {
	dir := t.TempDir()
	me, err := libposta.GenerateIdentity("me")
	if err != nil {
		t.Fatal(err)
	}
	other, err := libposta.GenerateIdentity("me")
	if err != nil {
		t.Fatal(err)
	}
	c := valid(dir)
	if err := libposta.SavePublicIdentity(c.PublicIdentityFile, me.Public, false); err != nil {
		t.Fatal(err)
	}
	if p, err := c.Private(); p != nil || err != nil {
		t.Fatalf("no private file = %v, %v", p, err)
	}
	c.PrivateIdentityFile = filepath.Join(dir, "me.json")
	if err := libposta.SavePrivateIdentity(c.PrivateIdentityFile, me, false); err != nil {
		t.Fatal(err)
	}
	if p, err := c.Private(); err != nil || p.ID != "me" {
		t.Fatalf("matching = %v, %v", p, err)
	}
	if err := os.Chmod(c.PrivateIdentityFile, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Private(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("readable key: %v", err)
	}
	if err := libposta.SavePrivateIdentity(c.PrivateIdentityFile, other, true); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Private(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("mismatched key: %v", err)
	}
}

func TestDelegationIsExactAndExpires(t *testing.T) {
	now := time.Now()
	c := Config{MCPDelegations: []Delegation{{"conv-1", ScopeCounts, []string{"alice"}, now.Add(time.Minute)}}}
	if _, ok := c.Delegated("conv-1", now); !ok {
		t.Fatal("current delegation not found")
	}
	for _, id := range []string{"", "conv-10", "CONV-1"} {
		if _, ok := c.Delegated(id, now); ok {
			t.Fatalf("%q was delegated", id)
		}
	}
	if _, ok := c.Delegated("conv-1", now.Add(time.Minute)); ok {
		t.Fatal("expired delegation still valid")
	}
}
