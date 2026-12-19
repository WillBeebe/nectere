//go:build darwin || linux

package obligations

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

func TestBuildChecksBindingsAgainstVerifiedHistory(t *testing.T) {
	f := setup(t)
	dir := t.TempDir()
	st, err := obligation.Open(dir, f.Spec)
	if err != nil {
		t.Fatal(err)
	}
	a := obligation.Action{Kind: obligation.Originate, Terms: nex.Hash("task"), Priority: 10}
	entry, err := st.Append("", f.keys[0], a)
	if err != nil {
		t.Fatal(err)
	}
	trust := filepath.Join(t.TempDir(), "trust.json")
	build := func(head string, bindings []Binding) (Manifest, error) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"spec": f.Spec, "head": head, "bindings": bindings})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(trust, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return Build(dir, trust)
	}
	if _, err := build(entry.ID(), append(f.Bindings, f.Bindings[0])); err == nil {
		t.Fatal("duplicate binding admitted")
	}
	m, err := build(entry.ID(), f.Bindings)
	if err != nil {
		t.Fatal(err)
	}
	m.Entries[0].Action.Priority++
	if _, err := Verify(m); !errors.Is(err, obligation.ErrInvalid) {
		t.Fatal("modified manifest accepted after verified read", err)
	}
	second, err := st.Append(entry.ID(), f.keys[1], a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := build(second.ID(), f.Bindings); err == nil {
		t.Fatal("ambiguous active duties admitted")
	}
}

func TestActivateProtectsScopeAndHistory(t *testing.T) {
	dir := t.TempDir()
	set := func(m Manifest) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "snapshot")
		pin, err := Stage(path, m)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv(PathEnv, path)
		t.Setenv(PinEnv, pin)
	}
	start := func() func() {
		t.Helper()
		_, release, err := Activate(dir)
		if err != nil {
			t.Fatal(err)
		}
		return release
	}
	reject := func() {
		t.Helper()
		if _, release, err := Activate(dir); err == nil {
			release()
			t.Fatal("expected refusal")
		}
	}
	f := setup(t)
	id := f.add(0, obligation.Action{Kind: obligation.Originate, Terms: nex.Hash("task"), Priority: 1})
	first := f.Manifest
	set(first)
	originalPin := os.Getenv(PinEnv)
	t.Setenv(PinEnv, "")
	reject()
	t.Setenv(PinEnv, nex.Hash("wrong"))
	reject()
	t.Setenv(PinEnv, originalPin)
	release := start()
	reject() // one local manager at a time
	release()
	start()()
	if err := errors.Join(os.Unsetenv(PathEnv), os.Unsetenv(PinEnv)); err != nil {
		t.Fatal(err)
	}
	reject()
	shrunk := first
	shrunk.Bindings = shrunk.Bindings[:1]
	set(shrunk)
	reject()
	f.add(0, obligation.Action{Kind: obligation.Deliver, Duty: id, Evidence: nex.Hash("delivered")})
	set(f.Manifest)
	start()()
	set(first)
	reject()
	f.Manifest = first
	f.add(0, obligation.Action{Kind: obligation.Abandon, Duty: id, Evidence: nex.Hash("other branch")})
	set(f.Manifest)
	reject()
}

func TestStrictTrustDocuments(t *testing.T) {
	for _, b := range []string{`{"head":"a","head":"b"}`, `{"Head":"a"}`, `{"head":null}`, `{"extra":"b"}`, `{} {}`} {
		if decode([]byte(b), new(Manifest)) == nil {
			t.Fatalf("ambiguous input %q", b)
		}
	}
}

func TestHolderLiveReloadViaConfigAndRollbackRefusal(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(t.TempDir(), "obligations-pin.json")
	writeCfg := func(m Manifest) string {
		t.Helper()
		snapPath := filepath.Join(t.TempDir(), "snapshot.json")
		pin, err := Stage(snapPath, m)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(SnapshotConfig{Path: snapPath, SHA256: pin})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return pin
	}

	f := setup(t)
	dutyID := f.add(0, obligation.Action{Kind: obligation.Originate, Terms: nex.Hash("task"), Priority: 10})
	first := f.Manifest
	writeCfg(first)
	t.Setenv(ConfigEnv, cfgPath)

	h, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer h.Close()
	if h.Policy() == nil || h.Policy().Head() != first.Head {
		t.Fatalf("initial head = %v, want %s", h.Policy(), first.Head)
	}

	// Idempotent reload at same head is a no-op (changed=false).
	if p, changed, err := h.Reload(); err != nil || changed || p.Head() != first.Head {
		t.Fatalf("idempotent Reload = (%v, %v, %v)", p, changed, err)
	}

	// Advance history -> live Reload succeeds without releasing lock or restarting.
	f.add(0, obligation.Action{Kind: obligation.Deliver, Duty: dutyID, Evidence: nex.Hash("delivered")})
	second := f.Manifest
	writeCfg(second)
	p, changed, err := h.Reload()
	if err != nil || !changed || p.Head() != second.Head {
		t.Fatalf("advance Reload = (%v, %v, %v), want head %s", p, changed, err, second.Head)
	}

	// Rollback to older snapshot must fail with ErrStale AND keep second active.
	writeCfg(first)
	if _, _, err := h.Reload(); !errors.Is(err, obligation.ErrStale) {
		t.Fatalf("rollback Reload err = %v, want ErrStale", err)
	}
	if h.Policy().Head() != second.Head {
		t.Fatalf("rollback corrupted active policy head: got %s want %s", h.Policy().Head(), second.Head)
	}

	// Bad pin must fail AND keep second active.
	badCfg, _ := json.Marshal(SnapshotConfig{Path: filepath.Join(t.TempDir(), "missing.json"), SHA256: nex.Hash("bad")})
	if err := os.WriteFile(cfgPath, badCfg, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.Reload(); err == nil {
		t.Fatal("expected error on bad snapshot config")
	}
	if h.Policy().Head() != second.Head {
		t.Fatalf("bad reload altered active policy head: got %s want %s", h.Policy().Head(), second.Head)
	}

	// Directory lock remains held across reloads (second Open must fail).
	writeCfg(second)
	if h2, err := Open(dir); err == nil {
		h2.Close()
		t.Fatal("directory lock was lost after live reload")
	}
}
