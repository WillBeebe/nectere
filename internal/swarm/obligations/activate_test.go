//go:build darwin || linux

package obligations

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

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
