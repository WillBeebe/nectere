package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHygieneDoctorDiskGuardSource(t *testing.T) {
	base := t.TempDir()
	t.Setenv("GOCACHE", t.TempDir())
	src := filepath.Join(base, "guard.go")
	if err := os.WriteFile(src, []byte(`exec.Command("go", "clean", "-cache")`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ source, want string }{
		{"", ""},
		{"guard.go", "relative disk guard source"},
		{filepath.Join(base, "absent.go"), "cannot read disk guard source"},
		{src, "disk guard purges the whole Go cache"},
	} {
		t.Setenv("NECTERE_DISK_GUARD_SOURCE", tc.source)
		var out bytes.Buffer
		if err := runHygieneDoctor(&out, base); err != nil {
			t.Fatal(err)
		}
		if tc.want == "" && strings.Contains(out.String(), "disk guard") || !strings.Contains(out.String(), tc.want) {
			t.Errorf("source %q, expected %q in doctor output %q", tc.source, tc.want, out.String())
		}
	}
}
