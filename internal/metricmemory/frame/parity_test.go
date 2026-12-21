package metrics

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMirrorStdlibAndProvenance(t *testing.T) {
	frameBytes, err := os.ReadFile("frame.go")
	if err != nil {
		t.Fatalf("read mirror frame.go: %v", err)
	}

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "frame.go", frameBytes, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse frame.go: %v", err)
	}
	if file.Name.Name != "metrics" {
		t.Fatalf("package name = %q, want metrics", file.Name.Name)
	}
	for _, imp := range file.Imports {
		pkg := strings.Trim(imp.Path.Value, `"`)
		if strings.Contains(pkg, ".") {
			t.Fatalf("non-stdlib import %q in standalone frame.go mirror", pkg)
		}
	}

	// Ensure public-repo hygiene: no local user paths or workstation roots.
	forbidden := []string{
		"/Us" + "ers/",
		"/ho" + "me/",
		"/usr/lo" + "cal/google/",
		"/goo" + "gle/src/",
	}
	for _, name := range []string{"frame.go", "frame_test.go", "parity_test.go", "NOTICE"} {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for _, tok := range forbidden {
			if bytes.Contains(src, []byte(tok)) {
				t.Fatalf("forbidden path substring %q found in %s", tok, name)
			}
		}
	}

	sum := sha256.Sum256(frameBytes)
	digest := hex.EncodeToString(sum[:])

	noticeBytes, err := os.ReadFile("NOTICE")
	if err != nil {
		t.Fatalf("read NOTICE: %v", err)
	}
	notice := string(noticeBytes)
	if !strings.Contains(notice, "github.com/WillBeebe/memoria") {
		t.Fatalf("NOTICE missing canonical module provenance:\n%s", notice)
	}
	if !strings.Contains(notice, digest) {
		t.Fatalf("NOTICE SHA-256 mismatch: want %s in:\n%s", digest, notice)
	}
}

func TestMirrorParityWithCanonicalMemoria(t *testing.T) {
	canonicalDir := filepath.Join("..", "..", "..", "..", "memoria", "metrics")
	if _, err := os.Stat(canonicalDir); os.IsNotExist(err) {
		t.Skipf("canonical sibling directory %s not present in standalone checkout", canonicalDir)
	}

	for _, name := range []string{"frame.go", "frame_test.go"} {
		canonPath := filepath.Join(canonicalDir, name)
		canonBytes, err := os.ReadFile(canonPath)
		if err != nil {
			t.Fatalf("read canonical %s: %v", canonPath, err)
		}
		mirrorBytes, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read mirror %s: %v", name, err)
		}
		if !bytes.Equal(canonBytes, mirrorBytes) {
			t.Fatalf("mirror %s diverges from canonical %s", name, canonPath)
		}
	}
}
