package server

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestEmbeddedLogoInSync(t *testing.T) {
	rootLogo, err := os.ReadFile(filepath.Join("..", "..", "assets", "logo.svg"))
	if err != nil {
		t.Fatalf("read root assets/logo.svg: %v", err)
	}
	want := append(bytes.TrimRight(rootLogo, "\r\n"), '\n')
	got, err := embeddedAssets.ReadFile("assets/logo.svg")
	if err != nil {
		t.Fatalf("read embedded assets/logo.svg: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("internal/server/assets/logo.svg differs from assets/logo.svg (copy with a single trailing newline to match the host bundle generators)")
	}
}
