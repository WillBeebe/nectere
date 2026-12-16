package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestDescriptionsComeFromFari(t *testing.T) {
	file := filepath.Join("..", filepath.Base(source))
	original, err := generate(file, "")
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	// A change in the first part must reach exactly the hard selector.
	testFile := filepath.Join(t.TempDir(), "changed.fari")
	changed := bytes.Replace(src, []byte(`<part> "`), []byte(`<part> "test `), 1)
	if err := os.WriteFile(testFile, changed, 0600); err != nil {
		t.Fatal(err)
	}
	got, err := generate(testFile, "")
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Replace(original, []byte(`= "`), []byte(`= "test `), 1)
	if bytes.Equal(original, got) || !bytes.Equal(want, got) {
		t.Fatal("changing the first part must only change the first description")
	}

	t.Run("native", func(t *testing.T) {
		faric, err := exec.LookPath("faric")
		if err != nil {
			t.Skip("faric unavailable")
		}
		fromCompiler, err := generate(file, faric)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(original, fromCompiler) {
			t.Fatal("faric and standalone Go emitted different constants")
		}
	})
}
