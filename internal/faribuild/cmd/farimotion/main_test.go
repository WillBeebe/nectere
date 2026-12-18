package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAggregate(t *testing.T) {
	dir := t.TempDir()
	b := write(t, dir, "beta.fari", "# comment\nfari 4\nexport canvas beta\nend\n")
	a := write(t, dir, "alpha.fari", "fari 4\nexport animation alpha\nend\n")
	shader := write(t, dir, "frag.glsl", "line\n\"quote\"\\path")
	var calls []string
	emit := func(target, file string) ([]byte, error) {
		calls = append(calls, target+":"+filepath.Base(file))
		return []byte("function fari_" + strings.TrimSuffix(filepath.Base(file), ".fari") + "() {}"), nil
	}
	data, err := aggregate([]string{b, a}, []string{shader}, emit)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, ",") != "animation:alpha.fari,canvas:beta.fari" {
		t.Fatalf("order/targets: %v", calls)
	}
	for _, want := range []string{"\"use strict\"", "\"alpha\": fari_alpha", "\"beta\": fari_beta", `"frag": "line\n\"quote\"\\path"`, "Object.freeze"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("missing %q in %s", want, data)
		}
	}
	again, err := aggregate([]string{a, b}, []string{shader}, emit)
	if err != nil || string(data) != string(again) {
		t.Fatal("output is not deterministic", err)
	}
}

func TestAggregateErrors(t *testing.T) {
	dir := t.TempDir()
	path := write(t, dir, "foo.fari", "fari 4\nexport canvas wrong\nend\n")
	emit := func(string, string) ([]byte, error) { return []byte("x"), nil }
	if _, err := aggregate(nil, nil, emit); err == nil {
		t.Fatal("accepted empty sources")
	}
	if _, err := aggregate([]string{path}, nil, emit); err == nil {
		t.Fatal("accepted mismatched export")
	}
	path = write(t, dir, "foo.fari", "fari 4\nexport canvas foo\nend\n")
	if _, err := aggregate([]string{path, path}, nil, emit); err == nil {
		t.Fatal("accepted duplicate")
	}
	if _, err := aggregate([]string{path}, nil, func(string, string) ([]byte, error) { return nil, errors.New("compiler failed") }); err == nil {
		t.Fatal("lost compiler error")
	}
	if _, err := aggregate([]string{path}, nil, func(string, string) ([]byte, error) { return []byte("  "), nil }); err == nil {
		t.Fatal("accepted empty output")
	}
}

func TestRunPublishAndCheck(t *testing.T) {
	dir := t.TempDir()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(old) })
	if err := os.MkdirAll(sourceDir, 0700); err != nil {
		t.Fatal(err)
	}
	write(t, sourceDir, "scene.fari", "fari 4\nexport canvas scene\nend\n")
	compiler := write(t, dir, "faric", "#!/bin/sh\n[ \"$1\" = canvas ] || exit 2\nprintf 'function fari_scene() {}\\n'\n")
	if err := os.Chmod(compiler, 0700); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "motion.js")
	args := []string{"-faric", compiler, "-o", output}
	if err := run(args, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "-check"), io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "-check"), io.Discard); err == nil {
		t.Fatal("stale output accepted")
	}
	data, err := os.ReadFile(output)
	if err != nil || string(data) != "stale" {
		t.Fatal("check modified output", err)
	}
}
