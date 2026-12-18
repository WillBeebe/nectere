package faribuild

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestDiscoverPicksUpRepoManifests(t *testing.T) {
	repoRoot := filepath.Clean(filepath.Join("..", ".."))
	targets, err := Discover(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	byOut := make(map[string]ResolvedTarget, len(targets))
	for _, target := range targets {
		byOut[target.DisplayOut] = target
	}

	proj, ok := byOut["internal/swarm/state_dirty_projection_gen.go"]
	if !ok {
		t.Fatalf("missing swarm projection manifest target; got %+v", targets)
	}
	if proj.Package != "swarm" || proj.Func != "DirtySnapshotChoice" || proj.Route != "/snapshot" {
		t.Fatalf("unexpected projection target metadata: %+v", proj)
	}

	triv, ok := byOut["internal/faribuild/testdata/trivial/trivial_gen.go"]
	if !ok {
		t.Fatalf("missing testdata/trivial manifest target; got %+v", targets)
	}
	if triv.Package != "trivial" || triv.Func != "Decide" || triv.Route != "/decide" {
		t.Fatalf("unexpected trivial target metadata: %+v", triv)
	}
	steps := byOut["internal/server/surfaces/tasksteps/task_steps_gen.go"]
	if steps.Kind != "go_html" || steps.ABI != "fari.html/2" || steps.Package != "tasksteps" || steps.Func != "" || steps.Route != "" {
		t.Fatalf("unexpected task steps metadata: %+v", steps)
	}
}

func TestHTMLAutoOnlyFallsBackForOldPathCompiler(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell compiler stub")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "faric")
	t.Setenv("FARIC", "")
	t.Setenv("PATH", dir)
	writeStub := func(message string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("#!/bin/sh\necho '"+message+"' >&2\nexit 2\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	writeStub("flag provided but not defined: -html\nUsage of faric go:")
	targets, err := LoadManifest("../server/surfaces/tasksteps/fari.gen.json")
	if err != nil {
		t.Fatal(err)
	}
	target := targets[0]
	wrong := target
	wrong.ABI = "fari.html/1"
	if err := VerifyDigest(wrong); err == nil || !strings.Contains(err.Error(), "FariABI") {
		t.Fatalf("accepted an incompatible surface: %v", err)
	}
	if res, err := SyncTarget(target, Options{Auto: true, Check: true}); err != nil || res.Action != "verified-digest" {
		t.Fatalf("expected source digest verification: %+v, %v", res, err)
	}
	for _, opts := range []Options{{Check: true}, {Auto: true, Faric: path}} {
		if _, err := SyncTarget(target, opts); !errors.Is(err, errHTMLUnavailable) {
			t.Fatalf("unexpected explicit compiler fallback: %v", err)
		}
	}
	writeStub("F4-TYPE invalid model")
	if _, err := SyncTarget(target, Options{Auto: true}); err == nil || !strings.Contains(err.Error(), "F4-TYPE") {
		t.Fatalf("unexpected fallback on source error: %v", err)
	}
}

func TestManifestValidation(t *testing.T) {
	cases := []struct {
		name     string
		manifest string
	}{
		{
			name:     "unknown surface ABI",
			manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","abi":"fari.html/3","output":"a_gen.go"}]}`,
		},
		{
			name:     "ABI on a library",
			manifest: `{"package":"p","programs":[{"source":"a.fari","abi":"fari.html/2","output":"a_gen.go"}]}`,
		},
		{
			name:     "empty_programs",
			manifest: `{"package":"p","programs":[]}`,
		},
		{
			name:     "unknown_field",
			manifest: `{"package":"p","extra":1,"programs":[{"source":"a.fari","output":"a_gen.go"}]}`,
		},
		{
			name:     "trailing_json",
			manifest: `{"package":"p","programs":[{"source":"a.fari","output":"a_gen.go"}]}{}`,
		},
		{
			name:     "bad_source_ext",
			manifest: `{"package":"p","programs":[{"source":"a.txt","output":"a_gen.go"}]}`,
		},
		{
			name:     "bad_output_suffix",
			manifest: `{"package":"p","programs":[{"source":"a.fari","output":"a.go"}]}`,
		},
		{
			name:     "unexported_func",
			manifest: `{"package":"p","programs":[{"source":"a.fari","func":"decide","output":"a_gen.go"}]}`,
		},
		{
			name:     "invalid_package_main",
			manifest: `{"package":"main","programs":[{"source":"a.fari","output":"a_gen.go"}]}`,
		},
		{
			name:     "invalid_route",
			manifest: `{"package":"p","programs":[{"source":"a.fari","route":"decide","output":"a_gen.go"}]}`,
		},
		{
			name:     "unknown_target",
			manifest: `{"package":"p","programs":[{"source":"a.fari","target":"html","output":"a_gen.go"}]}`,
		},
		{
			name:     "html_route",
			manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","route":"/x","output":"a_gen.go"}]}`,
		},
		{
			name:     "html_func",
			manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","func":"Run","output":"a_gen.go"}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, ManifestName)
			if err := os.WriteFile(path, []byte(tc.manifest), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadManifest(path); err == nil {
				t.Fatalf("LoadManifest(%s) unexpectedly succeeded", tc.name)
			}
		})
	}

	t.Run("defaults_inferred", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "mypkg")
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, ManifestName)
		if err := os.WriteFile(path, []byte(`{"programs":[{"source":"rule.fari","output":"rule_gen.go"}]}`), 0600); err != nil {
			t.Fatal(err)
		}
		targets, err := LoadManifest(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(targets) != 1 || targets[0].Package != "mypkg" || targets[0].Func != "Run" || targets[0].Route != "" {
			t.Fatalf("unexpected defaulted target: %+v", targets)
		}
	})

	t.Run("duplicate_output_rejected", func(t *testing.T) {
		root := t.TempDir()
		sub := filepath.Join(root, "sub")
		if err := os.MkdirAll(sub, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, ManifestName), []byte(`{"package":"p","programs":[{"source":"a.fari","output":"out_gen.go"}]}`), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, ManifestName), []byte(`{"package":"p","programs":[{"source":"b.fari","output":"../out_gen.go"}]}`), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Discover(root); err == nil || !strings.Contains(err.Error(), "duplicate generated output") {
			t.Fatalf("expected duplicate output error, got %v", err)
		}
	})
}

func TestDiscoverMultiManifestInSamePackage(t *testing.T) {
	t.Setenv("PATH", "")
	t.Setenv("FARIC", "")

	dir := filepath.Join(t.TempDir(), "mypkg")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}

	writeStub := func(srcName, outName string) {
		src := []byte("fari 1\n# " + srcName + "\nreply = a <refer> \"ok\"\nserve /ok $reply\n")
		if err := os.WriteFile(filepath.Join(dir, srcName), src, 0600); err != nil {
			t.Fatal(err)
		}
		out := fmt.Sprintf("// Code generated by faric from Fari source 1. DO NOT EDIT.\n// Source SHA256: %x\n\npackage mypkg\n", sha256.Sum256(src))
		if err := os.WriteFile(filepath.Join(dir, outName), []byte(out), 0600); err != nil {
			t.Fatal(err)
		}
	}

	writeStub("default.fari", "default_gen.go")
	writeStub("alpha.fari", "alpha_gen.go")
	writeStub("second.fari", "second_gen.go")

	if err := os.WriteFile(filepath.Join(dir, ManifestName), []byte(`{"package":"mypkg","programs":[{"source":"default.fari","func":"Default","route":"/ok","output":"default_gen.go"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "alpha."+ManifestName), []byte(`{"programs":[{"source":"alpha.fari","func":"Alpha","route":"/ok","output":"alpha_gen.go"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "second."+ManifestName), []byte(`{"package":"mypkg","programs":[{"source":"second.fari","func":"Second","route":"/ok","output":"second_gen.go"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	// Empty-prefix ".fari.gen.json" is not a valid <name>.fari.gen.json manifest and must be ignored.
	if err := os.WriteFile(filepath.Join(dir, "."+ManifestName), []byte(`{invalid json`), 0600); err != nil {
		t.Fatal(err)
	}

	targets, err := Discover(dir)
	if err != nil {
		t.Fatalf("Discover(multi-manifest) failed: %v", err)
	}
	if len(targets) != 3 {
		t.Fatalf("expected 3 targets across fari.gen.json and <name>.fari.gen.json, got %d: %+v", len(targets), targets)
	}
	wantOrder := [][2]string{
		{"alpha." + ManifestName, "alpha_gen.go"},
		{ManifestName, "default_gen.go"},
		{"second." + ManifestName, "second_gen.go"},
	}
	for i, w := range wantOrder {
		if targets[i].ManifestPath != w[0] || targets[i].DisplayOut != w[1] {
			t.Errorf("target[%d] = (%s, %s), want (%s, %s)", i, targets[i].ManifestPath, targets[i].DisplayOut, w[0], w[1])
		}
	}

	results, err := SyncTree([]string{dir}, Options{Auto: true})
	if err != nil {
		t.Fatalf("SyncTree(multi-manifest) failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 digest-checked results, got %d", len(results))
	}

	// Duplicate output path declared between fari.gen.json and <name>.fari.gen.json must fail.
	if err := os.WriteFile(filepath.Join(dir, "dup."+ManifestName), []byte(`{"package":"mypkg","programs":[{"source":"second.fari","func":"Dup","output":"default_gen.go"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Discover(dir); err == nil || !strings.Contains(err.Error(), "duplicate generated output") {
		t.Fatalf("expected duplicate output error across manifests in same package, got %v", err)
	}
}

func TestCheckGeneratedAndAutoWithoutCompiler(t *testing.T) {
	t.Setenv("PATH", "")
	t.Setenv("FARIC", "")

	src, err := os.ReadFile(filepath.Join("testdata", "trivial", "trivial.fari"))
	if err != nil {
		t.Fatal(err)
	}
	gen, err := os.ReadFile(filepath.Join("testdata", "trivial", "trivial_gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckGenerated("trivial", src, gen); err != nil {
		t.Fatal(err)
	}

	// Supports future Fari major versions in the banner.
	genV2 := bytes.Replace(gen, []byte("Fari source 1."), []byte("Fari source 2."), 1)
	if err := CheckGenerated("trivial", src, genV2); err != nil {
		t.Fatalf("expected source 2 banner to be accepted: %v", err)
	}

	// Auto mode without faric succeeds on valid testdata directory.
	var logBuf bytes.Buffer
	results, err := SyncTree([]string{"testdata"}, Options{Auto: true, Out: &logBuf})
	if err != nil {
		t.Fatalf("SyncTree(testdata) failed: %v", err)
	}
	if len(results) != 1 || results[0].Action != "verified-digest" || results[0].CompilerUsed {
		t.Fatalf("unexpected SyncTree results: %+v", results)
	}

	// Copied tree detects stale source, stale header, and missing file.
	tmp := t.TempDir()
	copyFile(t, filepath.Join("testdata", "trivial", ManifestName), filepath.Join(tmp, ManifestName))
	copyFile(t, filepath.Join("testdata", "trivial", "trivial.fari"), filepath.Join(tmp, "trivial.fari"))
	copyFile(t, filepath.Join("testdata", "trivial", "trivial_gen.go"), filepath.Join(tmp, "trivial_gen.go"))

	// Mutate source -> stale digest failure.
	if err := os.WriteFile(filepath.Join(tmp, "trivial.fari"), append(bytes.Clone(src), []byte("\n# edited\n")...), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := SyncTree([]string{tmp}, Options{Auto: true}); err == nil || !strings.Contains(err.Error(), "stale Source SHA256") {
		t.Fatalf("expected stale Source SHA256 error on edited source, got %v", err)
	}

	// Restore source, corrupt header digest -> stale digest failure.
	if err := os.WriteFile(filepath.Join(tmp, "trivial.fari"), src, 0600); err != nil {
		t.Fatal(err)
	}
	wantHex := fmt.Sprintf("%x", sha256.Sum256(src))
	staleGen := bytes.Replace(gen, []byte(wantHex), []byte(strings.Repeat("0", 64)), 1)
	if err := os.WriteFile(filepath.Join(tmp, "trivial_gen.go"), staleGen, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := SyncTree([]string{tmp}, Options{Auto: true}); err == nil || !strings.Contains(err.Error(), "stale Source SHA256") {
		t.Fatalf("expected stale Source SHA256 error on corrupt header, got %v", err)
	}

	// Remove generated output -> missing output failure.
	if err := os.Remove(filepath.Join(tmp, "trivial_gen.go")); err != nil {
		t.Fatal(err)
	}
	if _, err := SyncTree([]string{tmp}, Options{Auto: true}); err == nil || !strings.Contains(err.Error(), "missing generated Go file") {
		t.Fatalf("expected missing generated Go file error, got %v", err)
	}

	// Wrong package rejected.
	if err := CheckGenerated("otherpkg", src, gen); err == nil {
		t.Fatal("accepted mismatched Go package name")
	}
}

func TestExplicitMissingCompilerFailsEvenInAutoMode(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-such-faric")
	if _, err := ResolveCompiler(missing, true); err == nil {
		t.Fatal("expected explicit missing compiler path to fail")
	}
	if _, err := SyncTree([]string{"testdata"}, Options{Auto: true, Faric: missing}); err == nil {
		t.Fatal("expected SyncTree to fail when explicit -faric path is missing")
	}
}

func TestCheckedInTrivialGeneratedCodeCompilesAndRuns(t *testing.T) {
	tmp := t.TempDir()
	copyFile(t, filepath.Join("testdata", "trivial", "trivial_gen.go"), filepath.Join(tmp, "trivial_gen.go"))
	if err := os.WriteFile(filepath.Join(tmp, "go.mod"), []byte("module example.com/trivialcheck\n\ngo 1.21\n"), 0600); err != nil {
		t.Fatal(err)
	}
	testSrc := `package trivial

import "testing"

func TestDecide(t *testing.T) {
	got, err := Decide(nil)
	if err != nil || got != "no" {
		t.Fatalf("Decide(nil) = (%q, %v), want (\"no\", nil)", got, err)
	}
	got, err = Decide([]uint16{1})
	if err != nil || got != "no" {
		t.Fatalf("Decide({1}) = (%q, %v), want (\"no\", nil)", got, err)
	}
	got, err = Decide([]uint16{8})
	if err != nil || got != "yes" {
		t.Fatalf("Decide({8}) = (%q, %v), want (\"yes\", nil)", got, err)
	}
	if _, err := Decide([]uint16{16}); err == nil {
		t.Fatal("expected error for out-of-range symbol")
	}
}
`
	if err := os.WriteFile(filepath.Join(tmp, "trivial_test.go"), []byte(testSrc), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "test", "-count=1", ".")
	cmd.Dir = tmp
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("generated testdata/trivial code failed go test: %v\n%s", err, out)
	}
}

func TestTrivialProgramWithNativeCompiler(t *testing.T) {
	faric, err := ResolveCompiler("", true)
	if errors.Is(err, ErrCompilerNotFound) {
		t.Skip("faric unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}

	tmp := t.TempDir()
	copyFile(t, filepath.Join("testdata", "trivial", ManifestName), filepath.Join(tmp, ManifestName))
	copyFile(t, filepath.Join("testdata", "trivial", "trivial.fari"), filepath.Join(tmp, "trivial.fari"))

	results, err := SyncTree([]string{tmp}, Options{Faric: faric})
	if err != nil {
		t.Fatalf("SyncTree with compiler failed: %v", err)
	}
	if len(results) != 1 || results[0].Action != "generated" || !results[0].CompilerUsed {
		t.Fatalf("unexpected generation result: %+v", results)
	}

	checkedIn, err := os.ReadFile(filepath.Join("testdata", "trivial", "trivial_gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	generated, err := os.ReadFile(filepath.Join(tmp, "trivial_gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(checkedIn, generated) {
		t.Fatal("checked-in testdata/trivial/trivial_gen.go differs from faric output")
	}

	results2, err := SyncTree([]string{tmp}, Options{Faric: faric, Check: true})
	if err != nil {
		t.Fatalf("SyncTree -check failed: %v", err)
	}
	if len(results2) != 1 || results2[0].Action != "verified" {
		t.Fatalf("unexpected check result: %+v", results2)
	}

	plans, err := Plans(faric, filepath.Join(tmp, "trivial.fari"), []string{"", "<01>", "<08>"})
	if err != nil {
		t.Fatalf("Plans failed: %v", err)
	}
	want := []string{"no", "no", "yes"}
	for i, w := range want {
		if plans[i]["decide"] != w {
			t.Fatalf("plan[%d] decide = %q, want %q", i, plans[i]["decide"], w)
		}
	}
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, b, 0600); err != nil {
		t.Fatal(err)
	}
}
