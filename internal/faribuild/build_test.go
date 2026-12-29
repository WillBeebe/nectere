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
			manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","abi":"fari.html/4","output":"a_gen.go"}]}`,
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
		{
			name:     "custody_missing_abi",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_stale_abi",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/0","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_unknown_abi",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/2","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_html_abi",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.html/2","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_abi_on_library",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","abi":"fari.custody/1","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_func",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/1","func":"Run","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_route",
			manifest: `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/1","route":"/x","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_package_main",
			manifest: `{"package":"main","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/1","output":"accord_gen.go"}]}`,
		},
		{
			name:     "custody_wav_source",
			manifest: `{"package":"custody","programs":[{"source":"accord.wav","target":"go_custody","abi":"fari.custody/1","output":"accord_gen.go"}]}`,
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

	t.Run("go_html_valid_abis", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			manifest string
			wantABI  string
		}{
			{
				name:     "default",
				manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","output":"a_gen.go"}]}`,
				wantABI:  "fari.html/1",
			},
			{
				name:     "v1",
				manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","abi":"fari.html/1","output":"a_gen.go"}]}`,
				wantABI:  "fari.html/1",
			},
			{
				name:     "v2",
				manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","abi":"fari.html/2","output":"a_gen.go"}]}`,
				wantABI:  "fari.html/2",
			},
			{
				name:     "v3",
				manifest: `{"package":"p","programs":[{"source":"a.fari","target":"go_html","abi":"fari.html/3","output":"a_gen.go"}]}`,
				wantABI:  "fari.html/3",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, ManifestName)
				if err := os.WriteFile(path, []byte(tc.manifest), 0600); err != nil {
					t.Fatal(err)
				}
				targets, err := LoadManifest(path)
				if err != nil {
					t.Fatalf("LoadManifest(%s) failed: %v", tc.name, err)
				}
				if len(targets) != 1 {
					t.Fatalf("expected 1 target, got %d", len(targets))
				}
				got := targets[0]
				if got.Kind != TargetGoHTML || got.ABI != tc.wantABI || got.Package != "p" || got.Func != "" || got.Route != "" {
					t.Fatalf("unexpected go_html target: %+v", got)
				}
			})
		}
	})

	t.Run("go_custody_valid", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, ManifestName)
		manifest := `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/1","output":"accord_gen.go"}]}`
		if err := os.WriteFile(path, []byte(manifest), 0600); err != nil {
			t.Fatal(err)
		}
		targets, err := LoadManifest(path)
		if err != nil {
			t.Fatalf("LoadManifest(go_custody) failed: %v", err)
		}
		if len(targets) != 1 {
			t.Fatalf("expected 1 target, got %d", len(targets))
		}
		got := targets[0]
		if got.Kind != TargetGoCustody || got.ABI != CustodyABI || got.Package != "custody" || got.Func != "" || got.Route != "" {
			t.Fatalf("unexpected go_custody target: %+v", got)
		}
	})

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
	cmd.Env = append(os.Environ(), "GOWORK=off")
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

func sampleHTMLGenerated(pkg string, src []byte, abi, profile string) []byte {
	hdrSHA := fmt.Sprintf("%x", sha256.Sum256(src))
	return []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package %s

const FariTarget = "go_html"
const FariABI = %q
const FariProfile = %q
`, hdrSHA, pkg, abi, profile))
}

func TestHTMLSurfaceProfileContracts(t *testing.T) {
	src := []byte("fari 4\n")
	for _, tc := range []struct {
		abi         string
		wantProfile string
		badProfile  string
	}{
		{abi: "fari.html/1", wantProfile: "dashboard-v1", badProfile: "surface-v3"},
		{abi: "fari.html/2", wantProfile: "dashboard-v1", badProfile: "surface-v3"},
		{abi: "fari.html/3", wantProfile: "surface-v3", badProfile: "dashboard-v1"},
	} {
		t.Run(tc.abi, func(t *testing.T) {
			t.Setenv("PATH", "")
			t.Setenv("FARIC", "")

			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "view.fari"), src, 0600); err != nil {
				t.Fatal(err)
			}
			manifest := fmt.Sprintf(`{"package":"view","programs":[{"source":"view.fari","target":"go_html","abi":%q,"output":"view_gen.go"}]}`, tc.abi)
			manifestPath := filepath.Join(dir, ManifestName)
			if err := os.WriteFile(manifestPath, []byte(manifest), 0600); err != nil {
				t.Fatal(err)
			}
			targets, err := LoadManifest(manifestPath)
			if err != nil {
				t.Fatalf("LoadManifest(%s) failed: %v", tc.abi, err)
			}
			target := targets[0]

			validGen := sampleHTMLGenerated("view", src, tc.abi, tc.wantProfile)
			if err := os.WriteFile(target.OutputPath, validGen, 0600); err != nil {
				t.Fatal(err)
			}
			if err := VerifyDigest(target); err != nil {
				t.Fatalf("VerifyDigest(%s, %s) failed: %v", tc.abi, tc.wantProfile, err)
			}
			if res, err := SyncTarget(target, Options{Auto: true, Check: true}); err != nil || res.Action != "verified-digest" || res.CompilerUsed {
				t.Fatalf("SyncTarget(Auto+Check, %s) = (%+v, %v), want verified-digest", tc.abi, res, err)
			}

			wrongProfile := sampleHTMLGenerated("view", src, tc.abi, tc.badProfile)
			if err := os.WriteFile(target.OutputPath, wrongProfile, 0600); err != nil {
				t.Fatal(err)
			}
			if err := VerifyDigest(target); err == nil || !strings.Contains(err.Error(), "FariProfile") {
				t.Fatalf("VerifyDigest(%s) accepted mismatched profile %q: %v", tc.abi, tc.badProfile, err)
			}
		})
	}

	// Unsupported ABIs on manually constructed targets must fail closed in both VerifyDigest and Generate.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "view.fari"), src, 0600); err != nil {
		t.Fatal(err)
	}
	validV3 := sampleHTMLGenerated("view", src, "fari.html/3", "surface-v3")
	outPath := filepath.Join(dir, "view_gen.go")
	if err := os.WriteFile(outPath, validV3, 0600); err != nil {
		t.Fatal(err)
	}
	for _, badABI := range []string{"", "fari.html/0", "fari.html/4", CustodyABI} {
		badTarget := ResolvedTarget{
			Target:     Target{Kind: TargetGoHTML, ABI: badABI, Package: "view"},
			SourcePath: filepath.Join(dir, "view.fari"),
			OutputPath: outPath,
		}
		if err := VerifyDigest(badTarget); err == nil || !strings.Contains(err.Error(), "unsupported HTML ABI") {
			t.Fatalf("VerifyDigest accepted bad HTML ABI %q: %v", badABI, err)
		}
		if _, err := Generate("/nonexistent/faric", badTarget); err == nil || !strings.Contains(err.Error(), "unsupported HTML ABI") {
			t.Fatalf("Generate accepted bad HTML ABI %q: %v", badABI, err)
		}
	}

	if runtime.GOOS == "windows" {
		return
	}
	// Verify compiler invocation and profile validation for fari.html/3.
	manifest := `{"package":"view","programs":[{"source":"view.fari","target":"go_html","abi":"fari.html/3","output":"view_gen.go"}]}`
	manifestPath := filepath.Join(dir, ManifestName)
	if err := os.WriteFile(manifestPath, []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	targets, err := LoadManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	target := targets[0]

	binDir := t.TempDir()
	faricPath := filepath.Join(binDir, "faric")
	argsLog := filepath.Join(binDir, "args.txt")
	payloadFile := filepath.Join(binDir, "payload.go")
	writeEmitterStub := func(payload []byte) {
		t.Helper()
		if err := os.WriteFile(payloadFile, payload, 0600); err != nil {
			t.Fatal(err)
		}
		script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > %q\ncat %q\n", argsLog, payloadFile)
		if err := os.WriteFile(faricPath, []byte(script), 0755); err != nil {
			t.Fatal(err)
		}
	}

	writeEmitterStub(validV3)
	res, err := SyncTarget(target, Options{Faric: faricPath, Check: true})
	if err != nil || res.Action != "verified" || !res.CompilerUsed {
		t.Fatalf("SyncTarget(Check, fari.html/3) = (%+v, %v), want verified", res, err)
	}
	rawArgs, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	gotArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	wantArgs := []string{"go", "-html", "-package", "view", target.SourcePath}
	if len(gotArgs) != len(wantArgs) {
		t.Fatalf("faric args = %q, want %q", gotArgs, wantArgs)
	}
	for i := range wantArgs {
		if gotArgs[i] != wantArgs[i] {
			t.Fatalf("faric arg[%d] = %q, want %q", i, gotArgs[i], wantArgs[i])
		}
	}

	// Compiler emitting dashboard-v1 for fari.html/3 must fail closed without overwriting disk.
	writeEmitterStub(sampleHTMLGenerated("view", src, "fari.html/3", "dashboard-v1"))
	if _, err := SyncTarget(target, Options{Faric: faricPath}); err == nil || !strings.Contains(err.Error(), "FariProfile") {
		t.Fatalf("SyncTarget(fari.html/3) accepted wrong FariProfile from compiler: %v", err)
	}
	afterFail, err := os.ReadFile(target.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterFail, validV3) {
		t.Fatal("failed fari.html/3 generation mutated existing output")
	}
}

func sampleCustodyGenerated(pkg string, src []byte, abi, profile, constSHA string) []byte {
	hdrSHA := fmt.Sprintf("%x", sha256.Sum256(src))
	if constSHA == "" {
		constSHA = hdrSHA
	}
	return []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package %s

const CustodyABI = %q

const CustodyProfile = %q

const SourceSHA256 = %q
`, hdrSHA, pkg, abi, profile, constSHA))
}

func setupCustodyFixture(t *testing.T) (dir string, src []byte, validGen []byte, target ResolvedTarget) {
	t.Helper()
	dir = t.TempDir()
	src = []byte("fari 4\n\nexport refrain shareClose<S: Scope>(lease: ShareLease<S>) -> CleanReceipt ! {commit<S>}\n    return closeLease(lease)\nend\n")
	if err := os.WriteFile(filepath.Join(dir, "accord.fari"), src, 0600); err != nil {
		t.Fatal(err)
	}
	manifest := `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/1","output":"accord_gen.go"}]}`
	manifestPath := filepath.Join(dir, ManifestName)
	if err := os.WriteFile(manifestPath, []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	validGen = sampleCustodyGenerated("custody", src, CustodyABI, CustodyProfile, "")
	if err := os.WriteFile(filepath.Join(dir, "accord_gen.go"), validGen, 0600); err != nil {
		t.Fatal(err)
	}
	targets, err := LoadManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	return dir, src, validGen, targets[0]
}

func TestCustodyCheckGeneratedContract(t *testing.T) {
	dir, src, validGen, target := setupCustodyFixture(t)
	wantSum := fmt.Sprintf("%x", sha256.Sum256(src))

	if err := VerifyDigest(target); err != nil {
		t.Fatalf("VerifyDigest(valid go_custody) failed: %v", err)
	}

	// Manually mutated ResolvedTarget with stale or empty ABI must fail closed.
	for _, badABI := range []string{"", "fari.custody/0", "fari.custody/2", "fari.html/2"} {
		badTarget := target
		badTarget.ABI = badABI
		if err := VerifyDigest(badTarget); err == nil || !strings.Contains(err.Error(), "custody ABI") {
			t.Fatalf("VerifyDigest accepted bad target ABI %q: %v", badABI, err)
		}
		if _, err := Generate("/nonexistent/faric", badTarget); err == nil || !strings.Contains(err.Error(), "custody ABI") {
			t.Fatalf("Generate accepted bad target ABI %q: %v", badABI, err)
		}
	}

	badOutputs := []struct {
		name    string
		content []byte
		wantErr string
	}{
		{
			name:    "stale_abi_const",
			content: sampleCustodyGenerated("custody", src, "fari.custody/0", CustodyProfile, ""),
			wantErr: "CustodyABI",
		},
		{
			name:    "wrong_profile_const",
			content: sampleCustodyGenerated("custody", src, CustodyABI, "dashboard-v1", ""),
			wantErr: "CustodyProfile",
		},
		{
			name:    "stale_source_sha_const",
			content: sampleCustodyGenerated("custody", src, CustodyABI, CustodyProfile, strings.Repeat("0", 64)),
			wantErr: "SourceSHA256",
		},
		{
			name:    "non_fari4_banner",
			content: bytes.Replace(validGen, []byte("Fari source 4."), []byte("Fari source 3."), 1),
			wantErr: "Fari source 4",
		},
		{
			name: "comment_spoofed_consts",
			content: []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package custody

/*
const CustodyABI = "fari.custody/1"
const CustodyProfile = "go-custody-v1"
const SourceSHA256 = "%s"
*/
`, wantSum, wantSum)),
			wantErr: "missing generated custody contract declaration const CustodyABI",
		},
		{
			name: "function_local_consts_rejected",
			content: []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package custody

func spoof() {
	const CustodyABI = "fari.custody/1"
	const CustodyProfile = "go-custody-v1"
	const SourceSHA256 = "%s"
	_, _, _ = CustodyABI, CustodyProfile, SourceSHA256
}
`, wantSum, wantSum)),
			wantErr: "missing generated custody contract declaration const CustodyABI",
		},
		{
			name: "duplicate_abi_const",
			content: []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package custody

const CustodyABI = "fari.custody/1"
const CustodyABI = "fari.custody/0"
const CustodyProfile = "go-custody-v1"
const SourceSHA256 = %q
`, wantSum, wantSum)),
			wantErr: "duplicate generated custody contract declaration const CustodyABI",
		},
		{
			name: "non_string_literal_abi",
			content: []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package custody

const abiAlias = "fari.custody/1"
const CustodyABI = abiAlias
const CustodyProfile = "go-custody-v1"
const SourceSHA256 = %q
`, wantSum, wantSum)),
			wantErr: "must be a string literal",
		},
		{
			name: "invalid_go_syntax",
			content: []byte(fmt.Sprintf(`// Code generated by faric from Fari source 4. DO NOT EDIT.
// Source SHA256: %s

package custody

const CustodyABI = "fari.custody/1"
func broken( {
`, wantSum)),
			wantErr: "invalid generated go_custody Go source",
		},
	}

	for _, tc := range badOutputs {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(dir, "accord_gen.go"), tc.content, 0600); err != nil {
				t.Fatal(err)
			}
			err := VerifyDigest(target)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("VerifyDigest(%s) = %v, want error containing %q", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestCustodyCompilerInvocationAndFailClosedCheckMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell compiler stub")
	}

	dir, src, validGen, target := setupCustodyFixture(t)
	binDir := t.TempDir()
	faricPath := filepath.Join(binDir, "faric")
	argsLog := filepath.Join(binDir, "args.txt")
	payloadFile := filepath.Join(binDir, "payload.go")

	writeEmitterStub := func(payload []byte) {
		t.Helper()
		if err := os.WriteFile(payloadFile, payload, 0600); err != nil {
			t.Fatal(err)
		}
		script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > %q\nwhile IFS= read -r line; do printf '%%s\\n' \"$line\"; done < %q\n", argsLog, payloadFile)
		if err := os.WriteFile(faricPath, []byte(script), 0755); err != nil {
			t.Fatal(err)
		}
	}
	stderrFile := filepath.Join(binDir, "stderr.txt")
	writeErrorStub := func(stderr string) {
		t.Helper()
		if err := os.WriteFile(stderrFile, []byte(stderr+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		script := fmt.Sprintf("#!/bin/sh\nwhile IFS= read -r line; do printf '%%s\\n' \"$line\"; done < %q >&2\nexit 2\n", stderrFile)
		if err := os.WriteFile(faricPath, []byte(script), 0755); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Missing compiler in check mode MUST fail closed (even with Auto: true).
	t.Setenv("FARIC", "")
	t.Setenv("PATH", "")
	for _, opts := range []Options{{Check: true}, {Auto: true, Check: true}} {
		res, err := SyncTarget(target, opts)
		if err == nil {
			t.Fatalf("SyncTarget(%+v) without compiler unexpectedly succeeded: %+v", opts, res)
		}
		if res.Action == "verified-digest" || res.CompilerUsed {
			t.Fatalf("SyncTarget(%+v) illegally fell back to digest in check mode: %+v", opts, res)
		}
		if opts.Auto && !errors.Is(err, ErrCompilerNotFound) {
			t.Fatalf("SyncTarget(%+v) err = %v, want ErrCompilerNotFound", opts, err)
		}
	}

	// Mixed tree containing both pure Go and go_custody must also fail closed in Auto+Check mode without compiler.
	mixedDir := t.TempDir()
	copyFile(t, filepath.Join("testdata", "trivial", ManifestName), filepath.Join(mixedDir, "trivial."+ManifestName))
	copyFile(t, filepath.Join("testdata", "trivial", "trivial.fari"), filepath.Join(mixedDir, "trivial.fari"))
	copyFile(t, filepath.Join("testdata", "trivial", "trivial_gen.go"), filepath.Join(mixedDir, "trivial_gen.go"))
	copyFile(t, filepath.Join(dir, ManifestName), filepath.Join(mixedDir, "custody."+ManifestName))
	copyFile(t, filepath.Join(dir, "accord.fari"), filepath.Join(mixedDir, "accord.fari"))
	copyFile(t, filepath.Join(dir, "accord_gen.go"), filepath.Join(mixedDir, "accord_gen.go"))
	if _, err := SyncTree([]string{mixedDir}, Options{Auto: true, Check: true}); !errors.Is(err, ErrCompilerNotFound) {
		t.Fatalf("SyncTree(mixed, Auto+Check) without compiler = %v, want ErrCompilerNotFound", err)
	}

	// Non-check Auto mode without compiler still verifies committed digest + ABI contract (for offline builds).
	var autoLog bytes.Buffer
	res, err := SyncTarget(target, Options{Auto: true, Out: &autoLog})
	if err != nil || res.Action != "verified-digest" || res.CompilerUsed {
		t.Fatalf("SyncTarget(Auto, !Check) without compiler = (%+v, %v), want verified-digest", res, err)
	}
	if !strings.Contains(autoLog.String(), "(custody (go_custody))") && !strings.Contains(autoLog.String(), "-> custody (go_custody))") {
		t.Fatalf("unexpected go_custody log output: %q", autoLog.String())
	}

	// 2. Old compiler lacking -custody flag MUST fail closed in check mode (even with Auto: true)
	// and for any explicit compiler, while preserving non-check Auto PATH fallback.
	t.Setenv("PATH", binDir)
	writeErrorStub("flag provided but not defined: -custody\nUsage of faric go:")
	for _, opts := range []Options{
		{Check: true},
		{Auto: true, Check: true},
		{Auto: true, Faric: faricPath},
		{Check: true, Faric: faricPath},
	} {
		if res, err := SyncTarget(target, opts); !errors.Is(err, errCustodyUnavailable) {
			t.Fatalf("SyncTarget(%+v) with old compiler = (%+v, %v), want errCustodyUnavailable", opts, res, err)
		}
	}
	// Explicit FARIC env var must also fail closed even in non-check Auto mode.
	t.Setenv("FARIC", faricPath)
	if res, err := SyncTarget(target, Options{Auto: true}); !errors.Is(err, errCustodyUnavailable) {
		t.Fatalf("SyncTarget(Auto, FARIC=old) = (%+v, %v), want errCustodyUnavailable", res, err)
	}
	t.Setenv("FARIC", "")
	if res, err := SyncTarget(target, Options{Auto: true}); err != nil || res.Action != "verified-digest" {
		t.Fatalf("SyncTarget(Auto, !Check, old PATH compiler) = (%+v, %v), want verified-digest", res, err)
	}

	// Source diagnostic from PATH compiler must never fall back even in non-check Auto mode.
	writeErrorStub("F4-LINEAR secret handle dropped")
	if _, err := SyncTarget(target, Options{Auto: true}); err == nil || !strings.Contains(err.Error(), "F4-LINEAR") {
		t.Fatalf("SyncTarget(Auto) hid compiler diagnostic: %v", err)
	}

	// 3. Valid compiler invocation checks exact CLI args (`faric go -custody -package custody <src>`).
	writeEmitterStub(validGen)
	var checkLog bytes.Buffer
	res, err = SyncTarget(target, Options{Faric: faricPath, Check: true, Out: &checkLog})
	if err != nil || res.Action != "verified" || !res.CompilerUsed {
		t.Fatalf("SyncTarget(Check, valid compiler) = (%+v, %v), want verified with compiler", res, err)
	}
	if !strings.Contains(checkLog.String(), "-> custody (go_custody))") {
		t.Fatalf("unexpected verified log line: %q", checkLog.String())
	}
	rawArgs, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	gotArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	wantArgs := []string{"go", "-custody", "-package", "custody", target.SourcePath}
	if len(gotArgs) != len(wantArgs) {
		t.Fatalf("faric args = %q, want %q", gotArgs, wantArgs)
	}
	for i := range wantArgs {
		if gotArgs[i] != wantArgs[i] {
			t.Fatalf("faric arg[%d] = %q, want %q (all=%q)", i, gotArgs[i], wantArgs[i], gotArgs)
		}
	}

	// 4. Stale ABI emitted by compiler fails closed even if disk also holds the stale ABI.
	staleGen := sampleCustodyGenerated("custody", src, "fari.custody/0", CustodyProfile, "")
	writeEmitterStub(staleGen)
	if err := os.WriteFile(target.OutputPath, staleGen, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := SyncTarget(target, Options{Faric: faricPath, Check: true}); err == nil || !strings.Contains(err.Error(), "CustodyABI") {
		t.Fatalf("SyncTarget(Check) accepted stale ABI from compiler: %v", err)
	}

	// 5. State-visibility boundary & interruption recovery:
	// Restore valid committed file; a failed/stale generation must leave the on-disk file intact
	// and leave no faribuild-*.tmp files behind, then recovery produces one consistent verified output.
	if err := os.WriteFile(target.OutputPath, validGen, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := SyncTarget(target, Options{Faric: faricPath}); err == nil || !strings.Contains(err.Error(), "CustodyABI") {
		t.Fatalf("SyncTarget(generate) accepted stale ABI: %v", err)
	}
	afterFail, err := os.ReadFile(target.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterFail, validGen) {
		t.Fatal("failed go_custody generation mutated committed output file")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "faribuild-") {
			t.Fatalf("leftover temp file after failed generation: %s", e.Name())
		}
	}

	// Mutate source, fail check mode, then recover cleanly via generate + check.
	updatedSrc := append(bytes.Clone(src), []byte("\n# updated custody policy\n")...)
	if err := os.WriteFile(target.SourcePath, updatedSrc, 0600); err != nil {
		t.Fatal(err)
	}
	updatedGen := sampleCustodyGenerated("custody", updatedSrc, CustodyABI, CustodyProfile, "")
	writeEmitterStub(updatedGen)
	if _, err := SyncTarget(target, Options{Faric: faricPath, Check: true}); err == nil || !strings.Contains(err.Error(), "out of date") {
		t.Fatalf("SyncTarget(Check) accepted stale on-disk file after source edit: %v", err)
	}
	res, err = SyncTarget(target, Options{Faric: faricPath})
	if err != nil || res.Action != "generated" || !res.CompilerUsed {
		t.Fatalf("SyncTarget(recovery generate) = (%+v, %v), want generated", res, err)
	}
	res, err = SyncTarget(target, Options{Faric: faricPath, Check: true})
	if err != nil || res.Action != "verified" || !res.CompilerUsed {
		t.Fatalf("SyncTarget(recovery check) = (%+v, %v), want verified", res, err)
	}
}

func TestCustodyProgramWithNativeCompiler(t *testing.T) {
	faric, err := ResolveCompiler("", true)
	if errors.Is(err, ErrCompilerNotFound) {
		t.Skip("faric unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}

	tmp := t.TempDir()
	src := `fari 4

export refrain shareClose<S: Scope>(
    lease: ShareLease<S>
) -> CleanReceipt ! {commit<S>}
    return closeLease(lease)
end
`
	if err := os.WriteFile(filepath.Join(tmp, "accord.fari"), []byte(src), 0600); err != nil {
		t.Fatal(err)
	}
	manifest := `{"package":"custody","programs":[{"source":"accord.fari","target":"go_custody","abi":"fari.custody/1","output":"accord_gen.go"}]}`
	if err := os.WriteFile(filepath.Join(tmp, ManifestName), []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}

	results, err := SyncTree([]string{tmp}, Options{Faric: faric})
	if errors.Is(err, errCustodyUnavailable) && strings.TrimSpace(os.Getenv("FARIC")) == "" {
		t.Skip("installed PATH faric lacks go -custody")
	}
	if err != nil {
		t.Fatalf("SyncTree(go_custody) with native compiler failed: %v", err)
	}
	if len(results) != 1 || results[0].Action != "generated" || !results[0].CompilerUsed {
		t.Fatalf("unexpected generation result: %+v", results)
	}

	results2, err := SyncTree([]string{tmp}, Options{Faric: faric, Check: true})
	if err != nil {
		t.Fatalf("SyncTree(go_custody, Check) failed: %v", err)
	}
	if len(results2) != 1 || results2[0].Action != "verified" || !results2[0].CompilerUsed {
		t.Fatalf("unexpected check result: %+v", results2)
	}

	if err := os.WriteFile(filepath.Join(tmp, "go.mod"), []byte("module example.com/custodycheck\n\ngo 1.21\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "build", ".")
	cmd.Dir = tmp
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated go_custody package failed go build: %v\n%s", err, out)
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
