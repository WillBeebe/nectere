package depcheck

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSemverRangeMatchesGoExtensionRules(t *testing.T) {
	cases := []struct {
		ver  string
		expr string
		want bool
	}{
		{"v2.2.0", ">=1.29.0 <3.0.0", true},
		{"2.1.0-alpha.0", ">=1.29.0 <3.0.0", true},
		{"v1.28.9", ">=1.29.0 <3.0.0", false},
		{"3.0.0", ">=1.29.0 <3.0.0", false},
		{"v3.8.0", "[3.7.0, 4.0.0)", true},
		{"v4.0.0", "[3.7.0, 4.0.0)", false},
		{"v3.7.0-rc.1", ">=3.7.0 <4.0.0", false},
	}
	for _, tc := range cases {
		got, err := CheckSemverRange(tc.ver, tc.expr)
		if err != nil {
			t.Fatalf("CheckSemverRange(%q, %q) err: %v", tc.ver, tc.expr, err)
		}
		if got != tc.want {
			t.Errorf("CheckSemverRange(%q, %q) = %v, want %v", tc.ver, tc.expr, got, tc.want)
		}
	}
}

func TestParsePseudoVersion(t *testing.T) {
	pv, ok := ParsePseudoVersion("v0.0.0-20261223010157-3c7ceace12a8")
	if !ok || pv.Revision != "3c7ceace12a8" || pv.Timestamp != "20261223010157" {
		t.Fatalf("unexpected v0.0.0 pseudo-version parse: ok=%v pv=%+v", ok, pv)
	}
	pv2, ok2 := ParsePseudoVersion("v0.1.1-0.20261218054245-8ce383d3c4ea")
	if !ok2 || pv2.Revision != "8ce383d3c4ea" || pv2.BaseVersion != "v0.1.1" {
		t.Fatalf("unexpected v0.1.1-0 pseudo-version parse: ok=%v pv=%+v", ok2, pv2)
	}
	pv3, ok3 := ParsePseudoVersion("v1.2.3-pre.0.20261218054245-abcdef012345")
	if !ok3 || pv3.Prerelease != "pre" || pv3.Revision != "abcdef012345" {
		t.Fatalf("unexpected prerelease pseudo-version parse: ok=%v pv=%+v", ok3, pv3)
	}
	if _, ok4 := ParsePseudoVersion("v1.2.0"); ok4 {
		t.Fatal("tagged release v1.2.0 must not parse as pseudo-version")
	}
}

func TestParseGoModRequiresAndReplaces(t *testing.T) {
	sample := `module github.com/WillBeebe/nectere/v2

go 1.26.0

require (
	github.com/WillBeebe/nexum/v3 v3.8.0
	github.com/WillBeebe/comlink v1.6.0
	github.com/WillBeebe/nectere v1.29.0 // indirect
)

replace github.com/WillBeebe/nexum/v3 => ../nexum
`
	got := ParseGoMod(sample)
	if got.Module != RootModulePath || got.GoVersion != "1.26.0" {
		t.Fatalf("unexpected header: %+v", got)
	}
	if got.DirectRequires[NexumModulePath] != "v3.8.0" {
		t.Fatalf("missing direct nexum/v3: %+v", got.DirectRequires)
	}
	if got.IndirectRequires["github.com/WillBeebe/nectere"] != "v1.29.0" {
		t.Fatalf("missing indirect nectere: %+v", got.IndirectRequires)
	}
	if len(got.Replacements) != 1 || got.Replacements[0].NewPath != "../nexum" {
		t.Fatalf("unexpected replacements: %+v", got.Replacements)
	}
}

func TestParseGoListAndDiffDetectsReplacements(t *testing.T) {
	baseText := `github.com/WillBeebe/nectere/v2
github.com/WillBeebe/nexum/v3 v3.7.0
github.com/WillBeebe/oldmod v0.1.0
`
	headText := `github.com/WillBeebe/nectere/v2
github.com/WillBeebe/nexum/v3 v3.8.0 => ../nexum
github.com/WillBeebe/newmod v0.2.0
`
	baseMap, err := ParseGoListMAll(baseText, RootModulePath)
	if err != nil {
		t.Fatalf("ParseGoListMAll(base): %v", err)
	}
	headMap, err := ParseGoListMAll(headText, RootModulePath)
	if err != nil {
		t.Fatalf("ParseGoListMAll(head): %v", err)
	}
	diff := DiffModuleMaps(baseMap, headMap)
	if len(diff.Added) != 1 || diff.Added[0].Path != "github.com/WillBeebe/newmod" {
		t.Fatalf("unexpected added: %+v", diff.Added)
	}
	if len(diff.Removed) != 1 || diff.Removed[0].Path != "github.com/WillBeebe/oldmod" {
		t.Fatalf("unexpected removed: %+v", diff.Removed)
	}
	if len(diff.Changed) != 1 || diff.Changed[0].Module != NexumModulePath {
		t.Fatalf("unexpected changed: %+v", diff.Changed)
	}
	if diff.ReplacementCount != 1 {
		t.Fatalf("ReplacementCount = %d, want 1", diff.ReplacementCount)
	}
}

func TestFariReleaseScopeAndApprovalsGate(t *testing.T) {
	tmp := t.TempDir()
	_ = os.WriteFile(filepath.Join(tmp, ".runtime_version"), []byte("2.2.0\n"), 0o644)
	_ = os.MkdirAll(filepath.Join(tmp, "internal", "activeconv"), 0o755)
	_ = os.WriteFile(filepath.Join(tmp, "internal", "activeconv", "env.go"),
		[]byte("package activeconv\nvar BinaryVersion = \"2.2.0\"\n"), 0o644)

	preflight := ReadNectereVersions(tmp, false, "compat")
	if preflight.ReleaseScope != "v2_preflight" || !preflight.IsStableV2Plus {
		t.Fatalf("expected v2_preflight for non-tag compat, got %+v", preflight)
	}
	if app := Check20Approvals(tmp, ModeStatic, preflight, true); !app.OK || app.GateRuling != "grant" {
		t.Fatalf("static mode must allow without approval doc, got %+v", app)
	}

	tagged := ReadNectereVersions(tmp, true, "compat")
	if tagged.ReleaseScope != "v2_release" {
		t.Fatalf("expected v2_release on tag, got %+v", tagged)
	}
	denied := Check20Approvals(tmp, ModeOffline, tagged, true)
	if denied.OK || denied.GateRuling != "deny" {
		t.Fatalf("expected deny for unapproved stable v2+ release tag, got %+v", denied)
	}

	_ = os.MkdirAll(filepath.Join(tmp, "docs"), 0o755)
	_ = os.WriteFile(filepath.Join(tmp, "docs", "2.0-approvals.md"), []byte("# 2.0 Approvals\nStatus: Approved\n"), 0o644)
	approved := Check20Approvals(tmp, ModeCleanCache, tagged, true)
	if !approved.OK || approved.GateRuling != "grant" || approved.ApprovalDoc != "docs/2.0-approvals.md" {
		t.Fatalf("expected grant once approval doc exists, got %+v", approved)
	}
}

func TestScheduleDriftDetection(t *testing.T) {
	rootMod := ParseGoMod(`module github.com/WillBeebe/nectere/v2
require github.com/WillBeebe/comlink v1.6.0
`)
	tuiMod := ParseGoMod(`module github.com/WillBeebe/nectere/claude/tui
require github.com/WillBeebe/nexum/v3 v3.8.0
`)
	rows := []ScheduleRow{
		{Module: "github.com/WillBeebe/comlink", PinnedVersion: "v1.5.0", Kind: "tag", Revision: "v1.5.0"},
		{Module: "github.com/WillBeebe/stale", PinnedVersion: "v0.1.0", Kind: "tag", Revision: "v0.1.0"},
	}
	res := CheckScheduleAlignment(rootMod, tuiMod, rows)
	if res.OK {
		t.Fatal("expected schedule alignment failure on version drift, stale row, and TUI sibling import")
	}
	joined := strings.Join(res.Errors, "\n")
	for _, want := range []string{"isolated", "version drift", "stale row"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing %q in errors:\n%s", want, joined)
		}
	}
}

func TestLiveRepoScheduleAndExtensionsStatic(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := DiscoverRepoRoot(wd)
	outDir := t.TempDir()
	report, err := Run(Options{
		RepoRoot: repoRoot,
		Mode:     ModeStatic,
		OutDir:   outDir,
	})
	if err != nil {
		t.Fatalf("depcheck.Run(static) error: %v", err)
	}
	if !report.OK || !report.Schedule.OK || !report.Extensions.OK || !report.SDKClosure.OK {
		t.Fatalf("live repo static check failed: %+v errors=%v", report, report.Errors)
	}
	if report.SDKClosure.Module != SDKModulePath || len(report.SDKClosure.ExternalModules) != 0 || len(report.SDKClosure.HostInternalImports) != 0 {
		t.Fatalf("unexpected live repo SDKClosure: %+v", report.SDKClosure)
	}
	if report.SDKModule.Module != SDKModulePath || report.SDKModule.Dir != "sdk" {
		t.Fatalf("unexpected live repo SDKModule summary: %+v", report.SDKModule)
	}
	if report.ExtCompatModule.Module != ExtCompatModulePath || report.ExtCompatModule.Dir != "integration/extcompat" {
		t.Fatalf("unexpected live repo ExtCompatModule summary: %+v", report.ExtCompatModule)
	}
	written, err := os.ReadFile(filepath.Join(outDir, "dependencies-report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if title, _, _ := strings.Cut(string(written), "\n"); !strings.Contains(title, "PASS") {
		t.Fatalf("a passing check wrote the title %q", title)
	}
}

func TestExtensionFixtureAndArtifactSHA256SUMS(t *testing.T) {
	tmp := t.TempDir()
	_ = os.MkdirAll(filepath.Join(tmp, "extensions", "objects"), 0o755)
	manifestObj := map[string]any{
		"schema":   1,
		"name":     "demo-ext",
		"version":  "1.2.0",
		"revision": "c03d2f938b61abcdef",
		"nectere":  map[string]string{"min": "1.29.0", "max_exclusive": "3.0.0"},
		"nexum":    map[string]string{"min": "3.7.0", "max_exclusive": "4.0.0"},
	}
	objBytes, _ := json.Marshal(manifestObj)
	objSHA := sha256HexString(objBytes)
	_ = os.WriteFile(filepath.Join(tmp, "extensions", "objects", objSHA), objBytes, 0o644)

	idxObj := ExtensionIndex{
		Schema:   1,
		Sequence: 1,
		Packages: []ExtensionLockPkg{{Name: "demo-ext", Version: "1.2.0", ManifestSHA256: objSHA}},
	}
	idxBytes, _ := json.Marshal(idxObj)
	_ = os.WriteFile(filepath.Join(tmp, "extensions", "index.json"), idxBytes, 0o644)

	lockObj := ExtensionLock{
		IndexSHA256: sha256HexString(idxBytes),
		Packages:    idxObj.Packages,
	}
	lockBytes, _ := json.Marshal(lockObj)
	_ = os.WriteFile(filepath.Join(tmp, "extensions.lock.json"), lockBytes, 0o644)

	rootMod := ParseGoMod(`module github.com/WillBeebe/nectere/v2
require (
	github.com/WillBeebe/nexum/v3 v3.8.0
	github.com/WillBeebe/nectere-extensions v1.2.0
)`)
	extRes := CheckExtensions(tmp, rootMod, "2.2.0")
	if !extRes.OK || extRes.Packages != 1 {
		t.Fatalf("expected extension fixture pass, got %+v", extRes)
	}

	outDir := filepath.Join(tmp, "artifacts")
	rep := Report{
		SchemaVersion: "nectere.dependencies_manifest/v1",
		Mode:          ModeStatic,
		OK:            true,
		Extensions:    extRes,
		RootModule:    ModuleVerifySummary{RawListOutput: "github.com/WillBeebe/nectere/v2\n"},
		TUIModule:     ModuleVerifySummary{RawListOutput: "github.com/WillBeebe/nectere/claude/tui\n"},
	}
	if err := WriteArtifacts(outDir, rep); err != nil {
		t.Fatalf("WriteArtifacts: %v", err)
	}
	sumsRaw, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS"))
	if err != nil {
		t.Fatalf("read SHA256SUMS: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(sumsRaw)), "\n") {
		parts := strings.SplitN(line, "  ", 2)
		if len(parts) != 2 {
			t.Fatalf("malformed SHA256SUMS line %q", line)
		}
		b, err := os.ReadFile(filepath.Join(outDir, parts[1]))
		if err != nil {
			t.Fatalf("missing artifact %s", parts[1])
		}
		if sha256HexString(b) != parts[0] {
			t.Fatalf("checksum mismatch for %s", parts[1])
		}
	}
}

func sha256HexString(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestDefaultTestSuitesIncludesSDK(t *testing.T) {
	wantSuites := map[string]string{
		"sdk":       "sdk",
		"extcompat": "integration/extcompat",
	}
	found := map[string]bool{}
	for _, spec := range DefaultTestSuites() {
		wantDir, ok := wantSuites[spec.Name]
		if !ok {
			continue
		}
		found[spec.Name] = true
		if spec.Dir != wantDir {
			t.Fatalf("%s suite Dir = %q, want %q", spec.Name, spec.Dir, wantDir)
		}
		got := strings.Join(spec.Args, " ")
		want := "test -mod=readonly -count=1 ./..."
		if got != want {
			t.Fatalf("%s suite Args = %q, want %q", spec.Name, got, want)
		}
	}
	for name := range wantSuites {
		if !found[name] {
			t.Fatalf("DefaultTestSuites missing %s module suite", name)
		}
	}
}

func TestLiveRepoOfflineDryRunIncludesSDK(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := DiscoverRepoRoot(wd)
	report, err := Run(Options{
		RepoRoot: repoRoot,
		Mode:     ModeOffline,
		DryRun:   true,
	})
	if err != nil {
		t.Fatalf("depcheck.Run(offline, dry_run) error: %v", err)
	}
	if !report.OK {
		t.Fatalf("depcheck.Run(offline, dry_run) not OK: errors=%v", report.Errors)
	}
	var sawSDK, sawExtCompat bool
	for _, sr := range report.Suites {
		if sr.Name == "sdk" && sr.Dir == "sdk" && sr.Status == "dry_run" {
			sawSDK = true
		}
		if sr.Name == "extcompat" && sr.Dir == "integration/extcompat" && sr.Status == "dry_run" {
			sawExtCompat = true
		}
	}
	if !sawSDK || !sawExtCompat {
		t.Fatalf("expected dry_run sdk and extcompat suites in report.Suites, got %+v", report.Suites)
	}
}

func TestSDKModuleIsolation_StaticAndClosure(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := DiscoverRepoRoot(wd)
	sdkModRaw, err := os.ReadFile(filepath.Join(repoRoot, "sdk", "go.mod"))
	if err != nil {
		t.Fatalf("read live sdk/go.mod: %v", err)
	}
	liveRes := CheckSDKModule(repoRoot, ParseGoMod(string(sdkModRaw)))
	if !liveRes.OK || len(liveRes.ExternalModules) != 0 || len(liveRes.HostInternalImports) != 0 {
		t.Fatalf("live CheckSDKModule failed: %+v", liveRes)
	}
	if closureErrs := VerifySDKClosure(repoRoot, os.Environ(), &liveRes); len(closureErrs) != 0 || !liveRes.OK || !liveRes.CheckedClosure {
		t.Fatalf("live VerifySDKClosure failed: errs=%v res=%+v", closureErrs, liveRes)
	}

	// Negative static checks: require/replace in sdk/go.mod and host-internal/external imports in sdk/*.go.
	badRepo := t.TempDir()
	_ = os.MkdirAll(filepath.Join(badRepo, "sdk", "exthelper"), 0o755)
	_ = os.WriteFile(filepath.Join(badRepo, "sdk", "exthelper", "bad.go"), []byte(`package exthelper

import (
	_ "github.com/WillBeebe/nectere/v2/internal/activeconv"
	_ "github.com/example/ext"
)
`), 0o644)
	badMod := ParseGoMod(`module github.com/WillBeebe/nectere/sdk

go 1.26.0

require github.com/example/mod v0.1.0

replace github.com/example/mod => ../mod
`)
	badRes := CheckSDKModule(badRepo, badMod)
	if badRes.OK {
		t.Fatalf("expected CheckSDKModule failure for impure sdk fixture, got OK")
	}
	joinedErrs := strings.Join(badRes.Errors, "\n")
	for _, want := range []string{
		"replace directives",
		"github.com/example/mod",
		"github.com/WillBeebe/nectere/v2/internal/activeconv",
		"github.com/example/ext",
	} {
		if !strings.Contains(joinedErrs, want) {
			t.Errorf("missing %q in CheckSDKModule errors:\n%s", want, joinedErrs)
		}
	}
	if len(badRes.HostInternalImports) != 1 || badRes.HostInternalImports[0] != "github.com/WillBeebe/nectere/v2/internal/activeconv" {
		t.Fatalf("unexpected HostInternalImports: %v", badRes.HostInternalImports)
	}
	if len(badRes.ExternalModules) != 2 {
		t.Fatalf("unexpected ExternalModules: %v", badRes.ExternalModules)
	}

	// Negative closure check: simulated `go list` output containing non-SDK / host-internal packages.
	closureRes := SDKClosureCheckResult{OK: true, Module: SDKModulePath}
	validateSDKClosureOutput(strings.Join([]string{
		"github.com/WillBeebe/nectere/sdk/exthelper",
		"github.com/WillBeebe/nectere/sdk/exthelper [github.com/WillBeebe/nectere/sdk/exthelper.test]",
		"github.com/WillBeebe/nectere/v2/internal/execauth",
		"github.com/WillBeebe/nectere-extensions/helpers",
		"gopkg.in/yaml.v3",
	}, "\n"), &closureRes)
	closureRes.finalize()
	if closureRes.OK {
		t.Fatal("expected validateSDKClosureOutput to fail on host-internal and external packages")
	}
	if len(closureRes.HostInternalImports) != 2 || len(closureRes.ExternalModules) != 1 {
		t.Fatalf("unexpected closure classification: host=%v ext=%v", closureRes.HostInternalImports, closureRes.ExternalModules)
	}
}

func TestExtCompatAndRootBoundary(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := DiscoverRepoRoot(wd)
	rootRaw, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		t.Fatalf("read live go.mod: %v", err)
	}
	extCompatRaw, err := os.ReadFile(filepath.Join(repoRoot, "integration", "extcompat", "go.mod"))
	if err != nil {
		t.Fatalf("read live integration/extcompat/go.mod: %v", err)
	}
	if errs := CheckExtCompatModule(ParseGoMod(string(rootRaw)), ParseGoMod(string(extCompatRaw))); len(errs) != 0 {
		t.Fatalf("live CheckExtCompatModule failed: %v", errs)
	}

	badRoot := ParseGoMod(`module github.com/WillBeebe/nectere/v2
require github.com/WillBeebe/nectere-extensions v1.4.0 // indirect
`)
	badExtCompat := ParseGoMod(`module github.com/example/wrong
replace github.com/WillBeebe/nectere/v2 => ../..
`)
	errs := CheckExtCompatModule(badRoot, badExtCompat)
	joined := strings.Join(errs, "\n")
	for _, want := range []string{
		"must not require github.com/WillBeebe/nectere-extensions",
		"integration/extcompat/go.mod module =",
		"replace directives",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing %q in CheckExtCompatModule errors:\n%s", want, joined)
		}
	}
}

func TestRootModuleExcludesAdaConversationAndVoiceBoundary(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := DiscoverRepoRoot(wd)
	rootRaw, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		t.Fatalf("read live go.mod: %v", err)
	}
	rootMod := ParseGoMod(string(rootRaw))

	if rootMod.Module != RootModulePath {
		t.Fatalf("root go.mod module = %q, want %q", rootMod.Module, RootModulePath)
	}
	if len(rootMod.Replacements) != 0 {
		t.Fatalf("root go.mod must not contain replace directives, found %d", len(rootMod.Replacements))
	}
	for _, forbidden := range []string{
		"github.com/WillBeebe/ada-conversation",
		"github.com/WillBeebe/ada",
		"github.com/WillBeebe/nectere/voice",
		"github.com/WillBeebe/nectere/v2/voice",
	} {
		if ver, ok := rootMod.AllRequires[forbidden]; ok {
			t.Errorf("root go.mod must not require %s (found %s)", forbidden, ver)
		}
	}

	// Negative fixture: ParseGoMod must surface both direct and indirect forbidden requirements.
	badRoot := ParseGoMod(`module github.com/WillBeebe/nectere/v2
require (
	github.com/WillBeebe/ada-conversation v0.2.1
	github.com/WillBeebe/ada v0.1.0 // indirect
)`)
	for _, forbidden := range []string{"github.com/WillBeebe/ada-conversation", "github.com/WillBeebe/ada"} {
		if _, ok := badRoot.AllRequires[forbidden]; !ok {
			t.Errorf("negative fixture failed to record %s in AllRequires", forbidden)
		}
	}

	voiceRaw, err := os.ReadFile(filepath.Join(repoRoot, "voice", "go.mod"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if _, gitErr := os.Stat(filepath.Join(repoRoot, ".git")); errors.Is(gitErr, os.ErrNotExist) {
				t.Log("nested voice/ module absent from exported root module archive (no .git); verified root go.mod boundary")
				return
			}
		}
		t.Fatalf("read live voice/go.mod: %v", err)
	}
	voiceMod := ParseGoMod(string(voiceRaw))
	if voiceMod.Module != "github.com/WillBeebe/nectere/voice" {
		t.Fatalf("voice/go.mod module = %q, want %q", voiceMod.Module, "github.com/WillBeebe/nectere/voice")
	}
	if len(voiceMod.Replacements) != 0 {
		t.Fatalf("voice/go.mod must not contain replace directives, found %d", len(voiceMod.Replacements))
	}
	if _, ok := voiceMod.DirectRequires["github.com/WillBeebe/ada-conversation"]; !ok {
		t.Fatalf("voice/go.mod must require github.com/WillBeebe/ada-conversation directly")
	}
}
