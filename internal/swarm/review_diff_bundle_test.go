package swarm

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func runReviewBundleTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git -C %s %v failed: %v\n%s", dir, args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func initReviewBundleTestGitRepo(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, dir, "init", "-b", "main")
	runReviewBundleTestGit(t, dir, "config", "user.name", "Test User")
	runReviewBundleTestGit(t, dir, "config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, dir, "add", "README.md")
	runReviewBundleTestGit(t, dir, "commit", "-m", "init")
	return runReviewBundleTestGit(t, dir, "rev-parse", "HEAD")
}

func TestBuildReviewDiffBundle_SingleRepoWorkingTreeAndUntracked(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	initReviewBundleTestGitRepo(t, repo)

	if err := os.WriteFile(filepath.Join(repo, "a.go"), []byte("package main\nfunc A() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "other.go"), []byte("package main\nfunc Other() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, repo, "add", "a.go", "other.go")
	runReviewBundleTestGit(t, repo, "commit", "-m", "add files")
	baseSHA := runReviewBundleTestGit(t, repo, "rev-parse", "HEAD")

	// Leave owned changes uncommitted + untracked, alongside unowned dirty files.
	if err := os.WriteFile(filepath.Join(repo, "a.go"), []byte("package main\n// edited a\nfunc A() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "new_owned.go"), []byte("package main\nfunc NewOwned() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "other.go"), []byte("package main\n// unowned sibling edit\nfunc Other() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "untracked_other.go"), []byte("package main\n// unowned untracked\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	req := ReviewDiffBundleRequest{
		WorkspaceRoot: repo,
		OwnedPaths:    []string{"a.go", "new_owned.go"},
	}
	b1, err := BuildReviewDiffBundle(context.Background(), req)
	if err != nil {
		t.Fatalf("BuildReviewDiffBundle: %v", err)
	}
	if b1.Unavailable != "" {
		t.Fatalf("unexpected Unavailable: %q", b1.Unavailable)
	}
	if b1.BaseRef != baseSHA {
		t.Fatalf("BaseRef = %q, want %q", b1.BaseRef, baseSHA)
	}
	if len(b1.SHA256) != 64 {
		t.Fatalf("SHA256 length = %d (%q), want 64 hex chars", len(b1.SHA256), b1.SHA256)
	}
	if !strings.Contains(b1.StatusShort, "a.go") || !strings.Contains(b1.StatusShort, "new_owned.go") {
		t.Fatalf("StatusShort missing owned files:\n%s", b1.StatusShort)
	}
	if strings.Contains(b1.StatusShort, "other.go") {
		t.Fatalf("StatusShort leaked unowned file:\n%s", b1.StatusShort)
	}
	if !strings.Contains(b1.DiffStat, "a.go") || strings.Contains(b1.DiffStat, "other.go") {
		t.Fatalf("DiffStat scope mismatch:\n%s", b1.DiffStat)
	}
	if !strings.Contains(b1.Patch, "+// edited a") || !strings.Contains(b1.Patch, "new_owned.go") || !strings.Contains(b1.Patch, "func NewOwned()") {
		t.Fatalf("Patch missing owned tracked/untracked diff:\n%s", b1.Patch)
	}
	if strings.Contains(b1.Patch, "unowned sibling edit") || strings.Contains(b1.Patch, "untracked_other") {
		t.Fatalf("Patch leaked unowned changes:\n%s", b1.Patch)
	}

	b2, err := BuildReviewDiffBundle(context.Background(), req)
	if err != nil {
		t.Fatalf("second BuildReviewDiffBundle: %v", err)
	}
	if b1.SHA256 != b2.SHA256 {
		t.Fatalf("SHA256 not deterministic: %q vs %q", b1.SHA256, b2.SHA256)
	}

	wakeLine := b1.CompactWakeLine()
	if !strings.HasPrefix(wakeLine, "diff_bundle[sha256="+b1.SHA256[:12]) {
		t.Fatalf("CompactWakeLine = %q, expected prefix sha256=%s", wakeLine, b1.SHA256[:12])
	}
	promptSection := b1.FormatPromptSection()
	for _, want := range []string{
		"## Read-Only Diff Bundle (Bounded)",
		"- Bundle SHA-256: `" + b1.SHA256 + "`",
		"### git status --short",
		"### git diff --stat",
		"### Bounded Patch",
		"+// edited a",
	} {
		if !strings.Contains(promptSection, want) {
			t.Fatalf("FormatPromptSection missing %q:\n%s", want, promptSection)
		}
	}
}

func TestBuildReviewDiffBundle_ExplicitBaseHeadRefsAndMissingBase(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	baseSHA := initReviewBundleTestGitRepo(t, repo)

	if err := os.WriteFile(filepath.Join(repo, "f.go"), []byte("package main\nconst V = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, repo, "add", "f.go")
	runReviewBundleTestGit(t, repo, "commit", "-m", "v1")

	if err := os.WriteFile(filepath.Join(repo, "f.go"), []byte("package main\nconst V = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, repo, "add", "f.go")
	runReviewBundleTestGit(t, repo, "commit", "-m", "v2")
	headSHA := runReviewBundleTestGit(t, repo, "rev-parse", "HEAD")
	_ = baseSHA
	baseRef := runReviewBundleTestGit(t, repo, "rev-parse", "HEAD~2")
	if baseRef != baseSHA {
		t.Fatalf("HEAD~2 = %q, want %q", baseRef, baseSHA)
	}

	// Dirty working tree file should NOT leak when inspecting explicit BaseRef..HeadRef.
	if err := os.WriteFile(filepath.Join(repo, "scratch_untracked.go"), []byte("scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	bundle, err := BuildReviewDiffBundle(context.Background(), ReviewDiffBundleRequest{
		WorkspaceRoot: repo,
		BaseRef:       baseSHA,
		HeadRef:       headSHA,
		OwnedPaths:    []string{"f.go", "scratch_untracked.go"},
	})
	if err != nil {
		t.Fatalf("BuildReviewDiffBundle: %v", err)
	}
	if bundle.Unavailable != "" {
		t.Fatalf("unexpected Unavailable: %q", bundle.Unavailable)
	}
	if bundle.BaseRef != baseSHA || bundle.HeadRef != headSHA {
		t.Fatalf("refs = (%q, %q), want (%q, %q)", bundle.BaseRef, bundle.HeadRef, baseSHA, headSHA)
	}
	if !strings.Contains(bundle.Patch, "+const V = 2") {
		t.Fatalf("expected committed cumulative patch:\n%s", bundle.Patch)
	}
	if strings.Contains(bundle.Patch, "scratch_untracked") {
		t.Fatalf("untracked working-tree file should not appear in committed range patch:\n%s", bundle.Patch)
	}

	missingBase := strings.Repeat("deadbeef", 5)
	unavail, err := BuildReviewDiffBundle(context.Background(), ReviewDiffBundleRequest{
		WorkspaceRoot: repo,
		BaseRef:       missingBase,
		OwnedPaths:    []string{"f.go"},
	})
	if err != nil {
		t.Fatalf("BuildReviewDiffBundle(missingBase): %v", err)
	}
	if unavail.Unavailable == "" || !strings.Contains(unavail.Unavailable, missingBase) {
		t.Fatalf("expected Unavailable mentioning %q, got %q", missingBase, unavail.Unavailable)
	}
	if len(unavail.SHA256) != 64 {
		t.Fatalf("expected valid SHA256 even when unavailable, got %q", unavail.SHA256)
	}
	if !strings.Contains(unavail.CompactWakeLine(), "unavailable=") {
		t.Fatalf("CompactWakeLine should report unavailable: %q", unavail.CompactWakeLine())
	}
}

func TestBuildReviewDiffBundle_MultiRepoParentAndExplicitTargets(t *testing.T) {
	parent := t.TempDir()
	alpha := filepath.Join(parent, "alpha")
	beta := filepath.Join(parent, "beta")
	alphaBase := initReviewBundleTestGitRepo(t, alpha)
	betaBase := initReviewBundleTestGitRepo(t, beta)

	if err := os.MkdirAll(filepath.Join(alpha, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(alpha, "pkg", "alpha.go"), []byte("package pkg\nconst Alpha = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, alpha, "add", "pkg/alpha.go")
	runReviewBundleTestGit(t, alpha, "commit", "-m", "alpha base")
	alphaBase = runReviewBundleTestGit(t, alpha, "rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(alpha, "pkg", "alpha.go"), []byte("package pkg\nconst Alpha = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(filepath.Join(beta, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(beta, "pkg", "beta.go"), []byte("package pkg\nconst Beta = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runReviewBundleTestGit(t, beta, "add", "pkg/beta.go")
	runReviewBundleTestGit(t, beta, "commit", "-m", "beta base")
	betaBase = runReviewBundleTestGit(t, beta, "rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(beta, "pkg", "beta.go"), []byte("package pkg\nconst Beta = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Auto-discovery from non-git multi-repo parent scoped only to alpha.
	scopedBundle, err := BuildReviewDiffBundle(context.Background(), ReviewDiffBundleRequest{
		WorkspaceRoot: parent,
		OwnedPaths:    []string{"alpha/pkg/alpha.go"},
	})
	if err != nil {
		t.Fatalf("multi-repo BuildReviewDiffBundle: %v", err)
	}
	if scopedBundle.Unavailable != "" {
		t.Fatalf("unexpected Unavailable: %q", scopedBundle.Unavailable)
	}
	if !strings.Contains(scopedBundle.StatusShort, "alpha/pkg/alpha.go") || strings.Contains(scopedBundle.StatusShort, "beta") {
		t.Fatalf("unexpected multi-repo StatusShort:\n%s", scopedBundle.StatusShort)
	}
	if !strings.Contains(scopedBundle.Patch, "a/alpha/pkg/alpha.go") || !strings.Contains(scopedBundle.Patch, "+const Alpha = 2") {
		t.Fatalf("expected prefixed alpha patch:\n%s", scopedBundle.Patch)
	}
	if strings.Contains(scopedBundle.Patch, "Beta") {
		t.Fatalf("unowned beta leaked into alpha patch:\n%s", scopedBundle.Patch)
	}

	// Explicit multi-repo targets with independent per-repo BaseRefs.
	multiTarget, err := BuildReviewDiffBundle(context.Background(), ReviewDiffBundleRequest{
		WorkspaceRoot: parent,
		Targets: []ReviewDiffTarget{
			{Prefix: "alpha", RepoDir: alpha, BaseRef: alphaBase, ScopedPaths: []string{"pkg/alpha.go"}},
			{Prefix: "beta", RepoDir: beta, BaseRef: betaBase, ScopedPaths: []string{"pkg/beta.go"}},
		},
	})
	if err != nil {
		t.Fatalf("explicit Targets BuildReviewDiffBundle: %v", err)
	}
	for _, want := range []string{"[alpha]", "[beta]", "+const Alpha = 2", "+const Beta = 2", "alpha/pkg/alpha.go", "beta/pkg/beta.go"} {
		if !strings.Contains(multiTarget.FormatPromptSection(), want) {
			t.Fatalf("multi-target prompt missing %q:\n%s", want, multiTarget.FormatPromptSection())
		}
	}
}

func TestBuildReviewDiffBundle_TruncationUTF8AndDigestStability(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	baseSHA := initReviewBundleTestGitRepo(t, repo)

	longBody := strings.Repeat("// 你好世界 multi-byte UTF-8 padding for bounded truncation\n", 40)
	if err := os.WriteFile(filepath.Join(repo, "big.go"), []byte("package main\n"+longBody), 0o644); err != nil {
		t.Fatal(err)
	}

	bounded, err := BuildReviewDiffBundle(context.Background(), ReviewDiffBundleRequest{
		WorkspaceRoot: repo,
		BaseRef:       baseSHA,
		OwnedPaths:    []string{"big.go"},
		MaxPatchBytes: 256,
	})
	if err != nil {
		t.Fatalf("BuildReviewDiffBundle: %v", err)
	}
	if !bounded.Truncated {
		t.Fatalf("expected Truncated=true, got false (total=%d patchLen=%d)", bounded.TotalPatchBytes, len(bounded.Patch))
	}
	if bounded.TotalPatchBytes <= len(bounded.Patch) {
		t.Fatalf("TotalPatchBytes=%d should exceed truncated len(Patch)=%d", bounded.TotalPatchBytes, len(bounded.Patch))
	}
	if !utf8.ValidString(bounded.Patch) {
		t.Fatalf("truncated patch contains invalid UTF-8")
	}
	if !strings.Contains(bounded.FormatPromptSection(), fmt.Sprintf("total=%d bytes", bounded.TotalPatchBytes)) {
		t.Fatalf("prompt missing truncation total note:\n%s", bounded.FormatPromptSection())
	}

	larger, err := BuildReviewDiffBundle(context.Background(), ReviewDiffBundleRequest{
		WorkspaceRoot: repo,
		BaseRef:       baseSHA,
		OwnedPaths:    []string{"big.go"},
		MaxPatchBytes: 512,
	})
	if err != nil {
		t.Fatalf("BuildReviewDiffBundle(512): %v", err)
	}
	if larger.SHA256 == bounded.SHA256 {
		t.Fatalf("expected SHA256 to change when bounded patch changes, both=%q", larger.SHA256)
	}
}

func TestCollectSiblingTaskScopesAndFormatContext(t *testing.T) {
	snap := &SwarmSnapshot{
		Tasks: map[string]*TaskRecord{
			"t_self":     {Name: "t_self", Status: TaskStatusActive, Assignee: "w-2", OwnedPaths: []string{"self.go"}},
			"t_alpha":    {Name: "t_alpha", Status: TaskStatusActive, Assignee: "@w-1", OwnedPaths: []string{"z.go", "a.go", "a.go"}},
			"t_beta":     {Name: "t_beta", Status: TaskStatusReported, Assignee: "w-2", OwnedPaths: []string{"b.go"}},
			"t_gamma":    {Name: "t_gamma", Status: TaskStatusReviewed, Assignee: "", OwnedPaths: []string{"c.go"}},
			"t_done":     {Name: "t_done", Status: TaskStatusAccepted, Assignee: "w-3", OwnedPaths: []string{"done.go"}},
			"t_empty":    {Name: "t_empty", Status: TaskStatusActive, Assignee: "w-4", OwnedPaths: nil},
			"t_rejected": {Name: "t_rejected", Status: TaskStatusRejected, Assignee: "w-5", OwnedPaths: []string{"rej.go"}},
		},
	}

	siblings := CollectSiblingTaskScopesFromSnapshot(snap, "t_self")
	want := []SiblingTaskScope{
		{TaskName: "t_alpha", Status: TaskStatusActive, Assignee: "@w-1", OwnedPaths: []string{"a.go", "z.go"}},
		{TaskName: "t_beta", Status: TaskStatusReported, Assignee: "w-2", OwnedPaths: []string{"b.go"}},
		{TaskName: "t_gamma", Status: TaskStatusReviewed, Assignee: "", OwnedPaths: []string{"c.go"}},
	}
	if !reflect.DeepEqual(siblings, want) {
		t.Fatalf("siblings = %#v, want %#v", siblings, want)
	}

	formatted := FormatTaskOwnedPathsContext("t_self", []string{"self.go"}, siblings)
	for _, needle := range []string{
		"## Task Scope vs Sibling Active Tasks",
		`Task "t_self"`,
		"`t_alpha` (active, @w-1): a.go, z.go",
		"`t_beta` (reported, @w-2): b.go",
		"`t_gamma` (reviewed, -): c.go",
		"do NOT dissent on unmerged changes in these paths",
	} {
		if !strings.Contains(formatted, needle) {
			t.Fatalf("FormatTaskOwnedPathsContext missing %q:\n%s", needle, formatted)
		}
	}

	many := make([]SiblingTaskScope, 18)
	for i := range many {
		many[i] = SiblingTaskScope{
			TaskName:   fmt.Sprintf("t_%02d", i),
			Status:     TaskStatusActive,
			Assignee:   fmt.Sprintf("w-%d", i),
			OwnedPaths: []string{fmt.Sprintf("pkg/%02d.go", i)},
		}
	}
	capped := FormatTaskOwnedPathsContext("t_self", nil, many)
	if !strings.Contains(capped, "... (+2 more active sibling task(s))") {
		t.Fatalf("expected cap note for 18 siblings:\n%s", capped)
	}
}

func TestNexumVerifierManifestScopeGuidance(t *testing.T) {
	manifests := []string{
		"../../agents/nexum-verifier/agent.md",
		"../../claude/agents/nexum-verifier.md",
		"../../codex/agents/nexum-verifier.toml",
		"../../cursor/agents/nexum-verifier.md",
		"../../opencode/agents/nexum-verifier.md",
		"../../agent-plugins/agents/nexum-verifier/agent.md",
	}
	requiredPhrases := []string{
		"ErrUnsupportedManagedEnv",
		"Task Scope vs Sibling Active Tasks",
		"read-only diff bundle",
	}
	for _, rel := range manifests {
		data, err := os.ReadFile(rel)
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(data)
		for _, phrase := range requiredPhrases {
			if !strings.Contains(text, phrase) {
				t.Fatalf("%s missing required read-only non-dissent guidance %q", rel, phrase)
			}
		}
	}
}
