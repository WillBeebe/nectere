package comlinkbridge

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func hygieneRunGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_AUTHOR_DATE=2026-12-10T00:00:00Z",
		"GIT_COMMITTER_DATE=2026-12-10T00:00:00Z",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestValidateGitRefPushRemote_BlocksPublicHostsUnlessOptIn(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	hygieneRunGit(t, repo, "init", "-q")

	cases := []struct {
		name      string
		remoteURL string
		wantBlock bool
	}{
		{"gh_scp", "git@github.com:org/repo.git", true},
		{"gh_https", "https://github.com/org/repo.git", true},
		{"gl_ssh", "ssh://git@gitlab.com/org/repo.git", true},
		{"bb_scp", "git@bitbucket.org:org/repo.git", true},
		{"cb_https", "https://codeberg.org/org/repo.git", true},
		{"private_https", "https://git.example.internal/org/repo.git", false},
		{"local_path", "/tmp/bare-staging.git", false},
	}

	t.Setenv(EnvComlinkAllowPublicGitRefRemote, "")
	for _, tc := range cases {
		hygieneRunGit(t, repo, "remote", "add", tc.name, tc.remoteURL)
		if err := ValidateConfiguredGitRemote(ctx, repo, tc.name); err != nil {
			t.Fatalf("ValidateConfiguredGitRemote(%s) unexpectedly failed: %v", tc.name, err)
		}
		err := ValidateGitRefPushRemote(ctx, repo, tc.name)
		if tc.wantBlock && err == nil {
			t.Fatalf("ValidateGitRefPushRemote(%s=%s) allowed public host", tc.name, tc.remoteURL)
		}
		if !tc.wantBlock && err != nil {
			t.Fatalf("ValidateGitRefPushRemote(%s=%s) rejected non-public host: %v", tc.name, tc.remoteURL, err)
		}
	}

	t.Setenv(EnvComlinkAllowPublicGitRefRemote, "true")
	if err := ValidateGitRefPushRemote(ctx, repo, "gh_scp"); err != nil {
		t.Fatalf("expected opt-in env override to allow gh_scp, got: %v", err)
	}
}

func TestIsInteractiveAuthGitRemote_CustomSchemes(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	hygieneRunGit(t, repo, "init", "-q")
	hygieneRunGit(t, repo, "remote", "add", "builtin", "corp-auth://team/repo")
	hygieneRunGit(t, repo, "remote", "add", "custom", "custom-auth://team/repo")
	hygieneRunGit(t, repo, "remote", "add", "plain", "https://git.example.internal/team/repo")

	t.Setenv(EnvComlinkInteractiveGitSchemes, "")
	if !isInteractiveAuthGitRemote(ctx, repo, "builtin") {
		t.Fatalf("expected corp-auth:// to be treated as interactive")
	}
	if isInteractiveAuthGitRemote(ctx, repo, "custom") {
		t.Fatalf("did not expect custom-auth:// without env config")
	}

	t.Setenv(EnvComlinkInteractiveGitSchemes, "custom-auth, alt://")
	if !isInteractiveAuthGitRemote(ctx, repo, "custom") {
		t.Fatalf("expected custom-auth:// to match configured %s", EnvComlinkInteractiveGitSchemes)
	}
	if isInteractiveAuthGitRemote(ctx, repo, "plain") {
		t.Fatalf("did not expect https:// to match configured schemes")
	}
}

func TestSweepOrphanGitRefsWithActive_PreservesActiveAndPrunesRemoteOnly(t *testing.T) {
	ctx := context.Background()
	bare := t.TempDir()
	hygieneRunGit(t, bare, "init", "--bare", "-q")
	repo := t.TempDir()
	hygieneRunGit(t, repo, "init", "-q")
	hygieneRunGit(t, repo, "remote", "add", "staging", bare)
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	hygieneRunGit(t, repo, "add", "a.txt")
	hygieneRunGit(t, repo, "commit", "-q", "-m", "init")
	sha := hygieneRunGit(t, repo, "rev-parse", "HEAD")

	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	oldSwarm := "swm-20261212-000000-aaaaaaaa"
	freshSwarm := "swm-20261214-110000-bbbbbbbb"
	activeSwarm := "swm-20261212-010000-cccccccc"

	refLocalOld := "refs/nectere/" + oldSwarm + "/t_local/g1/out"
	refLocalActive := "refs/nectere/" + activeSwarm + "/t_act/g1/out"
	refRemoteOld := "refs/nectere/" + oldSwarm + "/t_rem_old/g1/in"
	refRemoteFresh := "refs/nectere/" + freshSwarm + "/t_rem_fresh/g1/in"
	refRemoteActive := "refs/nectere/" + activeSwarm + "/t_rem_act/g1/in"
	refRemoteUntimed := "refs/nectere/swm-legacy/t_rem_leg/g1/in"

	// Local-only refs (neither exists on staging remote).
	hygieneRunGit(t, repo, "update-ref", refLocalOld, sha)
	hygieneRunGit(t, repo, "update-ref", refLocalActive, sha)
	// Remote-only refs (pushed directly without creating local refs).
	for _, r := range []string{refRemoteOld, refRemoteFresh, refRemoteActive, refRemoteUntimed} {
		hygieneRunGit(t, repo, "push", "-q", "staging", sha+":"+r)
	}

	swept, err := SweepOrphanGitRefsWithActive(ctx, repo, "staging", 24*time.Hour, now, map[string]bool{activeSwarm: true})
	if err != nil {
		t.Fatalf("SweepOrphanGitRefsWithActive failed: %v", err)
	}
	if len(swept) != 2 {
		t.Fatalf("expected 2 swept refs (local old + remote old), got %v", swept)
	}

	localRefs := hygieneRunGit(t, repo, "for-each-ref", "--format=%(refname)", "refs/nectere/")
	if strings.Contains(localRefs, refLocalOld) {
		t.Fatalf("expected %s to be deleted locally", refLocalOld)
	}
	if !strings.Contains(localRefs, refLocalActive) {
		t.Fatalf("expected active local ref %s to be preserved", refLocalActive)
	}

	remoteRefs := hygieneRunGit(t, repo, "--git-dir="+bare, "for-each-ref", "--format=%(refname)", "refs/nectere/")
	if strings.Contains(remoteRefs, refRemoteOld) {
		t.Fatalf("expected expired remote-only ref %s to be deleted", refRemoteOld)
	}
	for _, keep := range []string{refRemoteFresh, refRemoteActive, refRemoteUntimed} {
		if !strings.Contains(remoteRefs, keep) {
			t.Fatalf("expected remote ref %s to be preserved; got:\n%s", keep, remoteRefs)
		}
	}
}
