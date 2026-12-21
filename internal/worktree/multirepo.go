package worktree

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
)

const (
	maxMultiRepoChildren = 64
	multiRepoWorkers     = 8
)

// ChildRepoIdentity describes an immediate 1-level child Git repository under
// a non-Git parent workspace directory.
type ChildRepoIdentity struct {
	Name        string `json:"name"`
	Dir         string `json:"dir"`
	TopLevel    string `json:"top_level"`
	CommonDir   string `json:"common_dir"`
	Branch      string `json:"branch,omitempty"`
	HeadSHA     string `json:"head_sha,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// IsGitRepoDir reports whether dir itself has a direct .git directory or gitdir pointer file.
func IsGitRepoDir(dir string) bool {
	d := cleanRepoDirInput(dir)
	if d == "" {
		return false
	}
	dotGit := filepath.Join(d, ".git")
	st, err := os.Lstat(dotGit)
	if err != nil {
		return false
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return false
	}
	if st.IsDir() {
		return true
	}
	if !st.Mode().IsRegular() {
		return false
	}
	gd, isPtr := readGitDirPointer(d)
	return isPtr && gd != ""
}

// DiscoverChildGitRepos scans parentDir strictly 1 level deep and returns sorted
// directory names of immediate non-symlink subdirectories that are Git repos.
// If parentDir itself is a Git repository, it returns nil, nil.
func DiscoverChildGitRepos(parentDir string) ([]string, error) {
	d := cleanRepoDirInput(parentDir)
	if d == "" {
		return nil, nil
	}
	if IsGitRepoDir(d) {
		return nil, nil
	}
	info, err := os.Stat(d)
	if err != nil || !info.IsDir() {
		return nil, err
	}
	entries, err := os.ReadDir(d)
	if err != nil {
		return nil, err
	}
	var children []string
	for _, ent := range entries {
		name := ent.Name()
		if name == "" || strings.HasPrefix(name, ".") || ent.Type()&os.ModeSymlink != 0 || !ent.IsDir() {
			continue
		}
		if IsGitRepoDir(filepath.Join(d, name)) {
			children = append(children, name)
			if len(children) >= maxMultiRepoChildren {
				break
			}
		}
	}
	slices.Sort(children)
	return children, nil
}

// ChildRepoIdentities resolves RepoIdentity for each immediate child Git repository
// under parentDir. Returns nil, nil when parentDir itself is a Git repo or has no child repos.
func ChildRepoIdentities(ctx context.Context, parentDir string) ([]ChildRepoIdentity, error) {
	d := cleanRepoDirInput(parentDir)
	names, err := DiscoverChildGitRepos(d)
	if err != nil || len(names) == 0 {
		return nil, err
	}
	results := make([]*ChildRepoIdentity, len(names))
	sem := make(chan struct{}, min(multiRepoWorkers, len(names)))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(idx int, childName string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			childDir := filepath.Join(d, childName)
			top, common, br, head, fp, rErr := RepoIdentity(ctx, childDir)
			if rErr != nil {
				return
			}
			results[idx] = &ChildRepoIdentity{
				Name:        childName,
				Dir:         cleanAbsPath(childDir),
				TopLevel:    top,
				CommonDir:   common,
				Branch:      br,
				HeadSHA:     head,
				Fingerprint: fp,
			}
		}(i, name)
	}
	wg.Wait()

	out := make([]ChildRepoIdentity, 0, len(names))
	for _, r := range results {
		if r != nil {
			out = append(out, *r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// CompositeRepoFingerprint computes a stable SHA-256 fingerprint across sorted
// child repository fingerprints for multi-repo parent workspaces.
func CompositeRepoFingerprint(children []ChildRepoIdentity) string {
	if len(children) == 0 {
		return ""
	}
	parts := make([]string, 0, len(children))
	for _, ch := range children {
		if ch.Name != "" && ch.Fingerprint != "" {
			parts = append(parts, ch.Name+"="+ch.Fingerprint)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	slices.Sort(parts)
	h := sha256.Sum256([]byte("nectere-multirepo-fp/v1:" + strings.Join(parts, ",")))
	return hex.EncodeToString(h[:])
}

// DirtyPathsOrChildren returns dirty paths for dir directly when dir is a Git
// repository, or aggregates prefixed dirty paths (<child>/<rel>) across all
// 1-level child Git repositories when dir is a multi-repo parent folder.
func DirtyPathsOrChildren(ctx context.Context, dir string) (paths []string, hasUnmerged bool, isMultiRepo bool, perRepoDirty map[string]int, err error) {
	d := cleanRepoDirInput(dir)
	if d == "" {
		return nil, false, false, nil, errors.New("worktree: repoDir is required")
	}
	if IsGitRepoDir(d) {
		p, u, dErr := DirtyPaths(ctx, d)
		return p, u, false, nil, dErr
	}
	names, dErr := DiscoverChildGitRepos(d)
	if dErr != nil || len(names) == 0 {
		p, u, err := DirtyPaths(ctx, d)
		return p, u, false, nil, err
	}

	type childDirty struct {
		name      string
		paths     []string
		unmerged  bool
		err       error
	}
	res := make([]childDirty, len(names))
	sem := make(chan struct{}, min(multiRepoWorkers, len(names)))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(idx int, childName string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			p, u, cErr := DirtyPaths(ctx, filepath.Join(d, childName))
			res[idx] = childDirty{name: childName, paths: p, unmerged: u, err: cErr}
		}(i, name)
	}
	wg.Wait()

	perRepoDirty = make(map[string]int, len(names))
	seen := make(map[string]struct{})
	var firstErr error
	succeeded := 0
	for _, r := range res {
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
			}
			continue
		}
		succeeded++
		if r.unmerged {
			hasUnmerged = true
		}
		perRepoDirty[r.name] = len(r.paths)
		for _, p := range r.paths {
			prefixed := r.name + "/" + p
			if _, ok := seen[prefixed]; !ok {
				seen[prefixed] = struct{}{}
				paths = append(paths, prefixed)
			}
		}
	}
	if succeeded == 0 && firstErr != nil {
		return nil, false, true, nil, firstErr
	}
	slices.Sort(paths)
	return paths, hasUnmerged, true, perRepoDirty, nil
}

// ResolveChildRepoForScopedPaths resolves a single child Git repository inside a
// multi-repo parent directory when all scopedPaths fall inside that child repo,
// stripping the child repo prefix from each path.
func ResolveChildRepoForScopedPaths(parentDir string, scopedPaths []string) (repoDir string, strippedPaths []string, childName string, isMultiRepo bool, err error) {
	d := cleanRepoDirInput(parentDir)
	if d == "" {
		return "", nil, "", false, errors.New("worktree: repoDir is required")
	}
	if IsGitRepoDir(d) {
		return d, scopedPaths, "", false, nil
	}
	children, cErr := DiscoverChildGitRepos(d)
	if cErr != nil || len(children) == 0 {
		return "", nil, "", false, fmt.Errorf("worktree: %q is not a git repository", parentDir)
	}
	if len(scopedPaths) == 0 {
		return "", nil, "", true, fmt.Errorf("worktree: %q contains multiple git repositories (%s); specify scoped_paths under a single repository", d, strings.Join(children, ", "))
	}
	cleanScoped, sErr := sanitizeScopedPaths(scopedPaths)
	if sErr != nil {
		return "", nil, "", true, fmt.Errorf("worktree: invalid scoped_paths: %w", sErr)
	}
	childSet := make(map[string]struct{}, len(children))
	for _, c := range children {
		childSet[c] = struct{}{}
	}
	targetChild := ""
	stripped := make([]string, 0, len(cleanScoped))
	for _, p := range cleanScoped {
		head, rest, hasSlash := strings.Cut(p, "/")
		if _, ok := childSet[head]; !ok {
			return "", nil, "", true, fmt.Errorf("worktree: scoped path %q does not fall inside any child git repository (%s)", p, strings.Join(children, ", "))
		}
		if targetChild == "" {
			targetChild = head
		} else if targetChild != head {
			return "", nil, "", true, fmt.Errorf("worktree: scoped_paths span multiple git repositories (%s, %s); split into per-repo workers", targetChild, head)
		}
		if !hasSlash || rest == "" {
			stripped = append(stripped, ".")
		} else {
			stripped = append(stripped, rest)
		}
	}
	return filepath.Join(d, targetChild), stripped, targetChild, true, nil
}
