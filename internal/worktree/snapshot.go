package worktree

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

func cleanRepoDirInput(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return u.Path
		}
		return strings.TrimPrefix(s, "file://")
	}
	return s
}

func isHex(s string, lowerOnly bool) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (!lowerOnly && c >= 'A' && c <= 'F')
		if !ok {
			return false
		}
	}
	return len(s) > 0
}

func isGitSHA(s string) bool {
	return (len(s) == 40 || len(s) == 64) && isHex(s, true)
}

func normalizeRelGitPath(raw string) string {
	s := raw
	for strings.HasPrefix(s, "./") {
		s = strings.TrimPrefix(s, "./")
	}
	s = strings.TrimRight(s, "/")
	if s == "." {
		return ""
	}
	return s
}

// sanitizeScopedPattern validates and canonicalizes a relative path pattern
// matching swarm.SanitizePathPattern rules.
func sanitizeScopedPattern(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	switch {
	case s == "":
		return "", errors.New("empty path pattern")
	case strings.ContainsRune(s, '\x00'):
		return "", fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	case strings.HasPrefix(strings.ToLower(s), "file://"):
		return "", fmt.Errorf("invalid path pattern %q: URI/absolute paths are forbidden", raw)
	case strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`):
		return "", fmt.Errorf("invalid path pattern %q: absolute paths are forbidden", raw)
	case len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':':
		return "", fmt.Errorf("invalid path pattern %q: drive-qualified absolute paths are forbidden", raw)
	}

	rawSegs := strings.Split(strings.ReplaceAll(s, `\`, "/"), "/")
	segs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == ".." {
			return "", fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg != "" && seg != "." {
			segs = append(segs, seg)
		}
	}
	if len(segs) == 0 {
		return ".", nil
	}
	for len(segs) > 0 && (segs[len(segs)-1] == "**" || segs[len(segs)-1] == "*") {
		segs = segs[:len(segs)-1]
	}
	if len(segs) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: wildcard would match entire repository (pass explicit \".\" to scope whole repo)", raw)
	}
	literal := make([]string, 0, len(segs))
	for _, seg := range segs {
		if strings.ContainsAny(seg, "*?[{") {
			break
		}
		literal = append(literal, seg)
	}
	if len(literal) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: leading wildcard would match entire repository (pass a literal directory prefix or explicit \".\")", raw)
	}
	return strings.Join(literal, "/"), nil
}

func sanitizeScopedPaths(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(paths))
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, err := sanitizeScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		seen[canon] = struct{}{}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func pathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return a == "." || b == "." || a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// intersectPathSets returns the sorted deduplicated subset of primaryPaths that
// overlap any path in targetPaths.
func intersectPathSets(primaryPaths, targetPaths []string) []string {
	if len(primaryPaths) == 0 || len(targetPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	for _, p := range primaryPaths {
		if p == "" {
			continue
		}
		if slices.ContainsFunc(targetPaths, func(t string) bool { return pathsOverlap(p, t) }) {
			seen[p] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

type fileStatStamp struct {
	mtimeNS int64
	size    int64
}

func statStamp(path string) fileStatStamp {
	st, err := os.Stat(path)
	if err != nil {
		return fileStatStamp{mtimeNS: -1, size: -1}
	}
	return fileStatStamp{mtimeNS: st.ModTime().UnixNano(), size: st.Size()}
}

type repoFPStamp struct {
	headSHA      string
	refsHeads    fileStatStamp
	refsTags     fileStatStamp
	refsRemotes  fileStatStamp
	packedRefs   fileStatStamp
	reftableDir  fileStatStamp
	reftableList fileStatStamp
}

type cachedRepoFPEntry struct {
	stamp       repoFPStamp
	fingerprint string
}

var (
	repoFPCacheMu sync.Mutex
	repoFPCache   = make(map[string]cachedRepoFPEntry)
)

func computeRepoFPStamp(commonDir, headSHA string) repoFPStamp {
	return repoFPStamp{
		headSHA:      headSHA,
		refsHeads:    statStamp(filepath.Join(commonDir, "refs", "heads")),
		refsTags:     statStamp(filepath.Join(commonDir, "refs", "tags")),
		refsRemotes:  statStamp(filepath.Join(commonDir, "refs", "remotes")),
		packedRefs:   statStamp(filepath.Join(commonDir, "packed-refs")),
		reftableDir:  statStamp(filepath.Join(commonDir, "reftable")),
		reftableList: statStamp(filepath.Join(commonDir, "reftable", "tables.list")),
	}
}

func readBranchFromGitDir(ctx context.Context, dir, gitDir string, flags []string) string {
	if gitDir != "" {
		if raw, err := os.ReadFile(filepath.Join(gitDir, "HEAD")); err == nil {
			line := strings.TrimSpace(string(raw))
			if ref, ok := strings.CutPrefix(line, "ref: "); ok {
				if short, ok := strings.CutPrefix(strings.TrimSpace(ref), "refs/heads/"); ok && short != "" && short != ".invalid" {
					return short
				}
			} else if isGitSHA(line) {
				return ""
			}
		}
	}
	if b, err := gitOutWithFlags(ctx, dir, flags, "symbolic-ref", "--quiet", "--short", "HEAD"); err == nil {
		return strings.TrimSpace(b)
	}
	return ""
}

func readWorktreeBranch(ctx context.Context, wtPath string) string {
	if strings.TrimSpace(wtPath) == "" {
		return ""
	}
	return readBranchFromGitDir(ctx, wtPath, resolveGitDirFast(wtPath), LocalSafeGitFlags)
}

// RepoIdentity resolves the repository top-level directory, shared git common
// directory, current branch (empty if detached), HEAD commit SHA, and stable
// SHA-256 repository fingerprint computed over sorted root commits using the
// exact "nectere-repo-fp/v1:" prefix matching comlinkbridge.ComputeRepoFingerprint.
func RepoIdentity(ctx context.Context, dir string) (topLevel, commonDir, branch, headSHA, fingerprint string, err error) {
	d := cleanRepoDirInput(dir)
	if d == "" {
		return "", "", "", "", "", errors.New("worktree: dir is required")
	}
	revOut, err := gitOutWithFlags(ctx, d, UntrustedGitFlags, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "--git-dir", "HEAD")
	if err != nil {
		return "", "", "", "", "", fmt.Errorf("worktree: repo identity %q: %w", d, err)
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 4 {
		return "", "", "", "", "", fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	topLevel, commonDir = cleanAbsPath(revLines[0]), cleanAbsPath(revLines[1])
	gitDir, headSHA := cleanAbsPath(revLines[2]), strings.TrimSpace(revLines[3])
	branch = readBranchFromGitDir(ctx, topLevel, gitDir, UntrustedGitFlags)

	fpStamp := computeRepoFPStamp(commonDir, headSHA)
	repoFPCacheMu.Lock()
	if cached, ok := repoFPCache[commonDir]; ok && cached.stamp == fpStamp && cached.fingerprint != "" {
		repoFPCacheMu.Unlock()
		return topLevel, commonDir, branch, headSHA, cached.fingerprint, nil
	}
	repoFPCacheMu.Unlock()

	// Exclude machine-local ephemeral refs so local stashes/notes never poison cross-host fingerprints.
	rootsOut, err := gitOutWithFlags(ctx, topLevel, UntrustedGitFlags,
		"rev-list", "--max-parents=0",
		"--exclude=refs/stash", "--exclude=refs/nectere/*", "--exclude=refs/notes/*", "--exclude=refs/original/*",
		"--all", "HEAD", "--")
	if err != nil {
		return "", "", "", "", "", fmt.Errorf("worktree: list root commits: %w", err)
	}
	seenRoots := make(map[string]struct{})
	for _, line := range strings.Split(rootsOut, "\n") {
		if s := strings.TrimSpace(line); isGitSHA(s) {
			seenRoots[s] = struct{}{}
		}
	}
	if len(seenRoots) == 0 {
		return "", "", "", "", "", fmt.Errorf("worktree: compute repo fingerprint: repository has no commits")
	}
	roots := slices.Sorted(maps.Keys(seenRoots))
	h := sha256.Sum256([]byte("nectere-repo-fp/v1:" + strings.Join(roots, ",")))
	fingerprint = hex.EncodeToString(h[:])

	repoFPCacheMu.Lock()
	if len(repoFPCache) >= 256 {
		clear(repoFPCache)
	}
	repoFPCache[commonDir] = cachedRepoFPEntry{stamp: fpStamp, fingerprint: fingerprint}
	repoFPCacheMu.Unlock()
	return topLevel, commonDir, branch, headSHA, fingerprint, nil
}

// DirtyPaths returns the sorted deduplicated list of repo-relative dirty paths
// and reports whether unmerged index entries or an in-progress git operation are present.
func DirtyPaths(ctx context.Context, repoDir string) (paths []string, hasUnmerged bool, err error) {
	return dirtyPathsWithFlagsKnownGitDir(ctx, repoDir, LocalSafeGitFlags, "")
}

func dirtyPathsWithFlagsKnownGitDir(ctx context.Context, repoDir string, flags []string, knownGitDir string) ([]string, bool, error) {
	d := cleanRepoDirInput(repoDir)
	if d == "" {
		return nil, false, errors.New("worktree: repoDir is required")
	}
	if len(flags) == 0 {
		flags = LocalSafeGitFlags
	}
	raw, err := gitRawOutWithFlags(ctx, d, flags, nil, nil, false, "status", "--porcelain=v1", "-z", "--untracked-files=all")
	if err != nil {
		return nil, false, fmt.Errorf("worktree: dirty status failed: %w", err)
	}
	paths, hasUnmerged := parsePorcelainV1Z(raw)
	if !hasUnmerged {
		gitDir := strings.TrimSpace(knownGitDir)
		if gitDir == "" {
			if fastGD := resolveGitDirFast(d); fastGD != "" {
				gitDir = cleanAbsPath(fastGD)
			}
		}
		if gitDir == "" {
			gdOut, gdErr := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--git-dir")
			if gdErr != nil {
				return nil, false, fmt.Errorf("worktree: resolve git dir for in-progress op check: %w", gdErr)
			}
			if gitDir = cleanAbsPath(strings.TrimSpace(gdOut)); gitDir == "" {
				return nil, false, errors.New("worktree: empty git dir from rev-parse")
			}
		}
		hasUnmerged = hasInProgressGitOp(gitDir)
	}
	return paths, hasUnmerged, nil
}

func parsePorcelainV1Z(raw []byte) (paths []string, hasUnmerged bool) {
	if len(raw) == 0 {
		return nil, false
	}
	tokens := bytes.Split(raw, []byte{0})
	seen := make(map[string]struct{})
	addPath := func(p string) {
		if norm := normalizeRelGitPath(p); norm != "" {
			seen[norm] = struct{}{}
		}
	}
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 || tok[2] != ' ' || (tok[0] == '!' && tok[1] == '!') {
			continue
		}
		x, y := tok[0], tok[1]
		if x == 'U' || y == 'U' || (x == 'A' && y == 'A') || (x == 'D' && y == 'D') {
			hasUnmerged = true
		}
		addPath(string(tok[3:]))
		if (x == 'R' || x == 'C' || y == 'R' || y == 'C') && i+1 < len(tokens) && len(tokens[i+1]) > 0 {
			i++
			addPath(string(tokens[i]))
		}
	}
	return slices.Sorted(maps.Keys(seen)), hasUnmerged
}

func hasInProgressGitOp(gitDir string) bool {
	if gitDir == "" {
		return false
	}
	for _, name := range []string{"MERGE_HEAD", "CHERRY_PICK_HEAD", "REBASE_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply"} {
		if pathExists(filepath.Join(gitDir, name)) {
			return true
		}
	}
	return false
}

// BuildScopedSnapshotCommit constructs a detached snapshot commit rooted at
// baseRef containing ONLY uncommitted working-tree changes matching scopedPaths,
// using a private temporary GIT_INDEX_FILE so the repository's .git/index,
// HEAD, and files outside scopedPaths are never mutated.
func BuildScopedSnapshotCommit(ctx context.Context, repoDir, baseRef string, scopedPaths []string, message string, flags []string) (commitSHA string, dirtyMatched []string, err error) {
	d := cleanRepoDirInput(repoDir)
	if d == "" {
		return "", nil, errors.New("worktree: repoDir is required")
	}
	if len(flags) == 0 {
		flags = LocalSafeGitFlags
	}
	cleanScoped, err := sanitizeScopedPaths(scopedPaths)
	if err != nil {
		return "", nil, fmt.Errorf("worktree: invalid scopedPaths: %w", err)
	}
	baseRef = cmp.Or(strings.TrimSpace(baseRef), "HEAD")
	if strings.HasPrefix(baseRef, "-") {
		return "", nil, fmt.Errorf("worktree: invalid baseRef %q", baseRef)
	}
	message = cmp.Or(strings.TrimSpace(message), "wip(nectere): scoped snapshot")

	revOut, err := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-dir", baseRef+"^{commit}", baseRef+"^{tree}")
	if err != nil {
		topOut, topErr := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--show-toplevel")
		if topErr != nil {
			return "", nil, fmt.Errorf("worktree: resolve repo root: %w", topErr)
		}
		if _, refErr := gitOutWithFlags(ctx, cleanAbsPath(topOut), flags, "rev-parse", "--verify", baseRef+"^{commit}"); refErr != nil {
			return "", nil, fmt.Errorf("worktree: resolve baseRef %q: %w", baseRef, refErr)
		}
		return "", nil, fmt.Errorf("worktree: resolve base tree: %w", err)
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 4 {
		return "", nil, fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	topLevel, gitDir := cleanAbsPath(revLines[0]), cleanAbsPath(revLines[1])
	resolvedBaseSHA, baseTreeSHA := strings.TrimSpace(revLines[2]), strings.TrimSpace(revLines[3])
	if len(cleanScoped) == 0 {
		return resolvedBaseSHA, nil, nil
	}

	dirty, hasUnmerged, err := dirtyPathsWithFlagsKnownGitDir(ctx, topLevel, flags, gitDir)
	if err != nil {
		return "", nil, err
	}
	if hasUnmerged {
		return "", nil, fmt.Errorf("%w: repository %q has unmerged entries or in-progress git operation", ErrDirtyBase, topLevel)
	}
	dirtyMatched = intersectPathSets(dirty, cleanScoped)
	if len(dirtyMatched) == 0 {
		return resolvedBaseSHA, nil, nil
	}

	tmpDir, err := os.MkdirTemp("", "nectere-scoped-idx-*")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: create temp index dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	idxEnv := []string{"GIT_INDEX_FILE=" + filepath.Join(tmpDir, "index")}

	if _, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, false, "read-tree", resolvedBaseSHA); err != nil {
		return "", nil, fmt.Errorf("worktree: read-tree into temp index: %w", err)
	}
	if err := batchUpdateScopedTempIndex(ctx, topLevel, flags, idxEnv, dirtyMatched); err != nil {
		return "", nil, fmt.Errorf("worktree: update temp index for scoped paths: %w", err)
	}
	treeOut, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, false, "write-tree")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: write-tree from temp index: %w", err)
	}
	treeSHA := strings.TrimSpace(string(treeOut))
	if treeSHA == baseTreeSHA {
		return resolvedBaseSHA, nil, nil
	}
	commitOut, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, true, "commit-tree", treeSHA, "-p", resolvedBaseSHA, "-m", message)
	if err != nil {
		return "", nil, fmt.Errorf("worktree: commit-tree scoped snapshot: %w", err)
	}
	return strings.TrimSpace(string(commitOut)), dirtyMatched, nil
}

func batchUpdateScopedTempIndex(ctx context.Context, topLevel string, flags, idxEnv, dirtyMatched []string) error {
	type fileEntry struct{ path, mode string }
	var (
		present      []fileEntry
		hashStdin    bytes.Buffer
		indexInfoBuf bytes.Buffer
		useFallback  bool
	)
	const zeroOID = "0000000000000000000000000000000000000000"
	for _, p := range dirtyMatched {
		if p == "" || strings.HasPrefix(p, `"`) || strings.ContainsAny(p, "\n\r\t") {
			useFallback = true
			break
		}
		st, err := os.Lstat(filepath.Join(topLevel, filepath.FromSlash(p)))
		if err != nil {
			if os.IsNotExist(err) {
				fmt.Fprintf(&indexInfoBuf, "0 %s\t%s\n", zeroOID, p)
				continue
			}
			return err
		}
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			useFallback = true
			break
		}
		mode := "100644"
		if st.Mode().Perm()&0o111 != 0 {
			mode = "100755"
		}
		present = append(present, fileEntry{path: p, mode: mode})
		hashStdin.WriteString(p)
		hashStdin.WriteByte('\n')
	}
	if useFallback {
		return updateTempIndexNulStdin(ctx, topLevel, flags, idxEnv, dirtyMatched)
	}
	if len(present) > 0 {
		out, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, hashStdin.Bytes(), false, "hash-object", "-w", "--stdin-paths")
		if err != nil {
			return err
		}
		lines := strings.Split(strings.TrimRight(string(out), "\r\n"), "\n")
		if len(lines) != len(present) {
			return fmt.Errorf("hash-object count mismatch: got %d, want %d", len(lines), len(present))
		}
		for i, ent := range present {
			sha := strings.TrimSpace(lines[i])
			if !isGitSHA(sha) {
				return fmt.Errorf("unexpected hash-object SHA %q for %q", sha, ent.path)
			}
			fmt.Fprintf(&indexInfoBuf, "%s %s\t%s\n", ent.mode, sha, ent.path)
		}
	}
	if indexInfoBuf.Len() == 0 {
		return nil
	}
	_, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, indexInfoBuf.Bytes(), false, "update-index", "--index-info")
	return err
}

func updateTempIndexNulStdin(ctx context.Context, topLevel string, flags, idxEnv, paths []string) error {
	var stdinBuf bytes.Buffer
	for _, p := range paths {
		stdinBuf.WriteString(p)
		stdinBuf.WriteByte(0)
	}
	_, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, stdinBuf.Bytes(), false, "update-index", "--add", "--remove", "--replace", "-z", "--stdin")
	return err
}

func parseRevParseInfo(ctx context.Context, dir string) (root, commonDir, headCommit string, err error) {
	revOut, err := gitOut(ctx, dir, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "HEAD")
	if err != nil {
		return "", "", "", err
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 3 {
		return "", "", "", fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	return cleanAbsPath(revLines[0]), cleanAbsPath(revLines[1]), strings.TrimSpace(revLines[2]), nil
}

func resolveGitCommonDir(ctx context.Context, dir string) string {
	d := strings.TrimPrefix(strings.TrimSpace(dir), "file://")
	if st, err := os.Stat(d); d == "" || err != nil || !st.IsDir() {
		return ""
	}
	out, err := gitOut(ctx, d, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return ""
	}
	return cleanAbsPath(out)
}

// readGitDirPointer inspects <dir>/.git and returns the resolved gitdir path
// plus whether .git was a gitdir pointer file (as opposed to a .git directory).
func readGitDirPointer(dir string) (gitDir string, isPointerFile bool) {
	dotGit := filepath.Join(dir, ".git")
	st, err := os.Stat(dotGit)
	if err != nil {
		return "", false
	}
	if st.IsDir() {
		return dotGit, false
	}
	raw, err := os.ReadFile(dotGit)
	if err != nil {
		return "", false
	}
	rest, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "gitdir:")
	if !ok {
		return "", false
	}
	gd := strings.TrimSpace(rest)
	if gd == "" {
		return "", false
	}
	if !filepath.IsAbs(gd) {
		gd = filepath.Join(dir, gd)
	}
	return filepath.Clean(gd), true
}

func resolveGitDirFast(dir string) string {
	gd, _ := readGitDirPointer(dir)
	return gd
}

func isLinkedWorktree(root, commonDir string) bool {
	gd, isFile := readGitDirPointer(root)
	if !isFile || gd == "" {
		return false
	}
	return strings.HasPrefix(cleanAbsPath(gd), filepath.Join(cleanAbsPath(commonDir), "worktrees")+string(filepath.Separator))
}
