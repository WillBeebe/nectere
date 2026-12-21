package buildbroker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const gitCommandTimeout = 30 * time.Second

// ComputeCacheKey computes SHA-256(workspace_tree_sha256 || pkg_closure_hash || canonical_argv || env_subset)
// with length-prefixed canonical framing.
func ComputeCacheKey(treeSHA256, pkgClosureHash string, canonicalArgv []string, envSubset map[string]string) string {
	h := sha256.New()
	writeLenField(h, "nexum/buildbroker-key/v1")
	writeLenField(h, treeSHA256)
	writeLenField(h, pkgClosureHash)
	writeUint32(h, uint32(len(canonicalArgv)))
	for _, arg := range canonicalArgv {
		writeLenField(h, arg)
	}
	keys := make([]string, 0, len(envSubset))
	for k := range envSubset {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	writeUint32(h, uint32(len(keys)))
	for _, k := range keys {
		writeLenField(h, k)
		writeLenField(h, envSubset[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeUint32(h hash.Hash, v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	_, _ = h.Write(buf[:])
}

func writeLenField(h hash.Hash, s string) {
	writeUint32(h, uint32(len(s)))
	_, _ = h.Write([]byte(s))
}

// ReadProcHostCapacity reads CPU core count, 1m load average, and free RAM from
// procRoot (defaulting to "/proc"), degrading gracefully on non-Linux hosts.
func ReadProcHostCapacity(procRoot string) (HostCapacity, error) {
	procRoot = strings.TrimSpace(procRoot)
	if procRoot == "" {
		procRoot = "/proc"
	}
	out := HostCapacity{
		CPUCores: max(1, runtime.NumCPU()),
	}

	var errs []error
	if procRoot != "/proc" {
		if raw, err := os.ReadFile(filepath.Join(procRoot, "stat")); err == nil {
			if cores := countProcStatCores(string(raw)); cores > 0 {
				out.CPUCores = cores
			}
		}
	}
	if raw, err := os.ReadFile(filepath.Join(procRoot, "loadavg")); err == nil {
		if load1m, pErr := parseProcLoadavg(string(raw)); pErr == nil {
			out.LoadAvg1m = load1m
		} else {
			errs = append(errs, pErr)
		}
	} else {
		errs = append(errs, err)
	}
	if raw, err := os.ReadFile(filepath.Join(procRoot, "meminfo")); err == nil {
		if totalB, freeB, pErr := parseProcMeminfo(string(raw)); pErr == nil {
			out.TotalRAMBytes = totalB
			out.FreeRAMBytes = freeB
		} else {
			errs = append(errs, pErr)
		}
	} else {
		errs = append(errs, err)
	}
	return out, errors.Join(errs...)
}

func countProcStatCores(raw string) int {
	cores := 0
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		tok := fields[0]
		if len(tok) > 3 && strings.HasPrefix(tok, "cpu") {
			if _, err := strconv.Atoi(tok[3:]); err == nil {
				cores++
			}
		}
	}
	return cores
}

func parseProcLoadavg(raw string) (float64, error) {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return 0, errors.New("empty /proc/loadavg")
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid /proc/loadavg 1m value %q", fields[0])
	}
	if v < 0 {
		return 0, nil
	}
	return v, nil
}

func parseProcMeminfo(raw string) (totalBytes, freeBytes uint64, err error) {
	var (
		hasTotal, hasAvail                    bool
		totalKiB, availKiB, freeKiB           uint64
		buffersKiB, cachedKiB, reclaimableKiB uint64
		shmemKiB                              uint64
	)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:colon])
		fields := strings.Fields(line[colon+1:])
		if len(fields) == 0 {
			continue
		}
		val, pErr := strconv.ParseUint(fields[0], 10, 64)
		if pErr != nil {
			continue
		}
		switch key {
		case "MemTotal":
			totalKiB = val
			hasTotal = true
		case "MemAvailable":
			availKiB = val
			hasAvail = true
		case "MemFree":
			freeKiB = val
		case "Buffers":
			buffersKiB = val
		case "Cached":
			cachedKiB = val
		case "SReclaimable":
			reclaimableKiB = val
		case "Shmem":
			shmemKiB = val
		}
	}
	if !hasTotal {
		return 0, 0, errors.New("missing MemTotal in /proc/meminfo")
	}
	totalBytes = totalKiB * 1024
	if hasAvail {
		freeBytes = availKiB * 1024
	} else {
		est := freeKiB + buffersKiB + cachedKiB + reclaimableKiB
		if est > shmemKiB {
			est -= shmemKiB
		} else {
			est = freeKiB
		}
		freeBytes = est * 1024
	}
	if freeBytes > totalBytes {
		freeBytes = totalBytes
	}
	return totalBytes, freeBytes, nil
}

// ComputeWorkspaceTreeHash computes a deterministic SHA-256 over the current
// working tree state of dir (using git HEAD^{tree} + dirty/untracked file hashes
// when inside a git repo, or a deterministic file walk otherwise).
func ComputeWorkspaceTreeHash(ctx context.Context, dir string) (baseCommitSHA, treeSHA256 string, err error) {
	baseCommitSHA, treeSHA256, _, err = computeWorkspaceTreeDigest(ctx, dir, true)
	return baseCommitSHA, treeSHA256, err
}

// ComputeWorkspaceTreeDigest computes a deterministic SHA-256 over the current
// working tree state of dir and additionally reports any unreadable, missing, or
// broken-symlink workspace inputs encountered during inspection.
func ComputeWorkspaceTreeDigest(ctx context.Context, dir string) (baseCommitSHA, treeSHA256 string, unreadable []string, err error) {
	return computeWorkspaceTreeDigest(ctx, dir, false)
}

func computeWorkspaceTreeDigest(ctx context.Context, dir string, failOnWalkErr bool) (baseCommitSHA, treeSHA256 string, unreadable []string, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanDir, err := validateWorkspaceDir(dir)
	if err != nil {
		return "", "", nil, err
	}

	topRaw, topErr := gitOutNoLock(ctx, cleanDir, "rev-parse", "--show-toplevel")
	if topErr == nil && strings.TrimSpace(topRaw) != "" {
		topDir := filepath.Clean(strings.TrimSpace(topRaw))
		if isDirWithinRoot(topDir, cleanDir) {
			if driverFlags, driversOK := gitDisabledDriverFlags(ctx, topDir); driversOK {
				baseCommitSHA, _ = gitOutNoLock(ctx, topDir, "rev-parse", "--verify", "HEAD")
				baseCommitSHA = strings.TrimSpace(baseCommitSHA)
				baseTreeOID, _ := gitOutNoLock(ctx, topDir, "rev-parse", "--verify", "HEAD^{tree}")
				baseTreeOID = strings.TrimSpace(baseTreeOID)

				statusArgs := append(driverFlags, "status", "--porcelain=v1", "-z", "-uall", "--ignored=no", "--no-renames")
				statusRaw, sErr := gitRawNoLock(ctx, topDir, statusArgs...)
				if sErr == nil {
					treeSHA256, unreadable, err = hashGitStatusTree(topDir, baseTreeOID, statusRaw)
					if err == nil {
						return baseCommitSHA, treeSHA256, unreadable, nil
					}
				}
			}
		}
	}

	treeSHA256, unreadable, err = hashDirectoryTree(cleanDir, failOnWalkErr)
	return "", treeSHA256, unreadable, err
}

func isDirWithinRoot(rootDir, targetDir string) bool {
	evalRoot, err := filepath.EvalSymlinks(rootDir)
	if err != nil {
		evalRoot = filepath.Clean(rootDir)
	}
	evalTarget, err := filepath.EvalSymlinks(targetDir)
	if err != nil {
		evalTarget = filepath.Clean(targetDir)
	}
	rel, err := filepath.Rel(evalRoot, evalTarget)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// gitDisabledDriverFlags disables any filter/diff external command configured in
// repository-local, included, or worktree git config. System and global configs
// are already isolated via sanitizedGitEnv; if config probing fails with any error
// other than "no matches" (exit code 1), it fails closed (ok=false) so callers
// skip git status and fall back to hashDirectoryTree.
func gitDisabledDriverFlags(ctx context.Context, topDir string) ([]string, bool) {
	raw, err := gitRawNoLock(ctx, topDir, "config", "--includes", "--name-only", "--get-regexp", `^(filter\..*\.(clean|smudge|process)|diff\..*\.(command|textconv))$`)
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 && len(bytes.TrimSpace(raw)) == 0 {
			return nil, true
		}
		return nil, false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, true
	}
	var flags []string
	seenRequired := make(map[string]struct{})
	for _, line := range strings.Split(string(raw), "\n") {
		key := strings.TrimSpace(line)
		if key == "" {
			continue
		}
		flags = append(flags, "-c", key+"=")
		lowerKey := strings.ToLower(key)
		if strings.HasPrefix(lowerKey, "filter.") {
			if lastDot := strings.LastIndexByte(key, '.'); lastDot > len("filter.") {
				reqKey := key[:lastDot] + ".required"
				if _, seen := seenRequired[reqKey]; !seen {
					seenRequired[reqKey] = struct{}{}
					flags = append(flags, "-c", reqKey+"=false")
				}
			}
		}
	}
	return flags, true
}

func sanitizedGitEnv() []string {
	env := make([]string, 0, len(os.Environ())+5)
	for _, entry := range os.Environ() {
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		upper := strings.ToUpper(entry[:eq])
		if strings.HasPrefix(upper, "GIT_") ||
			strings.HasPrefix(upper, "LD_") ||
			strings.HasPrefix(upper, "DYLD_") ||
			upper == "SSH_ASKPASS" ||
			isForbiddenEnvKey(upper) {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_OPTIONAL_LOCKS=0",
	)
	return env
}

func gitOutNoLock(ctx context.Context, dir string, args ...string) (string, error) {
	raw, err := gitRawNoLock(ctx, dir, args...)
	return string(raw), err
}

func gitRawNoLock(ctx context.Context, dir string, args ...string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	gitCtx, cancel := context.WithTimeout(ctx, gitCommandTimeout)
	defer cancel()

	fullArgs := make([]string, 0, 15+len(args))
	fullArgs = append(fullArgs,
		"-C", dir,
		"-c", "core.fsmonitor=false",
		"-c", "core.untrackedCache=false",
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.attributesFile=/dev/null",
		"-c", "protocol.ext.allow=never",
		"-c", "diff.external=",
		"-c", "core.pager=cat",
		"-c", "status.submoduleSummary=false",
		"--no-optional-locks",
	)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(gitCtx, "git", fullArgs...)
	cmd.Env = sanitizedGitEnv()
	return cmd.Output()
}

func hashGitStatusTree(topDir, baseTreeOID string, statusZ []byte) (string, []string, error) {
	type dirtyEntry struct {
		status string
		path   string
	}
	tokens := bytes.Split(statusZ, []byte{0})
	var entries []dirtyEntry
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 {
			continue
		}
		xy := string(tok[:2])
		rel := string(tok[3:])
		entries = append(entries, dirtyEntry{status: xy, path: rel})
		if xy[0] == 'R' || xy[0] == 'C' || xy[1] == 'R' || xy[1] == 'C' {
			if i+1 < len(tokens) && len(tokens[i+1]) > 0 {
				i++
				entries = append(entries, dirtyEntry{status: "SRC:" + xy, path: string(tokens[i])})
			}
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].path != entries[j].path {
			return entries[i].path < entries[j].path
		}
		return entries[i].status < entries[j].status
	})

	h := sha256.New()
	writeLenField(h, "git-worktree-v1")
	writeLenField(h, baseTreeOID)
	writeUint32(h, uint32(len(entries)))
	var unreadable []string
	for _, ent := range entries {
		writeLenField(h, ent.status)
		writeLenField(h, filepath.ToSlash(ent.path))
		fullPath := filepath.Join(topDir, ent.path)
		allowMissing := ent.status[0] == 'D' || ent.status[1] == 'D' || strings.HasPrefix(ent.status, "SRC:")
		if ok, reason := writePathContentDigestStatus(h, fullPath, allowMissing); !ok {
			unreadable = append(unreadable, fmt.Sprintf("%s (%s)", filepath.ToSlash(ent.path), reason))
		}
	}
	return hex.EncodeToString(h.Sum(nil)), unreadable, nil
}

func hashDirectoryTree(root string, failOnWalkErr bool) (string, []string, error) {
	h := sha256.New()
	writeLenField(h, "dir-walk-v1")
	var unreadable []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			rel = p
		}
		if walkErr != nil {
			if failOnWalkErr {
				return walkErr
			}
			writeLenField(h, filepath.ToSlash(rel))
			writeLenField(h, "WALK_ERR")
			unreadable = append(unreadable, fmt.Sprintf("%s (walk: %v)", filepath.ToSlash(rel), walkErr))
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if p == root {
			return nil
		}
		name := d.Name()
		if d.IsDir() && (name == ".git" || name == "node_modules") {
			return filepath.SkipDir
		}
		writeLenField(h, filepath.ToSlash(rel))
		if d.IsDir() {
			writeLenField(h, "DIR")
			return nil
		}
		if ok, reason := writePathContentDigestStatus(h, p, false); !ok {
			unreadable = append(unreadable, fmt.Sprintf("%s (%s)", filepath.ToSlash(rel), reason))
		}
		return nil
	})
	if err != nil {
		return "", unreadable, fmt.Errorf("buildbroker: walk workspace %q: %w", root, err)
	}
	return hex.EncodeToString(h.Sum(nil)), unreadable, nil
}

func writePathContentDigest(h hash.Hash, fullPath string) {
	_, _ = writePathContentDigestStatus(h, fullPath, false)
}

func writePathContentDigestStatus(h hash.Hash, fullPath string, allowMissing bool) (bool, string) {
	info, err := os.Lstat(fullPath)
	if err != nil {
		writeLenField(h, "MISSING")
		if allowMissing && errors.Is(err, os.ErrNotExist) {
			return true, ""
		}
		return false, fmt.Sprintf("lstat: %v", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, rErr := os.Readlink(fullPath)
		if rErr != nil {
			writeLenField(h, "SYMLINK_ERR")
			return false, fmt.Sprintf("readlink: %v", rErr)
		}
		writeLenField(h, "SYMLINK")
		writeLenField(h, target)
		return true, ""
	}
	if info.IsDir() {
		writeLenField(h, "DIR")
		return true, ""
	}
	writeLenField(h, fmt.Sprintf("FILE:%o:%d", info.Mode().Perm(), info.Size()))
	data, rErr := os.ReadFile(fullPath)
	if rErr != nil {
		writeLenField(h, "READ_ERR")
		return false, fmt.Sprintf("read: %v", rErr)
	}
	sum := sha256.Sum256(data)
	_, _ = h.Write(sum[:])
	return true, ""
}

// ComputePkgClosureHash computes a deterministic SHA-256 over workspace build
// manifest files and target package arguments in canonicalArgv.
func ComputePkgClosureHash(_ context.Context, workspaceDir string, canonicalArgv []string) (string, error) {
	h := sha256.New()
	writeLenField(h, "pkg-closure-v1")

	manifests := []string{"go.mod", "go.sum", "go.work", "go.work.sum", "package.json", "Cargo.toml", "Cargo.lock", "pyproject.toml", "Makefile"}
	for _, name := range manifests {
		p := filepath.Join(workspaceDir, name)
		if raw, err := os.ReadFile(p); err == nil {
			writeLenField(h, name)
			sum := sha256.Sum256(raw)
			_, _ = h.Write(sum[:])
		}
	}

	writeUint32(h, uint32(len(canonicalArgv)))
	for _, arg := range canonicalArgv {
		writeLenField(h, arg)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
