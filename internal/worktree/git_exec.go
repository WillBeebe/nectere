package worktree

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func swarmBranchTag(safeSwarm string) string {
	if idx := strings.LastIndexByte(safeSwarm, '-'); idx >= 0 && idx+1 < len(safeSwarm) {
		if tail := safeSwarm[idx+1:]; len(tail) == 8 && isHex(tail, false) {
			return strings.ToLower(tail)
		}
	}
	if len(safeSwarm) > 8 {
		return safeSwarm[len(safeSwarm)-8:]
	}
	return safeSwarm
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func branchExists(ctx context.Context, repoRoot, branch string) bool {
	refName := "refs/heads/" + branch
	if cd := resolveCommonGitDirFast(repoRoot); cd != "" {
		if _, err := os.Stat(filepath.Join(cd, "reftable")); os.IsNotExist(err) {
			if pathExists(filepath.Join(cd, filepath.FromSlash(refName))) {
				return true
			}
			rawPacked, pErr := os.ReadFile(filepath.Join(cd, "packed-refs"))
			if os.IsNotExist(pErr) || (pErr == nil && !bytes.Contains(rawPacked, []byte(refName))) {
				return false
			}
		}
	}
	_, err := gitOut(ctx, repoRoot, "show-ref", "--verify", "--quiet", refName)
	return err == nil
}

func gitIsAncestor(ctx context.Context, dir string, flags []string, ancestor, descendant string) bool {
	if len(flags) == 0 {
		flags = LocalSafeGitFlags
	}
	if ancestor == "" || descendant == "" || strings.HasPrefix(ancestor, "-") || strings.HasPrefix(descendant, "-") {
		return false
	}
	_, err := gitOutWithFlags(ctx, dir, flags, "merge-base", "--is-ancestor", "--", ancestor, descendant)
	return err == nil
}

func gitOut(ctx context.Context, dir string, args ...string) (string, error) {
	return gitOutWithFlags(ctx, dir, LocalSafeGitFlags, args...)
}

func gitOutWithFlags(ctx context.Context, dir string, flags []string, args ...string) (string, error) {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, false, args...)
	return strings.TrimSpace(string(raw)), err
}

func gitOutWithFlagsAndIdentity(ctx context.Context, dir string, flags []string, args ...string) (string, error) {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, true, args...)
	return strings.TrimSpace(string(raw)), err
}

var (
	gitBinOnce sync.Once
	gitBinPath = "git"
)

func resolvedGitBin() string {
	gitBinOnce.Do(func() {
		if p, err := exec.LookPath("git"); err == nil && p != "" {
			gitBinPath = p
		}
	})
	return gitBinPath
}

func gitRawOutWithFlags(ctx context.Context, dir string, flags, extraEnv []string, stdin []byte, identityFallback bool, args ...string) ([]byte, error) {
	fullArgs := append(slices.Clone(flags), args...)
	cmd := exec.CommandContext(ctx, resolvedGitBin(), fullArgs...)
	cmd.Dir = dir
	cmd.Env = buildGitEnv(ctx, dir, flags, extraEnv, identityFallback)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		msg := cmp.Or(strings.TrimSpace(stderr.String()), err.Error())
		return nil, fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return stdout.Bytes(), nil
}

type gitIdentityKey struct{ dir, home, globalCfg string }

type cachedGitIdentity struct {
	repoCfg, homeCfg, xdgCfg, globalCfg fileStatStamp
	needName, needEmail                 bool
}

var (
	gitIdentityCacheMu sync.Mutex
	gitIdentityCache   = make(map[gitIdentityKey]cachedGitIdentity)
)

func resolveCommonGitDirFast(dir string) string {
	gd := resolveGitDirFast(dir)
	if gd == "" {
		return ""
	}
	if commonRaw, err := os.ReadFile(filepath.Join(gd, "commondir")); err == nil {
		cd := strings.TrimSpace(string(commonRaw))
		if !filepath.IsAbs(cd) {
			cd = filepath.Join(gd, cd)
		}
		return filepath.Clean(cd)
	}
	return gd
}

func resolveGitIdentityNeeded(ctx context.Context, dir string, flags []string) (needName, needEmail bool) {
	cleanDir := cleanAbsPath(dir)
	home, globalCfg := os.Getenv("HOME"), os.Getenv("GIT_CONFIG_GLOBAL")
	key := gitIdentityKey{dir: cleanDir, home: home, globalCfg: globalCfg}

	var repoCfgPath string
	if cd := resolveCommonGitDirFast(cleanDir); cd != "" {
		repoCfgPath = filepath.Join(cd, "config")
	}
	repoSt := statStamp(repoCfgPath)
	var homeSt, xdgSt, globalSt fileStatStamp
	if home != "" {
		homeSt = statStamp(filepath.Join(home, ".gitconfig"))
		xdgSt = statStamp(filepath.Join(home, ".config", "git", "config"))
	}
	if globalCfg != "" {
		globalSt = statStamp(globalCfg)
	}

	gitIdentityCacheMu.Lock()
	if c, ok := gitIdentityCache[key]; ok && c.repoCfg == repoSt && c.homeCfg == homeSt && c.xdgCfg == xdgSt && c.globalCfg == globalSt {
		gitIdentityCacheMu.Unlock()
		return c.needName, c.needEmail
	}
	gitIdentityCacheMu.Unlock()

	needName, needEmail = true, true
	if out, err := gitOutWithFlags(ctx, dir, flags, "config", "--get-regexp", `^user\.(name|email)$`); err == nil || out != "" {
		for _, line := range strings.Split(out, "\n") {
			line = strings.TrimSpace(line)
			if v, ok := strings.CutPrefix(line, "user.name "); ok && strings.TrimSpace(v) != "" {
				needName = false
			} else if v, ok := strings.CutPrefix(line, "user.email "); ok && strings.TrimSpace(v) != "" {
				needEmail = false
			}
		}
	}

	gitIdentityCacheMu.Lock()
	if len(gitIdentityCache) >= 256 {
		clear(gitIdentityCache)
	}
	gitIdentityCache[key] = cachedGitIdentity{repoCfg: repoSt, homeCfg: homeSt, xdgCfg: xdgSt, globalCfg: globalSt, needName: needName, needEmail: needEmail}
	gitIdentityCacheMu.Unlock()
	return needName, needEmail
}

func buildGitEnv(ctx context.Context, dir string, flags, extraEnv []string, identityFallback bool) []string {
	mergedExtra := append([]string{"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"}, extraEnv...)
	env := activeconv.SanitizedSubprocessEnv(os.Environ(), mergedExtra)
	if !identityFallback {
		return env
	}
	needName, needEmail := os.Getenv("GIT_AUTHOR_NAME") == "", os.Getenv("GIT_AUTHOR_EMAIL") == ""
	if needName || needEmail {
		cfgName, cfgEmail := resolveGitIdentityNeeded(ctx, dir, flags)
		needName, needEmail = needName && cfgName, needEmail && cfgEmail
	}
	if needName {
		env = append(env, "GIT_AUTHOR_NAME=Nectere")
		if os.Getenv("GIT_COMMITTER_NAME") == "" {
			env = append(env, "GIT_COMMITTER_NAME=Nectere")
		}
	}
	if needEmail {
		env = append(env, "GIT_AUTHOR_EMAIL=nectere@local")
		if os.Getenv("GIT_COMMITTER_EMAIL") == "" {
			env = append(env, "GIT_COMMITTER_EMAIL=nectere@local")
		}
	}
	return env
}

func sanitizeSegment(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return cmp.Or(strings.Trim(b.String(), "-"), "wt")
}
