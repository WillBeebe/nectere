package hygiene

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var (
	goBuildDirRE = regexp.MustCompile(`^go-build[0-9]+$`)
	testDirRE    = regexp.MustCompile(`^Test[A-Za-z0-9_]+[0-9]+$`)
	testChildRE  = regexp.MustCompile(`^[0-9]{3}$`)
)

// isGoTempName reports whether name in dir looks like a Go work dir or a
// t.TempDir() parent (whose only children are 001-style dirs).
func isGoTempName(dir, name string) bool {
	if goBuildDirRE.MatchString(name) {
		return true
	}
	if !testDirRE.MatchString(name) {
		return false
	}
	kids, err := os.ReadDir(filepath.Join(dir, name))
	if err != nil || len(kids) == 0 {
		return false
	}
	for _, k := range kids {
		if !k.IsDir() || !testChildRE.MatchString(k.Name()) {
			return false
		}
	}
	return true
}

func reapGoTemp(ctx context.Context, tmpDir string, o ReapOptions) (ReapResult, error) {
	var res ReapResult
	if tmpDir == "" {
		return res, nil
	}
	tmpDir = filepath.Clean(tmpDir)
	ents, err := os.ReadDir(tmpDir)
	if err != nil {
		if os.IsNotExist(err) {
			return res, nil
		}
		return res, err
	}
	now := o.Now
	if now.IsZero() {
		now = time.Now()
	}
	uid := o.UID
	if uid == 0 {
		uid = os.Getuid()
	}
	home, _ := os.UserHomeDir()
	senv := SafetyEnv{Home: home, UID: uid, AllowedRoots: []string{tmpDir}, ProcRoot: o.ProcRoot}
	for _, e := range ents {
		if ctx.Err() != nil {
			res.Partial = true
			break
		}
		if !e.IsDir() || !isGoTempName(tmpDir, e.Name()) {
			continue
		}
		p := filepath.Join(tmpDir, e.Name())
		fi, err := e.Info()
		if err != nil {
			continue
		}
		stale, err := isDirStale(ctx, p, fi, o.MinAge, now)
		if err != nil {
			if ctx.Err() != nil {
				res.Partial = true
				break
			}
			res.Skipped++
			continue
		}
		if !stale {
			continue
		}
		if err := checkDeletable(p, senv); err != nil {
			res.Skipped++
			continue
		}
		var size int64
		if o.DryRun {
			size, _ = dirBytes(ctx, p)
		} else {
			size, err = removeTreeSafely(p, senv, false)
			if err != nil {
				res.Skipped++
				continue
			}
		}
		res.Dirs++
		res.Bytes += size
		res.Paths = append(res.Paths, p)
	}
	return res, nil
}

var errFreshDescendant = errors.New("hygiene: fresh descendant")

// isDirStale reports whether root, every descendant inside it, and any linked
// gitdir HEAD/index metadata are all at least minAge old as of now.
func isDirStale(ctx context.Context, root string, rootInfo fs.FileInfo, minAge time.Duration, now time.Time) (bool, error) {
	if rootInfo == nil {
		var err error
		rootInfo, err = os.Lstat(root)
		if err != nil {
			return false, err
		}
	}
	if now.Sub(rootInfo.ModTime()) < minAge {
		return false, nil
	}
	walkErr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if p == root {
			return nil
		}
		fi, infoErr := d.Info()
		if infoErr != nil {
			if errors.Is(infoErr, fs.ErrNotExist) {
				return nil
			}
			return infoErr
		}
		if now.Sub(fi.ModTime()) < minAge {
			return errFreshDescendant
		}
		if d.Name() == ".git" && d.Type().IsRegular() {
			if fresh, gErr := hasFreshLinkedGitHead(filepath.Dir(p), minAge, now); gErr != nil {
				return gErr
			} else if fresh {
				return errFreshDescendant
			}
		}
		return nil
	})
	if walkErr != nil {
		if errors.Is(walkErr, errFreshDescendant) {
			return false, nil
		}
		return false, walkErr
	}
	return true, nil
}

func hasFreshLinkedGitHead(root string, minAge time.Duration, now time.Time) (bool, error) {
	dotGit := filepath.Join(root, ".git")
	fi, err := os.Lstat(dotGit)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if !fi.Mode().IsRegular() || fi.Size() > 4096 {
		return false, nil
	}
	raw, err := os.ReadFile(dotGit)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	var gitDir string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(line, "gitdir:"); ok {
			gitDir = strings.TrimSpace(rest)
			break
		}
	}
	if gitDir == "" {
		return false, nil
	}
	if !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(root, gitDir)
	}
	gitDir = filepath.Clean(gitDir)
	for _, rel := range []string{"HEAD", "index", filepath.Join("logs", "HEAD")} {
		mfi, mErr := os.Lstat(filepath.Join(gitDir, rel))
		if mErr == nil && now.Sub(mfi.ModTime()) < minAge {
			return true, nil
		}
	}
	return false, nil
}
