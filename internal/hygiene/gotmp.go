package hygiene

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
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
		if err != nil || now.Sub(fi.ModTime()) < o.MinAge {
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
