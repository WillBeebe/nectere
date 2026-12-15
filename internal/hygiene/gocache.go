package hygiene

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type cacheEntry struct {
	path  string
	size  int64
	mtime time.Time
}

// scanGoCache lists <00..ff>/*-a and *-d files. It never touches fuzz/,
// trim.txt, README or anything outside the 256 hash directories.
func scanGoCache(ctx context.Context, dir string) ([]cacheEntry, int64, bool, error) {
	if dir == "" {
		return nil, 0, false, nil
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
	if !fi.IsDir() {
		return nil, 0, false, ErrUnsafePath
	}
	var entries []cacheEntry
	var total int64
	for i := 0; i < 256; i++ {
		if ctx.Err() != nil {
			return entries, total, true, nil
		}
		sub := filepath.Join(dir, hex2(i))
		ents, err := os.ReadDir(sub)
		if err != nil {
			continue
		}
		for _, e := range ents {
			name := e.Name()
			if !e.Type().IsRegular() || !(strings.HasSuffix(name, "-a") || strings.HasSuffix(name, "-d")) {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}
			entries = append(entries, cacheEntry{path: filepath.Join(sub, name), size: info.Size(), mtime: info.ModTime()})
			total += info.Size()
		}
	}
	return entries, total, false, nil
}

func hex2(i int) string {
	const digits = "0123456789abcdef"
	return string([]byte{digits[i>>4], digits[i&15]})
}

func scanGoCacheStats(ctx context.Context, dir string, o TrimOptions) (GoCacheStats, error) {
	o.DryRun = true
	entries, total, _, err := scanGoCache(ctx, dir)
	if err != nil {
		return GoCacheStats{Dir: dir}, err
	}
	st := GoCacheStats{Dir: dir, Bytes: total, Files: len(entries)}
	for _, e := range entries {
		if st.OldestMTime.IsZero() || e.mtime.Before(st.OldestMTime) {
			st.OldestMTime = e.mtime
		}
	}
	if o.MaxBytes > 0 {
		res := planTrim(ctx, entries, total, o)
		st.ReclaimForBytes = res.Bytes
	}
	return st, nil
}

func trimGoCache(ctx context.Context, dir string, o TrimOptions) (TrimResult, error) {
	entries, total, partial, err := scanGoCache(ctx, dir)
	if err != nil {
		return TrimResult{}, err
	}
	res := planTrim(ctx, entries, total, o)
	res.Partial = res.Partial || partial
	return res, nil
}

// planTrim removes (or, in dry-run, counts) the least recently used entries
// until the total fits 90% of MaxBytes, never going newer than Now-MinAge.
// Deleting an output whose index entry survives is safe: Go treats a missing
// or short output file as a cache miss.
func planTrim(ctx context.Context, entries []cacheEntry, total int64, o TrimOptions) TrimResult {
	res := TrimResult{TotalBefore: total, TotalAfter: total}
	if o.MaxBytes <= 0 || total <= o.MaxBytes {
		return res
	}
	now := o.Now
	if now.IsZero() {
		now = time.Now()
	}
	slices.SortFunc(entries, func(a, b cacheEntry) int { return a.mtime.Compare(b.mtime) })
	floor := now.Add(-o.MinAge)
	target := o.MaxBytes / 10 * 9
	for _, e := range entries {
		if total <= target || !e.mtime.Before(floor) {
			break
		}
		if ctx.Err() != nil {
			res.Partial = true
			break
		}
		if !o.DryRun {
			if err := os.Remove(e.path); err != nil && !os.IsNotExist(err) {
				res.Skipped++
				continue
			}
		}
		total -= e.size
		res.Files++
		res.Bytes += e.size
		res.Cutoff = e.mtime
	}
	res.TotalAfter = total
	return res
}

func dirBytes(ctx context.Context, dir string) (int64, int) {
	var n int64
	var files int
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if ctx.Err() != nil {
			return filepath.SkipAll
		}
		if d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
				files++
			}
		}
		return nil
	})
	return n, files
}
