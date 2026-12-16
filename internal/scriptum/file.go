package scriptum

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxFileBytes = 2 << 20

func validatePath(path string) error {
	if path == "." || !fs.ValidPath(path) || strings.ContainsAny(path, "\\:") ||
		strings.IndexFunc(path, func(r rune) bool { return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) }) >= 0 {
		return errors.New("scriptum: expected a clean workspace-relative path")
	}
	for part := range strings.SplitSeq(path, "/") {
		if strings.EqualFold(part, ".git") || strings.HasSuffix(part, ".") || strings.HasSuffix(part, " ") {
			return errors.New("scriptum: unsafe path component")
		}
	}
	return nil
}

func validateText(s string) error {
	if len(s) > maxFileBytes {
		return fmt.Errorf("scriptum: text exceeds %d bytes", maxFileBytes)
	}
	if !utf8.ValidString(s) || strings.IndexByte(s, 0) >= 0 {
		return errors.New("scriptum: expected UTF-8 text without NUL")
	}
	return nil
}

// Pin each real directory as we descend. A Root alone permits relative
// symlinks that resolve within it, including aliases to protected paths.
func openParent(rootDir, path string) (*os.Root, string, error) {
	if !filepath.IsAbs(rootDir) {
		return nil, "", errors.New("scriptum: expected an absolute workspace root")
	}
	if err := validatePath(path); err != nil {
		return nil, "", err
	}
	dir, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, "", err
	}
	for {
		name, rest, more := strings.Cut(path, "/")
		if !more {
			return dir, name, nil
		}
		info, err := dir.Lstat(name)
		if err != nil || !info.IsDir() {
			dir.Close()
			return nil, "", fmt.Errorf("scriptum: expected directory %q without symlinks", name)
		}
		next, err := dir.OpenRoot(name)
		dir.Close()
		if err != nil {
			return nil, "", err
		}
		if opened, err := next.Stat("."); err != nil || !os.SameFile(info, opened) {
			next.Close()
			return nil, "", errors.New("scriptum: directory changed while opening")
		}
		dir, path = next, rest
	}
}

func readText(dir *os.Root, name string) (string, os.FileInfo, error) {
	info, err := dir.Lstat(name)
	if err != nil {
		return "", nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxFileBytes {
		return "", nil, fmt.Errorf("scriptum: expected a regular file of at most %d bytes", maxFileBytes)
	}
	f, err := dir.Open(name)
	if err != nil {
		return "", nil, err
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		return "", nil, errors.New("scriptum: file changed while opening")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxFileBytes+1))
	if err != nil {
		return "", nil, err
	}
	text := string(data)
	if err := validateText(text); err != nil {
		return "", nil, err
	}
	return text, info, nil
}

// ReadBase snapshots an existing text file beneath a trusted workspace root.
func ReadBase(rootDir, path string) (string, error) {
	dir, name, err := openParent(rootDir, path)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	text, _, err := readText(dir, name)
	return text, err
}

func stagingName(name string) string {
	return fmt.Sprintf(".scriptum-%x.tmp", sha256.Sum256([]byte(strings.ToLower(name))))
}

// replaceBase publishes replayed bytes once. Exclusive creation serializes
// cooperating publishers, including other processes. External editors still
// need to honor the workspace lease during the final check and rename.
func replaceBase(rootDir, path, base, result string) error {
	if err := validateText(result); err != nil {
		return err
	}
	dir, name, err := openParent(rootDir, path)
	if err != nil {
		return err
	}
	defer dir.Close()
	before, info, err := readText(dir, name)
	if err != nil {
		return err
	}
	if before != base {
		return errors.New("scriptum: workspace differs from base")
	}
	if base == result {
		return nil
	}

	tmp := stagingName(name)
	f, err := dir.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	staged, err := f.Stat()
	if err != nil {
		return errors.Join(err, f.Close(), dir.Remove(tmp))
	}
	published := false
	defer func() {
		if !published {
			if fi, err := dir.Lstat(tmp); err == nil && os.SameFile(staged, fi) {
				dir.Remove(tmp)
			}
		}
	}()
	if _, err = f.WriteString(result); err == nil {
		err = f.Chmod(info.Mode().Perm())
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if text, fi, err := readText(dir, tmp); err != nil || !os.SameFile(staged, fi) || text != result {
		return errors.New("scriptum: staged file changed before publication")
	}
	current, now, err := readText(dir, name)
	if err != nil {
		return err
	}
	if current != base || !os.SameFile(info, now) || info.Mode() != now.Mode() {
		return errors.New("scriptum: workspace changed before publication")
	}
	if err := dir.Rename(tmp, name); err != nil {
		return err
	}
	published = true
	return nil
}
