package extension

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Files must be regular, bounded and rooted in the signed package. Refuse
// aliases even when a symlink happens to resolve inside the package.
func read(root, name string) ([]byte, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("invalid path %q", name)
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	p := ""
	for _, part := range strings.Split(name, "/") {
		p = filepath.Join(p, part)
		info, err := r.Lstat(p)
		if err != nil {
			return nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || (!info.IsDir() && !info.Mode().IsRegular()) || info.Size() > maxFile {
			return nil, fmt.Errorf("unsafe or oversized file %s", name)
		}
	}
	f, err := r.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxFile+1))
	if len(b) > maxFile {
		return nil, fmt.Errorf("oversized %s", name)
	}
	return b, err
}
func checked(root, name, expected string) ([]byte, error) {
	b, err := read(root, name)
	if err != nil {
		return nil, err
	}
	if Digest(b) != expected {
		return nil, fmt.Errorf("SHA-256 mismatch for %s", name)
	}
	return b, nil
}
func put(root, name string, data []byte, mode fs.FileMode) error {
	if !fs.ValidPath(name) {
		return fmt.Errorf("invalid output path %q", name)
	}
	if err := os.MkdirAll(root, 0755); err != nil {
		return err
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer r.Close()
	dir := filepath.Dir(name)
	if err = r.MkdirAll(dir, 0755); err != nil {
		return err
	}
	if old, e := read(root, name); e == nil && bytes.Equal(old, data) {
		return r.Chmod(name, mode)
	}
	tmp := fmt.Sprintf("%s.%d.tmp", name, os.Getpid())
	f, err := r.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	defer r.Remove(tmp)
	_, err = f.Write(data)
	cerr := f.Close()
	if err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	return r.Rename(tmp, name)
}
func exact(root string, names map[string]bool) error {
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if !d.Type().IsRegular() || !names[filepath.ToSlash(rel)] {
			return fmt.Errorf("undeclared or irregular file %s", rel)
		}
		return nil
	})
}
func packageFiles(dir string, m *Manifest, fill bool, visit func(File, []byte) error) error {
	names := map[string]bool{ManifestName: true}
	for i, f := range m.Files {
		names[f.Source()] = true
		b, err := read(dir, f.Source())
		if err != nil {
			return err
		}
		if fill && f.SHA256 == "" {
			m.Files[i].SHA256 = Digest(b)
		} else if f.SHA256 != Digest(b) {
			return fmt.Errorf("SHA-256 mismatch for %s", f.Source())
		}
		if visit != nil {
			if err := visit(m.Files[i], b); err != nil {
				return err
			}
		}
	}
	return exact(dir, names)
}
func VerifyDirectory(dir string, k ed25519.PublicKey) (Manifest, error) {
	b, err := read(dir, ManifestName)
	if err != nil {
		return Manifest{}, err
	}
	m, err := ParseManifest(b, k)
	if err != nil {
		return m, err
	}
	return m, packageFiles(dir, &m, false, nil)
}

// Publish builds a fresh snapshot. A publisher transfers only a fully verified
// snapshot, staging all immutable objects before activating the single index.
func Publish(root string, dirs []string, seq uint64, key ed25519.PrivateKey) (Lock, error) {
	var lock Lock
	if seq == 0 || len(dirs) == 0 || len(key) != ed25519.PrivateKeySize {
		return lock, errors.New("expected positive sequence, packages and signing key")
	}
	if _, err := os.Lstat(filepath.Join(root, "v1")); !os.IsNotExist(err) {
		return lock, errors.New("use a fresh registry output directory")
	}
	idx := Index{Schema: 1, Sequence: seq}
	for _, dir := range dirs {
		raw, err := read(dir, ManifestName)
		if err != nil {
			return lock, err
		}
		var m Manifest
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&m); err != nil {
			return lock, err
		}
		if !json.Valid(raw) {
			return lock, errors.New("invalid manifest")
		}
		m.Signature = ""
		err = packageFiles(dir, &m, true, func(f File, b []byte) error { return put(root, "v1/objects/"+f.SHA256, b, 0644) })
		if err != nil {
			return lock, err
		}
		if err = m.Validate(); err != nil {
			return lock, err
		}
		m.Signature = sign(manifestDomain, m, key)
		data := Format(m)
		if err = put(dir, ManifestName, data, 0644); err != nil {
			return lock, err
		}
		if err = put(root, "v1/objects/"+Digest(data), data, 0644); err != nil {
			return lock, err
		}
		idx.Packages = append(idx.Packages, Entry{m.Name, m.Version, Digest(data), m.Has(Witness)})
	}
	slices.SortFunc(idx.Packages, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	idx.Signature = sign(indexDomain, idx, key)
	data := Format(idx)
	if err := put(root, "v1/index.json", data, 0644); err != nil {
		return lock, err
	}
	if _, err := VerifyRegistry(root, key.Public().(ed25519.PublicKey)); err != nil {
		return lock, err
	}
	return Lock{Index: Digest(data), Packages: idx.Packages}, nil
}
func manifests(root string, idx Index, k ed25519.PublicKey) ([]Manifest, error) {
	var out []Manifest
	paths := map[string]string{}
	for _, e := range idx.Packages {
		b, err := checked(root, "objects/"+e.Manifest, e.Manifest)
		if err != nil {
			return nil, err
		}
		m, err := ParseManifest(b, k)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name, err)
		}
		if e.Name != m.Name || e.Version != m.Version || e.Witness != m.Has(Witness) {
			return nil, fmt.Errorf("index differs from manifest for %s", e.Name)
		}
		for _, f := range m.Files {
			if owner := paths[f.Path]; owner != "" && owner != m.Name {
				return nil, fmt.Errorf("conflicting destination %s", f.Path)
			}
			paths[f.Path] = m.Name
		}
		out = append(out, m)
	}
	return out, nil
}
func VerifyRegistry(root string, k ed25519.PublicKey) (Index, error) {
	b, err := read(root, "v1/index.json")
	if err != nil {
		return Index{}, err
	}
	idx, err := parseIndex(b, k)
	if err != nil {
		return idx, err
	}
	ms, err := manifests(filepath.Join(root, "v1"), idx, k)
	if err != nil {
		return idx, err
	}
	names := map[string]bool{"v1/index.json": true}
	for i, m := range ms {
		names["v1/objects/"+idx.Packages[i].Manifest] = true
		for _, f := range m.Files {
			path := "v1/objects/" + f.SHA256
			names[path] = true
			if _, err := checked(root, path, f.SHA256); err != nil {
				return idx, err
			}
		}
	}
	return idx, exact(root, names)
}

// Load authenticates the pinned metadata and portable inputs. Binaries are
// checked separately at launch so a missing helper can resume after repair.
func Load(root string, k ed25519.PublicKey) ([]Manifest, error) {
	b, err := read(root, "extensions.lock.json")
	if err != nil {
		return nil, err
	}
	var lock Lock
	if err := decode(b, &lock); err != nil {
		return nil, err
	}
	data, err := checked(root, "extensions/index.json", lock.Index)
	if err != nil {
		return nil, err
	}
	idx, err := parseIndex(data, k)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(idx.Packages, lock.Packages) {
		return nil, errors.New("extension lock does not match signed index")
	}
	ms, err := manifests(filepath.Join(root, "extensions"), idx, k)
	if err != nil {
		return nil, err
	}
	for _, m := range ms {
		for _, f := range m.Files {
			if f.Target == "" {
				if _, err := checked(root, "extensions/objects/"+f.SHA256, f.SHA256); err != nil {
					return nil, err
				}
			}
		}
	}
	return ms, nil
}
