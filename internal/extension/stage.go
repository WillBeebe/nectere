package extension

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"
)

func VerifyBinary(root, command string) error {
	ms, err := Load(root, Trust())
	if err != nil {
		return err
	}
	for _, m := range ms {
		f := m.Binary(Target())
		if f.Path != "" && f.Path == command {
			_, err := checked(root, command, f.SHA256)
			return err
		}
	}
	return fmt.Errorf("unapproved extension command %s", command)
}

func helperPath(root string, m Manifest) (string, error) {
	first := m.Entry
	second := "sidecars/dag_runner/executable-agents/" + m.Name + "/agent.json"
	_, a := os.Lstat(filepath.Join(root, first))
	_, b := os.Lstat(filepath.Join(root, second))
	if a == nil && b == nil {
		return "", fmt.Errorf("duplicate helper descriptor for %s", m.Name)
	}
	if b == nil {
		return second, nil
	}
	return first, nil
}

func VerifyDescriptor(root string, m Manifest) error {
	path := m.Entry
	if m.Has(Helper) {
		var err error
		path, err = helperPath(root, m)
		if err != nil {
			return err
		}
	}
	// The host merges config.yaml, agent.md and agent.json. Do not allow
	// an extra local input to override a signed descriptor.
	entries, err := os.ReadDir(filepath.Join(root, filepath.Dir(path)))
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
		return fmt.Errorf("expected only %s for %s", filepath.Base(path), m.Name)
	}
	for _, f := range m.Files {
		if f.Path == m.Entry {
			_, err := checked(root, path, f.SHA256)
			return err
		}
	}
	return errors.New("missing agent entry")
}

func VerifyPlugin(root, platform string, k ed25519.PublicKey) ([]Manifest, error) {
	ms, err := Load(root, k)
	if err != nil {
		return nil, err
	}
	if !target.MatchString(platform) {
		return nil, errors.New("unsupported target")
	}
	for _, m := range ms {
		if m.Has(Helper) {
			f := m.Binary(platform)
			if f.Path == "" {
				return nil, fmt.Errorf("%s lacks %s binary", m.Name, platform)
			}
			if err := VerifyDescriptor(root, m); err != nil {
				return nil, err
			}
			if _, err := checked(root, f.Path, f.SHA256); err != nil {
				return nil, err
			}
			info, err := os.Stat(filepath.Join(root, f.Path))
			if err != nil || info.Mode()&0111 == 0 {
				return nil, fmt.Errorf("%s is not executable", f.Path)
			}
		} else if m.Has(Agent) {
			// Native host profiles are rendered from the signed portable source.
			if _, err := os.Lstat(filepath.Join(root, m.Entry)); err == nil {
				if err := VerifyDescriptor(root, m); err != nil {
					return nil, err
				}
			} else {
				present := false
				for _, suffix := range []string{".toml", ".md"} {
					if b, e := read(root, "agents/"+m.Name+suffix); e == nil && len(b) > 0 {
						present = true
					}
				}
				if !present {
					return nil, fmt.Errorf("missing generated profile %s", m.Name)
				}
			}
		} else {
			for _, f := range m.Files {
				if _, err := checked(root, f.Path, f.SHA256); err != nil {
					return nil, err
				}
			}
		}
	}
	return ms, nil
}

func download(base, digest string) ([]byte, error) {
	c := http.Client{Timeout: 45 * time.Second, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if r.URL.Scheme != "https" || len(via) > 4 {
			return errors.New("invalid download redirect")
		}
		return nil
	}}
	res, err := c.Get(base + digest)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("GET %s: %s", base, res.Status)
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, maxFile+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxFile || Digest(b) != digest {
		return nil, errors.New("downloaded extension digest mismatch")
	}
	return b, nil
}
func binary(cache string, f File, version string, offline bool) ([]byte, error) {
	if cache == "" {
		base, err := os.UserCacheDir()
		if err != nil {
			return nil, err
		}
		cache = filepath.Join(base, "nectere", "extensions")
	}
	b, err := checked(cache, f.SHA256, f.SHA256)
	if err == nil || !os.IsNotExist(err) {
		return b, err
	}
	if offline {
		return nil, fmt.Errorf("missing cached %s (%s) in offline mode", f.Path, f.SHA256)
	}
	b, err = download("https://registry.containerlabs.io/v1/objects/", f.SHA256)
	if err != nil {
		// Both origins carry identical, digest-addressed release objects.
		mirror := "https://github.com/WillBeebe/nectere-extensions/releases/download/v" + version + "/"
		var fallback error
		b, fallback = download(mirror, f.SHA256)
		if fallback != nil {
			return nil, errors.Join(err, fallback)
		}
	}
	return b, put(cache, f.SHA256, b, 0644)
}

// Materialize copies only authenticated portable source files, never executables.
func Materialize(root, out string, m Manifest) error {
	for _, f := range m.Files {
		if f.Target != "" {
			continue
		}
		data, err := checked(root, "extensions/objects/"+f.SHA256, f.SHA256)
		if err != nil {
			return err
		}
		if err := put(out, f.Path, data, 0644); err != nil {
			return err
		}
	}
	return nil
}

// RefreshPin imports a reviewed snapshot without signing or running packages.
// Only an existing selection can be refreshed. Approval changes require a
// separate review. Use a disposable checkout for the multi-file update.
func RefreshPin(registry, root string, sequence uint64, digest string, k ed25519.PublicKey) error {
	prev, err := pinnedIndex(root, k)
	if err != nil {
		return err
	}
	if sequence <= prev.Sequence {
		return fmt.Errorf("sequence %d must advance past %d", sequence, prev.Sequence)
	}
	data, err := checked(registry, "v1/index.json", digest)
	if err != nil {
		return err
	}
	next, err := parseIndex(data, k)
	if err != nil {
		return err
	}
	if next.Sequence != sequence {
		return fmt.Errorf("expected sequence %d, got %d", sequence, next.Sequence)
	}
	current, err := manifests(filepath.Join(root, "extensions"), prev, k)
	if err != nil {
		return err
	}
	incoming, err := manifests(filepath.Join(registry, "v1"), next, k)
	if err != nil {
		return err
	}
	if len(current) != len(incoming) {
		return errors.New("refresh changes the number of extensions")
	}
	for i, m := range current {
		n := incoming[i]
		if m.Name != n.Name || m.Entry != n.Entry || m.Protocol != n.Protocol ||
			!slices.Equal(m.Capabilities, n.Capabilities) ||
			!slices.EqualFunc(m.Files, n.Files, func(a, b File) bool {
				return a.Path == b.Path && a.Target == b.Target
			}) {
			return fmt.Errorf("refresh changes approval or file layout for %s", m.Name)
		}
		for _, f := range m.Files {
			if f.Target == "" {
				if _, err := checked(root, f.Path, f.SHA256); err != nil {
					return fmt.Errorf("refusing to overwrite a modified mirror: %w", err)
				}
			}
		}
	}
	// Pin verifies the full object set, including all target binaries, before
	// writing anything. Bind its second read to the independently supplied hash.
	return Pin(registry, root, Lock{Index: digest, Packages: next.Packages}, k)
}

// Pin stores the small signed inputs needed by host generation in the checkout.
// Large target-specific binaries remain in the content-addressed cache.
func Pin(registry, root string, lock Lock, k ed25519.PublicKey) error {
	idx, err := VerifyRegistry(registry, k)
	if err != nil {
		return err
	}
	if !slices.Equal(lock.Packages, idx.Packages) {
		return errors.New("cannot pin a lock that differs from the signed index")
	}
	data, err := checked(registry, "v1/index.json", lock.Index)
	if err != nil {
		return err
	}
	ms, err := manifests(filepath.Join(registry, "v1"), idx, k)
	if err != nil {
		return err
	}
	for i, m := range ms {
		digests := []string{idx.Packages[i].Manifest}
		for _, f := range m.Files {
			if f.Target == "" {
				digests = append(digests, f.SHA256)
			}
		}
		for _, id := range digests {
			b, err := checked(registry, "v1/objects/"+id, id)
			if err != nil {
				return err
			}
			if err := put(root, "extensions/objects/"+id, b, 0644); err != nil {
				return err
			}
		}
		if err := Materialize(root, root, m); err != nil {
			return err
		}
	}
	if err := put(root, "extensions/index.json", data, 0644); err != nil {
		return err
	}
	return put(root, "extensions.lock.json", Format(lock), 0644)
}

func Stage(root, out, platform, cache string, offline bool, k ed25519.PublicKey) error {
	ms, err := Load(root, k)
	if err != nil {
		return err
	}
	if !target.MatchString(platform) {
		return errors.New("unsupported target")
	}
	files := map[string][]byte{}
	for _, name := range []string{"extensions.lock.json", "extensions/index.json"} {
		b, err := read(root, name)
		if err != nil {
			return err
		}
		files[name] = b
	}
	var lock Lock
	if err := decode(files["extensions.lock.json"], &lock); err != nil {
		return err
	}
	binaries := map[string][]byte{}
	for i, m := range ms {
		id := lock.Packages[i].Manifest
		path := "extensions/objects/" + id
		b, err := checked(root, path, id)
		if err != nil {
			return err
		}
		files[path] = b
		for _, f := range m.Files {
			if f.Target != "" {
				continue
			}
			b, err := checked(root, f.Path, f.SHA256)
			if err != nil {
				return err
			}
			files["extensions/objects/"+f.SHA256] = b
			if m.Has(Pipeline) || m.Has(Skill) {
				files[f.Path] = b
			}
			if m.Has(Helper) {
				p, err := helperPath(out, m)
				if err != nil {
					return err
				}
				if _, err := os.Lstat(filepath.Join(out, p)); os.IsNotExist(err) {
					files[p] = b
				} else if err := VerifyDescriptor(out, m); err != nil {
					return err
				}
			}
			if m.Has(Agent) {
				// Standalone staging has no generated host profile.
				if _, a := os.Stat(filepath.Join(out, "agents", m.Name+".md")); os.IsNotExist(a) {
					if _, a := os.Stat(filepath.Join(out, "agents", m.Name+".toml")); os.IsNotExist(a) {
						files[f.Path] = b
					}
				}
			}
		}
		if m.Has(Helper) {
			f := m.Binary(platform)
			if f.Path == "" {
				return fmt.Errorf("missing %s for %s", platform, m.Name)
			}
			b, err := binary(cache, f, m.Version, offline)
			if err != nil {
				return err
			}
			binaries[f.Path] = b
		}
	}
	for name, b := range files {
		if err := put(out, name, b, 0644); err != nil {
			return err
		}
	}
	for name, b := range binaries {
		if err := put(out, name, b, 0755); err != nil {
			return err
		}
	}
	_, err = VerifyPlugin(out, platform, k)
	return err
}
