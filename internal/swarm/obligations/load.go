package obligations

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/obligation"
)

const (
	PathEnv   = "NECTERE_OBLIGATIONS"
	PinEnv    = "NECTERE_OBLIGATIONS_SHA256"
	ConfigEnv = "NECTERE_OBLIGATIONS_CONFIG"
	maxBytes  = 64 << 20
)

// SnapshotConfig is an independently managed private pointer file referenced by
// NECTERE_OBLIGATIONS_CONFIG so operators can atomically update both the manifest
// path and SHA-256 pin before sending SIGHUP to dag-runner.
type SnapshotConfig struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

func resolveConfiguredSource() (path, pin string, configured bool, err error) {
	if cfgPath, ok := os.LookupEnv(ConfigEnv); ok && strings.TrimSpace(cfgPath) != "" {
		cfgPath = strings.TrimSpace(cfgPath)
		if !filepath.IsAbs(cfgPath) {
			return "", "", true, errors.New("obligations config requires an absolute path")
		}
		b, rErr := read(cfgPath, 64<<10)
		if rErr != nil {
			return "", "", true, rErr
		}
		var cfg SnapshotConfig
		if dErr := decode(b, &cfg); dErr != nil {
			return "", "", true, dErr
		}
		return cfg.Path, cfg.SHA256, true, nil
	}
	path, pathSet := os.LookupEnv(PathEnv)
	pin, pinSet := os.LookupEnv(PinEnv)
	return path, pin, pathSet || pinSet, nil
}

var fieldName = regexp.MustCompile("^[a-z][a-z0-9_]*$")

func read(path string, limit int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("expected bounded regular obligation file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(b)) > limit {
		return nil, errors.New("cannot read bounded obligation file")
	}
	return b, nil
}

// Reject ambiguous spellings, duplicate keys and oversized arrays before
// encoding/json allocates the typed slices or folds field names.
func validShape(d *json.Decoder, depth int, name string) bool {
	t, err := d.Token()
	if err != nil || depth > 8 || t == nil {
		return false
	}
	switch t {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			k, err := d.Token()
			key, ok := k.(string)
			if err != nil || !ok || !fieldName.MatchString(key) || seen[key] || len(seen) >= 16 {
				return false
			}
			seen[key] = true
			if !validShape(d, depth+1, key) {
				return false
			}
		}
	case json.Delim('['):
		limit := decision.MaxAuthors
		switch name {
		case "entries":
			limit = decision.MaxNodes
		case "parents":
			limit = decision.MaxParents
		case "members", "bindings":
		default:
			return false
		}
		for i := 0; d.More(); i++ {
			if i >= limit || !validShape(d, depth+1, "") {
				return false
			}
		}
	default:
		return true
	}
	_, err = d.Token()
	return err == nil
}

func decode(b []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if !utf8.Valid(b) || !validShape(json.NewDecoder(bytes.NewReader(b)), 0, "") || d.Decode(out) != nil || d.Decode(new(any)) != io.EOF {
		return errors.New("invalid obligation document")
	}
	return nil
}

// Read authenticates the entire manifest against an independent raw-byte
// SHA-256 pin. Verify the signed history before using any contained fields.
func Read(path, pin string) (Manifest, error) {
	if !filepath.IsAbs(path) || !digest.MatchString(pin) {
		return Manifest{}, errors.New("obligations require an absolute path and lowercase SHA-256 pin")
	}
	b, err := read(path, maxBytes)
	if err != nil {
		return Manifest{}, err
	}
	sum := sha256.Sum256(b)
	if hex.EncodeToString(sum[:]) != pin {
		return Manifest{}, errors.New("obligation manifest pin mismatch")
	}
	var manifest Manifest
	if err := decode(b, &manifest); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

// Older Nexum releases only support Open and Load. Probe the concrete,
// independently approved Spec so the pinned module remains buildable.
type snapshotReader interface {
	ReadSnapshot(dir, head string) ([]obligation.Entry, obligation.State, error)
}

// Build reads a local Nexum store at an independently supplied head.
func Build(dir, trust string) (Manifest, error) {
	var expected struct {
		Spec     obligation.Spec `json:"spec"`
		Head     string          `json:"head"`
		Bindings []Binding       `json:"bindings"`
	}
	b, err := read(trust, 8<<20)
	if err != nil {
		return Manifest{}, err
	}
	if err := decode(b, &expected); err != nil {
		return Manifest{}, err
	}
	m := Manifest{Spec: expected.Spec, Head: expected.Head, Bindings: expected.Bindings}
	if reader, ok := any(expected.Spec).(snapshotReader); ok {
		if err := m.validatePins(); err != nil {
			return Manifest{}, err
		}
		entries, state, err := reader.ReadSnapshot(dir, expected.Head)
		if err != nil {
			return Manifest{}, err
		}
		m.Entries = entries
		if _, err := indexVerified(m, state); err != nil {
			return Manifest{}, err
		}
		return m, nil
	}
	// Check for an existing journal before Open, which can initialize a store.
	info, err := os.Lstat(filepath.Join(dir, "obligations.json"))
	if err != nil || !info.Mode().IsRegular() {
		return Manifest{}, errors.New("expected an existing Nexum obligation store")
	}
	store, err := obligation.Open(dir, expected.Spec)
	if err != nil {
		return Manifest{}, err
	}
	entries, head, err := store.Load()
	if err != nil {
		return Manifest{}, err
	}
	if expected.Head != head {
		return Manifest{}, obligation.ErrStale
	}
	m.Entries = entries
	if _, err := Verify(m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// Stage emits a new private file without overwriting an admitted snapshot.
// A pin is returned only after the bytes have been flushed and closed.
func Stage(path string, m Manifest) (string, error) {
	b, err := json.Marshal(m)
	if err != nil || len(b) > maxBytes {
		return "", errors.New("invalid or oversized obligation manifest")
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
