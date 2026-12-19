package memoria

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
)

// Event records two context symbols and an observed outcome, each in 0..2.
type Event struct{ A, B, Outcome int }

// Batch is one writer's complete contribution. A room accepts each ID once.
type Batch struct {
	ID     string
	Events [12]Event
}

// Current returns the room's latest version, or "" if none has been published.
// The pointer is mutable. Use Open with an independent pin to verify a snapshot.
func Current(dir, room string) (string, error) {
	if dir == "" || !roomName.MatchString(room) {
		return "", errors.New("memoria: invalid directory or room")
	}
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer root.Close()
	return current(root, room)
}

func current(root *os.Root, room string) (string, error) {
	raw, err := readLimited(root, room+"/current", 64)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !digest.Match(raw) {
		return "", errors.New("memoria: invalid current version")
	}
	return string(raw), nil
}

func readLimited(root *os.Root, name string, limit int64) ([]byte, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("memoria: invalid file type or excessive size")
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, limit+1))
}

func hash(raw []byte) string { return fmt.Sprintf("%x", sha256.Sum256(raw)) }

func registry(root *os.Root, name string, bank snapshot) ([]string, error) {
	// Each quoted ID occupies at most 65 bytes plus a comma.
	raw, err := readLimited(root, name, 66*int64(bank.Writers)+1)
	if err != nil {
		return nil, err
	}
	var ids []string
	if hash(raw) != bank.Registry || json.Unmarshal(raw, &ids) != nil || len(ids) != bank.Writers {
		return nil, errors.New("memoria: corrupt registry")
	}
	for i, id := range ids {
		if !roomName.MatchString(id) || (i > 0 && id <= ids[i-1]) {
			return nil, errors.New("memoria: invalid writer registry")
		}
	}
	canonical, err := json.Marshal(ids)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, errors.New("memoria: noncanonical registry")
	}
	return ids, nil
}

const maxWriters = 1_000_000

func validateRequest(dir, room, expected string, batches []Batch) error {
	if dir == "" || !roomName.MatchString(room) || (expected != "" && !digest.MatchString(expected)) {
		return errors.New("memoria: invalid directory, room or base version")
	}
	if len(batches) == 0 || len(batches) > maxWriters {
		return errors.New("memoria: invalid batch count")
	}
	return nil
}

// Preview computes the version that would follow expected, independently of
// current. It writes nothing, even when previewing a room's initial version.
func Preview(dir, room, expected string, batches []Batch) (string, error) {
	if err := validateRequest(dir, room, expected, batches); err != nil {
		return "", err
	}
	var root *os.Root
	if expected != "" {
		var err error
		root, err = os.OpenRoot(dir)
		if err != nil {
			return "", err
		}
		defer root.Close()
	}
	p, err := build(root, room, expected, batches)
	return p.version, err
}

// Publish appends observations to exactly the expected version. An empty
// expected version only creates a new room. The directory lock interoperates
// with memory.cjs, and current is replaced only after both files are visible.
func Publish(dir, room, expected string, batches []Batch) (version string, err error) {
	if err := validateRequest(dir, room, expected, batches); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := root.Mkdir(room, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	info, err := root.Lstat(room)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", errors.New("memoria: invalid room directory")
	}
	lock := room + "/.publishing"
	if err := root.Mkdir(lock, 0700); err != nil {
		return "", fmt.Errorf("memoria: acquire publisher lock: %w", err)
	}
	defer func() { err = errors.Join(err, root.Remove(lock)) }()
	base, err := current(root, room)
	if err != nil {
		return "", err
	}
	if base != expected {
		return "", errors.New("memoria: stale base")
	}
	p, err := build(root, room, base, batches)
	if err != nil {
		return "", err
	}
	for _, file := range []struct {
		name string
		data []byte
	}{
		{p.version + ".ids", p.ids},
		{p.version + ".json", p.raw},
		{"current", []byte(p.version)},
	} {
		if err := replace(root, lock+"/next", room+"/"+file.name, file.data); err != nil {
			return "", err
		}
	}
	return p.version, nil
}

type publication struct {
	version  string
	ids, raw []byte
}

func build(root *os.Root, room, base string, batches []Batch) (publication, error) {
	bank := snapshot{Schema: Schema, Group: room, Counts: make([]int, 27)}
	var ids []string
	if base != "" {
		r, err := Open(root.FS(), room, base)
		if err != nil {
			return publication{}, err
		}
		bank = r.bank
		bank.Previous = &base
		if len(batches) > maxWriters-bank.Writers {
			return publication{}, errors.New("memoria: writer limit exceeded")
		}
		ids, err = registry(root, room+"/"+base+".ids", bank)
		if err != nil {
			return publication{}, err
		}
	}
	for i := range batches {
		b := &batches[i]
		if !roomName.MatchString(b.ID) {
			return publication{}, errors.New("memoria: invalid writer ID")
		}
		ids = append(ids, b.ID)
		for _, e := range b.Events {
			if uint(e.A) > 2 || uint(e.B) > 2 || uint(e.Outcome) > 2 {
				return publication{}, errors.New("memoria: invalid event")
			}
			bank.Counts[(3*e.A+e.B)*3+e.Outcome]++
		}
	}
	slices.Sort(ids)
	if len(slices.Compact(ids)) != len(ids) {
		return publication{}, errors.New("memoria: duplicate writer")
	}
	idBytes, err := json.Marshal(ids)
	if err != nil {
		return publication{}, err
	}
	bank.Writers = len(ids)
	bank.Registry = hash(idBytes)
	raw, err := json.Marshal(bank)
	if err != nil {
		return publication{}, err
	}
	return publication{version: hash(raw), ids: idBytes, raw: raw}, nil
}

func replace(root *os.Root, tmp, dest string, data []byte) error {
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return root.Rename(tmp, dest)
}
