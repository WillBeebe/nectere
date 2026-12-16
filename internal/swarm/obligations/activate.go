package obligations

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/obligation"
)

type frontier struct {
	Head     string    `json:"head"`
	Count    int       `json:"count"`
	Bindings []Binding `json:"bindings"`
}

// Activate is opt-in for a fresh data root. Once protected, a restart
// requires the pinned history, including every previously admitted binding.
// Hold the directory lock until shutdown so a second process cannot advance
// the head while the first still grants claims against an older snapshot.
func Activate(dataDir string) (*Policy, func(), error) {
	dir := filepath.Join(dataDir, "obligations.v1")
	info, err := os.Lstat(dir)
	first := errors.Is(err, os.ErrNotExist)
	if !first && (err != nil || !info.IsDir()) {
		return nil, nil, errors.New("unreadable obligation state directory")
	}
	path, configured := os.LookupEnv(PathEnv)
	pin, pinned := os.LookupEnv(PinEnv)
	if first && !configured && !pinned {
		return nil, func() {}, nil
	}
	if path == "" || pin == "" || dataDir == "" {
		return nil, nil, fmt.Errorf("obligations require %s, %s and a durable data directory", PathEnv, PinEnv)
	}
	m, err := Read(path, pin)
	if err != nil {
		return nil, nil, err
	}
	p, err := Verify(m)
	if err != nil {
		return nil, nil, err
	}
	if first {
		if err := os.MkdirAll(dataDir, 0700); err != nil {
			return nil, nil, err
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return nil, nil, err
		}
	}
	release, err := lock(dir)
	if err != nil {
		return nil, nil, err
	}
	if err := p.advance(filepath.Join(dir, "frontier.json"), first, m); err != nil {
		release()
		return nil, nil, err
	}
	return p, release, nil
}

func (p *Policy) advance(path string, first bool, m Manifest) error {
	if !first {
		raw, err := read(path, 8<<20)
		if err != nil {
			return err
		}
		var prev frontier
		// Each signed entry binds the spec and the preceding admission tip.
		if decode(raw, &prev) != nil || prev.Count < 1 || prev.Count > len(m.Entries) ||
			m.Entries[prev.Count-1].ID() != prev.Head || len(prev.Bindings) == 0 {
			return obligation.ErrStale
		}
		for _, b := range prev.Bindings {
			if b.Member == "" || p.workers[b.Swarm][b.Worker] != b.Member {
				return errors.New("obligation binding removed or reassigned")
			}
		}
		if prev.Count == len(m.Entries) && len(prev.Bindings) == len(m.Bindings) {
			return nil
		}
	}
	b, err := json.Marshal(frontier{m.Head, len(m.Entries), m.Bindings})
	if err != nil {
		return err
	}
	return backend.WriteFileDurably(path, b)
}
