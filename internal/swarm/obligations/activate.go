package obligations

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/obligation"
)

type frontier struct {
	Head     string    `json:"head"`
	Count    int       `json:"count"`
	Bindings []Binding `json:"bindings"`
}

// Holder retains the obligations.v1 directory lock across live SIGHUP reloads
// and exposes the current verified Policy via lock-free atomic loads.
type Holder struct {
	mu      sync.Mutex
	dataDir string
	locked  bool
	closed  bool
	release func()
	policy  atomic.Pointer[Policy]
}

// Activate is opt-in for a fresh data root. Once protected, a restart
// requires the pinned history, including every previously admitted binding.
// Hold the directory lock until shutdown so a second process cannot advance
// the head while the first still grants claims against an older snapshot.
func Activate(dataDir string) (*Policy, func(), error) {
	h, err := Open(dataDir)
	if err != nil {
		return nil, nil, err
	}
	return h.Policy(), h.Close, nil
}

// Open activates obligations (if configured or previously admitted) and returns
// a Holder whose directory lock persists across live Reload calls until Close.
func Open(dataDir string) (*Holder, error) {
	h := &Holder{dataDir: dataDir}
	dir := filepath.Join(dataDir, "obligations.v1")
	info, err := os.Lstat(dir)
	first := errors.Is(err, os.ErrNotExist)
	if !first && (err != nil || !info.IsDir()) {
		return nil, errors.New("unreadable obligation state directory")
	}
	path, pin, configured, err := resolveConfiguredSource()
	if err != nil {
		return nil, err
	}
	if first && !configured {
		return h, nil
	}
	if path == "" || pin == "" || dataDir == "" {
		return nil, fmt.Errorf("obligations require %s, %s (or %s) and a durable data directory", PathEnv, PinEnv, ConfigEnv)
	}
	m, err := Read(path, pin)
	if err != nil {
		return nil, err
	}
	p, err := Verify(m)
	if err != nil {
		return nil, err
	}
	if first {
		if err := os.MkdirAll(dataDir, 0700); err != nil {
			return nil, err
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return nil, err
		}
	}
	release, err := lock(dir)
	if err != nil {
		return nil, err
	}
	if _, err := p.advance(filepath.Join(dir, "frontier.json"), first, m); err != nil {
		release()
		return nil, err
	}
	h.locked = true
	h.release = release
	h.policy.Store(p)
	return h, nil
}

// Policy returns the currently active verified Policy snapshot (or nil if disabled).
func (h *Holder) Policy() *Policy {
	if h == nil {
		return nil
	}
	return h.policy.Load()
}

// Reload re-reads and verifies the configured obligation snapshot, enforces
// strictly monotonic frontier advancement while holding the existing directory
// lock, and atomically swaps the active Policy only after frontier.json is
// durably persisted. On any failure, the previous Policy remains active.
func (h *Holder) Reload() (*Policy, bool, error) {
	if h == nil {
		return nil, false, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return h.policy.Load(), false, errors.New("obligations holder closed")
	}
	dir := filepath.Join(h.dataDir, "obligations.v1")
	info, statErr := os.Lstat(dir)
	first := !h.locked && errors.Is(statErr, os.ErrNotExist)
	if !first && (statErr != nil || !info.IsDir()) {
		return h.policy.Load(), false, errors.New("unreadable obligation state directory")
	}
	path, pin, configured, err := resolveConfiguredSource()
	if err != nil {
		return h.policy.Load(), false, err
	}
	if first && !configured {
		return nil, false, nil
	}
	if path == "" || pin == "" || h.dataDir == "" {
		return h.policy.Load(), false, fmt.Errorf("obligations require %s, %s (or %s) and a durable data directory", PathEnv, PinEnv, ConfigEnv)
	}
	m, err := Read(path, pin)
	if err != nil {
		return h.policy.Load(), false, err
	}
	p, err := Verify(m)
	if err != nil {
		return h.policy.Load(), false, err
	}
	if !h.locked {
		if first {
			if err := os.MkdirAll(h.dataDir, 0700); err != nil {
				return h.policy.Load(), false, err
			}
			if err := os.Mkdir(dir, 0700); err != nil {
				return h.policy.Load(), false, err
			}
		}
		release, err := lock(dir)
		if err != nil {
			return h.policy.Load(), false, err
		}
		if _, err := p.advance(filepath.Join(dir, "frontier.json"), first, m); err != nil {
			release()
			return h.policy.Load(), false, err
		}
		h.locked = true
		h.release = release
		h.policy.Store(p)
		return p, true, nil
	}
	changed, err := p.advance(filepath.Join(dir, "frontier.json"), false, m)
	if err != nil {
		return h.policy.Load(), false, err
	}
	if changed {
		h.policy.Store(p)
	}
	return h.policy.Load(), changed, nil
}

// Close releases the held directory lock. Safe to call multiple times.
func (h *Holder) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	if h.release != nil {
		h.release()
		h.release = nil
	}
	h.locked = false
}

func (p *Policy) advance(path string, first bool, m Manifest) (bool, error) {
	if !first {
		raw, err := read(path, 8<<20)
		if err != nil {
			return false, err
		}
		var prev frontier
		// Each signed entry binds the spec and the preceding admission tip.
		if decode(raw, &prev) != nil || prev.Count < 1 || prev.Count > len(m.Entries) ||
			m.Entries[prev.Count-1].ID() != prev.Head || len(prev.Bindings) == 0 {
			return false, obligation.ErrStale
		}
		for _, b := range prev.Bindings {
			if b.Member == "" || p.workers[b.Swarm][b.Worker] != b.Member {
				return false, errors.New("obligation binding removed or reassigned")
			}
		}
		if prev.Count == len(m.Entries) && len(prev.Bindings) == len(m.Bindings) {
			return false, nil
		}
	}
	b, err := json.Marshal(frontier{m.Head, len(m.Entries), m.Bindings})
	if err != nil {
		return false, err
	}
	if err := backend.WriteFileDurably(path, b); err != nil {
		return false, err
	}
	return true, nil
}
