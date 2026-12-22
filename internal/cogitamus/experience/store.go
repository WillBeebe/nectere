package experience

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

// One publisher per daemon data directory. All swarms under that manager
// share a writer. Neither inference nor board calls acquire the writer lock.
type Store struct {
	dir           string
	beforePinHook func() error
	afterPinHook  func() error
	mu            sync.Mutex
}

func NewStore(dir string) *Store { return &Store{dir: dir} }

type ledger struct {
	Version string
	Seen    map[string]string
	Tail    []memoria.Event
	// Write the intent before advancing the Memoria head so that interrupted
	// publications can be resumed without losing a tail or double counting.
	Pending []memoria.Batch `json:",omitempty"`
}

func digest(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }

func writeFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".new-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func (s *Store) save(l *ledger) error {
	raw, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return writeFile(filepath.Join(s.dir, "ledger.json"), raw)
}

func (s *Store) complete(l *ledger) error {
	current, err := memoria.Current(s.dir, Room)
	if err != nil {
		return err
	}
	if len(l.Pending) == 0 {
		if current != l.Version {
			return errors.New("experience: ledger head mismatch")
		}
		return nil
	}
	target, err := memoria.Preview(s.dir, Room, l.Version, l.Pending)
	if err != nil {
		return err
	}
	if current == l.Version {
		current, err = memoria.Publish(s.dir, Room, l.Version, l.Pending)
		if err != nil {
			return err
		}
	}
	if current != target {
		return errors.New("experience: unexpected publication")
	}
	if _, err := Load(s.dir, current); err != nil {
		return err
	}
	l.Version = current
	l.Pending = nil
	return s.save(l)
}

func (s *Store) load() (*ledger, error) {
	if s.dir == "" {
		return nil, errors.New("experience: missing data directory")
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, err
	}
	l := &ledger{Seen: map[string]string{}}
	raw, err := os.ReadFile(filepath.Join(s.dir, "ledger.json"))
	if err == nil {
		if err = json.Unmarshal(raw, l); err != nil || l.Seen == nil || len(l.Tail) >= 12 {
			return nil, errors.New("experience: invalid ledger")
		}
		for _, e := range l.Tail {
			if !valid(e) {
				return nil, errors.New("experience: invalid pending observation")
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return l, s.complete(l)
}

// Pin keeps a cold start cold even if the manager restarts mid-swarm.
func (s *Store) Pin(id string) (*Model, error) {
	if id == "" || s.dir == "" {
		return nil, errors.New("experience: missing swarm identity or directory")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.dir, "pins", digest([]byte(id)))
	if raw, err := os.ReadFile(path); err == nil {
		dp, _, err := parseSavedPin(raw)
		if err != nil {
			return nil, err
		}
		return Load(s.dir, dp.LocalRoomSHA256)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := s.load()
	if err != nil {
		return nil, err
	}
	m, err := Load(s.dir, l.Version)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	raw, _ := json.Marshal(l.Version)
	if err = writeFile(path, raw); err != nil {
		return nil, err
	}
	return m, nil
}

func valid(e memoria.Event) bool {
	return e.A >= 0 && e.A < 3 && e.B >= 0 && e.B < 3 && e.Outcome >= 0 && e.Outcome < 3
}

// Learn is idempotent per completed swarm. Only independently observed labels
// belong here. A changed replay is rejected, even while samples are pending.
func (s *Store) Learn(id string, events []memoria.Event) error {
	if id == "" {
		return errors.New("experience: missing swarm identity")
	}
	if len(events) == 0 {
		return nil
	}
	for _, e := range events {
		if !valid(e) {
			return errors.New("experience: invalid event")
		}
	}
	raw, _ := json.Marshal(events)
	key, content := digest([]byte(id)), digest(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	l, err := s.load()
	if err != nil {
		return err
	}
	if prev, ok := l.Seen[key]; ok {
		if prev != content {
			return errors.New("experience: conflicting observations for a completed swarm")
		}
		return nil
	}
	l.Seen[key] = content
	rows := append(l.Tail, events...)
	for i := 0; len(rows) >= 12; i++ {
		// Room limits contributor IDs to 63 ASCII characters.
		h := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d", key, content, i)))
		batch := memoria.Batch{ID: hex.EncodeToString(h[:30]), Events: [12]memoria.Event(rows[:12])}
		l.Pending = append(l.Pending, batch)
		rows = rows[12:]
	}
	l.Tail = slices.Clone(rows)
	if err = s.save(l); err != nil {
		return err
	}
	return s.complete(l)
}
