package codex

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

// ErrMissing means no certified value is available for a writer.
var ErrMissing = errors.New("codex: record not found")

// Memory is a local database with three logical owners in the same process.
// All three use real receipt signatures. They share a failure domain in
// practice. Use separate Nodes over Comlink for isolation between hosts.
type Memory struct {
	ring    *Ring
	hosts   []Host
	keys    []nex.Identity
	mu      sync.RWMutex
	stores  map[string]*Store
	primary *Store
}

func NewMemory() (*Memory, error) {
	m := new(Memory)
	for i := range Replicas {
		key, err := nex.NewIdentity()
		if err != nil {
			return nil, err
		}
		pub, err := key.Public()
		if err != nil {
			return nil, err
		}
		m.keys = append(m.keys, key)
		m.hosts = append(m.hosts, Host{Key: pub, Domain: fmt.Sprintf("local-%d", i)})
	}
	r, err := New(m.hosts)
	if err != nil {
		return nil, err
	}
	m.ring = r
	return m, nil
}

// Hosts returns independent public pins to bind into the application plan.
func (m *Memory) Hosts() []Host {
	hosts := slices.Clone(m.hosts)
	for i := range hosts {
		p := &hosts[i].Key
		p.Signing = slices.Clone(p.Signing)
		p.Encryption = slices.Clone(p.Encryption)
	}
	return hosts
}

func (m *Memory) Ring() *Ring { return m.ring }

// Bind opens exactly one immutable session. The application must bind the
// host pins, writer roster and a fresh nonce into session and verify signed
// records against that same context. Each logical owner runs verify, so it
// must be safe to call concurrently and must not call back into m.
func (m *Memory) Bind(session string, writers []string, verify func(Record) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.primary != nil || len(m.keys) != Replicas {
		return errors.New("codex: memory already bound or closed")
	}
	stores := make(map[string]*Store, Replicas)
	for _, key := range m.keys {
		n, err := NewNode(m.ring, key, session, writers, verify)
		if err != nil {
			return err
		}
		stores[n.ID()] = n.store
	}
	m.stores = stores
	m.primary = stores[m.hosts[0].Key.ID()]
	m.keys = nil
	return nil
}

// Put certifies one immutable record. A retry must carry identical bytes.
// Cancellation before admission aborts the write. After admission, Put
// finishes the local transaction and returns its actual outcome.
func (m *Memory) Put(ctx context.Context, record Record) (Entry, error) {
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	if m.primary == nil {
		return Entry{}, errors.New("codex: no open session")
	}

	// Only this database can reach its stores. All three start with the
	// same certified value or no value, and Replicate joins every local
	// handler before we inspect their state under the write lock.
	before, existed := m.primary.entries[record.Writer]
	entries, err := m.primary.Replicate(context.WithoutCancel(ctx), []Record{record}, func(_ context.Context, to string, raw []byte) ([]byte, error) {
		return m.stores[to].Handle(m.primary.id, raw)
	})
	if err == nil {
		for _, store := range m.stores {
			if store.entries[record.Writer].Certificate.Writer == "" {
				err = errors.New("codex: incomplete local replication")
				break
			}
		}
	}
	if err != nil {
		// A verifier can fail on only some owners. No receipt has escaped,
		// so undo even an uncertified reservation of the writer's slot.
		for _, store := range m.stores {
			if existed {
				store.entries[record.Writer] = before
			} else {
				delete(store.entries, record.Writer)
			}
		}
		return Entry{}, err
	}
	return entries[0], nil
}

// Get checks authorship and the storage quorum again before returning a copy.
func (m *Memory) Get(writer string) (Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.primary == nil || !m.primary.allowed(writer) {
		return Entry{}, ErrMissing
	}
	for _, store := range m.stores {
		entries := store.Lookup([]string{writer})
		if len(entries) == 0 {
			continue
		}
		e := entries[0]
		if err := m.ring.Verify(store.session, e); err != nil {
			return Entry{}, err
		}
		if err := store.checkRecord(e.Record); err != nil {
			return Entry{}, err
		}
		return e, nil
	}
	return Entry{}, ErrMissing
}

// Entries returns detached certified records in writer order for application replay.
func (m *Memory) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.primary == nil {
		return nil
	}
	return m.primary.Entries()
}

// Close releases the live session and prevents reuse of its owner identities.
func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.primary = nil
	m.keys = nil
	m.stores = nil
	return nil
}
