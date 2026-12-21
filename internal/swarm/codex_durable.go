package swarm

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

// EnvCodexDurable controls whether an active local nex_codex session persists
// encrypted across daemon restarts. Unset or 1 keeps it on disk (default);
// 0 keeps every Codex session strictly in memory.
const EnvCodexDurable = "NECTERE_CODEX_DURABLE"

const (
	codexSessionVersion  = 1
	codexSessionDomain   = "nectere/codex-session/v1"
	codexSessionFile     = "codex-session.aead"
	codexSessionRejected = ".rejected"
)

type codexSyncState struct {
	mu     sync.Mutex
	synced bool
}

var (
	codexDurableMu sync.Mutex
	codexSyncMap   = make(map[*liveSwarm]*codexSyncState)
)

func codexSyncFor(ls *liveSwarm) *codexSyncState {
	codexDurableMu.Lock()
	defer codexDurableMu.Unlock()
	st := codexSyncMap[ls]
	if st == nil {
		st = &codexSyncState{}
		codexSyncMap[ls] = st
	}
	return st
}

func cleanupCodexSyncState(ls *liveSwarm) {
	codexDurableMu.Lock()
	delete(codexSyncMap, ls)
	codexDurableMu.Unlock()
}

func codexDurableFromEnv() (bool, error) {
	switch strings.TrimSpace(os.Getenv(EnvCodexDurable)) {
	case "", "1":
		return true, nil
	case "0":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be 0 or 1", EnvCodexDurable)
	}
}

func codexSessionAEAD(vaultKey []byte, swarmID string) (cipher.AEAD, error) {
	key, err := hkdf.Key(sha256.New, vaultKey, nil, codexSessionDomain+":"+swarmID, 32)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return getOrNewVaultAEAD(key)
}

func codexSessionAAD(swarmID string) []byte {
	return []byte(fmt.Sprintf("%s:%d:%s", codexSessionDomain, len(swarmID), swarmID))
}

func codexSessionPath(dir string) string {
	return filepath.Join(dir, codexSessionFile)
}

func cloneNexIdentity(k nex.Identity) nex.Identity {
	return nex.Identity{Signing: slices.Clone(k.Signing), Encryption: slices.Clone(k.Encryption)}
}

func cloneCodexEntry(e codex.Entry) codex.Entry {
	e.Record.Body = slices.Clone(e.Record.Body)
	for i := range e.Certificate.Receipts {
		e.Certificate.Receipts[i].Signature = slices.Clone(e.Certificate.Receipts[i].Signature)
	}
	return e
}

// codexLocalDB runs a three-replica in-process Codex ring using exported codex
// primitives so local replica keys can be encrypted into restart state and
// replayed with an identical Ring digest and session ID after daemon restart.
type codexLocalDB struct {
	ring    *codex.Ring
	hosts   []codex.Host
	keys    []nex.Identity
	mu      sync.RWMutex
	nodes   map[string]*codex.Node
	primary *codex.Node
	session string
	writers []string
	verify  func(codex.Record) error
	entries map[string]codex.Entry
}

func newCodexLocalDB(keys []nex.Identity) (*codexLocalDB, error) {
	db := &codexLocalDB{}
	if len(keys) == 0 {
		for range codex.Replicas {
			k, err := nex.NewIdentity()
			if err != nil {
				_ = db.Close()
				return nil, err
			}
			db.keys = append(db.keys, k)
		}
	} else {
		if len(keys) != codex.Replicas {
			return nil, errors.New("codex: invalid persisted replica key count")
		}
		for _, k := range keys {
			db.keys = append(db.keys, cloneNexIdentity(k))
		}
	}
	for i, k := range db.keys {
		pub, err := k.Public()
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		db.hosts = append(db.hosts, codex.Host{Key: pub, Domain: fmt.Sprintf("local-%d", i)})
	}
	r, err := codex.New(db.hosts)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	db.ring = r
	return db, nil
}

func (db *codexLocalDB) Ring() *codex.Ring { return db.ring }

func (db *codexLocalDB) Export() ([]nex.Identity, []codex.Record, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.primary == nil || len(db.keys) != codex.Replicas {
		return nil, nil, errors.New("codex: session closed")
	}
	return db.exportLocked(), db.recordsLocked(), nil
}

func (db *codexLocalDB) exportLocked() []nex.Identity {
	out := make([]nex.Identity, len(db.keys))
	for i, k := range db.keys {
		out[i] = cloneNexIdentity(k)
	}
	return out
}

func (db *codexLocalDB) recordsLocked() []codex.Record {
	out := make([]codex.Record, 0, len(db.entries))
	for _, e := range db.entries {
		out = append(out, codex.Record{Writer: e.Record.Writer, Body: slices.Clone(e.Record.Body)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Writer < out[j].Writer })
	return out
}

func (db *codexLocalDB) Bind(session string, writers []string, verify func(codex.Record) error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.primary != nil || len(db.keys) != codex.Replicas {
		return errors.New("codex: local database already bound or closed")
	}
	nodes := make(map[string]*codex.Node, codex.Replicas)
	for _, k := range db.keys {
		n, err := codex.NewNode(db.ring, k, session, writers, verify)
		if err != nil {
			return err
		}
		nodes[n.ID()] = n
	}
	db.nodes = nodes
	db.primary = nodes[db.hosts[0].Key.ID()]
	db.session = session
	db.writers = slices.Clone(writers)
	db.verify = verify
	db.entries = make(map[string]codex.Entry)
	return nil
}

func (db *codexLocalDB) Put(ctx context.Context, record codex.Record) (entry codex.Entry, newlyAdded bool, err error) {
	entry, newlyAdded, _, _, err = db.PutAndExport(ctx, record)
	return entry, newlyAdded, err
}

// PutAndExport certifies record and snapshots replica keys + all certified
// records atomically under db.mu so concurrent Close cannot split them.
func (db *codexLocalDB) PutAndExport(ctx context.Context, record codex.Record) (entry codex.Entry, newlyAdded bool, keys []nex.Identity, recs []codex.Record, err error) {
	if err := ctx.Err(); err != nil {
		return codex.Entry{}, false, nil, nil, err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return codex.Entry{}, false, nil, nil, err
	}
	if db.primary == nil || len(db.keys) != codex.Replicas {
		return codex.Entry{}, false, nil, nil, errors.New("codex: no open session")
	}
	if prev, ok := db.entries[record.Writer]; ok {
		if bytes.Equal(prev.Record.Body, record.Body) {
			return cloneCodexEntry(prev), false, nil, nil, nil
		}
		return codex.Entry{}, false, nil, nil, errors.New("codex: conflicting writer record")
	}
	if err := db.verify(record); err != nil {
		return codex.Entry{}, false, nil, nil, err
	}
	entries, err := db.primary.Replicate(context.WithoutCancel(ctx), []codex.Record{record}, func(_ context.Context, to string, raw []byte) ([]byte, error) {
		n := db.nodes[to]
		if n == nil {
			return nil, errors.New("codex: unknown local replica")
		}
		return n.Handle(db.primary.ID(), raw)
	})
	if err != nil || len(entries) != 1 {
		if err == nil {
			err = errors.New("codex: incomplete local replication")
		}
		return codex.Entry{}, false, nil, nil, err
	}
	e := cloneCodexEntry(entries[0])
	db.entries[record.Writer] = e
	return cloneCodexEntry(e), true, db.exportLocked(), db.recordsLocked(), nil
}

// RollbackWriter removes an unpersisted writer entry and rebuilds replica nodes
// from the remaining committed entries so memory never diverges from disk.
func (db *codexLocalDB) RollbackWriter(writerID string) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.primary == nil {
		return
	}
	delete(db.entries, writerID)
	nodes := make(map[string]*codex.Node, codex.Replicas)
	for _, k := range db.keys {
		n, err := codex.NewNode(db.ring, k, db.session, db.writers, db.verify)
		if err != nil {
			return
		}
		nodes[n.ID()] = n
	}
	db.nodes = nodes
	db.primary = nodes[db.hosts[0].Key.ID()]
	if len(db.entries) == 0 {
		return
	}
	recs := make([]codex.Record, 0, len(db.entries))
	for _, e := range db.entries {
		recs = append(recs, codex.Record{Writer: e.Record.Writer, Body: slices.Clone(e.Record.Body)})
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].Writer < recs[j].Writer })
	if entries, err := db.primary.Replicate(context.Background(), recs, func(_ context.Context, to string, raw []byte) ([]byte, error) {
		return db.nodes[to].Handle(db.primary.ID(), raw)
	}); err == nil {
		for _, e := range entries {
			db.entries[e.Record.Writer] = cloneCodexEntry(e)
		}
	}
}

func (db *codexLocalDB) Get(writer string) (codex.Entry, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.primary == nil {
		return codex.Entry{}, codex.ErrMissing
	}
	e, ok := db.entries[writer]
	if !ok {
		return codex.Entry{}, codex.ErrMissing
	}
	if err := db.ring.Verify(db.session, e); err != nil {
		return codex.Entry{}, err
	}
	if err := db.verify(e.Record); err != nil {
		return codex.Entry{}, err
	}
	return cloneCodexEntry(e), nil
}

func (db *codexLocalDB) Records() []codex.Record {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.primary == nil {
		return nil
	}
	return db.recordsLocked()
}

func (db *codexLocalDB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for i := range db.keys {
		clear(db.keys[i].Signing)
		clear(db.keys[i].Encryption)
	}
	db.keys = nil
	db.nodes = nil
	db.primary = nil
	db.entries = nil
	return nil
}

type persistedCodexSession struct {
	Version  int               `json:"version"`
	SwarmID  string            `json:"swarm_id"`
	Session  string            `json:"session"`
	Ring     string            `json:"ring"`
	Names    []string          `json:"names"`
	Writers  map[string]string `json:"writers"` // member name -> public ID
	HostKeys []nex.Identity    `json:"host_keys"`
	Records  []codex.Record    `json:"records,omitempty"`
}

func (s *codexSession) buildPersisted(swarmID string, keys []nex.Identity, recs []codex.Record) (persistedCodexSession, error) {
	if len(keys) != codex.Replicas {
		return persistedCodexSession{}, errors.New("codex: session closed")
	}
	writers := make(map[string]string, len(s.writers))
	for k, v := range s.writers {
		writers[k] = v
	}
	return persistedCodexSession{
		Version:  codexSessionVersion,
		SwarmID:  swarmID,
		Session:  s.id,
		Ring:     s.db.Ring().Digest(),
		Names:    slices.Clone(s.names),
		Writers:  writers,
		HostKeys: keys,
		Records:  recs,
	}, nil
}

func (s *codexSession) exportPersisted(swarmID string) (persistedCodexSession, error) {
	keys, recs, err := s.db.Export()
	if err != nil {
		return persistedCodexSession{}, err
	}
	return s.buildPersisted(swarmID, keys, recs)
}

func (m *Manager) persistCodexSnapshot(ls *liveSwarm, snap persistedCodexSession) error {
	durable, err := codexDurableFromEnv()
	if err != nil {
		return err
	}
	if !durable || ls.dir == "" || len(m.vaultKey) == 0 {
		return nil
	}
	if len(snap.HostKeys) != codex.Replicas {
		return errors.New("codex: refusing to persist closed session without replica keys")
	}
	if m.closing.Load() || !ls.active.Load() {
		return errors.New("codex: swarm closed")
	}
	aead, err := codexSessionAEAD(m.vaultKey, ls.swarmID)
	if err != nil {
		return fmt.Errorf("codex: durable key: %w", err)
	}
	path := codexSessionPath(ls.dir)
	if err := writeSealedVaultJSON(aead, nil, codexSessionAAD(ls.swarmID), path, snap); err != nil {
		return fmt.Errorf("codex: persist session: %w", err)
	}
	return syncFariDir(ls.dir)
}

func removeCodexSessionFile(swarmID, dir string) {
	if dir == "" {
		return
	}
	path := codexSessionPath(dir)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("[swarm] codex: remove stored session of swarm %s: %v", swarmID, err)
		return
	}
	_ = syncFariDir(dir)
}

func quarantineCodexFile(swarmID, path string, reason error) {
	if renameErr := os.Rename(path, path+codexSessionRejected); renameErr != nil {
		_ = os.Remove(path)
	}
	log.Printf("[swarm] codex: stored session of swarm %s was not restored and is set aside: %v", swarmID, reason)
}

// syncCodexSessionLocked restores a persisted Codex session once per live swarm
// after daemon restart. Caller must hold st.mu and must NOT hold ls.mu.
func (m *Manager) syncCodexSessionLocked(ctx context.Context, ls *liveSwarm, st *codexSyncState) error {
	durable, err := codexDurableFromEnv()
	if err != nil {
		return err
	}
	if !durable {
		if ls.dir != "" {
			removeCodexSessionFile(ls.swarmID, ls.dir)
		}
		st.synced = true
		return nil
	}
	if st.synced || ls.dir == "" || len(m.vaultKey) == 0 || m.closing.Load() || !ls.active.Load() {
		return nil
	}
	path := codexSessionPath(ls.dir)
	aead, err := codexSessionAEAD(m.vaultKey, ls.swarmID)
	if err != nil {
		return fmt.Errorf("codex: durable key: %w", err)
	}
	var snap persistedCodexSession
	found, err := readSealedVaultJSON(aead, nil, codexSessionAAD(ls.swarmID), path, &snap)
	if err != nil {
		quarantineCodexFile(ls.swarmID, path, err)
		st.synced = true
		return nil
	}
	if !found {
		st.synced = true
		return nil
	}
	restored, restoreErr := m.restoreCodexSession(ctx, ls, snap)
	if restoreErr != nil {
		quarantineCodexFile(ls.swarmID, path, restoreErr)
		st.synced = true
		return nil
	}
	ls.mu.Lock()
	if !ls.active.Load() || m.closing.Load() || ls.codex != nil {
		ls.mu.Unlock()
		_ = restored.db.Close()
		st.synced = true
		return nil
	}
	ls.codex = restored
	ls.mu.Unlock()
	st.synced = true
	log.Printf("[swarm] codex: restored session %s (%d record(s)) of swarm %s", restored.id[:min(12, len(restored.id))], len(restored.stored), ls.swarmID)
	return nil
}

func (m *Manager) restoreCodexSession(ctx context.Context, ls *liveSwarm, snap persistedCodexSession) (*codexSession, error) {
	if snap.Version != codexSessionVersion || snap.SwarmID != ls.swarmID || snap.Session == "" || len(snap.Names) == 0 || len(snap.Names) > codex.MaxWriters {
		return nil, errors.New("invalid codex session header")
	}
	names := slices.Clone(snap.Names)
	slices.Sort(names)
	if !slices.Equal(names, snap.Names) {
		return nil, errors.New("unsorted codex writer roster")
	}
	s := &codexSession{
		id:      snap.Session,
		names:   names,
		writers: make(map[string]string, len(names)),
		pins:    make(map[string]nex.Public, len(names)),
		stored:  make(map[string]bool, len(snap.Records)),
	}
	ids := make([]string, 0, len(names))
	pubToName := make(map[string]string, len(names))
	signers := make(map[string]bool, len(names))

	ls.mu.RLock()
	for _, name := range names {
		mem := ls.aggregate.Member(name)
		if mem == nil || mem.Name != name || mem.State == MemberStateKilled || mem.Transport == TransportComlink {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("writer %q is no longer an active local member", name)
		}
		pinnedID, ok := snap.Writers[name]
		if !ok || pinnedID != mem.PublicID {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("writer %q identity changed", name)
		}
		pub, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok || pub.ID() != mem.PublicID || signers[string(pub.Signing)] {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("writer %q key missing or duplicate", name)
		}
		signers[string(pub.Signing)] = true
		s.writers[name] = mem.PublicID
		s.pins[mem.PublicID] = pub
		pubToName[mem.PublicID] = name
		ids = append(ids, mem.PublicID)
	}
	ls.mu.RUnlock()

	db, err := newCodexLocalDB(snap.HostKeys)
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = db.Close()
		}
	}()
	if db.Ring().Digest() != snap.Ring {
		return nil, errors.New("ring digest mismatch")
	}
	s.db = db
	if err := db.Bind(s.id, ids, s.verify); err != nil {
		return nil, err
	}
	for _, rec := range snap.Records {
		name, ok := pubToName[rec.Writer]
		if !ok {
			return nil, errors.New("record writer not in pinned roster")
		}
		var body codexValue
		if json.Unmarshal(rec.Body, &body) != nil {
			return nil, errors.New("malformed codex record body")
		}
		if _, _, err := db.Put(ctx, rec); err != nil {
			return nil, fmt.Errorf("replay codex record for %q: %w", name, err)
		}
		s.stored[name] = true
	}
	cleanup = false
	return s, nil
}
