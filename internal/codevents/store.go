package codevents

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultRingCap    = 1024
	eventsSubdir      = "events"
	localEventsFile   = "events.jsonl"
	remoteEventsFile  = "remote_events.jsonl"
	signerKeyFileName = "events-signer.key.json"
	maxScanLineBytes  = 32 * 1024
)

// Filter narrows Store.List results.
type Filter struct {
	Component     string
	CodifyTarget  string
	Action        string
	SinceMs       int64
	Limit         int
	IncludeRemote bool
}

// Store persists locally authored events in an append-only, SHA-256
// hash-chained JSONL ledger and keeps verified remote peer events in a separate
// ledger so remote observations never enter the local hash chain or trust boundary.
type Store struct {
	dir        string
	localPath  string
	remotePath string
	id         nex.Identity
	pub        nex.Public
	onEmit     func(Envelope)
	ring       []Envelope
	remoteRing []Envelope
	mu         sync.Mutex
	seq        uint64
	prevDigest string
}

// OpenStore opens (or creates) a codifiable event store under <dataDir>/events.
// If id is zero, OpenStore loads or generates a persistent mode-0600 Nexum
// signing identity inside <dataDir>/events.
func OpenStore(dataDir string, id *nex.Identity) (*Store, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("codevents: dataDir is required")
	}
	dir := filepath.Join(dataDir, eventsSubdir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	var signer nex.Identity
	var err error
	if id != nil && len(id.Signing) > 0 {
		signer = *id
	} else {
		signer, err = loadOrCreateSigner(filepath.Join(dir, signerKeyFileName))
		if err != nil {
			return nil, err
		}
	}
	pub, err := signer.Public()
	if err != nil {
		return nil, err
	}
	s := &Store{
		dir:        dir,
		localPath:  filepath.Join(dir, localEventsFile),
		remotePath: filepath.Join(dir, remoteEventsFile),
		id:         signer,
		pub:        pub,
		prevDigest: GenesisPrev,
	}
	if err := s.hydrateLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

func loadOrCreateSigner(path string) (nex.Identity, error) {
	if err := refuseSymlink(path); err != nil {
		return nex.Identity{}, err
	}
	if raw, err := os.ReadFile(path); err == nil && len(raw) > 0 {
		var id nex.Identity
		if uErr := json.Unmarshal(raw, &id); uErr == nil {
			if _, pErr := id.Public(); pErr == nil {
				return id, nil
			}
		}
		return nex.Identity{}, fmt.Errorf("codevents: corrupt signer key at %q", path)
	} else if err != nil && !os.IsNotExist(err) {
		return nex.Identity{}, err
	}
	id, err := nex.NewIdentity()
	if err != nil {
		return nex.Identity{}, err
	}
	raw, err := json.Marshal(id)
	if err != nil {
		return nex.Identity{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".signer-*")
	if err != nil {
		return nex.Identity{}, err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return nex.Identity{}, err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return nex.Identity{}, err
	}
	if err := tmp.Close(); err != nil {
		return nex.Identity{}, err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return nex.Identity{}, err
	}
	return id, nil
}

func (s *Store) hydrateLocked() error {
	local, err := readJSONLEnvelopes(s.localPath)
	if err != nil {
		return err
	}
	if len(local) > 0 {
		if err := VerifyChain(local, s.pub.ID()); err != nil {
			return err
		}
		last := local[len(local)-1]
		d, err := last.Digest()
		if err != nil {
			return err
		}
		s.seq = last.Record.Seq
		s.prevDigest = d
		if len(local) > defaultRingCap {
			local = local[len(local)-defaultRingCap:]
		}
		s.ring = append([]Envelope(nil), local...)
	}
	remote, err := readJSONLEnvelopes(s.remotePath)
	if err != nil {
		return err
	}
	if len(remote) > defaultRingCap {
		remote = remote[len(remote)-defaultRingCap:]
	}
	for _, env := range remote {
		if env.Verify() == nil {
			s.remoteRing = append(s.remoteRing, env)
		}
	}
	return nil
}

// Public returns the local signer's Nexum public key.
func (s *Store) Public() nex.Public { return s.pub }

// Dir returns the directory holding the event ledgers.
func (s *Store) Dir() string { return s.dir }

// SetOnEmit installs an optional callback invoked off-lock whenever a local
// event is successfully signed and persisted (e.g. for live Comlink Fari broadcast).
func (s *Store) SetOnEmit(fn func(Envelope)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.onEmit = fn
	s.mu.Unlock()
}

// Append sanitizes, chains, signs, and persists a locally authored Record.
func (s *Store) Append(r Record) (Envelope, error) {
	if s == nil {
		return Envelope{}, errors.New("codevents: nil store")
	}
	clean := SanitizeRecord(r)
	if clean.ObservedAtUnixMs == 0 {
		clean.ObservedAtUnixMs = time.Now().UTC().UnixMilli()
	}
	if clean.CodifyTarget == "" {
		clean.CodifyTarget = InferCodifyTarget(clean.Component, clean.Action)
	}
	if clean.Origin == "" {
		clean.Origin = "local"
	}

	s.mu.Lock()
	clean.Seq = s.seq + 1
	clean.PrevDigest = s.prevDigest
	env, err := Sign(s.id, clean)
	if err != nil {
		s.mu.Unlock()
		return Envelope{}, err
	}
	digest, err := env.Digest()
	if err != nil {
		s.mu.Unlock()
		return Envelope{}, err
	}
	if err := appendJSONLLine(s.localPath, env); err != nil {
		s.mu.Unlock()
		return Envelope{}, err
	}
	s.seq = clean.Seq
	s.prevDigest = digest
	s.ring = pushRing(s.ring, env, defaultRingCap)
	hook := s.onEmit
	s.mu.Unlock()

	if hook != nil {
		hook(env)
	}
	return env, nil
}

// AppendRemote verifies an externally signed Envelope (e.g. received over a
// Comlink fari/stream/v1 frame) and appends it to the separate remote ledger
// without altering its signature or mixing it into the local trust chain.
func (s *Store) AppendRemote(env Envelope) error {
	if s == nil {
		return errors.New("codevents: nil store")
	}
	if err := env.Verify(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := appendJSONLLine(s.remotePath, env); err != nil {
		return err
	}
	s.remoteRing = pushRing(s.remoteRing, env, defaultRingCap)
	return nil
}

// List returns matching envelopes (newest-last) from the in-memory ring,
// falling back to disk when Limit exceeds the ring size.
func (s *Store) List(f Filter) ([]Envelope, error) {
	if s == nil {
		return nil, nil
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 200
	}
	s.mu.Lock()
	var pool []Envelope
	if limit <= defaultRingCap && len(s.ring) > 0 {
		pool = append(pool, s.ring...)
	} else {
		all, err := readJSONLEnvelopes(s.localPath)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		pool = all
	}
	if f.IncludeRemote {
		pool = append(pool, s.remoteRing...)
	}
	s.mu.Unlock()

	var out []Envelope
	for _, env := range pool {
		r := env.Record
		if f.Component != "" && r.Component != f.Component {
			continue
		}
		if f.CodifyTarget != "" && r.CodifyTarget != f.CodifyTarget {
			continue
		}
		if f.Action != "" && r.Action != f.Action {
			continue
		}
		if f.SinceMs > 0 && r.ObservedAtUnixMs < f.SinceMs {
			continue
		}
		out = append(out, env)
	}
	if len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}

// Verify reads and verifies the full local hash chain on disk.
func (s *Store) Verify() (int, error) {
	if s == nil {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	all, err := readJSONLEnvelopes(s.localPath)
	if err != nil {
		return 0, err
	}
	if err := VerifyChain(all, s.pub.ID()); err != nil {
		return 0, err
	}
	return len(all), nil
}

func pushRing(ring []Envelope, env Envelope, capN int) []Envelope {
	if len(ring) >= capN {
		copy(ring, ring[1:])
		ring[len(ring)-1] = env
		return ring
	}
	return append(ring, env)
}

func refuseSymlink(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("codevents: refusing symlink %q", path)
	}
	return nil
}

func appendJSONLLine(path string, env Envelope) error {
	if err := refuseSymlink(path); err != nil {
		return err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(raw)
	cErr := f.Close()
	return errors.Join(wErr, cErr)
}

func readJSONLEnvelopes(path string) ([]Envelope, error) {
	if err := refuseSymlink(path); err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []Envelope
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 16*1024), maxScanLineBytes)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		env, err := UnmarshalStrict([]byte(line))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrChainTampered, err)
		}
		out = append(out, env)
	}
	return out, sc.Err()
}
