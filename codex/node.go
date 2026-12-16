package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	storageOp  byte = 1
	fetchOp    byte = 2
	fetchLimit      = 128

	// MaxRequestBytes bounds a Node request including its operation byte.
	MaxRequestBytes = maxWireBytes + 1
	// MaxResponseBytes is the largest reply accepted by Node.
	MaxResponseBytes = 8 << 20
)

// Call sends one request to the given host ID. The transport must authenticate
// both peers, honor cancellation and support concurrent calls to distinct
// hosts. Bound each attempt so an unreachable peer leaves time for fallback.
type Call func(ctx context.Context, peerID string, request []byte) ([]byte, error)

// Node serves the records assigned to a local host in a fixed session.
// All methods can be called concurrently.
type Node struct {
	store *Store
}

// NewNode pins a nonempty roster of distinct writer IDs. The session ID
// must uniquely bind the application, roster, ring and verification rules.
// verify checks each record's content, signature and permissions for this
// session and must be safe to call concurrently, including on reads.
func NewNode(r *Ring, key nex.Identity, session string, writers []string, verify func(Record) error) (*Node, error) {
	if len(writers) == 0 || len(writers) > MaxWriters {
		return nil, errors.New("codex: invalid writer count")
	}
	writers = slices.Clone(writers)
	slices.Sort(writers)
	for i, id := range writers {
		if !validID(id) || (i > 0 && writers[i-1] == id) {
			return nil, errors.New("codex: invalid or duplicate writer ID")
		}
	}
	s, err := NewStore(r, key, session, verify)
	if err != nil {
		return nil, err
	}
	s.writers = writers
	return &Node{store: s}, nil
}

// ID returns the local host's public key ID.
func (n *Node) ID() string { return n.store.id }

// Stored returns the number of locally certified records.
func (n *Node) Stored() int {
	s := n.store
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, e := range s.entries {
		if e.Certificate.Writer != "" {
			count++
		}
	}
	return count
}

type fetchRequest struct {
	Session string
	Writers []string
}

// Handle serves a single request. peerID must come from the authenticated
// transport. Any admitted host may read certified records for this session.
func (n *Node) Handle(peerID string, raw []byte) ([]byte, error) {
	s := n.store
	if _, ok := s.ring.keys[peerID]; !ok || len(raw) < 2 || len(raw) > MaxRequestBytes {
		return nil, errInvalid
	}
	switch raw[0] {
	case storageOp:
		return s.Handle(peerID, raw[1:])
	case fetchOp:
		var req fetchRequest
		if len(raw) > 16<<10 || !canonical(raw[1:], &req) || req.Session != s.session || len(req.Writers) == 0 || len(req.Writers) > fetchLimit {
			return nil, errInvalid
		}
		for i, id := range req.Writers {
			if !s.allowed(id) || (i > 0 && req.Writers[i-1] >= id) {
				return nil, errInvalid
			}
		}
		return json.Marshal(s.Lookup(req.Writers))
	default:
		return nil, errInvalid
	}
}

// Replicate certifies a batch on its assigned owners. An error can leave
// partial state. Retry with identical records to finish replication.
func (n *Node) Replicate(ctx context.Context, records []Record, call Call) ([]Entry, error) {
	if call == nil {
		return nil, errInvalid
	}
	return n.store.Replicate(ctx, records, func(ctx context.Context, peer string, raw []byte) ([]byte, error) {
		return call(ctx, peer, append([]byte{storageOp}, raw...))
	})
}

// Gather fetches and verifies one certified record per writer, ordered by
// writer ID. Missing or invalid replies trigger fallback to the next owner.
// An incomplete session returns [ErrMissing] and no partial result.
func (n *Node) Gather(ctx context.Context, call Call) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if call == nil {
		return nil, errInvalid
	}
	s := n.store
	found := make(map[string]Entry, len(s.writers))
	var failures error
	for i := range Replicas {
		missing := make(map[string][]string)
		for _, id := range s.writers {
			if _, ok := found[id]; ok {
				continue
			}
			peer := s.ring.Owners(s.session, id)[i]
			missing[peer] = append(missing[peer], id)
		}
		if len(missing) == 0 {
			break
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		for peer, ids := range missing {
			wg.Go(func() {
				for batch := range slices.Chunk(ids, fetchLimit) {
					if ctx.Err() != nil {
						return
					}
					entries, err := n.fetch(ctx, call, peer, batch)
					mu.Lock()
					if err != nil {
						failures = errors.Join(failures, err)
					} else {
						for _, e := range entries {
							found[e.Record.Writer] = e
						}
					}
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if len(found) != len(s.writers) {
		return nil, errors.Join(ErrMissing, failures)
	}
	out := make([]Entry, len(s.writers))
	for i, id := range s.writers {
		out[i] = found[id]
	}
	return out, nil
}

func (n *Node) fetch(ctx context.Context, call Call, peer string, writers []string) ([]Entry, error) {
	s := n.store
	body, err := json.Marshal(fetchRequest{s.session, writers})
	if err != nil {
		return nil, err
	}
	req := append([]byte{fetchOp}, body...)
	var raw []byte
	if peer == s.id {
		raw, err = n.Handle(s.id, req)
	} else {
		raw, err = call(ctx, peer, req)
	}
	if err != nil {
		return nil, err
	}
	// A nil Lookup result is encoded as null by v1 owners.
	if bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	if len(raw) > MaxResponseBytes {
		return nil, errInvalid
	}
	// Decode at most one entry per requested writer, even for a malformed
	// response containing a very large number of small objects.
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('[') {
		return nil, errInvalid
	}
	entries := make([]Entry, 0, len(writers))
	for dec.More() {
		var e Entry
		if len(entries) == len(writers) || dec.Decode(&e) != nil {
			return nil, errInvalid
		}
		if _, ok := slices.BinarySearch(writers, e.Record.Writer); !ok || (len(entries) > 0 && entries[len(entries)-1].Record.Writer >= e.Record.Writer) {
			return nil, errInvalid
		}
		if err := s.ring.Verify(s.session, e); err != nil {
			return nil, err
		}
		if err := s.checkRecord(e.Record); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim(']') || dec.InputOffset() != int64(len(raw)) {
		return nil, errInvalid
	}
	return entries, nil
}
