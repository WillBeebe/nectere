package scriptum

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"

	"github.com/WillBeebe/nectere/internal/scriptum/ring"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RingNode owns only its assigned records. Callers supply authenticated
// peer IDs via link.RPC, never from a field in the request body.
type RingNode struct {
	draft   *RingDraft
	store   *ring.Store
	id      string
	allowed map[string]bool
}

type RingCall func(context.Context, string, []byte) ([]byte, error)

func NewRingNode(d *RingDraft, key nex.Identity) (*RingNode, error) {
	if d == nil {
		return nil, ErrMismatch
	}
	store, err := ring.NewStore(d.placement, key, d.session, d.Verify)
	if err != nil {
		return nil, err
	}
	pub, err := key.Public()
	if err != nil {
		return nil, err
	}
	return &RingNode{draft: d, store: store, id: pub.ID(), allowed: d.hosts}, nil
}

const (
	storageOp  byte = 1
	fetchOp    byte = 2
	fetchLimit      = 128
)

type fetchRequest struct {
	Session string
	Writers []string
}

func (n *RingNode) Handle(peerID string, raw []byte) ([]byte, error) {
	if len(raw) < 2 || !n.allowed[peerID] {
		return nil, ErrMismatch
	}
	switch raw[0] {
	case storageOp:
		return n.store.Handle(peerID, raw[1:])
	case fetchOp:
		var req fetchRequest
		if len(raw) > 16<<10 || json.Unmarshal(raw[1:], &req) != nil || req.Session != n.draft.session ||
			len(req.Writers) == 0 || len(req.Writers) > fetchLimit {
			return nil, ErrMismatch
		}
		for i, id := range req.Writers {
			if _, ok := n.draft.pins[id]; !ok || (i > 0 && req.Writers[i-1] >= id) {
				return nil, ErrMismatch
			}
		}
		return json.Marshal(n.store.Lookup(req.Writers))
	default:
		return nil, ErrMismatch
	}
}

func (n *RingNode) Stored() int { return len(n.store.Entries()) }

func (n *RingNode) Replicate(ctx context.Context, records []ring.Record, call RingCall) ([]ring.Entry, error) {
	if call == nil {
		return nil, ErrMismatch
	}
	return n.store.Replicate(ctx, records, func(ctx context.Context, peer string, body []byte) ([]byte, error) {
		return call(ctx, peer, append([]byte{storageOp}, body...))
	})
}

// Gather fetches one certified copy per expected author. A certificate binds
// two independent owner receipts. Retry missing records at the next owner,
// never infer that silence means an empty stream.
func (n *RingNode) Gather(ctx context.Context, call RingCall) ([]ring.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if call == nil {
		return nil, ErrMismatch
	}
	found := make(map[string]ring.Entry, len(n.draft.pins))
	var failures error
	for i := range 3 {
		missing := make(map[string][]string)
		for id := range n.draft.pins {
			if _, ok := found[id]; ok {
				continue
			}
			peer := n.draft.placement.Owners(n.draft.session, id)[i]
			missing[peer] = append(missing[peer], id)
		}
		if len(missing) == 0 {
			break
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		for peer, ids := range missing {
			wg.Go(func() {
				// Keep responses comfortably below the Comlink message budget.
				for start := 0; start < len(ids); start += fetchLimit {
					if ctx.Err() != nil {
						return
					}
					batch := ids[start:min(start+fetchLimit, len(ids))]
					sort.Strings(batch)
					body, err := json.Marshal(fetchRequest{n.draft.session, batch})
					req := append([]byte{fetchOp}, body...)
					var raw []byte
					if err == nil {
						if peer == n.id {
							raw, err = n.Handle(n.id, req)
						} else {
							raw, err = call(ctx, peer, req)
						}
					}
					var entries []ring.Entry
					if err == nil {
						if len(raw) > 8<<20 || json.Unmarshal(raw, &entries) != nil || len(entries) > len(batch) {
							err = ErrMismatch
						}
					}
					if err == nil {
						for _, e := range entries {
							j := sort.SearchStrings(batch, e.Record.Writer)
							if j == len(batch) || batch[j] != e.Record.Writer || n.draft.placement.Verify(n.draft.session, e) != nil {
								err = ErrMismatch
								break
							}
						}
					}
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
	if len(found) != len(n.draft.pins) {
		return nil, errors.Join(ErrMismatch, failures)
	}
	out := make([]ring.Entry, 0, len(found))
	for _, entry := range found {
		out = append(out, entry)
	}
	return out, nil
}
