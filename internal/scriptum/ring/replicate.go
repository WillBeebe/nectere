package ring

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

type transport = func(context.Context, string, []byte) ([]byte, error)

type batch struct {
	owner   string
	indexes []int
	bytes   int
	reply   response
	err     error
}

// Replicate asks all three owners to retain each proposal, then asks them to
// retain its two-owner certificate. Success requires two authenticated
// confirmations for every proposal. An error can leave partial state. Retry
// with identical records. call may run concurrently for different peers.
func (s *Store) Replicate(ctx context.Context, records []Record, call transport) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(records) == 0 || len(records) > maxWriters || call == nil {
		return nil, errInvalid
	}
	out := make([]Entry, len(records))
	routes := make(map[string][]*batch)
	seen := make(map[string]bool)
	for i, v := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !v.valid() || seen[v.Writer] {
			return nil, errInvalid
		}
		seen[v.Writer] = true
		v.Body = slices.Clone(v.Body)
		if err := s.verify(v); err != nil {
			return nil, err
		}
		out[i] = Entry{Record: v, Certificate: Certificate{Writer: v.Writer, Digest: v.digest()}}
		// Reserve space for the larger of a proposal or a fixed-size
		// certificate, and one envelope. Both phases use the same batches.
		cost := max(768, 128+base64.StdEncoding.EncodedLen(len(v.Body)))
		for _, owner := range s.ring.Owners(s.session, v.Writer) {
			route := routes[owner]
			if len(route) == 0 || len(route[len(route)-1].indexes) == maxBatch || route[len(route)-1].bytes+cost > maxWireBytes {
				route = append(route, &batch{owner: owner, bytes: 1024})
				routes[owner] = route
			}
			b := route[len(route)-1]
			b.indexes = append(b.indexes, i)
			b.bytes += cost
		}
	}

	for _, commit := range []bool{false, true} {
		var wg sync.WaitGroup
		for _, route := range routes {
			wg.Go(func() {
				for _, b := range route {
					if ctx.Err() != nil {
						return
					}
					b.reply, b.err = s.exchange(ctx, b, out, commit, call)
				}
			})
		}
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		var votes [][3]Receipt
		if !commit {
			votes = make([][3]Receipt, len(out))
		}
		counts := make([]int, len(out))
		failures := make([]error, len(out))
		for _, route := range routes {
			for _, b := range route {
				for j, i := range b.indexes {
					if b.err != nil {
						failures[i] = b.err
						continue
					}
					if !commit {
						votes[i][counts[i]] = b.reply.Receipts[j]
					}
					counts[i]++
				}
			}
		}
		for i, n := range counts {
			if n < 2 {
				return nil, fmt.Errorf("ring: no quorum for %s (%d of 3): %w", out[i].Record.Writer, n, failures[i])
			}
			if !commit {
				slices.SortFunc(votes[i][:n], func(a, b Receipt) int { return strings.Compare(a.Owner, b.Owner) })
				copy(out[i].Certificate.Receipts[:], votes[i][:2])
			}
		}
	}
	return out, nil
}

func (s *Store) exchange(ctx context.Context, b *batch, entries []Entry, commit bool, call transport) (response, error) {
	req := request{Ring: s.ring.digest, Session: s.session, Sender: s.id, Target: b.owner}
	for _, i := range b.indexes {
		if commit {
			req.Commits = append(req.Commits, entries[i].Certificate)
		} else {
			req.Writes = append(req.Writes, entries[i].Record)
		}
	}
	req.Signature = nex.Sign(s.key, protocol+"/request", req)
	raw, err := json.Marshal(req)
	if err != nil || len(raw) > maxWireBytes {
		return response{}, errInvalid
	}
	req.Signature = nil
	if b.owner == s.id {
		raw, err = s.Handle(s.id, raw)
	} else {
		raw, err = call(ctx, b.owner, raw)
	}
	if err != nil {
		return response{}, err
	}

	var reply response
	if !canonical(raw, &reply) {
		return response{}, errors.New("ring: invalid response")
	}
	if commit {
		if reply.Receipts != nil || nex.Verify(s.ring.keys[b.owner], protocol+"/installed", req, reply.Confirmation) != nil {
			return response{}, errors.New("ring: invalid certificate confirmation")
		}
	} else {
		if reply.Confirmation != nil || len(reply.Receipts) != len(b.indexes) {
			return response{}, errors.New("ring: missing receipts")
		}
		for j, v := range reply.Receipts {
			if v.Owner != b.owner || s.ring.verifyReceipt(s.session, entries[b.indexes[j]].Certificate, v) != nil {
				return response{}, errors.New("ring: invalid receipt")
			}
		}
	}
	return reply, nil
}
