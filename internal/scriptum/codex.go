package scriptum

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

// localCodexRing mirrors codex.Memory using exported codex primitives so local
// replica identities can be sealed into encrypted restart state and replayed.
type localCodexRing struct {
	ring    *codex.Ring
	hosts   []codex.Host
	keys    []nex.Identity
	mu      sync.RWMutex
	nodes   map[string]*codex.Node
	primary *codex.Node
	session string
	verify  func(codex.Record) error
	entries map[string]codex.Entry
}

func cloneIdentity(k nex.Identity) nex.Identity {
	return nex.Identity{Signing: slices.Clone(k.Signing), Encryption: slices.Clone(k.Encryption)}
}

func newLocalCodexRing(keys []nex.Identity) (*localCodexRing, error) {
	r := &localCodexRing{}
	if len(keys) == 0 {
		for range codex.Replicas {
			key, err := nex.NewIdentity()
			if err != nil {
				r.Close()
				return nil, err
			}
			r.keys = append(r.keys, key)
		}
	} else {
		if len(keys) != codex.Replicas {
			return nil, errors.New("scriptum: invalid codex replica key count")
		}
		for _, k := range keys {
			r.keys = append(r.keys, cloneIdentity(k))
		}
	}
	for i, key := range r.keys {
		pub, err := key.Public()
		if err != nil {
			r.Close()
			return nil, err
		}
		r.hosts = append(r.hosts, codex.Host{Key: pub, Domain: fmt.Sprintf("local-%d", i)})
	}
	ring, err := codex.New(r.hosts)
	if err != nil {
		r.Close()
		return nil, err
	}
	r.ring = ring
	return r, nil
}

func (r *localCodexRing) Hosts() []codex.Host {
	hosts := slices.Clone(r.hosts)
	for i := range hosts {
		p := &hosts[i].Key
		p.Signing = slices.Clone(p.Signing)
		p.Encryption = slices.Clone(p.Encryption)
	}
	return hosts
}

func (r *localCodexRing) HostKeys() []nex.Identity {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]nex.Identity, len(r.keys))
	for i, k := range r.keys {
		out[i] = cloneIdentity(k)
	}
	return out
}

func (r *localCodexRing) Bind(session string, writers []string, verify func(codex.Record) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.primary != nil || len(r.keys) != codex.Replicas {
		return errors.New("scriptum: codex ring already bound or closed")
	}
	nodes := make(map[string]*codex.Node, codex.Replicas)
	for _, key := range r.keys {
		n, err := codex.NewNode(r.ring, key, session, writers, verify)
		if err != nil {
			return err
		}
		nodes[n.ID()] = n
	}
	r.nodes = nodes
	r.primary = nodes[r.hosts[0].Key.ID()]
	r.session = session
	r.verify = verify
	r.entries = make(map[string]codex.Entry)
	return nil
}

func (r *localCodexRing) Put(ctx context.Context, record codex.Record) (codex.Entry, error) {
	if err := ctx.Err(); err != nil {
		return codex.Entry{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.primary == nil {
		return codex.Entry{}, errors.New("scriptum: codex ring closed")
	}
	if prev, ok := r.entries[record.Writer]; ok {
		if bytes.Equal(prev.Record.Body, record.Body) {
			return cloneCodexEntry(prev), nil
		}
		return codex.Entry{}, errors.New("codex: conflicting writer record")
	}
	if err := r.verify(record); err != nil {
		return codex.Entry{}, err
	}
	entries, err := r.primary.Replicate(context.WithoutCancel(ctx), []codex.Record{record}, func(_ context.Context, to string, raw []byte) ([]byte, error) {
		n := r.nodes[to]
		if n == nil {
			return nil, errors.New("codex: unknown replica")
		}
		return n.Handle(r.primary.ID(), raw)
	})
	if err != nil || len(entries) != 1 {
		if err == nil {
			err = errors.New("codex: incomplete local replication")
		}
		return codex.Entry{}, err
	}
	e := cloneCodexEntry(entries[0])
	r.entries[record.Writer] = e
	return cloneCodexEntry(e), nil
}

func (r *localCodexRing) Entries() []codex.Entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.primary == nil {
		return nil
	}
	out := make([]codex.Entry, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, cloneCodexEntry(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.Writer < out[j].Record.Writer })
	return out
}

func (r *localCodexRing) Records() []codex.Record {
	entries := r.Entries()
	out := make([]codex.Record, len(entries))
	for i, e := range entries {
		out[i] = e.Record
	}
	return out
}

func (r *localCodexRing) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.keys {
		clear(r.keys[i].Signing)
		clear(r.keys[i].Encryption)
	}
	r.keys = nil
	r.nodes = nil
	r.primary = nil
	r.entries = nil
	return nil
}

func cloneCodexEntry(e codex.Entry) codex.Entry {
	e.Record.Body = slices.Clone(e.Record.Body)
	for i := range e.Certificate.Receipts {
		e.Certificate.Receipts[i].Signature = slices.Clone(e.Certificate.Receipts[i].Signature)
	}
	return e
}

func hostsEqual(a, b []codex.Host) bool {
	ra, err1 := json.Marshal(a)
	rb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ra, rb)
}

// CodexDraft runs a single Scriptum round against three in-process Codex
// owners. It uses the same signed proposal, review and publication format
// as a round run by separate hosts. Only a complete sync changes the view.
type CodexDraft struct {
	mu     sync.Mutex
	db     *localCodexRing
	plan   RingPlan
	draft  *RingDraft
	view   Snapshot
	sealed *Submission
}

func NewCodexDraft(path, base, taskID string, generation uint64, writers []nex.Public, witness nex.Public) (*CodexDraft, error) {
	db, err := newLocalCodexRing(nil)
	if err != nil {
		return nil, err
	}
	clone := func(pub nex.Public) nex.Public {
		return nex.Public{Signing: slices.Clone(pub.Signing), Encryption: slices.Clone(pub.Encryption)}
	}
	p := RingPlan{Path: path, Base: digest(base), TaskID: taskID, Generation: generation, Nonce: rand.Text(), Hosts: db.Hosts(), Witness: clone(witness)}
	ids := make([]string, 0, len(writers))
	for _, pub := range writers {
		p.Writers = append(p.Writers, clone(pub))
		ids = append(ids, pub.ID())
	}
	d, err := NewRingDraft(p, base)
	if err != nil {
		return nil, err
	}
	if err = db.Bind(d.session, ids, d.Verify); err != nil {
		return nil, err
	}
	v := Snapshot{Path: path, Revision: d.session, Text: base}
	if base != "" {
		v.Spans = []Span{{End: len(base)}}
	}
	return &CodexDraft{db: db, plan: p, draft: d, view: v}, nil
}

func (c *CodexDraft) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.db.Close()
}

func (c *CodexDraft) snapshot() Snapshot {
	v := c.view
	v.Spans = slices.Clone(v.Spans)
	v.Conflicts = slices.Clone(v.Conflicts)
	v.Decisions = maps.Clone(v.Decisions)
	v.Pending = maps.Clone(v.Pending)
	return v
}

func (c *CodexDraft) ReadFor(_ string) Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshot()
}

func (c *CodexDraft) Knows(_ string, id string, pending bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if pending {
		_, ok := c.view.Pending[id]
		return ok
	}
	_, ok := c.view.Decisions[id]
	return ok
}

func (c *CodexDraft) Propose(key nex.Identity, e Edit, ref *Citation, resolve bool) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed != nil {
		return "", ErrSealed
	}
	if resolve || c.view.Revision != c.draft.session {
		return "", ErrConflict
	}
	r, err := c.draft.sign(key, e, ref)
	if err != nil {
		return "", err
	}
	// This is a bounded local operation. Nothing reaches a remote peer.
	if _, err = c.db.Put(context.Background(), r); err != nil {
		return "", err
	}
	return c.view.Revision, nil
}

func (c *CodexDraft) Sync(ctx context.Context) (Snapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if c.view.Revision != c.draft.session {
		return c.snapshot(), nil
	}
	entries := c.db.Entries()
	if len(entries) != len(c.plan.Writers) {
		return Snapshot{}, fmt.Errorf("scriptum: Codex has %d of %d signed edits, each writer must contribute once", len(entries), len(c.plan.Writers))
	}
	v, err := c.draft.Review(entries)
	if err != nil {
		return Snapshot{}, err
	}
	if err = ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	c.view = v
	return c.snapshot(), nil
}

func (c *CodexDraft) Seal(revision string, signer func(string) (nex.Identity, error)) (Submission, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if revision != c.view.Revision || revision == c.draft.session {
		return Submission{}, errors.New("scriptum: sync all Codex edits and report the reviewed revision")
	}
	if len(c.view.Conflicts) > 0 {
		return Submission{}, errors.New("scriptum: conflicting Codex proposals require a new round, discard and reopen")
	}
	if c.sealed != nil {
		return *c.sealed, nil
	}
	if signer == nil {
		return Submission{}, ErrMismatch
	}
	seals := make(map[string][]byte, len(c.plan.Writers))
	for _, pub := range c.plan.Writers {
		id := pub.ID()
		key, err := signer(id)
		if err != nil {
			return Submission{}, err
		}
		sig, err := c.draft.Confirm(key, revision)
		if err != nil {
			return Submission{}, err
		}
		seals[id] = sig
	}
	sub, err := c.draft.seal(c.db.Entries(), seals, &c.plan)
	if err != nil {
		return Submission{}, err
	}
	if _, err = ReplayRing(c.plan, c.draft.base, revision, sub); err != nil {
		return Submission{}, err
	}
	c.view.Sealed = true
	c.sealed = &sub
	return sub, nil
}

func (c *CodexDraft) ReplaySubmission(sub Submission) (Snapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed == nil || *c.sealed != sub {
		return Snapshot{}, ErrMismatch
	}
	return ReplayRing(c.plan, c.draft.base, c.view.Revision, sub)
}

func (c *CodexDraft) Prepare(revision string, sub Submission, h nex.TaskHandoffV3, resultHash string) (*Publication, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed == nil || *c.sealed != sub || revision != c.view.Revision {
		return nil, ErrMismatch
	}
	return PrepareRing(c.plan, c.draft.base, revision, sub, h, resultHash)
}
