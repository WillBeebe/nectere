package scriptum

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

// CodexDraft runs a single Scriptum round against three in-process Codex
// owners. It uses the same signed proposal, review and publication format
// as a round run by separate hosts. Only a complete sync changes the view.
type CodexDraft struct {
	mu     sync.Mutex
	db     *codex.Memory
	plan   RingPlan
	draft  *RingDraft
	view   Snapshot
	sealed *Submission
}

func NewCodexDraft(path, base, taskID string, generation uint64, writers []nex.Public, witness nex.Public) (*CodexDraft, error) {
	db, err := codex.NewMemory()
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

func (c *CodexDraft) Prepare(revision string, sub Submission, h nex.TaskHandoff, resultHash string) (*Publication, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed == nil || *c.sealed != sub || revision != c.view.Revision {
		return nil, ErrMismatch
	}
	return PrepareRing(c.plan, c.draft.base, revision, sub, h, resultHash)
}
