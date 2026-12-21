package scriptum

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RegistryState is the serializable snapshot of a shared Scriptum draft.
// Restoring it re-verifies every signed edit checkpoint and decision edge.
type RegistryState struct {
	Plan    plan                                `json:"plan"`
	Order   []string                            `json:"order,omitempty"`
	Streams map[string]*nex.StreamingWorkReport `json:"streams,omitempty"`
	Sealed  *Submission                         `json:"sealed,omitempty"`
}

// ClusterState is the serializable snapshot of a replicated Scriptum draft,
// including both synced rounds and each writer's unsynced local suffix.
type ClusterState struct {
	Plan         plan                                `json:"plan"`
	Rounds       []round                             `json:"rounds,omitempty"`
	LocalStreams map[string]*nex.StreamingWorkReport `json:"local_streams,omitempty"`
	Sealed       *Submission                         `json:"sealed,omitempty"`
}

// CodexDraftState is the serializable snapshot of a Codex-backed Scriptum
// draft, including its RingPlan, replica keys, signed records, and sync state.
type CodexDraftState struct {
	Plan     RingPlan       `json:"plan"`
	HostKeys []nex.Identity `json:"host_keys"`
	Records  []codex.Record `json:"records,omitempty"`
	Synced   bool           `json:"synced,omitempty"`
	Sealed   *Submission    `json:"sealed,omitempty"`
}

func clonePlan(p plan) plan {
	out := p
	out.Writers = make([]nex.Public, len(p.Writers))
	for i, w := range p.Writers {
		out.Writers[i] = nex.Public{Signing: slices.Clone(w.Signing), Encryption: slices.Clone(w.Encryption)}
	}
	return out
}

func cloneSubmission(sub *Submission) *Submission {
	if sub == nil {
		return nil
	}
	cp := *sub
	return &cp
}

func cloneRounds(rounds []round) []round {
	if len(rounds) == 0 {
		return nil
	}
	out := make([]round, len(rounds))
	for i, r := range rounds {
		out[i] = slices.Clone(r)
	}
	return out
}

// ExportState snapshots a shared Registry for encrypted restart recovery.
func (r *Registry) ExportState() RegistryState {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := RegistryState{
		Plan:   clonePlan(r.d.plan),
		Sealed: cloneSubmission(r.sealed),
	}
	if r.sealed == nil {
		if len(r.d.history) > 0 {
			st.Order = make([]string, len(r.d.history))
			for i, h := range r.d.history {
				st.Order[i] = h.author
			}
		}
		if len(r.streams) > 0 {
			st.Streams = make(map[string]*nex.StreamingWorkReport, len(r.streams))
			for id, s := range r.streams {
				st.Streams[id] = s.Clone()
			}
		}
	}
	return st
}

// RestoreRegistry reconstructs and verifies a shared Registry from persisted state.
func RestoreRegistry(st RegistryState, base string) (*Registry, error) {
	if st.Plan.Replicated {
		return nil, ErrMismatch
	}
	if st.Sealed != nil {
		var ev evidence
		if err := json.Unmarshal([]byte(st.Sealed.Evidence), &ev); err != nil {
			return nil, err
		}
		if nex.Hash(ev.Plan) != nex.Hash(st.Plan) {
			return nil, ErrMismatch
		}
		d, err := ev.restore(base, true)
		if err != nil {
			return nil, err
		}
		v, err := Replay(base, d.head, st.Sealed.Evidence)
		if err != nil || v.Patch != st.Sealed.Patch {
			return nil, ErrMismatch
		}
		return &Registry{d: d, sealed: cloneSubmission(st.Sealed)}, nil
	}
	if len(st.Order) == 0 {
		if len(st.Streams) != 0 {
			return nil, ErrMismatch
		}
		d, err := newDraft(clonePlan(st.Plan), base)
		if err != nil {
			return nil, err
		}
		return &Registry{d: d, streams: make(map[string]*nex.StreamingWorkReport)}, nil
	}
	clonedStreams := make(map[string]*nex.StreamingWorkReport, len(st.Streams))
	for id, s := range st.Streams {
		if s == nil {
			return nil, ErrMismatch
		}
		clonedStreams[id] = s.Clone()
	}
	ev := evidence{Plan: clonePlan(st.Plan), Order: slices.Clone(st.Order), Streams: clonedStreams}
	d, err := ev.restore(base, false)
	if err != nil {
		return nil, err
	}
	return &Registry{d: d, streams: clonedStreams}, nil
}

// ExportState snapshots a replicated Cluster for encrypted restart recovery.
func (c *Cluster) ExportState() (ClusterState, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.mesh == nil || len(c.replicas) == 0 {
		return ClusterState{}, errClosed
	}
	st := ClusterState{
		Plan:   clonePlan(c.replicas[0].d.plan),
		Sealed: cloneSubmission(c.replicas[0].sealed),
	}
	if st.Sealed == nil {
		st.Rounds = cloneRounds(c.replicas[0].rounds)
		st.LocalStreams = make(map[string]*nex.StreamingWorkReport, len(c.ids))
		for i, id := range c.ids {
			if s := c.replicas[i].streams[id]; s != nil {
				st.LocalStreams[id] = s.Clone()
			}
		}
	}
	return st, nil
}

// RestoreCluster reconstructs and verifies a replicated Cluster from persisted state.
func RestoreCluster(st ClusterState, base string) (*Cluster, error) {
	if !st.Plan.Replicated || len(st.Plan.Writers) < minReplicaCount || len(st.Plan.Writers) > maxReplicaCount {
		return nil, ErrMismatch
	}
	n := len(st.Plan.Writers)
	mesh, err := link.NewWithCount(n)
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = mesh.Close()
		}
	}()
	c := &Cluster{
		replicas: make([]*Registry, n),
		ids:      make([]string, n),
		mesh:     mesh,
		send:     mesh.Send,
		counts:   make(round, n),
	}
	pins := make(map[string]nex.Public, n)
	for i, pub := range st.Plan.Writers {
		id := pub.ID()
		c.ids[i] = id
		pins[id] = pub
	}
	if st.Sealed != nil {
		var ev evidence
		if err := json.Unmarshal([]byte(st.Sealed.Evidence), &ev); err != nil {
			return nil, err
		}
		if nex.Hash(ev.Plan) != nex.Hash(st.Plan) || len(ev.Rounds) == 0 {
			return nil, ErrMismatch
		}
		for i := range n {
			d, err := ev.restore(base, true)
			if err != nil {
				return nil, err
			}
			if i == 0 {
				v, err := Replay(base, d.head, st.Sealed.Evidence)
				if err != nil || v.Patch != st.Sealed.Patch {
					return nil, ErrMismatch
				}
			}
			c.replicas[i] = &Registry{d: d, sealed: cloneSubmission(st.Sealed), rounds: cloneRounds(ev.Rounds)}
		}
		c.counts = slices.Clone(ev.Rounds[len(ev.Rounds)-1])
		cleanup = false
		return c, nil
	}

	// Verify all persisted writer streams before mutating any replica.
	for id, s := range st.LocalStreams {
		pub, ok := pins[id]
		if !ok || s == nil || s.WorkerID != id || s.TaskID != st.Plan.TaskID || s.Generation != st.Plan.Generation || s.Sealed {
			return nil, ErrMismatch
		}
		if err := nex.VerifyStreamingWorkReport(pub, s); err != nil {
			return nil, err
		}
	}
	synced := make(round, n)
	if len(st.Rounds) > 0 {
		last := st.Rounds[len(st.Rounds)-1]
		if len(last) != n {
			return nil, ErrMismatch
		}
		synced = slices.Clone(last)
	}
	syncedStreams := make(map[string]*nex.StreamingWorkReport, n)
	for i, id := range c.ids {
		if synced[i] == 0 {
			continue
		}
		full := st.LocalStreams[id]
		if full == nil || len(full.Checkpoints) < synced[i] {
			return nil, ErrMismatch
		}
		prefix, err := nex.NewStreamingWorkReport(st.Plan.TaskID, st.Plan.Generation, id)
		if err != nil {
			return nil, err
		}
		prefix.Checkpoints = slices.Clone(full.Checkpoints[:synced[i]])
		syncedStreams[id] = prefix
	}
	rounds := cloneRounds(st.Rounds)
	for i := range n {
		var d *draft
		var streams map[string]*nex.StreamingWorkReport
		if len(rounds) > 0 {
			streams = make(map[string]*nex.StreamingWorkReport, len(syncedStreams))
			for id, s := range syncedStreams {
				streams[id] = s.Clone()
			}
			ev := evidence{Plan: clonePlan(st.Plan), Rounds: cloneRounds(rounds), Streams: streams}
			d, err = ev.restore(base, false)
			if err != nil {
				return nil, err
			}
		} else {
			d, err = newDraft(clonePlan(st.Plan), base)
			if err != nil {
				return nil, err
			}
			streams = make(map[string]*nex.StreamingWorkReport)
		}
		c.replicas[i] = &Registry{d: d, streams: streams, rounds: cloneRounds(rounds)}
	}
	c.payload = c.replicas[0].d.payload
	c.disputed = len(c.replicas[0].d.pending) != 0
	copy(c.counts, synced)
	for i, id := range c.ids {
		full := st.LocalStreams[id]
		if full == nil || len(full.Checkpoints) == synced[i] {
			continue
		}
		r := c.replicas[i]
		unsynced := full.Checkpoints[synced[i]:]
		if c.disputed && (i != 0 || len(unsynced) > 1) {
			return nil, ErrConflict
		}
		for _, cp := range unsynced {
			prevPayload := r.d.payload
			if _, err := r.d.replayCheckpoint(cp); err != nil {
				return nil, err
			}
			c.counts[i]++
			c.payload += r.d.payload - prevPayload
		}
		r.streams[id] = full.Clone()
	}
	total := 0
	for _, cnt := range c.counts {
		total += cnt
	}
	if total > maxEdits || c.payload > maxPayload {
		return nil, ErrMismatch
	}
	cleanup = false
	return c, nil
}

// ExportState snapshots a CodexDraft for encrypted restart recovery.
func (c *CodexDraft) ExportState() (CodexDraftState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db == nil {
		return CodexDraftState{}, errors.New("scriptum: codex draft closed")
	}
	p := c.plan
	p.Writers = make([]nex.Public, len(c.plan.Writers))
	for i, w := range c.plan.Writers {
		p.Writers[i] = nex.Public{Signing: slices.Clone(w.Signing), Encryption: slices.Clone(w.Encryption)}
	}
	p.Witness = nex.Public{Signing: slices.Clone(c.plan.Witness.Signing), Encryption: slices.Clone(c.plan.Witness.Encryption)}
	p.Hosts = c.db.Hosts()
	return CodexDraftState{
		Plan:     p,
		HostKeys: c.db.HostKeys(),
		Records:  c.db.Records(),
		Synced:   c.view.Revision != c.draft.session,
		Sealed:   cloneSubmission(c.sealed),
	}, nil
}

// RestoreCodexDraft reconstructs and verifies a CodexDraft from persisted state.
func RestoreCodexDraft(st CodexDraftState, base string) (*CodexDraft, error) {
	db, err := newLocalCodexRing(st.HostKeys)
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = db.Close()
		}
	}()
	if !hostsEqual(db.Hosts(), st.Plan.Hosts) {
		return nil, ErrMismatch
	}
	d, err := NewRingDraft(st.Plan, base)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(st.Plan.Writers))
	for _, pub := range st.Plan.Writers {
		ids = append(ids, pub.ID())
	}
	if err := db.Bind(d.session, ids, d.Verify); err != nil {
		return nil, err
	}
	for _, rec := range st.Records {
		if _, err := db.Put(context.Background(), rec); err != nil {
			return nil, err
		}
	}
	v := Snapshot{Path: st.Plan.Path, Revision: d.session, Text: base}
	if base != "" {
		v.Spans = []Span{{End: len(base)}}
	}
	c := &CodexDraft{db: db, plan: st.Plan, draft: d, view: v}
	if st.Synced {
		if _, err := c.Sync(context.Background()); err != nil {
			return nil, err
		}
	}
	if st.Sealed != nil {
		if !st.Synced {
			return nil, ErrMismatch
		}
		if _, err := ReplayRing(st.Plan, base, c.view.Revision, *st.Sealed); err != nil {
			return nil, err
		}
		c.view.Sealed = true
		c.sealed = cloneSubmission(st.Sealed)
	}
	cleanup = false
	return c, nil
}
