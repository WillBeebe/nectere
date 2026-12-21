package scriptum

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Cluster owns 2 or 3 independent registries. Only a successful Sync advances
// their common revision. Worker keys are supplied per operation, never stored.
type Cluster struct {
	mu       sync.RWMutex
	replicas []*Registry
	ids      []string
	mesh     *link.Mesh
	send     func(context.Context, int, int, []byte) ([]byte, error)
	counts   round
	payload  int
	disputed bool // only an owner resolution may follow a contested sync
}

var errClosed = errors.New("scriptum: closed replica set")

func NewCluster(path, base, taskID string, generation uint64, writers []nex.Public) (*Cluster, error) {
	if len(writers) < minReplicaCount || len(writers) > maxReplicaCount {
		return nil, errors.New("scriptum: expected two or three distinct writers")
	}
	owner, err := newRegistry(path, base, taskID, generation, writers, true)
	if err != nil {
		return nil, err
	}
	n := len(owner.d.plan.Writers)
	c := &Cluster{
		replicas: make([]*Registry, n),
		ids:      make([]string, n),
		counts:   make(round, n),
	}
	c.replicas[0] = owner
	for i, pub := range owner.d.plan.Writers {
		c.ids[i] = pub.ID()
		if i == 0 {
			continue
		}
		d, err := newDraft(owner.d.plan, base)
		if err != nil {
			return nil, err
		}
		c.replicas[i] = &Registry{d: d, streams: make(map[string]*nex.StreamingWorkReport)}
	}
	c.mesh, err = link.NewWithCount(n)
	if err != nil {
		return nil, err
	}
	c.send = c.mesh.Send
	return c, nil
}

func (c *Cluster) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mesh == nil {
		return nil
	}
	err := c.mesh.Close()
	c.mesh, c.send = nil, nil
	c.replicas = nil
	return err
}

func (c *Cluster) ReadFor(authorID string) Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	i := slices.Index(c.ids, authorID)
	if i < 0 || c.mesh == nil {
		return Snapshot{}
	}
	return c.replicas[i].d.snapshot(c.replicas[0].sealed != nil)
}

// Knows reports whether an author can address a proposal in this replica.
func (c *Cluster) Knows(authorID, id string, pending bool) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	i := slices.Index(c.ids, authorID)
	return i >= 0 && c.mesh != nil && c.replicas[i].Knows(authorID, id, pending)
}

func (c *Cluster) Append(key nex.Identity, e Edit) (string, error) {
	return c.Propose(key, e, nil, false)
}

// Resolve replaces a disputed round with a single signed edit on the common
// preimage. This must be synced like any other local change.
func (c *Cluster) Resolve(key nex.Identity, e Edit) (string, error) {
	return c.Propose(key, e, nil, true)
}

func (c *Cluster) Propose(key nex.Identity, e Edit, ref *Citation, resolve bool) (string, error) {
	pub, err := key.Public()
	if err != nil {
		return "", err
	}
	i := slices.Index(c.ids, pub.ID())
	if i < 0 || (resolve && i != 0) {
		return "", errors.New("scriptum: unauthorized replica writer")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mesh == nil {
		return "", errClosed
	}
	if c.replicas[0].sealed != nil {
		return "", ErrSealed
	}
	r := c.replicas[i]
	// A pending resolution is a round of its own. Do not admit a second
	// change until everyone has seen the integrator's decision.
	if resolve != c.disputed || (resolve && len(r.d.pending) == 0) {
		return "", ErrConflict
	}
	total := 0
	for _, n := range c.counts {
		total += n
	}
	if total >= maxEdits {
		return "", errors.New("scriptum: edit count limit")
	}
	prev := r.d.payload
	head, err := r.appendLocked(key, e, ref, maxPayload-c.payload)
	if err != nil {
		return "", err
	}
	c.counts[i]++
	c.payload += r.d.payload - prev
	return head, nil
}

func (c *Cluster) synced() round {
	rounds := c.replicas[0].rounds
	if len(rounds) == 0 {
		return make(round, len(c.ids))
	}
	return rounds[len(rounds)-1]
}

// Sync exchanges just the unsynchronized suffix of each worker's stream.
// Each recipient reconstructs independently. A dropped or invalid transfer
// leaves every local draft intact, so retry never needs a worker to re-sign.
func (c *Cluster) Sync(ctx context.Context) (Snapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mesh == nil {
		return Snapshot{}, errClosed
	}
	if c.replicas[0].sealed != nil {
		return Snapshot{}, ErrSealed
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	previous := c.synced()
	if slices.Equal(c.counts, previous) {
		return c.replicas[0].Read(), nil
	}
	batches := make([][]byte, len(c.replicas))
	for i, r := range c.replicas {
		if c.counts[i] == previous[i] {
			continue
		}
		cps := r.streams[c.ids[i]].Checkpoints[previous[i]:]
		raw, err := json.Marshal(cps)
		if err != nil {
			return Snapshot{}, err
		}
		batches[i] = raw
	}
	staged := make([]*Registry, len(c.replicas))
	nextCounts := slices.Clone(c.counts)
	for i, r := range c.replicas {
		ev := evidence{Plan: r.d.plan, Streams: maps.Clone(r.streams), Rounds: append(slices.Clip(r.rounds), nextCounts)}
		for j, batch := range batches {
			if i == j || batch == nil {
				continue
			}
			wire, err := c.send(ctx, j, i, batch)
			if err != nil {
				return Snapshot{}, fmt.Errorf("scriptum: transfer %d to %d: %w", j, i, err)
			}
			var suffix []nex.WorkCheckpoint
			if len(wire) > 8<<20 || json.Unmarshal(wire, &suffix) != nil || len(suffix) != c.counts[j]-previous[j] {
				return Snapshot{}, ErrMismatch
			}
			id := c.ids[j]
			next, err := nex.NewStreamingWorkReport(ev.Plan.TaskID, ev.Plan.Generation, id)
			if err != nil {
				return Snapshot{}, err
			}
			if old := ev.Streams[id]; old != nil {
				next.Checkpoints = slices.Clip(old.Checkpoints)
			}
			next.Checkpoints = append(next.Checkpoints, suffix...)
			ev.Streams[id] = next
		}
		d, err := ev.restore(r.d.base, false)
		if err != nil {
			return Snapshot{}, err
		}
		if i > 0 && d.head != staged[0].d.head {
			return Snapshot{}, ErrMismatch
		}
		staged[i] = &Registry{d: d, streams: ev.Streams, rounds: ev.Rounds}
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	c.replicas = staged
	c.disputed = len(staged[0].d.pending) != 0
	return staged[0].Read(), nil
}

// Only the owner's registry can produce a publication. It uses the same
// independent Nexum witness and checkout checks as an ordinary local draft.
func (c *Cluster) Seal(revision string, signer func(string) (nex.Identity, error)) (Submission, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mesh == nil {
		return Submission{}, errClosed
	}
	if !slices.Equal(c.counts, c.synced()) {
		return Submission{}, errors.New("scriptum: sync all replicas before reporting")
	}
	return c.replicas[0].Seal(revision, signer)
}

func (c *Cluster) ReplaySubmission(sub Submission) (Snapshot, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.mesh == nil {
		return Snapshot{}, errClosed
	}
	return c.replicas[0].ReplaySubmission(sub)
}

func (c *Cluster) Prepare(revision string, sub Submission, h nex.TaskHandoffV3, resultHash string) (*Publication, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.mesh == nil {
		return nil, errClosed
	}
	return c.replicas[0].Prepare(revision, sub, h, resultHash)
}
