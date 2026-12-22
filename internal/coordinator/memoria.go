package coordinator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
)

var (
	ErrMemoriaDenied = errors.New("coordinator: invalid Memoria grant or question")
	ErrMemoriaBudget = errors.New("coordinator: Memoria call budget exhausted")
)

// MemoriaGrant is a host decision. Agent and room names are exact.
type MemoriaGrant struct {
	Agent string
	Rooms []string
}

// MemoriaRun belongs to the trusted host. Only pass a MemoriaReader to a
// worker. All readers, including copies, share one call budget.
type MemoriaRun struct {
	call   *memoryCall
	grants map[string][]string
}

type memoryCall struct {
	supervisor *Supervisor
	client     *memread.Client
	mu         sync.Mutex
	remaining  int
	ended      bool
}

// MemoriaReader binds the permitted rooms before an agent can ask a
// question. The agent cannot name a different principal or request flat
// search. Evidence is returned directly to the requesting caller.
type MemoriaReader struct {
	call  *memoryCall
	rooms []string
}

// OpenMemoria is opt-in. On success the run owns one dedicated signed client.
// The host authenticates the agent before giving it a Reader. For separate
// trust boundaries use separate scopes and clients. Defer Close immediately
// and call Finish after the last consultation to verify completion.
func (s *Supervisor) OpenMemoria(client *memread.Client, grants []MemoriaGrant, calls int) (*MemoriaRun, error) {
	if s == nil || strings.TrimSpace(s.runID) == "" || client == nil || calls <= 0 || len(grants) == 0 {
		return nil, ErrMemoriaDenied
	}
	rooms := client.Rooms()
	allowed := make(map[string][]string, len(grants))
	for _, g := range grants {
		if strings.TrimSpace(g.Agent) == "" || allowed[g.Agent] != nil || len(g.Rooms) == 0 || len(g.Rooms) > len(rooms) {
			return nil, ErrMemoriaDenied
		}
		names := slices.Clone(g.Rooms)
		slices.Sort(names)
		for i, name := range names {
			if _, ok := slices.BinarySearch(rooms, name); !ok || i > 0 && names[i-1] == name {
				return nil, ErrMemoriaDenied
			}
		}
		allowed[g.Agent] = names
	}
	return &MemoriaRun{
		call:   &memoryCall{supervisor: s, client: client, remaining: calls},
		grants: allowed,
	}, nil
}

func (r *MemoriaRun) Reader(agent string) (*MemoriaReader, error) {
	if r == nil || r.grants[agent] == nil {
		return nil, ErrMemoriaDenied
	}
	return &MemoriaReader{call: r.call, rooms: r.grants[agent]}, nil
}

// Rooms returns only this reader's permitted room names.
func (r *MemoriaReader) Rooms() []string { return slices.Clone(r.rooms) }

// reserve charges an attempted lookup before contacting the peer. The
// client serializes turns. Never hold the budget lock during network I/O.
func (c *memoryCall) reserve() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return io.ErrClosedPipe
	}
	if c.remaining <= 0 {
		return ErrMemoriaBudget
	}
	c.remaining--
	return nil
}

func (r *MemoriaReader) Recall(ctx context.Context, q memread.Query) (memread.Result, error) {
	if r == nil || r.call == nil || q.Flat || len(q.Rooms) == 0 || len(q.Rooms) > len(r.rooms) ||
		q.Limit < 1 || q.Limit > 16 || len(q.Question) > 16<<10 || !utf8.ValidString(q.Question) || strings.TrimSpace(q.Question) == "" {
		return memread.Result{}, ErrMemoriaDenied
	}
	q.Rooms = slices.Clone(q.Rooms)
	slices.Sort(q.Rooms)
	for i, name := range q.Rooms {
		if _, ok := slices.BinarySearch(r.rooms, name); !ok || i > 0 && q.Rooms[i-1] == name {
			return memread.Result{}, ErrMemoriaDenied
		}
	}
	if err := ctx.Err(); err != nil {
		return memread.Result{}, err
	}
	if err := r.call.reserve(); err != nil {
		return memread.Result{}, err
	}
	result, err := r.call.client.Recall(ctx, q)
	if err != nil {
		return memread.Result{}, err
	}
	r.call.supervisor.emit(Event{
		Kind:    "memoria_recall",
		Summary: fmt.Sprintf("Memoria returned %d passages", len(result.Hits)),
	})
	return result, nil
}

// Finish requests the peer's signed acknowledgement. Call it only after all
// agents finish their reads. A transport disconnect is not an acknowledgement.
func (r *MemoriaRun) Finish(ctx context.Context) error {
	c := r.call
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return io.ErrClosedPipe
	}
	c.ended = true
	c.mu.Unlock()
	return c.client.Finish(ctx)
}

// Close interrupts pending reads and releases the call even after failure.
func (r *MemoriaRun) Close() error {
	c := r.call
	c.mu.Lock()
	c.ended = true
	c.mu.Unlock()
	return c.client.Close()
}
