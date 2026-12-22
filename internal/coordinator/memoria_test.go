package coordinator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

func memorySupervisor(emit func(Event)) *Supervisor {
	return NewSupervisor(nil, schema.CoordinatorSpec{}, "run", "pipeline", "", nil, emit)
}

func signedReader(t *testing.T, search func(memread.Request) ([]memread.Hit, error)) (*memread.Client, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	grant := memread.Grant{
		Scope: "lab/shared", Version: 1,
		Rooms: []memread.Room{
			{Name: "books", IDs: []string{"n1"}},
			{Name: "workshop", IDs: []string{"n2"}},
		},
	}
	a, b := net.Pipe()
	peer := make(chan error, 1)
	go func() {
		defer b.Close()
		peer <- memread.Answer(ctx, b, b, grant, search)
	}()
	client, err := memread.Dial(ctx, grant.Scope, a, a)
	a.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client, peer
}

func TestSupervisorMemoriaGrants(t *testing.T) {
	ctx := t.Context()
	var requests []memread.Request
	client, peer := signedReader(t, func(req memread.Request) ([]memread.Hit, error) {
		requests = append(requests, req)
		return []memread.Hit{{ID: req.IDs[0], Text: "private " + req.IDs[0]}}, nil
	})
	var events []Event
	s := memorySupervisor(func(e Event) { events = append(events, e) })
	grants := []MemoriaGrant{{"agent-a", []string{"books"}}, {"agent-b", []string{"workshop"}}}
	for _, bad := range [][]MemoriaGrant{
		nil, {{"", []string{"books"}}}, {{"agent-a", nil}},
		{grants[0], grants[0]}, {{"agent-a", []string{"books", "books"}}},
		{{"agent-a", []string{"missing"}}},
	} {
		if run, err := s.OpenMemoria(client, bad, 2); run != nil || !errors.Is(err, ErrMemoriaDenied) {
			t.Fatal("accepted invalid grant")
		}
	}
	if run, err := s.OpenMemoria(client, grants, 0); run != nil || !errors.Is(err, ErrMemoriaDenied) {
		t.Fatal("accepted empty budget")
	}
	run, err := s.OpenMemoria(client, grants, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	if r, err := run.Reader("agent-c"); r != nil || !errors.Is(err, ErrMemoriaDenied) {
		t.Fatal("issued unknown reader")
	}
	a, err := run.Reader("agent-a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := run.Reader("agent-b")
	if err != nil {
		t.Fatal(err)
	}
	grants[0].Rooms[0] = "workshop"
	a.Rooms()[0] = "workshop"
	if !slices.Equal(a.Rooms(), []string{"books"}) || !slices.Equal(b.Rooms(), []string{"workshop"}) {
		t.Fatal("room names escaped grant")
	}
	for _, q := range []memread.Query{
		{Question: "ask", Flat: true, Limit: 1},
		{Question: "ask", Limit: 1},
		{Question: "ask", Rooms: b.Rooms(), Limit: 1},
		{Question: "ask", Rooms: a.Rooms(), Limit: 17},
		{Question: "ask", Rooms: []string{"books", "books"}, Limit: 1},
		{Question: " ", Rooms: a.Rooms(), Limit: 1},
	} {
		if out, err := a.Recall(ctx, q); len(out.Hits) != 0 || !errors.Is(err, ErrMemoriaDenied) {
			t.Fatal("invalid consultation accepted", err)
		}
	}
	for i, reader := range []*MemoriaReader{a, b} {
		result, err := reader.Recall(ctx, memread.Query{Question: "private prompt", Rooms: reader.Rooms(), Limit: 1})
		if err != nil || len(result.Hits) != 1 || result.Hits[0].Text != fmt.Sprintf("private n%d", i+1) {
			t.Fatal("crossed response", err)
		}
	}
	if _, err := a.Recall(ctx, memread.Query{Question: "third", Rooms: a.Rooms(), Limit: 1}); !errors.Is(err, ErrMemoriaBudget) {
		t.Fatal(err)
	}
	if err := run.Finish(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-peer; err != nil {
		t.Fatal(err)
	}
	if _, err := b.Recall(ctx, memread.Query{Question: "after", Rooms: b.Rooms(), Limit: 1}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if len(requests) != 2 || !slices.Equal(requests[0].IDs, []string{"n1"}) || !slices.Equal(requests[1].IDs, []string{"n2"}) {
		t.Fatal("unexpected requests")
	}
	if len(events) != 2 {
		t.Fatal("expected two consultation events")
	}
	for _, event := range events {
		if event.Timestamp.IsZero() || !reflect.DeepEqual(event, Event{Timestamp: event.Timestamp, Kind: "memoria_recall", Summary: "Memoria returned 1 passages"}) {
			t.Fatal("event exceeded count-only contract")
		}
	}
}

func TestSupervisorMemoriaConcurrentBudget(t *testing.T) {
	var contacted, completed, denied atomic.Int32
	client, peer := signedReader(t, func(req memread.Request) ([]memread.Hit, error) {
		contacted.Add(1)
		return []memread.Hit{}, nil
	})
	run, err := memorySupervisor(nil).OpenMemoria(client, []MemoriaGrant{{"a", []string{"books"}}, {"b", []string{"workshop"}}}, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	var wg sync.WaitGroup
	for i := range 20 {
		r, err := run.Reader([]string{"a", "b"}[i%2])
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			_, err := r.Recall(t.Context(), memread.Query{Question: "where?", Rooms: r.Rooms(), Limit: 1})
			if errors.Is(err, ErrMemoriaBudget) {
				denied.Add(1)
			} else if err == nil {
				completed.Add(1)
			} else {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if contacted.Load() != 3 || completed.Load() != 3 || denied.Load() != 17 {
		t.Fatal("concurrent budget exceeded or underused")
	}
	if err := run.Finish(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-peer; err != nil {
		t.Fatal(err)
	}
}

func TestSupervisorMemoriaPeer(t *testing.T) {
	peer, snapshot := os.Getenv("N_COMMAND_PEER"), os.Getenv("N_COMMAND_SNAPSHOT")
	if peer == "" && snapshot == "" {
		t.Skip("set N_COMMAND_PEER and N_COMMAND_SNAPSHOT to exercise the external Memoria reader")
	}
	if peer == "" || snapshot == "" {
		t.Fatal("both peer and snapshot are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const scope = "lab/shared"
	cmd := exec.CommandContext(ctx, peer, "--snapshot", snapshot, "--scope", scope)
	to, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	from, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer from.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if t.Failed() {
			cancel()
		}
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	}()
	client, err := memread.Dial(ctx, scope, from, to)
	from.Close()
	to.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	run, err := memorySupervisor(nil).OpenMemoria(client, []MemoriaGrant{{"fresh", []string{"detroit-founding-year"}}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	reader, err := run.Reader("fresh")
	if err != nil {
		t.Fatal(err)
	}
	result, err := reader.Recall(ctx, memread.Query{Question: "What year was Detroit founded?", Rooms: reader.Rooms(), Limit: 1})
	if err != nil || result.Candidates != 1 || len(result.Hits) != 1 || result.Hits[0].ID != "n36" || !strings.Contains(result.Hits[0].Text, "1701") {
		t.Fatal("external lookup failed", err)
	}
	if err := run.Finish(ctx); err != nil {
		t.Fatal(err)
	}
}
