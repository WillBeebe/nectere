package workspace

import (
	"errors"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type testViews struct{ swarm map[string]*SwarmView }

func (v testViews) Swarm(id string) (*SwarmView, error) {
	if s := v.swarm[id]; s != nil {
		out := *s
		out.State = model.CloneSwarmSnapshot(s.State)
		return &out, nil
	}
	return nil, errors.New("missing")
}
func (v testViews) Swarms() []*SwarmView {
	out := []*SwarmView{}
	for id := range v.swarm {
		s, _ := v.Swarm(id)
		out = append(out, s)
	}
	return out
}
func (testViews) MembershipsForConversation(string) []model.ConvMembership { return nil }
func (testViews) SwarmIDForConversation(string) (string, bool)             { return "", false }
func (testViews) Blackboard(string, []string) []model.BlackboardEntry      { return nil }

type observingNotifications struct {
	owner   *Coordinator
	mu      sync.Mutex
	changes int
}

func (n *observingNotifications) Changed(id string, seq uint64) {
	_ = n.owner.StateEpoch()
	n.mu.Lock()
	n.changes++
	n.mu.Unlock()
}
func (n *observingNotifications) LeaseChanged(ws, session string) { _ = n.owner.RoomSnapshot(ws) }
func TestCoordinatorPersistsEventsAndSnapshotsDetach(t *testing.T) {
	dir, ws := t.TempDir(), t.TempDir()
	now := time.Now().UTC()
	n := &observingNotifications{}
	c := NewCoordinator(dir, func() time.Time { return now }, nil, nil, nil, nil, nil, n, nil)
	n.owner = c
	_, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: ws, CallerConvID: "conv-a", Paths: []string{"pkg/a.go"}})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := c.WorkspaceNote(WorkspaceNoteRequest{WSKey: ws, CallerConvID: "conv-a", Title: "contract", Body: "preserve the interface", Paths: []string{"pkg/a.go"}})
	if err != nil {
		t.Fatal(err)
	}
	snap := c.RoomSnapshot(ws)
	if len(snap.Events) == 0 {
		t.Fatal("missing persisted event")
	}
	snap.Events[0].Paths[0] = "mutated"
	if c.RoomSnapshot(ws).Events[0].Paths[0] != "pkg/a.go" {
		t.Fatal("room snapshot shares event paths")
	}
	c.Close()
	c = NewCoordinator(dir, func() time.Time { return now }, nil, nil, nil, nil, nil, nil, nil)
	defer c.Close()
	got, err := c.WorkspaceRead(WorkspaceReadRequest{WSKey: ws, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Events) != 1 || got.Events[0].EntrySHA256 != ev.EntrySHA256 || got.Events[0].Body != ev.Body {
		t.Fatalf("restart changed event chain: %+v", got)
	}
}
func TestCoordinatorSharedPathOwnerAndCloseBarrier(t *testing.T) {
	paths := NewPathIndex()
	c := NewCoordinator(t.TempDir(), time.Now, paths, nil, nil, nil, nil, nil, nil)
	ws := filepath.Join(t.TempDir(), "repo")
	_, err := paths.TryAcquire([]string{ws}, LeaseRequest{RootSwarmID: "a", SwarmID: "a", TaskName: "task", Assignee: "worker", OwnedPaths: []string{"pkg"}})
	if err != nil {
		t.Fatal(err)
	}
	conflict, err := c.pathIndex.TryAcquire([]string{ws}, LeaseRequest{RootSwarmID: "b", SwarmID: "b", TaskName: "task", Assignee: "worker", OwnedPaths: []string{"pkg/a.go"}})
	if err != nil || conflict == nil {
		t.Fatal("coordinator created competing path owner")
	}
	started, release, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.wsBus.spawnAsync(func() { close(started); <-release })
	<-started
	go func() { c.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("close returned with pending effect")
	case <-time.After(10 * time.Millisecond):
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("close did not drain")
	}
	if c.wsBus.spawnAsync(func() {}) {
		t.Fatal("accepted effect after close")
	}
}

// Compile-time check that the existing Git owner satisfies the workspace port.
var _ Worktrees = (*worktree.Manager)(nil)
