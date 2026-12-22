package flatfile

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestDurableSnapshotReopensAndPropagatesPublicationFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "swarm")
	s := New(dir)
	snapshot := &model.SwarmSnapshot{SwarmID: "root", Status: model.SwarmStatusActive, Tasks: map[string]*model.TaskRecord{"task": {Name: "task", Generation: 7}}}
	if err := s.SaveSnapshotDurably(snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := New(dir).LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if got.Tasks["task"].Generation != 7 {
		t.Fatal("durable task projection lost")
	}
	backup := filepath.Join(dir, "saved.json")
	if err := os.Rename(s.statePath, backup); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(s.statePath, 0700); err != nil {
		t.Fatal(err)
	}
	snapshot.Tasks["task"].Generation = 8
	if err := s.SaveSnapshotDurably(snapshot); err == nil {
		t.Fatal("failed rename acknowledged success")
	}
	raw, err := os.ReadFile(backup)
	if err != nil || len(raw) == 0 {
		t.Fatalf("prior snapshot lost: %v", err)
	}
}
