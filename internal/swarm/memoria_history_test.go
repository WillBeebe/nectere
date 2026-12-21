package swarm

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestReadMemoriaHistory(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2025, 12, 15, 12, 0, 0, 0, time.UTC)
	fixture := func(id string, shift time.Duration, status, title, goal, parent string) string {
		t.Helper()
		path := filepath.Join(dir, id, "nexum.db")
		noErr(t, os.MkdirAll(filepath.Dir(path), 0700))
		db, err := sql.Open("sqlite", path)
		noErr(t, err)
		exec := func(statement string, args ...any) {
			t.Helper()
			_, err := db.Exec(statement, args...)
			noErr(t, err)
		}
		exec("CREATE TABLE swarm_meta(swarm_id TEXT, status TEXT, updated_at TEXT, meta_json BLOB)")
		exec("CREATE TABLE swarm_tasks(swarm_id TEXT, name TEXT, status TEXT, generation INTEGER, task_json BLOB)")
		when := start.Add(shift)
		meta, err := json.Marshal(map[string]any{
			"created_at": when, "task_order": []string{"one"}, "title": title, "goal_purpose": goal,
			"lineage": map[string]string{"parent_swarm_id": parent},
		})
		noErr(t, err)
		exec("INSERT INTO swarm_meta VALUES(?,?,?,?)", id, status, when.Add(time.Hour).Format(time.RFC3339Nano), meta)
		record, err := json.Marshal(map[string]any{
			"created_at": when, "claimed_at": when, "reported_at": when.Add(2 * time.Minute),
			"updated_at": when.Add(3 * time.Minute), "read_only": true, "code_rework_count": 1,
			"purpose": "omit-this", "report_summary": "omit-this", "owned_paths": []string{"omit-this"},
			"pending_deps": []map[string]string{{"task_name": "omit-this"}},
		})
		noErr(t, err)
		exec("INSERT INTO swarm_tasks VALUES(?,?,?,?,?)", id, "one", TaskStatusAccepted, 2, record)
		exec("INSERT INTO swarm_tasks VALUES(?,?,?,?,?)", "other", "foreign", TaskStatusAccepted, 3, record)
		noErr(t, db.Close())
		return path
	}
	p := fixture("z", 0, SwarmStatusCompleted, "omit-this", "omit-this", "")
	fixture("b", time.Hour, SwarmStatusCompleted, "", "", "")
	fixture("a", time.Hour, SwarmStatusCompleted, "", "", "")
	fixture("child", 0, SwarmStatusCompleted, "", "", "z")
	fixture("active", 0, SwarmStatusActive, "", "", "")
	fixture("swm-replay-1", 0, SwarmStatusCompleted, "", "", "")
	fixture("stress", 0, SwarmStatusCompleted, "", "", "")
	fixture("bench", 0, SwarmStatusCompleted, "[BENCHMARK-SOAK] run", "", "")
	fixture("tagged", 0, SwarmStatusCompleted, "", "[replay]", "")
	w := fixture("unfinished", 0, SwarmStatusCompleted, "", "", "")
	noErr(t, os.WriteFile(w+"-wal", []byte{1}, 0600))
	before, err := os.Stat(p)
	noErr(t, err)
	rows, err := ReadMemoriaHistory(t.Context(), dir)
	noErr(t, err)
	if len(rows) != 3 || rows[0].SwarmID != "z" || rows[1].SwarmID != "a" || rows[2].SwarmID != "b" {
		t.Fatal("expected three completed roots in creation order with ID tie break")
	}
	b, err := json.Marshal(rows)
	noErr(t, err)
	if strings.Contains(string(b), "omit-this") {
		t.Fatal("projection retained unnecessary text")
	}
	for _, s := range rows {
		r := s.Tasks["one"]
		if len(s.Tasks) != 1 || !slices.Equal(s.TaskOrder, []string{"one"}) || r == nil || r.Name != "one" ||
			r.Generation != 2 || r.CodeReworkCount != 1 || len(r.OwnedPaths) != 1 || len(r.PendingDeps) != 1 {
			t.Fatal("incomplete task projection")
		}
		if !slices.Equal(MemoriaEvents(s), []memoria.Event{{A: 0, B: 1, Outcome: 1}}) {
			t.Fatal("expected one timed read-only task")
		}
	}
	after, err := os.Stat(p)
	noErr(t, err)
	files, err := os.ReadDir(filepath.Dir(p))
	noErr(t, err)
	if !before.ModTime().Equal(after.ModTime()) || len(files) != 1 {
		t.Fatal("history reader modified SQLite files")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ReadMemoriaHistory(ctx, dir); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored cancellation")
	}
}

func TestMemoriaEvents(t *testing.T) {
	start := time.Now().UTC()
	end := start.Add(10 * time.Minute)
	s := &SwarmSnapshot{Status: SwarmStatusCompleted, CreatedAt: start, UpdatedAt: end, Tasks: map[string]*TaskRecord{}}
	for _, name := range []string{"z", "a", "m", "missing", "inverted", "zero", "late", "rejected"} {
		report := start.Add(10 * time.Second)
		s.Tasks[name] = &TaskRecord{Name: name, Status: TaskStatusAccepted, CreatedAt: start, ClaimedAt: &start, ReportedAt: &report, UpdatedAt: end}
	}
	s.Tasks["a"].OwnedPaths = []string{"one"}
	s.Tasks["a"].PendingDeps = make([]PendingTaskDep, 3)
	s.Tasks["a"].ReportedAt = &end
	s.Tasks["m"].ReadOnly = true
	s.Tasks["missing"].ClaimedAt = nil
	s.Tasks["inverted"].ClaimedAt = &end
	s.Tasks["zero"].ReportedAt = &start
	s.Tasks["late"].UpdatedAt = end.Add(time.Second)
	s.Tasks["rejected"].Status = TaskStatusReported
	want := []memoria.Event{{A: 2, B: 2, Outcome: 2}, {A: 0, B: 0, Outcome: 0}, {A: 1, B: 0, Outcome: 0}}
	if !slices.Equal(MemoriaEvents(s), want) {
		t.Fatal("invalid selection, order or observation")
	}
	s.Status = SwarmStatusActive
	if len(MemoriaEvents(s)) != 0 || len(MemoriaEvents(nil)) != 0 {
		t.Fatal("unsettled swarm yielded an event")
	}
}
