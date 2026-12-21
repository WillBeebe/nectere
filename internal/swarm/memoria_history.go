package swarm

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

// MemoriaEvents yields one observation per accepted task, sorted by task name.
// The interval from first claim to latest report includes any intervening rework.
func MemoriaEvents(s *SwarmSnapshot) []memoria.Event {
	if s == nil || s.Status != SwarmStatusCompleted || s.CreatedAt.IsZero() || s.UpdatedAt.Before(s.CreatedAt) {
		return nil
	}
	if l := s.Lineage; l != nil && (l.ParentSwarmID != "" || l.Depth != 0 || (l.RootSwarmID != "" && l.RootSwarmID != s.SwarmID)) {
		return nil
	}
	var events []memoria.Event
	for _, name := range slices.Sorted(maps.Keys(s.Tasks)) {
		t := s.Tasks[name]
		if t == nil || t.Status != TaskStatusAccepted || t.ClaimedAt == nil || t.ReportedAt == nil ||
			t.CreatedAt.Before(s.CreatedAt) || t.ClaimedAt.Before(t.CreatedAt) ||
			!t.ReportedAt.After(*t.ClaimedAt) || t.UpdatedAt.Before(*t.ReportedAt) || t.UpdatedAt.After(s.UpdatedAt) {
			continue
		}
		outcome, err := experience.DurationClass(t.ReportedAt.Sub(*t.ClaimedAt))
		if err != nil {
			continue
		}
		a, b := experience.Context(t.ReadOnly, len(t.OwnedPaths), len(t.PendingDeps))
		events = append(events, memoria.Event{A: a, B: b, Outcome: outcome})
	}
	return events
}

// ReadMemoriaHistory returns a projection of completed root swarms in creation
// order. The caller registers the SQLite driver. No manager or workers are
// started. PendingDeps preserves only length and OwnedPaths only presence.
// The returned records are local replay inputs, never restorable snapshots.
func ReadMemoriaHistory(ctx context.Context, swarmsDir string) ([]*SwarmSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dirs, err := os.ReadDir(swarmsDir)
	if err != nil {
		return nil, errors.New("memoria: cannot enumerate swarm directory")
	}
	var history []*SwarmSnapshot
	for _, dir := range dirs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !dir.IsDir() {
			continue
		}
		path := filepath.Join(swarmsDir, dir.Name(), "nexum.db")
		before := memoriaColdFile(path)
		if before == nil {
			continue
		}
		root, err := readMemoriaRoot(ctx, path, dir.Name())
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		after := memoriaColdFile(path)
		if after == nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
			continue
		}
		if err != nil {
			// SQLite scan errors may contain paths or values from the row.
			return nil, errors.New("memoria: cannot read historical swarm projection")
		}
		if root != nil {
			history = append(history, root)
		}
	}
	slices.SortFunc(history, func(a, b *SwarmSnapshot) int {
		if d := a.CreatedAt.Compare(b.CreatedAt); d != 0 {
			return d
		}
		return cmp.Compare(a.SwarmID, b.SwarmID)
	})
	return history, nil
}

// Immutable SQLite reads ignore uncheckpointed work. Reject such files as
// well as symlinks and incomplete databases before and after the read.
func memoriaColdFile(path string) os.FileInfo {
	main, err := os.Lstat(path)
	if err != nil || !main.Mode().IsRegular() || main.Size() == 0 {
		return nil
	}
	for _, suffix := range []string{"-wal", "-journal"} {
		info, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || !info.Mode().IsRegular() || info.Size() > 0 {
			return nil
		}
	}
	return main
}

func readMemoriaRoot(ctx context.Context, path, id string) (*SwarmSnapshot, error) {
	dsn, err := statebackend.SQLiteColdReadURI(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn+"&immutable=1")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var root *SwarmSnapshot
	err = execMetricReadTx(ctx, db, func(tx *sql.Tx) error {
		ok, err := sqliteTableExistsTx(ctx, tx, "swarm_meta")
		if err != nil || !ok {
			return err
		}
		// Only the owner row may be a root, even in a tree-shared database.
		var raw []byte
		var updated string
		err = tx.QueryRowContext(ctx, `SELECT updated_at, meta_json FROM swarm_meta
			WHERE swarm_id = ? AND status = ?`, id, SwarmStatusCompleted).Scan(&updated, &raw)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var meta struct {
			Title   string    `json:"title"`
			Goal    string    `json:"goal_purpose"`
			Created time.Time `json:"created_at"`
			Order   []string  `json:"task_order"`
			Lineage struct {
				Parent string `json:"parent_swarm_id"`
				Root   string `json:"root_swarm_id"`
				Depth  int    `json:"depth"`
			} `json:"lineage"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			return err
		}
		l := meta.Lineage
		if l.Parent != "" || l.Depth != 0 || (l.Root != "" && l.Root != id) || isBenchmarkSoakTitle(meta.Title) ||
			isNonLiveDecisionSource(ClassifyDecisionTrafficSource(DecisionTrafficContext{SwarmID: id, Title: meta.Title, GoalPurpose: meta.Goal})) {
			return nil
		}
		end, err := time.Parse(time.RFC3339Nano, updated)
		if err != nil || meta.Created.IsZero() || end.Before(meta.Created) {
			return nil
		}
		root = &SwarmSnapshot{SwarmID: id, Status: SwarmStatusCompleted, CreatedAt: meta.Created, UpdatedAt: end,
			TaskOrder: meta.Order, Tasks: make(map[string]*TaskRecord)}
		// Project before decoding so task descriptions, paths, dependencies
		// and report text never cross from SQLite into the replay.
		const query = `SELECT name, status, generation,
			coalesce(json_extract(t,'$.read_only'),0),
			coalesce(json_array_length(t,'$.owned_paths'),0)>0,
			coalesce(json_array_length(t,'$.pending_deps'),0),
			coalesce(json_extract(t,'$.code_rework_count'),0),
			json_object('created_at',json_extract(t,'$.created_at'),
				'updated_at',json_extract(t,'$.updated_at'),
				'claimed_at',json_extract(t,'$.claimed_at'),
				'reported_at',json_extract(t,'$.reported_at'))
			FROM (SELECT name,status,generation,cast(task_json AS TEXT) AS t
			      FROM swarm_tasks WHERE swarm_id=?)`
		return iterMetricRows(ctx, tx, query, []any{id}, func(rows *sql.Rows) error {
			var task TaskRecord
			var owned bool
			var deps int
			var times []byte
			if err := rows.Scan(&task.Name, &task.Status, &task.Generation, &task.ReadOnly, &owned,
				&deps, &task.CodeReworkCount, &times); err != nil {
				return err
			}
			if err := json.Unmarshal(times, &task); err != nil {
				return err
			}
			if owned {
				task.OwnedPaths = []string{""}
			}
			task.PendingDeps = make([]PendingTaskDep, deps)
			root.Tasks[task.Name] = &task
			return nil
		})
	})
	return root, err
}
