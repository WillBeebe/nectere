// Command replaygraphs measures upstream coverage on saved swarm databases.
// No daemon, external inference, or task content is needed.
package main

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	_ "modernc.org/sqlite"
)

type summary struct {
	Databases   int `json:"databases"`
	Tasks       int `json:"tasks"`
	Competitive int `json:"competitive_frontiers"`
	Readers     int `json:"readers"`
	FirstThree  int `json:"first_three"`
	ExactGreedy int `json:"exact_greedy"`
}

// Limit raw slots before deduplicating, matching the resident taper.
func names(deps []model.PendingTaskDep, limit int) []string {
	var out []string
	for _, dep := range deps[:min(len(deps), limit)] {
		name := cmp.Or(dep.TaskName, dep.Input)
		if name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

// The exact greedy baseline visits the earliest branch with the most new
// neighbors. The first-three control simply follows declaration order.
func coverage(branches []cogitamus.Branch, greedy bool) int {
	seen := map[string]bool{}
	var used [cogitamus.MaxBranches]bool
	for visit := range min(3, len(branches)) {
		pick := visit
		if greedy {
			best := -1
			for i, b := range branches {
				if used[i] {
					continue
				}
				gain := 0
				for _, n := range b.Neighbors {
					if !seen[n] {
						gain++
					}
				}
				if gain > best {
					pick, best = i, gain
				}
			}
		}
		used[pick] = true
		for _, n := range branches[pick].Neighbors {
			seen[n] = true
		}
	}
	return len(seen)
}

type graph map[string][]model.PendingTaskDep

func (s *summary) measure(tasks graph) error {
	s.Tasks += len(tasks)
	for name, deps := range tasks {
		var branches []cogitamus.Branch
		for _, dep := range names(deps, cogitamus.MaxBranches) {
			if other, ok := tasks[dep]; ok && dep != name {
				branches = append(branches, cogitamus.Branch{Name: dep, Neighbors: names(other, cogitamus.MaxNeighbors)})
			}
		}
		if len(branches) <= 3 {
			continue
		}
		memory, _, err := cogitamus.Explore(branches, cogitamus.Memory{})
		if err != nil {
			return err
		}
		s.Competitive++
		s.Readers += len(memory.Seen)
		s.FirstThree += coverage(branches, false)
		s.ExactGreedy += coverage(branches, true)
	}
	return nil
}

// Immutable SQLite readers create no sidecars but cannot see uncheckpointed
// writes. Reject such files before and after reading the saved projection.
func cold(path string) (os.FileInfo, error) {
	f, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !f.Mode().IsRegular() || f.Size() == 0 {
		return nil, errors.New("expected a regular saved database")
	}
	for _, suffix := range []string{"-wal", "-journal"} {
		side, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || !side.Mode().IsRegular() || side.Size() != 0 {
			return nil, errors.New("use checkpointed databases without pending journal or WAL data")
		}
	}
	return f, nil
}

func readGraphs(path string) (map[string]graph, error) {
	uri, err := backend.SQLiteColdReadURI(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", uri+"&immutable=1")
	if err != nil {
		return nil, err
	}
	defer db.Close()

	// A tree can share a database. Keep its graphs separate, even when
	// different swarms use the same task names. Older exports lack the ID.
	var shared bool
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM pragma_table_info('swarm_tasks') WHERE name='swarm_id')").Scan(&shared); err != nil {
		return nil, err
	}
	owner := "''"
	if shared {
		owner = "swarm_id"
	}
	// Only names and edges cross the SQLite boundary.
	rows, err := db.Query("SELECT " + owner + `, name, CASE WHEN json_type(cast(task_json AS TEXT))='object'
		THEN coalesce(cast(task_json AS TEXT) -> 'pending_deps','[]') END FROM swarm_tasks`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := map[string]graph{}
	for rows.Next() {
		var id, name string
		var raw []byte
		if err := rows.Scan(&id, &name, &raw); err != nil {
			return nil, err
		}
		var deps []model.PendingTaskDep
		if err := json.Unmarshal(raw, &deps); err != nil {
			return nil, err
		}
		if groups[id] == nil {
			groups[id] = graph{}
		}
		if _, exists := groups[id][name]; exists {
			return nil, errors.New("duplicate task name")
		}
		groups[id][name] = slices.Clone(deps[:min(len(deps), cogitamus.MaxBranches)])
	}
	return groups, rows.Err()
}

func replay(dir string) (summary, error) {
	if dir == "~" || strings.HasPrefix(dir, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return summary{}, errors.New("cannot find home directory")
		}
		dir = filepath.Join(home, strings.TrimPrefix(dir[1:], "/"))
	}
	dirs, err := os.ReadDir(dir)
	if err != nil {
		return summary{}, errors.New("cannot enumerate swarm directory")
	}
	var out summary
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		path := filepath.Join(dir, d.Name(), "nexum.db")
		before, err := cold(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return summary{}, errors.New("expected a regular checkpointed database without pending journal or WAL data")
		}
		groups, err := readGraphs(path)
		if err != nil {
			// SQLite diagnostics can include sensitive paths or task values.
			return summary{}, errors.New("cannot decode saved task graph")
		}
		after, err := cold(path)
		if err != nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
			return summary{}, errors.New("database changed during replay")
		}
		for _, tasks := range groups {
			if err := out.measure(tasks); err != nil {
				return summary{}, err
			}
		}
		out.Databases++
	}
	return out, nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: replaygraphs SWARMS_DIRECTORY")
		os.Exit(2)
	}
	data, err := replay(os.Args[1])
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(data)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
