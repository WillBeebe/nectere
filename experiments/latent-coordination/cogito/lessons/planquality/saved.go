package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	_ "modernc.org/sqlite"
)

// Never emit request, task, path or SQLite diagnostics. Use only quiescent,
// checkpointed snapshots, as immutable readers cannot see pending writes.
func checkpoint(path string) os.FileInfo {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() == 0 {
		return nil
	}
	for _, s := range []string{"-wal", "-journal"} {
		side, e := os.Lstat(path + s)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil || !side.Mode().IsRegular() || side.Size() != 0 {
			return nil
		}
	}
	return st
}

type reference struct {
	goal     string
	nodes    []task
	second   int64
	excluded bool
}

func readSaved(path string) (map[string]*reference, error) {
	uri, err := backend.SQLiteColdReadURI(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", uri+"&immutable=1")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.Query(`WITH m AS (SELECT swarm_id, CAST(meta_json AS TEXT) AS meta FROM swarm_meta),
    t AS (SELECT swarm_id, name, CAST(task_json AS TEXT) AS task FROM swarm_tasks)
    SELECT swarm_id, meta->>'goal_purpose', name, task->>'purpose', task->>'created_at', coalesce(task->'pending_deps','[]')
    FROM m JOIN t USING (swarm_id)
    WHERE length(meta->>'coordinator_conversation_id') > 0
    ORDER BY swarm_id, name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*reference{}
	for rows.Next() {
		var id, goal, stamp string
		var t task
		var raw []byte
		if err := rows.Scan(&id, &goal, &t.Name, &t.Purpose, &stamp, &raw); err != nil {
			return nil, err
		}
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			return nil, err
		}
		var deps []model.PendingTaskDep
		if err := json.Unmarshal(raw, &deps); err != nil {
			return nil, err
		}
		for _, d := range deps {
			name := d.TaskName
			if name == "" {
				name = d.Input
			}
			if !slices.Contains(t.DependsOn, name) {
				t.DependsOn = append(t.DependsOn, name)
			}
		}
		r := out[id]
		if r == nil {
			r = &reference{goal: goal, second: at.Unix()}
			out[id] = r
		}
		if strings.HasPrefix(t.Name, "cg_") || at.Unix() != r.second || t.Purpose == "" {
			r.excluded = true
		}
		if len(r.nodes) < 13 {
			r.nodes = append(r.nodes, t)
		}
	}
	return out, rows.Err()
}

type assignment struct {
	score float64
	ids   [12]int // one-based reference ID per proposed node, zero when unmatched
}

func dice(a, b map[string]bool) float64 {
	count := 0
	for token := range a {
		if b[token] {
			count++
		}
	}
	return 2 * float64(count) / float64(max(1, len(a)+len(b)))
}

// Maximum-weight one-to-one matching with a bounded bitmask DP. In role
// mode each match must have equal roles. A bonus larger than the maximum
// sum of all similarities prioritizes cardinality, then word overlap.
func match(want, got []task, byRole bool) assignment {
	bags := make([]map[string]bool, len(want))
	for i, t := range want {
		bags[i] = words(t.Purpose)
	}
	scores := make([]assignment, 1<<len(want))
	var best assignment
	for k, t := range got {
		tokens := words(t.Purpose)
		sims := make([]float64, len(want))
		for i, b := range bags {
			sims[i] = dice(b, tokens)
			if byRole {
				if role(t) == role(want[i]) {
					sims[i] += 13
				} else {
					sims[i] = 0
				}
			}
		}
		// Descending masks prevent using the same prediction twice.
		for mask := len(scores) - 1; mask >= 0; mask-- {
			for i, w := range sims {
				next := mask | 1<<i
				if w > 0 && next != mask && scores[next].score < scores[mask].score+w {
					a := scores[mask]
					a.score += w
					a.ids[k] = i + 1
					scores[next] = a
					if a.score > best.score {
						best = a
					}
				}
			}
		}
	}
	return best
}

func agreement(want, got []task) float64 {
	return 2 * match(want, got, false).score / float64(len(want)+len(got))
}

func counts(plan []task) (edges, ready int) {
	for _, t := range plan {
		edges += len(t.DependsOn)
		if len(t.DependsOn) == 0 {
			ready++
		}
	}
	return
}

type concordance struct {
	dice, nodes, links, roots float64
	exact                     int
}

func (c *concordance) add(want, got []task) {
	we, wr := counts(want)
	ge, gr := counts(got)
	c.dice += agreement(want, got)
	c.nodes += math.Abs(float64(len(want) - len(got)))
	c.links += math.Abs(float64(we - ge))
	c.roots += math.Abs(float64(wr - gr))
	if we == ge && wr == gr && len(want) == len(got) {
		c.exact++
	}
}

func (c concordance) report(name string, n int) {
	d := float64(n)
	fmt.Printf("%-10s matched purpose overlap=%.3f  mean absolute errors tasks=%.2f edges=%.2f ready=%.2f  all three counts exact=%d/%d\n",
		name, c.dice/d, c.nodes/d, c.links/d, c.roots/d, c.exact, n)
}

func saved(dirs []string) error {
	seen := map[string]bool{}
	var included, skipped, files, linked int
	var control, current concordance
	for _, dir := range dirs {
		children, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, child := range children {
			if !child.IsDir() {
				continue
			}
			path := filepath.Join(dir, child.Name(), "nexum.db")
			if _, err := os.Lstat(path); os.IsNotExist(err) {
				continue
			}
			before := checkpoint(path)
			if before == nil {
				skipped++
				continue
			}
			refs, err := readSaved(path)
			if err != nil {
				return err
			}
			after := checkpoint(path)
			if after == nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
				return fmt.Errorf("snapshot changed")
			}
			files++
			for _, id := range slices.Sorted(maps.Keys(refs)) {
				r := refs[id]
				if r.excluded || len(r.nodes) < 2 || len(r.nodes) > 12 || strings.TrimSpace(r.goal) == "" || len(r.goal) > 4096 || seen[r.goal] {
					continue
				}
				seen[r.goal] = true
				included++
				if e, _ := counts(r.nodes); e > 0 {
					linked++
				}
				control.add(r.nodes, fixed(r.goal))
				current.add(r.nodes, draft(r.goal))
			}
		}
	}
	fmt.Printf("Saved coordinator projections. Databases read=%d skipped=%d eligible goals=%d with dependencies=%d\n", files, skipped, included, linked)
	if included > 0 {
		control.report("fixed", included)
		current.report("current", included)
	}
	return nil
}
