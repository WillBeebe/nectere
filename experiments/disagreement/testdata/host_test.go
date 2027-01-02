package swarm

import (
	"database/sql"
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"maps"
	_ "modernc.org/sqlite"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

func TestShadowHost(t *testing.T) {
	manual := map[string]int{}
	plans := map[string]int{}
	count := map[string]int{}
	for _, dir := range filepath.SplitList(os.Getenv("PLAN_DIRS")) {
		fs, err := filepath.Glob(filepath.Join(dir, "swm-*", "nexum.db"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range fs {
			u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
			db, e := sql.Open("sqlite", u.String())
			if e != nil {
				t.Fatal(e)
			}
			var data []byte
			if err = db.QueryRow("select meta_json from swarm_meta").Scan(&data); err != nil {
				t.Fatal(err)
			}
			var s SwarmSnapshot
			if err = json.Unmarshal(data, &s); err != nil {
				t.Fatal(err)
			}
			count["stores"]++
			count := plans
			if s.Planner != PlannerCogitamus {
				count = manual
			}
			count["plans"]++
			rows, e := db.Query("select task_json from swarm_tasks")
			if e != nil {
				t.Fatal(e)
			}
			s.Tasks = map[string]*TaskRecord{}
			for rows.Next() {
				if err = rows.Scan(&data); err != nil {
					t.Fatal(err)
				}
				var task TaskRecord
				if err = json.Unmarshal(data, &task); err != nil {
					t.Fatal(err)
				}
				s.Tasks[task.Name] = &task
			}
			if err = rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
			db.Close()
			count["tasks"] += len(s.Tasks)
			var branches []cogitamus.Branch
			reworked := map[string]bool{}
			for _, k := range slices.Sorted(maps.Keys(s.Tasks)) {
				task := s.Tasks[k]
				reworked[k] = task.CodeReworkCount > 0
				task.CodeReworkCount = 0
				branches = append(branches, dependencyBranch(task))
				if reworked[k] {
					count["reworked_tasks"]++
				}
				if !task.PlanRegistered {
					count["unregistered"]++
				}
			}
			var focus []string
			if s.Planner == PlannerCogitamus {
				focus = PlanReviewFocus(t.Context(), &s)
				count["focus_"+strconv.Itoa(len(focus))]++
				// Diagnostic only. Keep the same budget and prefer the signed task on ties.
				if len(focus) == 1 {
					best := dependencyBranch(s.Tasks[focus[0]])
					for _, b := range branches {
						if len(b.Neighbors) > len(best.Neighbors) {
							best = b
						}
					}
					if best.Name != focus[0] {
						count["one_slot_changed"]++
						if reworked[best.Name] {
							count["one_slot_gained_rework"]++
						}
						if reworked[focus[0]] {
							count["one_slot_lost_rework"]++
						}
					}
				}
			} else if len(branches) >= 3 && len(branches) <= 24 {
				focus, err = cogitamus.ReviewFocus(t.Context(), branches)
				if err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range focus {
				if reworked[name] {
					count["baseline_reworks"]++
				}
			}
			if len(focus) > 0 {
				count["nonempty_focus"]++
			}
			if _, r, ok := cogitamus.ReviewShadow(branches, focus); ok {
				count["eligible"]++
				if r.After > r.Before {
					count["improved"]++
					for _, name := range focus {
						if reworked[name] {
							count["removed_set_reworks"]++
						}
					}
					for _, j := range r.Picks {
						if reworked[branches[j].Name] {
							count["replacement_set_reworks"]++
						}
					}
				}
			}
		}
	}
	t.Log(count, plans, manual)
}
