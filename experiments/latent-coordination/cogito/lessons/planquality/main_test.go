package main

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPanel(t *testing.T) {
	var original metrics
	for _, r := range panel() {
		original.add(r, r.original)
		got := draft(r.goal)
		if !reflect.DeepEqual(got, draft(r.goal)) {
			t.Fatal("unstable planner")
		}
		direct(got)
	}
	if original.all != 24 || original.single != 6 || original.matched != 59 || original.requested != 75 || original.hits != 31 || original.required != 55 || original.shape != 12 || original.exact != 7 {
		t.Fatalf("reference scores changed %+v", original)
	}
}

func TestDifferentErrors(t *testing.T) {
	r := request{want: []objective{{"design", "seed"}, {"validate", "root"}, {"measure", "leaf"}}, edges: []edge{{0, 2}, {1, 2}}}
	tasks := []task{{Name: "1_validate", Purpose: "Seed"}, {Name: "2_design", Purpose: "root"}, {Name: "3_measure", Purpose: "leaf", DependsOn: []string{"1_validate", "2_design"}}}
	var swapped, linear, pasted metrics
	swapped.add(r, tasks)
	if swapped.assigned != 3 || swapped.hits != 2 || swapped.shape != 1 || swapped.matched != 1 || swapped.exact != 0 {
		t.Fatal(swapped)
	}
	tasks[0].Purpose, tasks[1].Purpose = "root", "seed"
	linear.add(r, chain(tasks))
	if linear.matched != 3 || linear.shape != 0 || linear.hits != 1 {
		t.Fatal(linear)
	}
	pasted.add(r, fixed("seed, root and leaf"))
	if pasted.matched != 0 || pasted.hits != 0 || pasted.shape != 1 {
		t.Fatal(pasted)
	}
}

func TestSaved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nexum.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
    CREATE TABLE swarm_meta(swarm_id TEXT, meta_json TEXT);
    CREATE TABLE swarm_tasks(swarm_id TEXT, name TEXT, task_json TEXT);
    INSERT INTO swarm_meta VALUES('a','{"goal_purpose":"sample","coordinator_conversation_id":"demo"}'), ('b','{"goal_purpose":"missing coordinator"}');
    INSERT INTO swarm_tasks VALUES
      ('a','one','{"purpose":"seed","created_at":"2020-01-01T00:00:00Z"}'),
      ('a','two','{"purpose":"leaf","created_at":"2020-01-01T00:00:00Z","pending_deps":["one"]}'),
      ('b','one','{"purpose":"seed","created_at":"2020-01-01T00:00:01Z"}');`)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if checkpoint(path) == nil {
		t.Fatal("clean snapshot skipped")
	}
	refs, err := readSaved(path)
	if err != nil || len(refs) != 1 || refs["a"].excluded {
		t.Fatal("expected one eligible record", err)
	}
	nodes := refs["a"].nodes
	e, r := counts(nodes)
	if e != 1 || r != 1 || agreement(nodes, []task{nodes[1], nodes[0]}) != 1 || agreement(nodes, []task{nodes[1], nodes[1]}) != .5 {
		t.Fatal("bad matching")
	}
	if err := os.WriteFile(path+"-wal", []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	if checkpoint(path) != nil {
		t.Fatal("accepted pending writes")
	}
}

func BenchmarkFirstDraft(b *testing.B) {
	rows := panel()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		draft(rows[i%len(rows)].goal)
		i++
	}
}

func TestReference(t *testing.T) {
	// An input in reverse topological order, with repeated roles, must
	// align on its text alone. A chain with the same nodes loses an edge.
	input := `{"goal":"example","tasks":[
        {"id":"w","role":"explain","purpose":"fruit","acceptance":"final","depends_on":["u","v"]},
        {"id":"v","role":"survey","purpose":"seed","acceptance":"first"},
        {"id":"u","role":"survey","purpose":"bud","acceptance":"second"}]}`
	var row comparison
	if err := json.Unmarshal([]byte(input), &row); err != nil {
		t.Fatal(err)
	}
	nodes, edges, ok := row.graph()
	if !ok {
		t.Fatal("valid reference rejected")
	}
	plan := []task{nodes[2], nodes[1], nodes[0]}
	plan[2].DependsOn = []string{plan[0].Name, plan[1].Name}
	var same, serial referenceScore
	same.add(nodes, edges, plan)
	serial.add(nodes, edges, chain(plan))
	if same.shape != 1 || same.exact != 1 || same.roles != 3 || same.links != 2 || same.purpose != 1 || same.acceptance != 3 {
		t.Fatal(same)
	}
	if serial.roles != 3 || serial.links != 1 || serial.shape != 0 || serial.exact != 0 || serial.purpose != 1 {
		t.Fatal(serial)
	}
	for _, bad := range [][]string{{"w"}, {"unknown"}, {"u", "u"}} {
		row.Tasks[1].DependsOn = bad
		if _, _, ok := row.graph(); ok {
			t.Fatal("invalid reference accepted")
		}
	}
}
