package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func snapshot(t *testing.T, root, folder, setup string) string {
	t.Helper()
	dir := filepath.Join(root, folder)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "nexum.db")
	uri, err := backend.SQLiteWriteURI(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(setup); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReadersAndGreedyDisagree(t *testing.T) {
	// These synthetic tie cases exercise the frozen model in both directions.
	// Substituting exact greedy for a real Fari vote must fail this replay.
	for _, tc := range []struct {
		nodes                  []string
		readers, greedy, first int
	}{
		{[]string{"ifdab", "aehb", "fe", "ahfcd", "dbefg"}, 9, 8, 7},
		{[]string{"bifhe", "fag", "ebaci", "i", "cideh"}, 8, 9, 8},
	} {
		tasks := graph{}
		for i, node := range tc.nodes {
			name := string(rune('A' + i))
			tasks["goal"] = append(tasks["goal"], model.PendingTaskDep{TaskName: name})
			for _, edge := range node {
				tasks[name] = append(tasks[name], model.PendingTaskDep{TaskName: string(edge)})
			}
		}
		var got summary
		if err := got.measure(tasks); err != nil {
			t.Fatal(err)
		}
		if got.Competitive != 1 || got.Readers != tc.readers || got.ExactGreedy != tc.greedy || got.FirstThree != tc.first {
			t.Fatalf("coverage changed for %v: %+v", tc.nodes, got)
		}
	}
}

func TestReplayGraphs(t *testing.T) {
	dir := t.TempDir()
	// A and B overlap entirely. D has four distinct neighbors in its
	// first six slots. Its seventh neighbor is outside the probe budget.
	path := snapshot(t, dir, "a #1", `
    CREATE TABLE swarm_tasks(swarm_id TEXT,name TEXT,task_json BLOB);
    INSERT INTO swarm_tasks VALUES
    ('root','goal','{"pending_deps":["goal","unknown","A","A",{"input":"B"},{"task_name":"C","input":"A"},"D"]}'),
    ('root','A','{"pending_deps":["x","y"]}'),
    ('root','B','{"pending_deps":["y","x"]}'),
    ('root','C','{"pending_deps":["x","z"]}'),
    ('root','D','{"pending_deps":["d","e","d","f","g","g","extra"]}'),
    ('child','goal','{"pending_deps":["A","B","C","D"]}'),
    ('child','A','{}'),('child','B','{"pending_deps":null}'),('child','C','{}');
    `)
	// Three valid dependencies in the first eight slots only. Counting a
	// ninth slot or deduplicating before truncation would add a frontier.
	snapshot(t, dir, "b", `
    CREATE TABLE swarm_tasks(name TEXT,task_json BLOB);
    INSERT INTO swarm_tasks VALUES
    ('goal','{"pending_deps":["A","A","A","A","A","A","B","C","D"]}'),
    ('A','{}'),('B','{}'),('C','{}'),('D','{}');`)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := replay(dir)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"databases":2,"tasks":14,"competitive_frontiers":1,"readers":7,"first_three":3,"exact_greedy":7}`
	if string(encoded) != want {
		t.Fatalf("got %s, want %s", encoded, want)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("source changed: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 || entries[0].Name() != "nexum.db" {
		t.Fatalf("unexpected files after replay: %v, %v", entries, err)
	}
}

func TestIncompleteSnapshots(t *testing.T) {
	for _, side := range []string{"-wal", "-journal"} {
		t.Run(side, func(t *testing.T) {
			dir := t.TempDir()
			path := snapshot(t, dir, "example", "CREATE TABLE swarm_tasks(name TEXT, task_json BLOB);")
			if err := os.WriteFile(path+side, []byte("pending"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := replay(dir); err == nil {
				t.Fatal("accepted an uncheckpointed database")
			}
			if b, err := os.ReadFile(path + side); err != nil || string(b) != "pending" {
				t.Fatal("changed journal")
			}
		})
	}
}

func TestRejectMalformedTasks(t *testing.T) {
	dir := t.TempDir()
	snapshot(t, dir, "private-folder", `CREATE TABLE swarm_tasks(name TEXT,task_json BLOB);
    INSERT INTO swarm_tasks VALUES ('private-name','{"pending_deps":{"private-body":true}}')`)
	if got, err := replay(dir); err == nil || got != (summary{}) || strings.Contains(err.Error(), "private") {
		t.Fatalf("expected sanitized error and zero counts: %v, %v", got, err)
	}
}
