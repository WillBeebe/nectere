package cogitamus

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func storeFixture(t testing.TB) GraphLesson {
	t.Helper()
	before, err := PlanWithConstraints("Research private-subject", "private-limits")
	if err != nil {
		t.Fatal(err)
	}
	check := PlanTask{Name: "private-probe", Purpose: "Measure latency", Acceptance: "Report elapsed milliseconds"}
	after := make([]PlanTask, 0, len(before)+1)
	after = append(after, before[:len(before)-1]...)
	end := before[len(before)-1]
	end.DependsOn = append(slices.Clone(end.DependsOn), check.Name)
	after = append(after, check, end)
	lesson, ok := MakeLesson("private-swarm", "Research private-subject", "private-limits", []string{"private-path"}, before, after)
	if !ok {
		t.Fatal("example was rejected")
	}
	return lesson
}

func TestLessonStoreLocalSnapshot(t *testing.T) {
	dir := t.TempDir()
	store := NewLessonStore(dir)
	if rows, err := store.Examples(); err != nil || len(rows) != 0 {
		t.Fatalf("cold start: %d rows, %v", len(rows), err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("cold read should not create files")
	}
	example := storeFixture(t)
	if ok, err := store.Save(example); err != nil || !ok {
		t.Fatalf("save: %t, %v", ok, err)
	}
	if ok, err := NewLessonStore(dir).Save(example); err != nil || ok {
		t.Fatalf("replay: %t, %v", ok, err)
	}
	conflict := example
	conflict.Context = fmt.Sprintf("%064x", 1)
	if ok, err := store.Save(conflict); err == nil || ok {
		t.Fatal("accepted conflicting replay")
	}
	if ok, err := store.Save(GraphLesson{}); err == nil || ok {
		t.Fatal("accepted invalid input")
	}
	if ok, err := NewLessonStore("").Save(example); err == nil || ok {
		t.Fatal("accepted empty data directory")
	}
	if rows, err := NewLessonStore(dir).Examples(); err != nil || len(rows) != 1 || rows[0] != example {
		t.Fatal("lost lesson on restart")
	}
	if rows, err := NewLessonStore(t.TempDir()).Examples(); err != nil || len(rows) != 0 {
		t.Fatal("leaked examples across managers")
	}
	data, err := os.ReadFile(store.path)
	if err != nil || bytes.Contains(data, []byte("private-")) || bytes.Contains(data, []byte("Measure latency")) {
		t.Fatalf("expected a readable snapshot without source text: %v", err)
	}
	if runtime.GOOS != "windows" {
		for path, mode := range map[string]os.FileMode{store.path: 0600, filepath.Dir(store.path): 0700} {
			if stat, err := os.Stat(path); err != nil || stat.Mode().Perm() != mode {
				t.Fatalf("expected private permissions on %s: %v", path, err)
			}
		}
	}
	for range 2 {
		rows, err := store.Examples()
		if err != nil || len(rows) != 1 || rows[0] != example {
			t.Fatalf("snapshot changed: %d rows, %v", len(rows), err)
		}
		rows[0] = GraphLesson{} // must not mutate the shared cache
	}
}

func fillLessonStore(t testing.TB, store *LessonStore) []storedLesson {
	t.Helper()
	now := store.now()
	example := storeFixture(t)
	full := make([]storedLesson, lessonLimit)
	for i := range full {
		full[i] = storedLesson{now.Unix(), example}
		full[i].Lesson.ID = fmt.Sprintf("%064x", i+1)
	}
	if err := os.MkdirAll(filepath.Dir(store.path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := store.write(full); err != nil {
		t.Fatal(err)
	}
	return full
}

func BenchmarkLessonStoreExamples(b *testing.B) {
	store := NewLessonStore(b.TempDir())
	fillLessonStore(b, store)
	b.ReportAllocs()
	for b.Loop() {
		if rows, err := store.Examples(); err != nil || len(rows) != lessonLimit {
			b.Fatal(len(rows), err)
		}
	}
}

func TestLessonStoreRetention(t *testing.T) {
	store := NewLessonStore(t.TempDir())
	now := time.Now()
	store.now = func() time.Time { return now }
	example := storeFixture(t)
	full := fillLessonStore(t, store)
	now = now.Add(time.Hour)
	if ok, err := store.Save(example); !ok || err != nil {
		t.Fatalf("insert: %t, %v", ok, err)
	}
	rows, err := store.Examples()
	if err != nil || len(rows) != lessonLimit || rows[0] != full[1].Lesson || rows[len(rows)-1] != example {
		t.Fatalf("retention: %d rows, %v", len(rows), err)
	}
	now = now.Add(lessonTTL - time.Hour)
	rows, err = store.Examples()
	if err != nil || len(rows) != 1 || rows[0] != example {
		t.Fatalf("warm-cache expiry: %d rows, %v", len(rows), err)
	}
	if ok, err := store.Save(full[0].Lesson); !ok || err != nil {
		t.Fatalf("insert after expiry: %t, %v", ok, err)
	}
	if saved, err := store.load(false); err != nil || len(saved) != 2 {
		t.Fatalf("expected on-disk compaction: %d rows, %v", len(saved), err)
	}
}

func TestLessonStorePreservesDamagedFiles(t *testing.T) {
	store := NewLessonStore(t.TempDir())
	lesson := storeFixture(t)
	if _, err := store.Save(lesson); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Examples(); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(store.path)
	if err != nil {
		t.Fatal(err)
	}
	badDigest := bytes.Clone(original)
	badDigest[len(badDigest)-3] = 'z'
	row := storedLesson{time.Now().Unix(), lesson}
	duplicate, _ := encodeLessons([]storedLesson{row, row})
	row.Lesson.ID = "invalid"
	invalid, _ := encodeLessons([]storedLesson{row})
	for _, damaged := range [][]byte{original[:10], badDigest, duplicate, invalid, make([]byte, lessonBytes+1)} {
		if err := os.WriteFile(store.path, damaged, 0600); err != nil {
			t.Fatal(err)
		}
		if rows, err := store.Examples(); err == nil || len(rows) != 0 {
			t.Fatal("used damaged snapshot")
		}
		if ok, err := store.Save(lesson); ok || err == nil {
			t.Fatal("accepted damaged snapshot")
		}
		if got, err := os.ReadFile(store.path); err != nil || !bytes.Equal(got, damaged) {
			t.Fatal("damaged snapshot overwritten")
		}
	}
}

func TestLessonStoreConcurrentWriters(t *testing.T) {
	dir := t.TempDir()
	a, b := NewLessonStore(dir), NewLessonStore(dir)
	lesson := storeFixture(t)
	const n = 12
	var wg sync.WaitGroup
	var inserted atomic.Int32
	for i := range n {
		for _, store := range []*LessonStore{a, b} {
			wg.Go(func() {
				example := lesson
				example.ID = fmt.Sprintf("%064x", i+1)
				if ok, err := store.Save(example); err != nil {
					t.Error(err)
				} else if ok {
					inserted.Add(1)
				}
				if _, err := store.Examples(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	for _, store := range []*LessonStore{a, b, NewLessonStore(dir)} {
		if rows, err := store.Examples(); err != nil || len(rows) != n || inserted.Load() != n {
			t.Fatalf("%d rows, %d insertions: %v", len(rows), inserted.Load(), err)
		}
	}
}
