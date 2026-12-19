package experience

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestTrialTimingAndRework(t *testing.T) {
	dir := t.TempDir()
	store := NewStore(dir)
	now := time.Unix(2000000, 0)
	arm, err := store.Assign("first", now, 24, false)
	if arm != ForecastArm || err != nil {
		t.Fatal(arm, err)
	}
	store = NewStore(dir)
	if got, err := store.Assign("first", now, 48, true); got != ForecastArm || err != nil {
		t.Fatal("assignment changed")
	}
	if got, err := store.Assign("old", time.Time{}, 0, true); got != "" || err != nil {
		t.Fatal("enrolled an old swarm")
	}
	if got, err := store.Assign("second", now.Add(time.Second), 36, false); got != AssistArm || err != nil {
		t.Fatal("second was not complementary")
	}
	record := func(id, member string, seconds int, reworks int, complete bool) {
		t.Helper()
		if err := store.Record(id, member, Outcome{Finished: now.Add(time.Duration(seconds) * time.Second), Completed: complete, Reworks: reworks, Tasks: 1}); err != nil {
			t.Fatal(err)
		}
	}
	record("first", "child", 4, 1, true)
	record("first", "child", 4, 1, true)
	record("first", "first", 10, 1, true)
	record("second", "second", 9, 1, true)
	r, err := store.Report(now.Add(time.Hour))
	if err != nil || r.Overall.CappedSeconds != nil || r.Overall.Forecast.Tasks != 2 || r.Overall.Assist.MeanPriorSamples != 36 {
		t.Fatal("early result", r, err)
	}
	r, err = store.Report(now.Add(2 * time.Hour))
	if err != nil || *r.Overall.CappedSeconds.ReductionPct != 20 || *r.Overall.ReworksPerRoot.ReductionPct != 50 || r.Overall.CappedSeconds.PairedSE != nil {
		t.Fatal("wrong effect", r, err)
	}
	for _, id := range []string{"third", "fourth"} {
		if _, err := store.Assign(id, now, 48, true); err != nil {
			t.Fatal(err)
		}
	}
	record("third", "third", 1, 0, false)
	r, err = store.Report(now.Add(2 * time.Hour))
	if err != nil || r.Overall.CappedSeconds.Pairs != 2 || r.Overall.CappedSeconds.ForecastMean != 1805 || r.Overall.CappedSeconds.AssistMean != 1804 || *r.Overall.CappedSeconds.PairedSE != 1 || r.Overall.ReworksPerRoot.Pairs != 1 || r.Overall.Assist.OtherTerminal != 1 || r.Overall.Forecast.Open != 1 {
		t.Fatalf("failed or unfinished work treated as fast %+v", r)
	}
}

func TestTrialConcurrentEnrollment(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	var wg sync.WaitGroup
	for i := range 22 {
		wg.Go(func() {
			if _, err := s.Assign(fmt.Sprint(i), time.Now(), 0, true); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	r, err := s.Report(time.Now())
	if err != nil || len(r.Blocks) != 2 || r.Blocks[1].FirstPair != 11 || r.Blocks[0].Forecast.Assigned != 10 || r.Overall.Assist.Assigned != 11 || r.Overall.Forecast.Assigned != 11 {
		t.Fatal(r, err)
	}
	if err = os.WriteFile(filepath.Join(dir, TrialID+".json"), []byte("null"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Assign("next", time.Now(), 0, true); err == nil {
		t.Fatal("enrolled despite corrupt assignments")
	}
}
