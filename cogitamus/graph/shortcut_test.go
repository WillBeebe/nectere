package graph

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph/internal/shortcut"
)

func TestShortcutPolicy(t *testing.T) {
	b, err := os.ReadFile("shortcut.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != shortcut.SourceSHA256 {
		t.Fatal("regenerate shortcut policy")
	}
	for i := range uint64(9) {
		if ok, err := shortcut.Similar(i); err != nil || ok != (i >= 4) {
			t.Fatal(i, ok, err)
		}
	}
	for mask := range 8 {
		a, b, c := mask&1 != 0, mask&2 != 0, mask&4 != 0
		expected := shortcut.StrategyKeep
		switch {
		case a:
			expected = shortcut.StrategyDecay
		case b:
			expected = shortcut.StrategyLearned
		case c:
			expected = shortcut.StrategyPattern
		}
		if got, err := shortcut.Choose(a, b, c); err != nil || got != expected {
			t.Fatal(mask, got, err)
		}
	}
}

func TestShortcutRound(t *testing.T) {
	var l ShortcutLearner
	var changed [ShortcutRoots]bool
	if _, err := l.Observe(0, []byte{2, 128}, changed); err == nil {
		t.Fatal("accepted invalid key")
	}
	if len(l.Plan().Keys(ShortcutLearned)) != 0 {
		t.Fatal("cold start predicted unseen keys")
	}
	if _, err := l.Observe(0, []byte{3, 5, 0}, changed); err != nil {
		t.Fatal(err)
	}
	p := l.Plan()
	if p.Round != 1 || p.Choice != ShortcutDecay || !slices.Equal(p.Keys(ShortcutLearned), []byte{0, 5, 3}) {
		t.Fatal("recency tie or initial strategy")
	}
	p.Keys(ShortcutLearned)[0] = 99
	if p != l.Plan() {
		t.Fatal("plan alias")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if got := l.Plan(); got.Round < 1 || got.Round > 2 {
					t.Error(got.Round)
				}
			}
		})
	}
	if _, err := l.Observe(1, []byte{0, 3, 5}, changed); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if _, err := l.Observe(1, []byte{2}, changed); err == nil {
		t.Fatal("accepted stale round")
	}
	changed[0] = true
	costs, err := l.Observe(2, []byte{0, 0, 0, 3}, changed)
	want := ShortcutCost{Queries: 4, Hits: 4, Builds: 1, Refreshed: 1}
	if err != nil || costs[ShortcutLearned] != want {
		t.Fatal(costs, err)
	}
}

func ExampleShortcutLearner() {
	// ID 7 denotes a fixed query in the caller's vocabulary.
	g, _ := NewSnapshot(map[Address[byte, string]]byte{{7, "owner"}: 11}, ShortcutCapacity)
	var demand ShortcutLearner
	first := demand.Plan()
	_, _ = demand.Observe(first.Round, []byte{7, 7, 7}, [ShortcutRoots]bool{})
	for _, id := range demand.Plan().Keys(ShortcutLearned) {
		_, _, _ = g.Lookup(id, []string{"owner"})
	}
	owner, _, _ := g.Lookup(7, []string{"owner"})
	fmt.Println(owner, g.Stats().Hits)
	// Output: 11 1
}

func (s *ShortcutCost) add(c ShortcutCost) {
	s.Queries += c.Queries
	s.Hits += c.Hits
	s.Builds += c.Builds
	s.Pruned += c.Pruned
	s.Refreshed += c.Refreshed
}

// Replay every actor, with the same local ID denoting distinct routes
// across agents. Historical suggestions and reports are assertions only.
// The synthetic write schedule is confined to this test.
func TestShortcutArchive(t *testing.T) {
	const dir = "../../experiments/latent-coordination/cogito/memory/elora/shared/learned/"
	read := func(file string) []byte {
		b, err := os.ReadFile(dir + file)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var primary struct {
		Trace  string
		Rounds []struct {
			Round, Seed int
			Phase       string
			Calls       []struct {
				Name                          string
				Hits, Builds, Invalid, Pruned int
			}
		}
	}
	if err := json.Unmarshal(read("policies.json"), &primary); err != nil {
		t.Fatal(err)
	}
	var replay struct {
		Results    map[string]map[string]ShortcutCost
		Selections map[string]map[string]int
	}
	if err := json.Unmarshal(read("replay.json"), &replay); err != nil {
		t.Fatal(err)
	}
	z, err := gzip.NewReader(bytes.NewReader(read("decisions.bin.gz")))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	const size = 300 * 100 * 140
	data, err := io.ReadAll(io.LimitReader(z, size+1))
	const digest = "213cd52b8fb1de8b42bc6b9dd7019daf59ff8b9fa29f89d5d6c50091371f7782"
	if err != nil || len(data) != size || len(primary.Rounds) != 300 || primary.Trace != digest || fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
		t.Fatal("wrong decision trace", err)
	}

	names := [...]string{"decay", "learned", "pattern", "keep", "selector", "LRU", "LFU", "frozen"}
	methods := []ShortcutMethod{ShortcutLRU, ShortcutLFU, ShortcutDecay, ShortcutFrozen, ShortcutLearned}
	agents := new([3][100]ShortcutLearner)
	results := map[string]map[string]ShortcutCost{}
	picks := map[string]map[string]int{}
	for index, row := range primary.Rounds {
		round, seed := index/3, index%3
		phase := [...]string{"steady", "cyclic", "shifting", "uniform"}[round/25]
		if row.Round != round+1 || row.Seed != [...]int{873, 1337, 1907}[seed] || row.Phase != phase || len(row.Calls) != 7 {
			t.Fatal("misaligned panel", index)
		}
		if picks[phase] == nil {
			picks[phase] = map[string]int{}
		}
		var totals ShortcutReport
		for a := range 100 {
			l := &agents[seed][a]
			p := l.Plan()
			picks[phase][names[p.Choice]]++
			for offset, method := range methods {
				want := data[offset*8 : offset*8+8]
				if i := bytes.IndexByte(want, 255); i >= 0 {
					want = want[:i]
				}
				if !bytes.Equal(p.Keys(method), want) {
					t.Fatalf("round %d seed %d agent %d %s got %v want %v", round, seed, a, names[method], p.Keys(method), want)
				}
			}
			var changed [ShortcutRoots]bool
			for id := 1; id < ShortcutRoots; id++ {
				changed[id] = (17*id+3*a+round)%19 == 0
			}
			costs, err := l.Observe(uint64(round), data[40:140], changed)
			if err != nil {
				t.Fatal(err)
			}
			data = data[140:]
			for method, c := range costs {
				totals[method].add(c)
			}
		}
		for j, m := range methods {
			b := row.Calls[j+1]
			want := ShortcutCost{Queries: 10000, Hits: b.Hits, Builds: b.Builds, Pruned: b.Pruned, Refreshed: b.Invalid}
			if names[m] != b.Name || totals[m] != want {
				t.Fatal(index, names[m], totals[m], want)
			}
		}
		for _, group := range []string{phase, "all"} {
			if results[group] == nil {
				results[group] = map[string]ShortcutCost{}
			}
			for _, m := range []ShortcutMethod{ShortcutDecay, ShortcutLearned, ShortcutPattern, ShortcutSelector} {
				c := results[group][names[m]]
				c.add(totals[m])
				results[group][names[m]] = c
			}
		}
	}
	if !reflect.DeepEqual(picks, replay.Selections) {
		t.Fatalf("selector choices %v want %v", picks, replay.Selections)
	}
	if !reflect.DeepEqual(results, replay.Results) {
		t.Fatalf("replay %v want %v", results, replay.Results)
	}
}
