package search

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/search/internal/rules"
)

const (
	study    = "../../experiments/latent-coordination/cogito/memory/elora/shared/learned/"
	gate     = "chess/adaptive/bank/defense/gate/"
	trust    = "checkers/combined/trust/"
	school   = trust + "peers/population/generations/matchwins/school/"
	autonomy = "transfer/autonomy/evidence/"
)

func load(t *testing.T, name string, dst any) {
	t.Helper()
	b, err := os.ReadFile(study + name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, dst); err != nil {
		t.Fatal(err)
	}
}

func TestFariSource(t *testing.T) {
	b, err := os.ReadFile("policy.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != rules.SourceSHA256 {
		t.Fatal("regenerate rules from policy.fari")
	}
}

func TestTrustTables(t *testing.T) {
	var train, prune map[string]Outcomes
	var draft, active map[string]int
	load(t, trust+"memory/train.json", &train)
	load(t, trust+"memory/prune.json", &prune)
	load(t, trust+"memory/draft.json", &draft)
	load(t, trust+"memory/active.json", &active)
	tmp, kept := map[string]int{}, map[string]int{}
	for key, c := range train {
		l, err := Screen(c, prune[key])
		if err != nil {
			t.Fatal(err)
		}
		if l.Weight > 0 {
			tmp[key] = l.Weight
		}
		if l.Retained {
			kept[key] = l.Weight
		}
	}
	if len(active) == 0 || !reflect.DeepEqual(draft, tmp) || !reflect.DeepEqual(active, kept) {
		t.Fatal("frozen lesson weights differ")
	}
	t.Logf("%d observations grouped by context, %d provisional, %d retained", len(train), len(tmp), len(kept))
}

func TestFrozenPeers(t *testing.T) {
	for peer, count := range map[string]int{"A": 24, "B": 20} {
		var candidates []struct {
			Change, Keep bool
			Count        [2]int
			Reward       [2]float64
		}
		load(t, trust+"peers/"+peer+"/validation.json", &candidates)
		published := 0
		for _, r := range candidates {
			keep, err := Publish(r.Change, r.Count, r.Reward)
			if err != nil || keep != r.Keep {
				t.Fatal(peer, r, err)
			}
			if keep {
				published++
			}
		}
		if published != count {
			t.Fatal(peer, published)
		}
	}
}

func TestWholeGameTrials(t *testing.T) {
	type endpoint struct{ Pairs, Gained, Lost, Net int }
	var history struct {
		Generations []struct {
			Generation, Proposed, Accepted int
			Gate                           struct {
				Passed          bool
				Fixed, Champion endpoint
			}
		}
	}
	load(t, school+"history.json", &history)
	if len(history.Generations) != 10 {
		t.Fatal("missing generation")
	}
	for i, g := range history.Generations {
		var data struct {
			Choices [][]struct {
				Seen, Plus, Minus int
				Advance           bool
			}
		}
		load(t, school+fmt.Sprintf("g%02d/selection.json", i+1), &data)
		n, proposed := 0, 0
		for _, group := range data.Choices {
			for _, c := range group {
				yes, err := (Pairs{c.Seen, c.Plus, c.Minus}).Nominate()
				if err != nil || yes != c.Advance {
					t.Fatalf("generation %d decision %+v: %v", i+1, c, err)
				}
				n++
				if yes {
					proposed++
				}
			}
		}
		if n != 1470 || g.Generation != i+1 || proposed != g.Proposed {
			t.Fatalf("unexpected discovery totals for generation %d", i+1)
		}
		pairs := func(e endpoint) Pairs { return Pairs{e.Pairs, e.Gained, e.Lost} }
		passed, err := Adopt(pairs(g.Gate.Fixed), pairs(g.Gate.Champion))
		if err != nil || passed != g.Gate.Passed || passed || g.Accepted != 0 {
			t.Fatalf("wrong promotion at generation %d: %v", i+1, err)
		}
	}
}

func TestDefenseReplay(t *testing.T) {
	if testing.Short() {
		t.Skip("replays full chess traces")
	}
	var config struct{ Threshold float64 }
	load(t, gate+"config.json", &config)
	var audit struct {
		Arms struct {
			Gate struct {
				Games, Decisions, Eligible, Awake, Nodes int
				Calls                                    int `json:"pass_checks"`
			}
		}
	}
	load(t, gate+"audit.json", &audit)
	want := audit.Arms.Gate
	got := want
	got.Games, got.Decisions, got.Eligible, got.Awake, got.Nodes, got.Calls = 0, 0, 0, 0, 0, 0
	for _, name := range []string{"games.jsonl", "holdout.jsonl"} {
		file, err := os.Open(study + gate + name)
		if err != nil {
			if os.IsNotExist(err) {
				t.Skipf("archived chess trace %s not present locally", name)
			}
			t.Fatal(err)
		}
		defer file.Close()
		s := bufio.NewScanner(file)
		s.Buffer(nil, 1<<20)
		for s.Scan() {
			if !bytes.HasPrefix(s.Bytes(), []byte(`{"arm":"gate",`)) {
				continue
			}
			var game struct {
				Trace     [][]any
				Decisions [][][]any
				Routing   [][]any
			}
			if err := json.Unmarshal(s.Bytes(), &game); err != nil {
				t.Fatal(err)
			}
			if len(game.Trace) != len(game.Decisions) || len(game.Trace) != len(game.Routing) {
				t.Fatal("trace length")
			}
			b, err := NewBank(ChessLimits())
			if err != nil {
				t.Fatal(err)
			}
			for turn, row := range game.Trace {
				cap, used, waste := int(row[3].(float64)), int(row[1].(float64)), int(row[9].(float64))
				if b.Available() != cap || waste > used || waste < 0 {
					t.Fatal("cap or waste", turn)
				}
				steps := game.Decisions[turn]
				route := game.Routing[turn]
				if (len(route) > 0) != (turn >= 42 && len(steps) > 0) {
					t.Fatal("unexpected gate")
				}
				target := cap
				if len(route) > 0 {
					got.Eligible++
					awake, err := ChessWake(turn, true, route[0].(float64), config.Threshold)
					if err != nil || awake != route[1].(bool) || awake != (route[3] != nil) {
						t.Fatal("wrong wake decision", turn)
					}
					var defense *Defense
					if awake {
						got.Awake++
						values := route[3].([]any)
						defense = &Defense{values[0].(float64), values[1].(float64), values[2].(float64)}
					}
					target, err = b.ChessTarget(int(row[7].(float64)), defense)
					if err != nil || float64(target) != route[2].(float64) {
						t.Fatalf("target mismatch turn %d: got %d want %v (%v)", turn, target, route[2], err)
					}
				}
				for _, step := range steps {
					got.Calls++
					approved, err := ChessAdmit(target, int(step[1].(float64)), step[2].(float64), step[3].(float64), step[4].(float64))
					if err != nil || approved != step[5].(bool) {
						t.Fatal("iteration admission", step, err)
					}
				}
				if err := b.Charge(used); err != nil {
					t.Fatal(err)
				}
				got.Decisions++
			}
			got.Games++
			got.Nodes += b.Spent()
		}
		if err := s.Err(); err != nil {
			t.Fatal(err)
		}
	}
	if got != want || got.Games != 1024 {
		t.Fatalf("got %+v want %+v", got, want)
	}
	t.Logf("gate replay %+v", got)
}

func TestFrozenSelectors(t *testing.T) {
	for d, domain := range []string{"chess", "checkers"} {
		filename := autonomy + domain + ".json"
		data, err := os.ReadFile(study + filename)
		if err != nil {
			t.Fatal(err)
		}
		model, err := ParseSelector(data)
		if err != nil {
			t.Fatal(err)
		}
		var ref struct {
			Rows  []int     `json:"calibration_rows"`
			Rates []float64 `json:"initial_rates"`
		}
		load(t, filename, &ref)
		f, err := os.Open(study + autonomy + fmt.Sprintf("train%d.txt.gz", d))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		source, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		scanner := bufio.NewScanner(source)
		var peers, asks, branches, deep, forcing int
		for scanner.Scan() {
			row := strings.Fields(scanner.Text())
			val := func(i int) int {
				n, err := strconv.Atoi(row[i])
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
			if val(0) < 1608000+d*1000000 {
				continue
			}
			p := Probe{Stage: val(5), Urgency: val(6), Disagree: val(7) == 1, Regret: val(8), Legal: val(9), Tactical: val(10) == 1, Turn: val(11), Disagreements: val(12)}
			ask, k, err := model.Decide(p)
			if err != nil {
				t.Fatal(p, err)
			}
			if val(3) == 1 {
				peers++
				if ask {
					asks++
				}
			} else {
				branches++
				if k == Deepen {
					deep++
				}
				if k == Forcing {
					forcing++
				}
			}
		}
		if err := scanner.Err(); err != nil {
			t.Fatal(err)
		}
		rates := []float64{float64(asks) / float64(peers), float64(deep) / float64(branches), float64(forcing) / float64(branches)}
		if !slices.Equal([]int{peers, branches}, ref.Rows) || !slices.Equal(rates, ref.Rates) {
			t.Fatalf("%s gate rates %v want %v", domain, rates, ref.Rates)
		}
		t.Logf("%s %d/%d calls, %d deep and %d forcing of %d", domain, asks, peers, deep, forcing, branches)
	}
}

func TestDuelResults(t *testing.T) {
	var duels map[string]struct {
		Wins, Draws, Losses, Stops int
		Score                      float64  `json:"score_pct"`
		Pessimistic                float64  `json:"all_stops_lost_pct"`
		Visits                     float64  `json:"combo_visits_per_game"`
		Four                       float64  `json:"four_visits_per_game"`
		Bounds                     Interval `json:"interval_pct"`
	}
	load(t, autonomy+"duel.json", &duels)
	for _, name := range []string{"chess", "checkers"} {
		d := duels[name]
		n := d.Wins + d.Draws + d.Losses + d.Stops
		points := float64(2*d.Wins+d.Draws+d.Stops) * 50 / float64(n)
		if n != 2000 || math.Abs(points-d.Score) > 1e-9 || math.Abs(points-50*float64(d.Stops)/float64(n)-d.Pessimistic) > 1e-9 || d.Visits >= d.Four || d.Bounds[0] <= 50 {
			t.Fatal(name, "historical three-ply plus forcing baseline changed")
		}
	}
}
