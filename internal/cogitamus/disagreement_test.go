package cogitamus

import (
	"context"
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	panel "github.com/WillBeebe/nectere/v2/cogitamus/parallel"
	"math/bits"
	"math/rand"
	"os"
	"strconv"
	"testing"
)

type auditRow struct {
	Split, Potential       bool
	Solo, Panel, Deep, Opt int
}

func auditGraph(t *testing.T, r *rand.Rand, size int, signed bool) auditRow {
	var branches []Branch
	sizeArg := size
	if size == 0 {
		size = 12
	}
	prior := Memory{}
	for _, i := range r.Perm(size)[:r.Intn(min(size/2, 14)+1)] {
		prior.Seen = append(prior.Seen, strconv.Itoa(i))
	}
	for i := 0; i < 8; i++ {
		b := Branch{Name: strconv.Itoa(i)}
		for _, j := range r.Perm(size)[:1+r.Intn(6)] {
			b.Neighbors = append(b.Neighbors, strconv.Itoa(j))
		}
		branches = append(branches, b)
	}
	size = sizeArg
	if size == 0 {
		prior.Seen = []string{"x", "y", "z"}
		for i := range branches {
			ns := []string{"x", "y", strconv.Itoa(r.Intn(6))}
			if i%2 == 0 {
				ns = append(ns, "z")
			}
			branches[i].Neighbors = ns
		}
	}
	// Independent verifier uses sets and all 56 triples, without the ranking code.
	verify := func(ids []int) int {
		seen := map[string]bool{}
		for _, s := range prior.Seen {
			seen[s] = true
		}
		for _, i := range ids {
			for _, s := range branches[i].Neighbors {
				seen[s] = true
			}
		}
		return len(seen) - len(prior.Seen)
	}
	var row auditRow
	for i := 0; i < 8; i++ {
		for j := 0; j < i; j++ {
			for k := 0; k < j; k++ {
				row.Opt = max(row.Opt, verify([]int{i, j, k}))
			}
		}
	}
	mask := func(names []string) uint64 {
		var m uint64
		for _, s := range names {
			v, err := strconv.Atoi(s)
			if err != nil {
				v = 50 + int(s[0]-'x')
			}
			m |= 1 << v
		}
		return m
	}
	var fresh [8]uint64
	for i, b := range branches {
		fresh[i] = mask(b.Neighbors) &^ mask(prior.Seen)
	}
	run := func(mode int) int {
		var ids []int
		left := []int{0, 1, 2, 3, 4, 5, 6, 7}
		tr, err := lookahead.Dependencies(context.Background(), branches, prior, func(p []uint16) (int, error) {
			var b panel.Votes[int]
			for i := 0; i < 3; i++ {
				v, e := rankBranches(i, p)
				if e != nil {
					t.Fatal(e)
				}
				b.Votes[i] = v
				b.Calls++
				if i == 1 && b.Votes[0] == v {
					break
				}
			}
			pick, ok := b.Winner(false)
			if !ok {
				pick = min(b.Votes[0], b.Votes[1], b.Votes[2])
			}
			if signed && mode == 1 {
				v, e := voteBranch(context.Background(), append([]uint16{exploreOp}, p...), len(left), true, nil)
				if e != nil || v != pick {
					t.Fatal("signed mismatch", e)
				}
			}
			if len(ids) == 0 {
				row.Split = b.Votes[0] != b.Votes[1]
				// A challenger can beat this choice only if its optimistic
				// two-branch union beats the incumbent's best continuation.
				first, second, incumbent := 0, 0, 0
				for j, m := range fresh {
					if j == pick {
						continue
					}
					incumbent = max(incumbent, bits.OnesCount64(m|fresh[pick]))
					k := bits.OnesCount64(m)
					if k > first {
						second, first = first, k
					} else if k > second {
						second = k
					}
				}
				row.Potential = first+second > incumbent
				if mode == 0 {
					pick = b.Votes[0]
				}
				if mode == 3 {
					pick = b.Votes[1]
				}
				if mode == 2 || mode == 4 && row.Potential {
					// One additional step. Prefer the original pick on ties.
					gain := func(i int) int {
						best := 0
						for j := range fresh {
							if i != j {
								best = max(best, bits.OnesCount64(fresh[i]|fresh[j]))
							}
						}
						return best
					}
					best := gain(pick)
					for j := range fresh {
						if g := gain(j); g > best {
							pick, best = j, g
						}
					}
				}
			}
			ids = append(ids, left[pick])
			left = append(left[:pick], left[pick+1:]...)
			return pick, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		score := verify(ids)
		if len(ids) != 3 || score != len(tr.Memory.Seen)-len(prior.Seen) || score > row.Opt {
			t.Fatal("independent verification failed")
		}
		return score
	}
	row.Solo = run(0)
	row.Panel = run(1)
	row.Deep = run(2)
	if row.Split && run(3) != row.Panel {
		t.Fatal("minority result differs")
	}
	if run(4) != row.Deep {
		t.Fatal("bounded search diverged")
	}
	return row
}

type auditScore struct{ N, Solo, Panel, Deep, Opt, PanelOptimal, DeepOptimal, Wins, Losses, ThirdWins, ThirdLosses int }

func (s *auditScore) add(x auditRow) {
	s.N++
	s.Solo += x.Solo
	s.Panel += x.Panel
	s.Deep += x.Deep
	s.Opt += x.Opt
	if x.Panel == x.Opt {
		s.PanelOptimal++
	}
	if x.Deep == x.Opt {
		s.DeepOptimal++
	}
	if x.Deep > x.Panel {
		s.Wins++
	}
	if x.Deep < x.Panel {
		s.Losses++
	}
	if x.Panel > x.Solo {
		s.ThirdWins++
	}
	if x.Panel < x.Solo {
		s.ThirdLosses++
	}
}
func TestReaderDisagreementStudy(t *testing.T) {
	out := os.Getenv("DISAGREEMENT_REPORT")
	n := 24
	if out != "" {
		n = 5000
	}
	reports := map[string]*auditScore{}
	seed := int64(20270103)
	sizes := []int{10, 20, 48, 0}
	if os.Getenv("DISAGREEMENT_PILOT") == "1" {
		seed--
		sizes = sizes[:3]
	}
	for _, size := range sizes {
		r := rand.New(rand.NewSource(seed + int64(size)))
		for i := 0; i < n; i++ {
			x := auditGraph(t, r, size, i < 10)
			key := "agree"
			if size == 0 && !x.Split {
				t.Fatal("stress did not split")
			}
			if x.Split {
				key = "split"
			}
			risk := "low"
			if x.Potential {
				risk = "potential"
			}
			for _, k := range []string{"all", key, key + "_" + risk, risk, strconv.Itoa(size) + "_" + key} {
				if reports[k] == nil {
					reports[k] = &auditScore{}
				}
				reports[k].add(x)
			}
		}
	}
	if out != "" {
		b, e := json.MarshalIndent(reports, "", "  ")
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(out, append(b, '\n'), 0644); e != nil {
			t.Fatal(e)
		}
	}
}

func TestReaderRankAudit(t *testing.T) {
	var cells [][2]uint16
	for d := 0; d <= MaxNeighbors; d++ {
		for k := 0; k <= d; k++ {
			cells = append(cells, [2]uint16{uint16(d), uint16(k)})
		}
	}
	var counts [3]int
	for _, a := range cells {
		for _, b := range cells {
			var v [3]int
			for j := range v {
				var e error
				v[j], e = rankBranches(j, []uint16{a[0], a[1], b[0], b[1]})
				if e != nil {
					t.Fatal(e)
				}
			}
			for j := range v {
				if v[j] != v[(j+1)%3] {
					t.Log(a, b, v)
					counts[j]++
				}
			}
		}
	}
	t.Log(len(cells)*len(cells), counts)
	if counts != [3]int{2, 2, 0} {
		t.Fatal("reader rankings changed, repeat study")
	}
}
